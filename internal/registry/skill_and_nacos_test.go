package registry

import (
	"archive/zip"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

func TestSkillSingleflightDeduplicationAndHardlinkReadOnlyView(t *testing.T) {
	ctx := context.Background()
	skClient := newFakeSkillClient()
	skClient.downloadDelay = 40 * time.Millisecond
	skClient.Put("prod", "team-a", "refund-policy", "v1", map[string]string{
		"SKILL.md":          "---\nname: refund-policy\ndescription: 退款规则\n---\n内容 v1",
		"scripts/helper.sh": "echo ok\n",
	})

	cache := newSkillCache(filepath.Join(t.TempDir(), "cache"), skClient)

	const workers = 16
	var wg sync.WaitGroup
	dirs := make([]string, workers)
	errs := make([]error, workers)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			dirs[idx], errs[idx] = cache.ensureCached(ctx, "prod", "team-a", "refund-policy", "v1")
		}(i)
	}
	wg.Wait()

	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d ensureCached error: %v", i, errs[i])
		}
		if dirs[i] != dirs[0] {
			t.Fatalf("worker %d dir=%q, want %q", i, dirs[i], dirs[0])
		}
	}
	if got := skClient.downloadCalls.Load(); got != 1 {
		t.Fatalf("singleflight expected 1 download call, got %d", got)
	}

	// 构建单业务硬链接只读视图，验证不是 symlink 且目录/文件只读。
	viewDir, cacheDirs, err := cache.buildAppView("app1", 1, []skillRef{{
		Namespace:   "prod",
		Group:       "team-a",
		Name:        "refund-policy",
		VersionHash: "v1",
		CacheDir:    dirs[0],
	}})
	if err != nil {
		t.Fatalf("buildAppView: %v", err)
	}
	defer func() {
		_ = removeReadOnlyPath(viewDir)
		cache.releaseCacheDirs(cacheDirs)
	}()

	skillFile := filepath.Join(viewDir, "refund-policy", "SKILL.md")
	info, err := os.Lstat(skillFile)
	if err != nil {
		t.Fatalf("Lstat view file: %v", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		t.Fatal("view file must be hardlink/regular file, not symlink")
	}
	if info.Mode().Perm()&0o222 != 0 {
		t.Fatalf("view file should be read-only, perm=%o", info.Mode().Perm())
	}
}

func TestSkillTTLAsyncRefreshAndForceActivateAndCacheGC(t *testing.T) {
	ctx := context.Background()
	appFile := writeDeclaredAppFile(t, `skillSources:
  - from: nacos
    namespace: prod
    group: team-a
profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    skills: ["refund-policy"]
`)
	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID:              "ttl-app",
			Name:               "TTL App",
			Token:              "tok-ttl",
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"team-a"},
			Config:             config.DeclaredAppSourceConfig{Mode: "file", File: appFile},
		}}
	})
	rig.skClient.Put("prod", "team-a", "refund-policy", "v1", map[string]string{
		"SKILL.md": "---\nname: refund-policy\ndescription: v1\n---\nbody v1",
	})
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	v1CacheDir := rig.reg.skillCache.skillDirPath("prod", "team-a", "refund-policy", "v1")
	if _, err := os.Stat(v1CacheDir); err != nil {
		t.Fatalf("v1 cache dir missing: %v", err)
	}

	// 更新远端 Skill 至 v2，但在 5 分钟 TTL 内请求入口不应触发异步刷新。
	rig.skClient.Put("prod", "team-a", "refund-policy", "v2", map[string]string{
		"SKILL.md": "---\nname: refund-policy\ndescription: v2\n---\nbody v2",
	})
	callsBefore := rig.skClient.resolveCalls.Load()
	rig.advance(2 * time.Minute)
	if err := rig.reg.CheckAgentReady(ctx, "ttl-app", "cs"); err != nil {
		t.Fatalf("CheckAgentReady: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	if rig.skClient.resolveCalls.Load() != callsBefore {
		t.Fatal("TTL < 5m must not trigger background ResolveVersion")
	}

	// 推进超过 5 分钟 TTL，入口调用触发异步版本检查并热切至 v2，同时回收无人引用的 v1 缓存目录。
	rig.advance(4 * time.Minute)
	if err := rig.reg.CheckAgentReady(ctx, "ttl-app", "cs"); err != nil {
		t.Fatalf("CheckAgentReady after TTL: %v", err)
	}
	waitUntil(t, 3*time.Second, func() bool {
		rt, err := rig.reg.GetRuntime("ttl-app")
		if err != nil {
			return false
		}
		sk, err := rt.Skill(ctx, "refund-policy")
		return err == nil && sk.Content == "body v2"
	}, "skill TTL refresh to v2")

	// v1 不再被任何 Runtime 引用，应被回收删除。
	waitUntil(t, 2*time.Second, func() bool {
		_, err := os.Stat(v1CacheDir)
		return errors.Is(err, os.ErrNotExist)
	}, "gc of unreferenced v1 skill cache dir")
}

func TestNacos3xSkillClientAuthRefreshAndZipSlipProtection(t *testing.T) {
	ctx := context.Background()

	var loginCalls atomic.Int32
	var validToken atomic.Value
	validToken.Store("tok-1")

	buildZip := func(entries map[string]string) []byte {
		var buf bytes.Buffer
		zw := zip.NewWriter(&buf)
		for name, body := range entries {
			w, err := zw.Create(name)
			if err != nil {
				t.Fatalf("zip create %q: %v", name, err)
			}
			_, _ = w.Write([]byte(body))
		}
		_ = zw.Close()
		return buf.Bytes()
	}

	goodZip := buildZip(map[string]string{
		"SKILL.md":        "---\nname: billing\ndescription: 计费\n---\n计费正文",
		"scripts/calc.py": "print(1)\n",
	})
	wrappedZip := buildZip(map[string]string{
		"order-sop/SKILL.md":        "---\nname: order-sop\ndescription: 售后规范\n---\n售后正文",
		"order-sop/scripts/util.sh": "echo hi\n",
	})
	evilZip := buildZip(map[string]string{
		"../escaped.txt": "pwned",
	})

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v1/auth/login":
			n := loginCalls.Add(1)
			tok := "tok-1"
			if n >= 2 {
				tok = "tok-2"
				validToken.Store(tok)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"accessToken": tok,
				"tokenTtl":    3600,
			})
		case "/nacos/v3/client/ai/skills":
			if r.URL.Query().Get("accessToken") != validToken.Load().(string) {
				http.Error(w, "expired", http.StatusUnauthorized)
				return
			}
			switch r.URL.Query().Get("name") {
			case "billing":
				w.Header().Set("Content-Type", "application/zip")
				w.Header().Set("X-Nacos-Skill-Resolved-Version", "v1.2.3")
				_, _ = w.Write(goodZip)
			case "order-sop":
				// 模拟 Nacos 3.2.0 不带版本响应头，且拒绝未知 version 查询参数。
				if r.URL.Query().Get("version") != "" {
					http.NotFound(w, r)
					return
				}
				w.Header().Set("Content-Type", "application/octet-stream")
				_, _ = w.Write(wrappedZip)
			case "evil":
				w.Header().Set("Content-Type", "application/zip")
				w.Header().Set("X-Nacos-Skill-Resolved-Version", "v-evil")
				_, _ = w.Write(evilZip)
			default:
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code":    20004,
					"message": "resource not found",
				})
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	cli, err := NewNacos3xSkillClient(config.NacosConfig{
		ServerAddr: srv.URL + "/nacos",
		Namespace:  "prod",
		Username:   "nacos",
		Password:   "nacos",
	}, srv.Client())
	if err != nil {
		t.Fatalf("NewNacos3xSkillClient: %v", err)
	}

	// 首次调用登录拿到 tok-1，并通过 X-Nacos-Skill-Resolved-Version 识别版本。
	ver, err := cli.ResolveVersion(ctx, "prod", "fin", "billing")
	if err != nil || ver != "v1.2.3" {
		t.Fatalf("ResolveVersion = (%q, %v), want v1.2.3", ver, err)
	}
	if loginCalls.Load() != 1 {
		t.Fatalf("loginCalls = %d, want 1", loginCalls.Load())
	}

	// 服务端作废 tok-1 -> 客户端收到 401 后自动刷新拿到 tok-2 并重试下载成功。
	validToken.Store("force-refresh")
	dest := filepath.Join(t.TempDir(), "billing")
	if err := cli.DownloadSkill(ctx, "prod", "fin", "billing", ver, dest); err != nil {
		t.Fatalf("DownloadSkill after 401 refresh failed: %v", err)
	}
	if loginCalls.Load() != 2 {
		t.Fatalf("expected token refresh loginCalls=2, got %d", loginCalls.Load())
	}
	rawMD, err := os.ReadFile(filepath.Join(dest, "SKILL.md"))
	if err != nil || !strings.Contains(string(rawMD), "计费正文") {
		t.Fatalf("extracted SKILL.md = (%q, %v)", string(rawMD), err)
	}

	// Nacos 3.2.0 无版本头且含 <skillName>/ 外壳目录时：ResolveVersion 走 SHA-256 兜底，
	// DownloadSkill 不透传 sha256- 作为 version 参数，且自动剥离单层外壳目录。
	wrappedVer, err := cli.ResolveVersion(ctx, "prod", "fin", "order-sop")
	if err != nil || !strings.HasPrefix(wrappedVer, "sha256-") {
		t.Fatalf("wrapped ResolveVersion = (%q, %v), want sha256-*", wrappedVer, err)
	}
	wrappedDest := filepath.Join(t.TempDir(), "order-sop")
	if err := cli.DownloadSkill(ctx, "prod", "fin", "order-sop", wrappedVer, wrappedDest); err != nil {
		t.Fatalf("wrapped DownloadSkill failed: %v", err)
	}
	wrappedMD, err := os.ReadFile(filepath.Join(wrappedDest, "SKILL.md"))
	if err != nil || !strings.Contains(string(wrappedMD), "售后正文") {
		t.Fatalf("wrapped extracted SKILL.md = (%q, %v)", string(wrappedMD), err)
	}
	if _, err := os.Stat(filepath.Join(wrappedDest, "scripts", "util.sh")); err != nil {
		t.Fatalf("wrapped nested script missing: %v", err)
	}

	// 不存在的 Skill 返回 ErrNotFound。
	if _, err := cli.ResolveVersion(ctx, "prod", "fin", "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing skill err = %v, want ErrNotFound", err)
	}

	// zip-slip 路径穿越必须被拦截，且目标目录外不得落盘文件。
	evilParent := t.TempDir()
	evilDest := filepath.Join(evilParent, "evil")
	if err := cli.DownloadSkill(ctx, "prod", "fin", "evil", "v-evil", evilDest); !errors.Is(err, ErrConfigValidation) {
		t.Fatalf("zip-slip expected ErrConfigValidation, got %v", err)
	}
	if _, err := os.Stat(filepath.Join(evilParent, "escaped.txt")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("zip-slip wrote file outside destination directory")
	}
}

func TestParseNacosServerConfigs(t *testing.T) {
	servers, err := parseNacosServerConfigs("127.0.0.1:8848, https://nacos.internal:18848/custom")
	if err != nil || len(servers) != 2 {
		t.Fatalf("parseNacosServerConfigs = (%+v, %v)", servers, err)
	}
	if servers[0].Port != 8848 || servers[0].GrpcPort != 9848 || servers[0].ContextPath != "/nacos" {
		t.Fatalf("unexpected server[0]: %+v", servers[0])
	}
	if servers[1].Scheme != "https" || servers[1].Port != 18848 || servers[1].GrpcPort != 19848 || servers[1].ContextPath != "/custom" {
		t.Fatalf("unexpected server[1]: %+v", servers[1])
	}
	if _, err := parseNacosServerConfigs(""); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty serverAddr err = %v, want ErrInvalidArgument", err)
	}
	// gRPC 客户端仍受 port+1000 <= 65535 限制，但纯 HTTP 的 Skill 客户端须兼容高临时端口（如 macOS 64536..65535）。
	if _, err := parseNacosServerConfigs("http://127.0.0.1:65000/nacos"); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("gRPC port overflow err = %v, want ErrInvalidArgument", err)
	}
	urls, err := parseNacosHTTPBaseURLs("http://127.0.0.1:65000/nacos")
	if err != nil || len(urls) != 1 || urls[0] != "http://127.0.0.1:65000/nacos" {
		t.Fatalf("parseNacosHTTPBaseURLs high port = (%v, %v)", urls, err)
	}
}

type fakeSyncingWorkspaceProvider struct {
	officialDir string
	failErr     error
	calls       int
	lastAppID   string
	lastDirs    []string
}

func (f *fakeSyncingWorkspaceProvider) Open(context.Context, runtime.WorkspaceOpenRequest) (runtime.Workspace, error) {
	return nil, errors.New("not used")
}
func (f *fakeSyncingWorkspaceProvider) SkillSandboxDir() string { return f.officialDir }
func (f *fakeSyncingWorkspaceProvider) SyncAppSkills(_ context.Context, appID string, sourceDirs []string) error {
	f.calls++
	f.lastAppID = appID
	f.lastDirs = append([]string(nil), sourceDirs...)
	return f.failErr
}

func TestRegistrySandboxSkillSyncFailFastAndHotReloadPreservesOldRuntime(t *testing.T) {
	syncWS := &fakeSyncingWorkspaceProvider{officialDir: "/official", failErr: errors.New("s3 down")}
	rig := newTestRig(t, func(deps *RegistryDependencies) {
		deps.WorkspaceProvider = syncWS
		deps.Config.Apps = []config.DeclaredAppConfig{{
			AppID:              "mall",
			Name:               "Mall",
			Token:              "tok-mall",
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"g1"},
			Config:             config.DeclaredAppSourceConfig{Mode: "nacos", Group: "g1", DataID: "app.yaml"},
		}}
	})
	rig.skClient.Put("prod", "g1", "order-skill", "v1", map[string]string{
		"SKILL.md":       "---\nname: order-skill\ndescription: 订单技能\n---\nRun scripts/run.py\n",
		"scripts/run.py": "print('v1')\n",
	})
	rig.cfgClient.Set("prod", "g1", "app.yaml", `
skillSources:
  - from: nacos
    group: g1
profiles:
  helper:
    provider: deepseek
    model: deepseek-chat
    sandbox: true
    skills: [order-skill]
`)

	// 1. 启动期 S3 同步失败必须 fail-fast。
	if err := rig.reg.Start(t.Context()); err == nil || !strings.Contains(err.Error(), "s3 down") {
		t.Fatalf("expected Start fail-fast on S3 sync error, got %v", err)
	}

	// 2. S3 恢复后启动成功，同步被调用且 SkillSandboxDir 正确透传。
	syncWS.failErr = nil
	if err := rig.reg.Start(t.Context()); err != nil {
		t.Fatalf("Start after S3 recovery failed: %v", err)
	}
	if syncWS.lastAppID != "mall" || len(syncWS.lastDirs) != 1 {
		t.Fatalf("unexpected sync call: app=%q dirs=%v", syncWS.lastAppID, syncWS.lastDirs)
	}
	oldRT, release, err := rig.reg.AcquireRuntime("mall")
	if err != nil {
		t.Fatal(err)
	}
	release()

	// 3. 运行期热更新时 S3 同步失败：保留旧 Runtime 继续服务，并在 RuntimeStatus.SkillSyncError 暴露错误。
	rig.skClient.Put("prod", "g1", "order-skill", "v2", map[string]string{
		"SKILL.md":       "---\nname: order-skill\ndescription: 订单技能 v2\n---\nRun scripts/run.py\n",
		"scripts/run.py": "print('v2')\n",
	})
	syncWS.failErr = errors.New("s3 timeout")
	rig.reg.reloadActiveConfig(t.Context(), "mall", watchKindSkill, true)

	curRT, release2, err := rig.reg.AcquireRuntime("mall")
	if err != nil {
		t.Fatal(err)
	}
	release2()
	if curRT != oldRT {
		t.Fatal("failed hot-reload S3 sync must keep old active runtime")
	}
	status, err := rig.reg.RuntimeStatus(t.Context(), "mall")
	if err != nil || !strings.Contains(status.SkillSyncError, "s3 timeout") {
		t.Fatalf("expected SkillSyncError to contain s3 timeout, got status=%+v err=%v", status, err)
	}

	// 4. S3 恢复后，即便 Nacos 技能版本未再次变化，TTL 巡检遇到未决 SkillSyncError 也必须重试并最终清零错误。
	syncWS.failErr = nil
	rig.now = rig.now.Add(10 * time.Minute)
	rig.reg.maybeTriggerSkillTTL("mall")
	rig.reg.bgWG.Wait()

	statusAfterRetry, err := rig.reg.RuntimeStatus(t.Context(), "mall")
	if err != nil || statusAfterRetry.SkillSyncError != "" {
		t.Fatalf("expected SkillSyncError cleared after TTL retry, got status=%+v err=%v", statusAfterRetry, err)
	}

	// 5. 构建阶段失败（如必选模型缺失）不得提前调用 SyncAppSkills 污染线上 S3。
	beforeBadCalls := syncWS.calls
	rig.cfgClient.Set("prod", "g1", "app.yaml", `
skillSources:
  - from: nacos
    group: g1
profiles:
  helper:
    provider: deepseek
    model: nonexistent-model
    sandbox: true
    skills: [order-skill]
`)
	rig.reg.reloadActiveConfig(t.Context(), "mall", watchKindMain, false)
	if syncWS.calls != beforeBadCalls {
		t.Fatalf("failed runtime build must not invoke SyncAppSkills, calls before=%d after=%d", beforeBadCalls, syncWS.calls)
	}
}

func writeLocalSkillFixture(t *testing.T, rootDir, relDir, skillName, mdBody string, extraFiles map[string]string) string {
	t.Helper()
	skillDir := filepath.Join(rootDir, relDir, skillName)
	if err := os.MkdirAll(skillDir, 0o755); err != nil {
		t.Fatalf("mkdir local skill: %v", err)
	}
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte(mdBody), 0o644); err != nil {
		t.Fatalf("write SKILL.md: %v", err)
	}
	for rel, content := range extraFiles {
		dst := filepath.Join(skillDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatalf("mkdir extra: %v", err)
		}
		if err := os.WriteFile(dst, []byte(content), 0o644); err != nil {
			t.Fatalf("write extra %s: %v", rel, err)
		}
	}
	return skillDir
}

func TestLocalSkillSourceLoadMixSandboxAndValidation(t *testing.T) {
	ctx := context.Background()
	localRoot := t.TempDir()
	skillDir := writeLocalSkillFixture(
		t,
		localRoot,
		"test-app",
		"local-ops",
		"---\nname: local-ops\ndescription: 本地运维技能\n---\n执行 scripts/run.py 完成排查\n",
		map[string]string{"scripts/run.py": "print('local-ok')\n"},
	)
	srcMD := filepath.Join(skillDir, "SKILL.md")
	srcInfoBefore, err := os.Stat(srcMD)
	if err != nil {
		t.Fatalf("stat src SKILL.md: %v", err)
	}

	// 1. 纯 from: local + SkillClient == nil + 沙箱 SyncAppSkills 同步附属脚本
	appFile := writeDeclaredAppFile(t, `skillSources:
  - from: local
    dir: test-app
    skills: ["local-ops"]
profiles:
  helper:
    provider: deepseek
    model: deepseek-chat
    sandbox: true
    skills: ["local-ops"]
`)
	syncWS := &fakeSyncingWorkspaceProvider{officialDir: "/official"}
	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.SkillClient = nil
		d.WorkspaceProvider = syncWS
		d.Config.Skills.LocalRootDir = localRoot
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID:         "local-app",
			Name:          "Local App",
			Token:         "tok-local",
			AllowedModels: []string{"deepseek/deepseek-chat"},
			Config:        config.DeclaredAppSourceConfig{Mode: "file", File: appFile},
		}}
	})
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start with local skill failed: %v", err)
	}

	skills, err := rig.reg.ListSkills(ctx, "local-app")
	if err != nil || len(skills) != 1 || skills[0].Name != "local-ops" {
		t.Fatalf("unexpected ListSkills: %+v err=%v", skills, err)
	}
	if skills[0].Source != skillSourceLocal {
		t.Fatalf("expected local skill source %q, got %q", skillSourceLocal, skills[0].Source)
	}
	localRT, releaseLocalRT, err := rig.reg.AcquireRuntime("local-app")
	if err != nil {
		t.Fatalf("AcquireRuntime local-app: %v", err)
	}
	loadedSkill, err := localRT.Skill(ctx, "local-ops")
	releaseLocalRT()
	if err != nil || !strings.Contains(loadedSkill.Content, "scripts/run.py") {
		t.Fatalf("expected load_skill content with scripts/run.py, got %+v err=%v", loadedSkill, err)
	}
	if syncWS.calls != 1 || len(syncWS.lastDirs) != 1 {
		t.Fatalf("expected SyncAppSkills called once with 1 sourceDir, got calls=%d dirs=%v", syncWS.calls, syncWS.lastDirs)
	}
	syncedScript, err := os.ReadFile(filepath.Join(syncWS.lastDirs[0], "local-ops", "scripts", "run.py"))
	if err != nil || string(syncedScript) != "print('local-ok')\n" {
		t.Fatalf("expected synced script content, got %q err=%v", string(syncedScript), err)
	}

	// 关闭 Registry 触发 viewDir 清理后，源目录文件与权限必须完好无损
	rig.reg.CloseAll(ctx)
	srcInfoAfter, err := os.Stat(srcMD)
	if err != nil {
		t.Fatalf("source SKILL.md should survive registry close: %v", err)
	}
	if srcInfoAfter.Mode().Perm() != srcInfoBefore.Mode().Perm() {
		t.Fatalf("source SKILL.md perm mutated: before=%o after=%o", srcInfoBefore.Mode().Perm(), srcInfoAfter.Mode().Perm())
	}

	// 2. from: local 与 from: nacos 叠加混用（无重名合并生效）
	mixFile := writeDeclaredAppFile(t, `skillSources:
  - from: local
    dir: test-app
  - from: nacos
    namespace: prod
    group: team-a
profiles:
  helper:
    provider: deepseek
    model: deepseek-chat
    skills: ["local-ops", "remote-sop"]
`)
	mixRig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.Skills.LocalRootDir = localRoot
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID:              "mix-app",
			Name:               "Mix App",
			Token:              "tok-mix",
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"team-a"},
			Config:             config.DeclaredAppSourceConfig{Mode: "file", File: mixFile},
		}}
	})
	mixRig.skClient.Put("prod", "team-a", "remote-sop", "v1", map[string]string{
		"SKILL.md": "---\nname: remote-sop\ndescription: 远端 SOP\n---\nremote body\n",
	})
	if err := mixRig.reg.Start(ctx); err != nil {
		t.Fatalf("Start with mixed local+nacos skills failed: %v", err)
	}
	mixSkills, err := mixRig.reg.ListSkills(ctx, "mix-app")
	if err != nil || len(mixSkills) != 2 {
		t.Fatalf("expected 2 merged skills, got %+v err=%v", mixSkills, err)
	}
	gotSources := map[string]string{}
	for _, s := range mixSkills {
		gotSources[s.Name] = s.Source
	}
	if gotSources["local-ops"] != skillSourceLocal || gotSources["remote-sop"] != skillSourceNacos {
		t.Fatalf("unexpected mixed skill sources: %+v", gotSources)
	}

	// 3. 校验拦截：未配置 localRootDir、字段互斥、跨源重名（local+nacos / local+public）
	badCases := []struct {
		name         string
		localRootDir string
		publicSkills runtime.SkillRegistry
		nacosSame    bool
		yamlBody     string
	}{
		{
			name:         "missing localRootDir",
			localRootDir: "",
			yamlBody: `skillSources:
  - from: local
    dir: test-app
profiles:
  helper: {provider: deepseek, model: deepseek-chat, skills: [local-ops]}`,
		},
		{
			name:         "local with group rejected",
			localRootDir: localRoot,
			yamlBody: `skillSources:
  - from: local
    dir: test-app
    group: team-a
profiles:
  helper: {provider: deepseek, model: deepseek-chat, skills: [local-ops]}`,
		},
		{
			name:         "nacos with dir rejected",
			localRootDir: localRoot,
			yamlBody: `skillSources:
  - from: nacos
    group: team-a
    dir: test-app
profiles:
  helper: {provider: deepseek, model: deepseek-chat, skills: [remote-sop]}`,
		},
		{
			name:         "duplicate across local and nacos",
			localRootDir: localRoot,
			nacosSame:    true,
			yamlBody: `skillSources:
  - from: local
    dir: test-app
  - from: nacos
    namespace: prod
    group: team-a
profiles:
  helper: {provider: deepseek, model: deepseek-chat, skills: [local-ops]}`,
		},
		{
			name:         "duplicate across local and public skill",
			localRootDir: localRoot,
			publicSkills: runtime.NewMemorySkillRegistry(runtime.Skill{
				SkillMeta: runtime.SkillMeta{Name: "local-ops", Description: "public"},
				Content:   "pub",
			}),
			yamlBody: `skillSources:
  - from: local
    dir: test-app
profiles:
  helper: {provider: deepseek, model: deepseek-chat, skills: [local-ops]}`,
		},
	}

	// 多源并存时本地源若为符号链接或缺少 SKILL.md，必须立即 fail-fast，不得静默回退到 Nacos 同名技能。
	corruptLocalRoot := t.TempDir()
	outsideSkill := t.TempDir()
	if err := os.MkdirAll(filepath.Join(corruptLocalRoot, "app-bad", "no-md-skill"), 0o755); err != nil {
		t.Fatalf("mkdir no-md-skill: %v", err)
	}
	if err := os.Symlink(outsideSkill, filepath.Join(corruptLocalRoot, "app-bad", "link-skill")); err != nil {
		t.Fatalf("symlink link-skill: %v", err)
	}
	badCases = append(badCases,
		struct {
			name         string
			localRootDir string
			publicSkills runtime.SkillRegistry
			nacosSame    bool
			yamlBody     string
		}{
			name:         "multi-source local symlink must fail-fast instead of falling back to nacos",
			localRootDir: corruptLocalRoot,
			nacosSame:    true,
			yamlBody: `skillSources:
  - from: local
    dir: app-bad
  - from: nacos
    namespace: prod
    group: team-a
profiles:
  helper: {provider: deepseek, model: deepseek-chat, skills: [link-skill]}`,
		},
		struct {
			name         string
			localRootDir string
			publicSkills runtime.SkillRegistry
			nacosSame    bool
			yamlBody     string
		}{
			name:         "multi-source local missing SKILL.md must fail-fast instead of falling back to nacos",
			localRootDir: corruptLocalRoot,
			nacosSame:    true,
			yamlBody: `skillSources:
  - from: local
    dir: app-bad
  - from: nacos
    namespace: prod
    group: team-a
profiles:
  helper: {provider: deepseek, model: deepseek-chat, skills: [no-md-skill]}`,
		},
	)

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			f := writeDeclaredAppFile(t, tc.yamlBody)
			r := newTestRig(t, func(d *RegistryDependencies) {
				d.Config.Skills.LocalRootDir = tc.localRootDir
				d.PublicSkills = tc.publicSkills
				d.Config.Apps = []config.DeclaredAppConfig{{
					AppID:              "bad-app",
					Name:               "Bad App",
					Token:              "tok-bad",
					AllowedModels:      []string{"deepseek/deepseek-chat"},
					AllowedNacosGroups: []string{"team-a"},
					Config:             config.DeclaredAppSourceConfig{Mode: "file", File: f},
				}}
			})
			if tc.nacosSame {
				for _, name := range []string{"local-ops", "link-skill", "no-md-skill"} {
					r.skClient.Put("prod", "team-a", name, "v1", map[string]string{
						"SKILL.md": "---\nname: " + name + "\ndescription: dup\n---\nbody\n",
					})
				}
			}
			err := r.reg.Start(ctx)
			if err == nil || !errors.Is(err, ErrConfigValidation) {
				t.Fatalf("expected ErrConfigValidation for %s, got: %v", tc.name, err)
			}
		})
	}
}

func TestLocalSkillTTLRefreshManualReloadAndFaultIsolation(t *testing.T) {
	ctx := context.Background()
	localRoot := t.TempDir()
	skillDir := writeLocalSkillFixture(
		t,
		localRoot,
		"test-app",
		"local-ops",
		"---\nname: local-ops\ndescription: v1\n---\nbody v1\n",
		map[string]string{"scripts/run.py": "print('v1')\n"},
	)

	appFile := writeDeclaredAppFile(t, `skillSources:
  - from: local
    dir: test-app
profiles:
  helper:
    provider: deepseek
    model: deepseek-chat
    sandbox: true
    skills: ["local-ops"]
`)
	syncWS := &fakeSyncingWorkspaceProvider{officialDir: "/official"}
	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.SkillClient = nil
		d.WorkspaceProvider = syncWS
		d.Config.Skills.LocalRootDir = localRoot
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID:         "local-ttl-app",
			Name:          "Local TTL App",
			Token:         "tok-local-ttl",
			AllowedModels: []string{"deepseek/deepseek-chat"},
			Config:        config.DeclaredAppSourceConfig{Mode: "file", File: appFile},
		}}
	})
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if syncWS.calls != 1 {
		t.Fatalf("expected initial SyncAppSkills call=1, got %d", syncWS.calls)
	}

	// 1. 内容未变更时 TTL 到期巡检不触发重建或重复同步
	rig.now = rig.now.Add(10 * time.Minute)
	rig.reg.maybeTriggerSkillTTL("local-ttl-app")
	rig.reg.bgWG.Wait()
	if syncWS.calls != 1 {
		t.Fatalf("unchanged local skill must not trigger rebuild/sync, calls=%d", syncWS.calls)
	}

	// 2. 修改 SKILL.md 与附属脚本后，TTL 到期自动重建 Runtime 并同步新内容至沙箱
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte("---\nname: local-ops\ndescription: v2\n---\nbody v2\n"), 0o644); err != nil {
		t.Fatalf("update SKILL.md: %v", err)
	}
	if err := os.WriteFile(filepath.Join(skillDir, "scripts", "run.py"), []byte("print('v2')\n"), 0o644); err != nil {
		t.Fatalf("update script: %v", err)
	}
	rig.now = rig.now.Add(10 * time.Minute)
	rig.reg.maybeTriggerSkillTTL("local-ttl-app")
	rig.reg.bgWG.Wait()

	if syncWS.calls != 2 {
		t.Fatalf("expected SyncAppSkills call=2 after TTL refresh, got %d", syncWS.calls)
	}
	skillsV2, err := rig.reg.ListSkills(ctx, "local-ttl-app")
	if err != nil || len(skillsV2) != 1 || skillsV2[0].Description != "v2" {
		t.Fatalf("expected description v2 after TTL refresh, got %+v err=%v", skillsV2, err)
	}
	syncedV2, err := os.ReadFile(filepath.Join(syncWS.lastDirs[0], "local-ops", "scripts", "run.py"))
	if err != nil || string(syncedV2) != "print('v2')\n" {
		t.Fatalf("expected synced script v2, got %q err=%v", string(syncedV2), err)
	}

	// 3. 写入非法 frontmatter 后 TTL 触发重载失败：保留旧 Runtime 并在 SkillSyncError 暴露错误
	rtV2, releaseV2, err := rig.reg.AcquireRuntime("local-ttl-app")
	if err != nil {
		t.Fatalf("AcquireRuntime: %v", err)
	}
	releaseV2()

	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte("---\nname: [broken\n---\n"), 0o644); err != nil {
		t.Fatalf("corrupt SKILL.md: %v", err)
	}
	rig.now = rig.now.Add(10 * time.Minute)
	rig.reg.maybeTriggerSkillTTL("local-ttl-app")
	rig.reg.bgWG.Wait()

	rtAfterBad, releaseBad, err := rig.reg.AcquireRuntime("local-ttl-app")
	if err != nil {
		t.Fatalf("AcquireRuntime after bad edit: %v", err)
	}
	releaseBad()
	if rtAfterBad != rtV2 {
		t.Fatal("failed local skill TTL reload must keep previous healthy runtime")
	}
	statusBad, err := rig.reg.RuntimeStatus(ctx, "local-ttl-app")
	if err != nil || statusBad.SkillSyncError == "" {
		t.Fatalf("expected non-empty SkillSyncError after corrupt SKILL.md, got status=%+v err=%v", statusBad, err)
	}

	// 4. 修复文件后无需等待 TTL，显式触发重载立即生效并清零 SkillSyncError
	if err := os.WriteFile(filepath.Join(skillDir, "SKILL.md"), []byte("---\nname: local-ops\ndescription: v3\n---\nbody v3\n"), 0o644); err != nil {
		t.Fatalf("fix SKILL.md: %v", err)
	}
	rig.reg.reloadActiveConfig(ctx, "local-ttl-app", watchKindSkill, true)
	skillsV3, err := rig.reg.ListSkills(ctx, "local-ttl-app")
	if err != nil || len(skillsV3) != 1 || skillsV3[0].Description != "v3" {
		t.Fatalf("expected description v3 after ReloadApp, got %+v err=%v", skillsV3, err)
	}
	statusOK, err := rig.reg.RuntimeStatus(ctx, "local-ttl-app")
	if err != nil || statusOK.SkillSyncError != "" {
		t.Fatalf("expected SkillSyncError cleared after ReloadApp, got status=%+v err=%v", statusOK, err)
	}
}
