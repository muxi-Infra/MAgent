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
