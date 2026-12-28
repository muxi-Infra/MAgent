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
	"github.com/muxi-Infra/MAgent/internal/storage"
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
	rig := newTestRig(t)
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	rig.skClient.Put("prod", "team-a", "refund-policy", "v1", map[string]string{
		"SKILL.md": "---\nname: refund-policy\ndescription: v1\n---\nbody v1",
	})

	_, err := rig.reg.CreateApp(ctx, CreateAppInput{
		AppID: "ttl-app",
		Name:  "TTL App",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-ttl"},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"team-a"},
		},
	})
	if err != nil {
		t.Fatalf("CreateApp: %v", err)
	}

	cfgRes, err := rig.reg.CreateConfig(ctx, "ttl-app", CreateConfigInput{
		Name:       "v1",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: `skillSources:
  - from: nacos
    namespace: prod
    group: team-a
profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    skills: ["refund-policy"]
`,
		Activate: true,
	})
	if err != nil {
		t.Fatalf("CreateConfig: %v", err)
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

	// v1 不再被任何 Runtime 或快照引用，应被回收删除。
	waitUntil(t, 2*time.Second, func() bool {
		_, err := os.Stat(v1CacheDir)
		return errors.Is(err, os.ErrNotExist)
	}, "gc of unreferenced v1 skill cache dir")

	// 更新至 v3，不等待 5 分钟 TTL，直接通过幂等 ActivateConfig 强刷立即生效。
	rig.skClient.Put("prod", "team-a", "refund-policy", "v3", map[string]string{
		"SKILL.md": "---\nname: refund-policy\ndescription: v3\n---\nbody v3",
	})
	if _, err := rig.reg.ActivateConfig(ctx, "ttl-app", cfgRes.ID); err != nil {
		t.Fatalf("idempotent force ActivateConfig failed: %v", err)
	}
	rt3, _ := rig.reg.GetRuntime("ttl-app")
	sk3, err := rt3.Skill(ctx, "refund-policy")
	if err != nil || sk3.Content != "body v3" {
		t.Fatalf("expected force refresh skill body v3, got (%+v, %v)", sk3, err)
	}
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
		case "/nacos/v3/ai/skill/detail":
			if r.URL.Query().Get("accessToken") != validToken.Load().(string) {
				http.Error(w, "expired", http.StatusUnauthorized)
				return
			}
			switch r.URL.Query().Get("name") {
			case "billing":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code": 0,
					"data": map[string]any{"version": "v1.2.3"},
				})
			case "evil":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code": 0,
					"data": map[string]any{"version": "v-evil"},
				})
			default:
				http.NotFound(w, r)
			}
		case "/nacos/v3/ai/skill/download":
			if r.URL.Query().Get("accessToken") != validToken.Load().(string) {
				http.Error(w, "expired", http.StatusUnauthorized)
				return
			}
			switch r.URL.Query().Get("name") {
			case "billing":
				w.Header().Set("Content-Type", "application/zip")
				_, _ = w.Write(goodZip)
			case "evil":
				w.Header().Set("Content-Type", "application/zip")
				_, _ = w.Write(evilZip)
			default:
				http.NotFound(w, r)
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

	// 首次调用登录拿到 tok-1。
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
