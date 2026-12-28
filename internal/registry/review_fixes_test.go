package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

func TestReviewFix_DisabledAppNotResurrectedAndDirectConfigBlocked(t *testing.T) {
	ctx := context.Background()
	rig := newTestRig(t)
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_, err := rig.reg.CreateApp(ctx, CreateAppInput{
		AppID: "app1",
		Name:  "App 1",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-1"},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"g1"},
		},
	})
	if err != nil {
		t.Fatalf("CreateApp: %v", err)
	}

	// 停用后，直接调 CreateConfig(activate: true) 或 ActivateConfig 必须返回 ErrForbidden。
	disabled := storage.AppStatusDisabled
	if _, err := rig.reg.PatchApp(ctx, "app1", PatchAppInput{Status: &disabled}); err != nil {
		t.Fatalf("PatchApp disabled: %v", err)
	}
	if _, err := rig.reg.CreateConfig(ctx, "app1", CreateConfigInput{
		Name:       "bad-while-disabled",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: "profiles:\n  cs:\n    provider: deepseek\n    model: deepseek-chat\n",
		Activate:   true,
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("CreateConfig on disabled app = %v, want ErrForbidden", err)
	}
}

func TestReviewFix_StaleReloadDoesNotOverwriteNewerActivateOrSnapshot(t *testing.T) {
	ctx := context.Background()
	rig := newTestRig(t)
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_, err := rig.reg.CreateApp(ctx, CreateAppInput{
		AppID: "race-app",
		Name:  "Race App",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-1"},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"g1"},
		},
	})
	if err != nil {
		t.Fatalf("CreateApp: %v", err)
	}

	rig.cfgClient.Set("prod", "g1", "p1.md", "PROMPT_V1")
	rig.cfgClient.Set("prod", "g1", "rt1.yaml", `profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    systemPromptSource:
      from: nacos
      namespace: prod
      group: g1
      dataId: p1.md
`)
	cfg1, err := rig.reg.CreateConfig(ctx, "race-app", CreateConfigInput{
		Name:           "v1",
		ConfigMode:     storage.ConfigModeNacos,
		NacosNamespace: "prod",
		NacosGroup:     "g1",
		NacosDataID:    "rt1.yaml",
		Activate:       true,
	})
	if err != nil {
		t.Fatalf("CreateConfig v1: %v", err)
	}
	cfg2, err := rig.reg.CreateConfig(ctx, "race-app", CreateConfigInput{
		Name:       "v2",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: "profiles:\n  cs:\n    provider: deepseek\n    model: deepseek-chat\n    systemPrompt: PROMPT_V2_INLINE\n",
		Activate:   false,
	})
	if err != nil {
		t.Fatalf("CreateConfig v2: %v", err)
	}

	// 模拟竞态：异步 reload 拿到的是 v1（但在激活 v2 后才到达提交点），不应覆盖 v2 的 Runtime 和快照！
	slot := rig.reg.getOrCreateSlot("race-app")
	appBefore, _ := rig.store.GetApp(ctx, "race-app")
	cfg1Rec, _ := rig.store.GetConfig(ctx, "race-app", cfg1.ID)

	// 先记录激活 v2 前的 epoch（=1），再激活 v2（epoch 变为 2）。
	startEpoch := slot.currentEpoch()
	if _, err := rig.reg.ActivateConfig(ctx, "race-app", cfg2.ID); err != nil {
		t.Fatalf("ActivateConfig v2: %v", err)
	}
	staleBuilt, err := rig.reg.buildRuntimeForConfig(ctx, appBefore, cfg1Rec, buildOptions{
		enforceAllowedModels: false,
		probeRequiredMCPs:    false,
		allowSkillFetch:      true,
		viewID:               slot.nextViewID(),
		configSource:         configSourceLive,
	})
	if err != nil {
		t.Fatalf("buildRuntimeForConfig stale: %v", err)
	}

	// 在锁内通过统一提交入口尝试提交这个陈旧 v1（expectedEpoch=startEpoch != currentEpoch），必须被拒且不污染快照。
	slot.opMu.Lock()
	committed, _ := rig.reg.commitBuiltRuntimeLocked(ctx, slot, "race-app", staleBuilt, commitOptions{
		persistSnapshot:     true,
		syncListeners:       true,
		expectedEpoch:       &startEpoch,
		checkActiveConfigID: true,
		verifyAppActive:     true,
	})
	slot.opMu.Unlock()
	if committed {
		t.Fatal("stale build must not be committed")
	}

	// 额外验证：r.retired 在并发退租关闭后不留任何已关闭条目泄漏。
	rig.reg.mu.RLock()
	retiredLeft := len(rig.reg.retired)
	rig.reg.mu.RUnlock()
	if retiredLeft != 0 {
		t.Fatalf("expected 0 leaked entries in r.retired, got %d", retiredLeft)
	}

	snap, err := rig.store.GetSnapshot(ctx, "race-app")
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	if snap.ConfigID != cfg2.ID || !strings.Contains(snap.ResolvedYAML, "PROMPT_V2_INLINE") {
		t.Fatalf("stale build overwrote snapshot! got configID=%d yaml=%s", snap.ConfigID, snap.ResolvedYAML)
	}
}

func TestReviewFix_SnapshotRoundTripSamplingParamsAndCamelCasePolicies(t *testing.T) {
	ctx := context.Background()
	rig := newTestRig(t)
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_, err := rig.reg.CreateApp(ctx, CreateAppInput{
		AppID: "snap-params",
		Name:  "Snap Params",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-1"},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels: []string{"deepseek/deepseek-chat"},
		},
	})
	if err != nil {
		t.Fatalf("CreateApp: %v", err)
	}

	yamlCfg := `profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    samplingParams:
      top_p: 0.9
      seed: 42
    compaction:
      disabled: false
      reserveTokens: 4096
      keepRecentTokens: 8192
      customInstructions: 保持简短
    retry:
      maxTransportRetries: 2
      maxRunRetries: 1
    systemPrompt: 你好
`
	if _, err := rig.reg.CreateConfig(ctx, "snap-params", CreateConfigInput{
		Name:       "v1",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: yamlCfg,
		Activate:   true,
	}); err != nil {
		t.Fatalf("CreateConfig with camelCase compaction/retry & samplingParams failed: %v", err)
	}

	snap, err := rig.store.GetSnapshot(ctx, "snap-params")
	if err != nil {
		t.Fatalf("GetSnapshot: %v", err)
	}
	app, _ := rig.store.GetApp(ctx, "snap-params")
	restored, err := rig.reg.buildRuntimeFromSnapshot(ctx, app, snap, 99)
	if err != nil {
		t.Fatalf("buildRuntimeFromSnapshot failed: %v\nresolved_yaml:\n%s", err, snap.ResolvedYAML)
	}
	defer rig.reg.discardBuiltRuntime(restored)

	p, ok := restored.entry.rt.Profile("cs")
	if !ok {
		t.Fatal("missing profile cs after snapshot restore")
	}
	if string(p.SamplingParams["top_p"]) != "0.9" || string(p.SamplingParams["seed"]) != "42" {
		t.Fatalf("samplingParams corrupted after snapshot round-trip: top_p=%s seed=%s",
			string(p.SamplingParams["top_p"]), string(p.SamplingParams["seed"]))
	}
	if p.Compaction == nil || p.Compaction.ReserveTokens != 4096 || p.Compaction.KeepRecentTokens != 8192 {
		t.Fatalf("compaction lost after snapshot round-trip: %+v", p.Compaction)
	}
	if p.Retry == nil || p.Retry.MaxTransportRetries == nil || *p.Retry.MaxTransportRetries != 2 {
		t.Fatalf("retry lost after snapshot round-trip: %+v", p.Retry)
	}
}

func TestReviewFix_NacosSkillTokenRedactedAndHTTP200ErrorJSONRejected(t *testing.T) {
	ctx := context.Background()

	// 1. 传输错误不得把 accessToken 明文泄漏到错误字符串。
	secretToken := "super-secret-nacos-jwt-token"
	var callNum atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/nacos/v1/auth/login" {
			_ = json.NewEncoder(w).Encode(map[string]any{"accessToken": secretToken, "tokenTtl": 3600})
			return
		}
		if r.URL.Path == "/nacos/v3/ai/skill/download" {
			// 返回 HTTP 200 但业务 code 非 0 的错误 JSON
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"code":20004,"message":"skill not found","data":null}`))
			return
		}
		if callNum.Add(1) == 1 {
			// 关闭连接制造传输层 *url.Error
			hj, ok := w.(http.Hijacker)
			if ok {
				conn, _, err := hj.Hijack()
				if err == nil {
					_ = conn.Close()
					return
				}
			}
		}
		http.NotFound(w, r)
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

	_, err = cli.ResolveVersion(ctx, "prod", "g1", "sk1")
	if err == nil {
		t.Fatal("expected transport error")
	}
	if strings.Contains(err.Error(), secretToken) {
		t.Fatalf("accessToken leaked in error message: %v", err)
	}

	// 2. HTTP 200 的 Nacos 错误 JSON 不得被静默落盘为 SKILL.md。
	dest := filepath.Join(t.TempDir(), "sk-err")
	err = cli.DownloadSkill(ctx, "prod", "g1", "missing", "v1", dest)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("HTTP 200 code=20004 err = %v, want ErrNotFound", err)
	}
	if _, statErr := os.Stat(filepath.Join(dest, "SKILL.md")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatal("HTTP 200 error JSON must not be written to SKILL.md")
	}
}

func TestReviewFix_SkillTTLDownloadFailureWritesSkillSyncError(t *testing.T) {
	ctx := context.Background()
	rig := newTestRig(t)
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	rig.skClient.Put("prod", "g1", "policy", "v1", map[string]string{
		"SKILL.md": "---\nname: policy\ndescription: v1\n---\nv1",
	})
	_, _ = rig.reg.CreateApp(ctx, CreateAppInput{
		AppID: "ttl-err",
		Name:  "TTL Err",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-1"},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"g1"},
		},
	})
	_, err := rig.reg.CreateConfig(ctx, "ttl-err", CreateConfigInput{
		Name:       "v1",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: `skillSources:
  - from: nacos
    namespace: prod
    group: g1
profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    skills: ["policy"]
`,
		Activate: true,
	})
	if err != nil {
		t.Fatalf("CreateConfig: %v", err)
	}

	// 远端版本升级到 v2，但下载文件损坏（缺少合法 SKILL.md frontmatter），应写入 SkillSyncError 而非 LastReloadError。
	rig.skClient.Put("prod", "g1", "policy", "v2", map[string]string{
		"SKILL.md": "---\nunclosed frontmatter",
	})
	rig.advance(6 * time.Minute)
	_ = rig.reg.CheckAgentReady(ctx, "ttl-err", "cs")

	waitUntil(t, 3*time.Second, func() bool {
		st, _ := rig.reg.RuntimeStatus(ctx, "ttl-err")
		return st.SkillSyncError != ""
	}, "skill_sync_error populated on download/compile failure")
}

type flakyListenClient struct {
	mu           sync.Mutex
	firstEntered chan struct{}
	firstRelease chan struct{}
	calls        int
	active       map[listenKey]func(string)
}

func (c *flakyListenClient) GetConfig(context.Context, string, string, string) (string, error) {
	return "", nil
}

func (c *flakyListenClient) ListenConfig(_ context.Context, ns, g, d string, cb func(string)) error {
	c.mu.Lock()
	c.calls++
	n := c.calls
	c.mu.Unlock()
	if n == 1 {
		close(c.firstEntered)
		<-c.firstRelease
		return errors.New("nacos listen transient error")
	}
	c.mu.Lock()
	if c.active == nil {
		c.active = make(map[listenKey]func(string))
	}
	c.active[listenKey{Namespace: ns, Group: g, DataID: d}] = cb
	c.mu.Unlock()
	return nil
}

func (c *flakyListenClient) CancelListenConfig(_ context.Context, ns, g, d string) error {
	c.mu.Lock()
	delete(c.active, listenKey{Namespace: ns, Group: g, DataID: d})
	c.mu.Unlock()
	return nil
}

func TestReviewFix_ListenHubConcurrentFirstSubscribeFailure(t *testing.T) {
	cli := &flakyListenClient{
		firstEntered: make(chan struct{}),
		firstRelease: make(chan struct{}),
	}
	hub := newListenHub(cli)
	key := listenKey{Namespace: "prod", Group: "g1", DataID: "shared.md"}

	var gotB atomic.Bool
	errA := make(chan error, 1)
	errB := make(chan error, 1)

	go func() {
		errA <- hub.subscribe(key, "appA", func(string) {})
	}()
	<-cli.firstEntered
	go func() {
		errB <- hub.subscribe(key, "appB", func(string) { gotB.Store(true) })
	}()
	time.Sleep(20 * time.Millisecond)
	close(cli.firstRelease)

	if err := <-errA; err == nil {
		t.Fatal("expected appA first subscribe to fail")
	}
	if err := <-errB; err != nil {
		t.Fatalf("expected appB to retry and succeed, got %v", err)
	}
	cli.mu.Lock()
	cb := cli.active[key]
	cli.mu.Unlock()
	if cb == nil {
		t.Fatal("expected underlying Nacos listener active for appB")
	}
	cb("updated")
	if !gotB.Load() {
		t.Fatal("appB callback was not invoked")
	}
}

func TestReviewFix_SingleflightCallerCancelDoesNotFailPeer(t *testing.T) {
	skClient := newFakeSkillClient()
	skClient.downloadDelay = 60 * time.Millisecond
	skClient.Put("prod", "g1", "policy", "v1", map[string]string{
		"SKILL.md": "---\nname: policy\ndescription: ok\n---\nok",
	})
	cacheDir := filepath.Join(t.TempDir(), "cache")
	t.Cleanup(func() { _ = removeReadOnlyPath(cacheDir) })
	cache := newSkillCache(cacheDir, skClient)

	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2 := context.Background()

	err1Ch := make(chan error, 1)
	err2Ch := make(chan error, 1)

	go func() {
		_, err := cache.ensureCached(ctx1, "prod", "g1", "policy", "v1")
		err1Ch <- err
	}()
	time.Sleep(10 * time.Millisecond)
	go func() {
		_, err := cache.ensureCached(ctx2, "prod", "g1", "policy", "v1")
		err2Ch <- err
	}()
	cancel1()

	if err := <-err1Ch; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled caller err = %v, want context.Canceled", err)
	}
	if err := <-err2Ch; err != nil {
		t.Fatalf("peer caller failed when first caller canceled: %v", err)
	}
}

func TestReviewFix_ColdStartSnapshotInlineNacosHealsOnPush(t *testing.T) {
	ctx := context.Background()
	rig := newTestRig(t)
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	_, _ = rig.reg.CreateApp(ctx, CreateAppInput{
		AppID: "inline-nacos",
		Name:  "Inline With Nacos Ref",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-1"},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"g1"},
		},
	})
	rig.cfgClient.Set("prod", "g1", "p.md", "prompt v1")
	_, err := rig.reg.CreateConfig(ctx, "inline-nacos", CreateConfigInput{
		Name:       "inline-ref",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: `profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    systemPromptSource:
      from: nacos
      namespace: prod
      group: g1
      dataId: p.md
`,
		Activate: true,
	})
	if err != nil {
		t.Fatalf("CreateConfig: %v", err)
	}

	// 冷启动时 Nacos 暂时不可达 -> 回退快照，同时仍挂接 p.md 监听。
	flakyCfg := newFakeConfigClient()
	flakyCfg.getErr = errors.New("nacos down at boot")
	coldReg := NewAppRegistry(RegistryDependencies{
		Config:       rig.reg.deps.Config,
		Store:        rig.store,
		ConfigClient: flakyCfg,
	})
	defer coldReg.CloseAll(ctx)

	if err := coldReg.Start(ctx); err != nil {
		t.Fatalf("coldReg.Start: %v", err)
	}
	st, _ := coldReg.RuntimeStatus(ctx, "inline-nacos")
	if st.ConfigSource != "snapshot" || !st.Degraded {
		t.Fatalf("expected snapshot+degraded, got %+v", st)
	}

	// Nacos 恢复并推送 p.md 新版 -> 自动自愈回 live 且 degraded=false！
	flakyCfg.mu.Lock()
	flakyCfg.getErr = nil
	flakyCfg.mu.Unlock()
	flakyCfg.Push("prod", "g1", "p.md", "prompt v2")

	waitUntil(t, 3*time.Second, func() bool {
		st, _ := coldReg.RuntimeStatus(ctx, "inline-nacos")
		return st.ConfigSource == "live" && !st.Degraded
	}, fmt.Sprintf("inline nacos ref cold-start self-heal (listeners=%d)", flakyCfg.activeListenerCount()))
}
