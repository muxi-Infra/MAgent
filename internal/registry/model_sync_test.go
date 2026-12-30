package registry

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type fakeGateway struct {
	mu       sync.Mutex
	models   []string
	fail     bool
	lastAuth string
	requests int
}

func (g *fakeGateway) setModels(models ...string) {
	g.mu.Lock()
	g.models = append([]string(nil), models...)
	g.mu.Unlock()
}

func (g *fakeGateway) setFail(fail bool) {
	g.mu.Lock()
	g.fail = fail
	g.mu.Unlock()
}

func (g *fakeGateway) handler(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.requests++
	g.lastAuth = r.Header.Get("Authorization")
	if g.fail {
		http.Error(w, "gateway unavailable", http.StatusServiceUnavailable)
		return
	}
	if r.URL.Path != "/v1/models" {
		http.NotFound(w, r)
		return
	}
	type item struct {
		ID string `json:"id"`
	}
	data := make([]item, 0, len(g.models))
	for _, id := range g.models {
		data = append(data, item{ID: id})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"object": "list", "data": data})
}

func writeModelsFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "models.yaml")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write models file: %v", err)
	}
	return path
}

const platformModelsYAML = `models:
  - provider: deepseek
    id: deepseek-chat
    name: DeepSeek Chat
    api: openai-completions
    baseUrl: https://api.deepseek.com/v1
    input: [text]
    contextWindow: 65536
    maxTokens: 8192
  - provider: mu-xi
    id: ark-code-latest
    name: Ark Code Alias
    api: openai-completions
    baseUrl: https://dictionary.invalid/v1
    input: [text, image]
    contextWindow: 200000
    maxTokens: 8192
    reasoning: true
    cost:
      input: 0.5
      output: 1.5
  - provider: mu-xi
    id: only-static
    name: Only Static
    api: openai-completions
    baseUrl: https://dictionary.invalid/v1
    contextWindow: 12000
    maxTokens: 2000
`

func platformProvider(baseURL string, syncModels bool) config.ProviderConfig {
	return config.ProviderConfig{
		API:                  "openai-completions",
		BaseURL:              baseURL,
		APIKey:               "gw-key",
		SyncModels:           syncModels,
		DefaultContextWindow: 32000,
		DefaultMaxTokens:     4096,
	}
}

func TestPlatformCredentialFallbackAndModelSync(t *testing.T) {
	ctx := context.Background()
	gw := &fakeGateway{models: []string{"deepseek-chat", "gateway-new-model", "ark-code-latest"}}
	srv := httptest.NewServer(http.HandlerFunc(gw.handler))
	t.Cleanup(srv.Close)

	modelsPath := writeModelsFile(t, platformModelsYAML)
	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.ModelsFile = modelsPath
		d.Config.Providers = map[string]config.ProviderConfig{
			"mu-xi": platformProvider(srv.URL+"/v1", true),
		}
	})
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// 冷启动即拉取 /v1/models 并携带平台密钥。
	if gw.lastAuth != "Bearer gw-key" {
		t.Fatalf("gateway Authorization = %q, want Bearer gw-key", gw.lastAuth)
	}
	coldCatalog, err := rig.reg.effectiveCatalog()
	if err != nil {
		t.Fatalf("effectiveCatalog after cold start: %v", err)
	}
	if _, ok := coldCatalog.Find("mu-xi", "gateway-new-model"); !ok {
		t.Fatal("cold start sync must populate gateway models into effective catalog")
	}

	// 手动同步返回统计：deepseek-chat 与 ark-code-latest 命中字典，gateway-new-model 使用默认窗口。
	res, err := rig.reg.SyncModels(ctx)
	if err != nil {
		t.Fatalf("SyncModels: %v", err)
	}
	stats, ok := res.Providers["mu-xi"]
	if !ok || stats.Synced != 3 || stats.MatchedCatalog != 2 || stats.FallbackDefault != 1 {
		t.Fatalf("unexpected sync stats: %+v", res)
	}
	if res.SyncedAt.IsZero() {
		t.Fatal("SyncedAt must be set")
	}

	// 业务线通过 Config.Apps 声明后 Start 自动编译并激活。
	yamlFile := writeDeclaredAppFile(t, "profiles:\n  helper:\n    provider: mu-xi\n    model: ark-code-latest\n    systemPrompt: hi\n")
	app := storage.App{AppID: "no-creds-app"}
	cfgRec := storage.AppConfig{
		ID: 1, AppID: "no-creds-app", Name: "v1", ConfigMode: storage.ConfigModeInline,
		ConfigYAML: ptrString("profiles:\n  helper:\n    provider: mu-xi\n    model: ark-code-latest\n    systemPrompt: hi\n"),
	}
	built, err := rig.reg.buildRuntimeForConfig(ctx, app, cfgRec, buildOptions{probeRequiredMCPs: true, allowSkillFetch: true, configSource: configSourceLive})
	if err != nil {
		t.Fatalf("buildRuntimeForConfig with platform credentials: %v", err)
	}
	rig.reg.discardBuiltRuntime(built)
	_ = yamlFile

	catalog, err := rig.reg.effectiveCatalog()
	if err != nil {
		t.Fatalf("effectiveCatalog: %v", err)
	}
	// 同步成功后，被托管且 syncModels 的 provider 仅保留网关返回的模型。
	if _, ok := catalog.Find("mu-xi", "only-static"); ok {
		t.Fatal("static dictionary model not returned by gateway should be removed after successful sync")
	}
	models, err := rig.reg.buildAppModels(catalog)
	if err != nil {
		t.Fatalf("buildAppModels: %v", err)
	}
	matched, ok := models.ChatModel("mu-xi", "ark-code-latest")
	if !ok {
		t.Fatal("ark-code-latest must be registered")
	}
	if matched.BaseURL != srv.URL+"/v1" || matched.ContextWindow != 200000 || matched.MaxTokens != 8192 || !matched.Reasoning {
		t.Fatalf("dictionary metadata not applied as expected: %+v", matched.BaseModel)
	}
	if len(matched.Input) != 2 || matched.Input[0] != ai.Modality("text") || matched.Input[1] != ai.Modality("image") {
		t.Fatalf("dictionary input modalities not applied: %+v", matched.Input)
	}
	if matched.Cost.Input != 0.5 || matched.Cost.Output != 1.5 {
		t.Fatalf("dictionary cost not applied: %+v", matched.Cost)
	}
	fallback, ok := models.ChatModel("mu-xi", "gateway-new-model")
	if !ok {
		t.Fatal("gateway-new-model must be registered")
	}
	if fallback.BaseURL != srv.URL+"/v1" || fallback.ContextWindow != 32000 || fallback.MaxTokens != 4096 || fallback.Reasoning {
		t.Fatalf("default gateway window not applied: %+v", fallback)
	}
	if len(fallback.Cost.Tiers) != 0 || fallback.Cost.Input != 0 {
		t.Fatalf("fallback model should have zero cost: %+v", fallback.Cost)
	}
}

func TestPlatformBaseURLAppOverride(t *testing.T) {
	ctx := context.Background()
	gw := &fakeGateway{models: []string{"ark-code-latest"}}
	srv := httptest.NewServer(http.HandlerFunc(gw.handler))
	t.Cleanup(srv.Close)

	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.ModelsFile = writeModelsFile(t, platformModelsYAML)
		d.Config.Providers = map[string]config.ProviderConfig{
			"mu-xi": platformProvider(srv.URL+"/v1", true),
		}
	})
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// 业务侧不再存在 base_url 覆盖来源：模型端点始终来自平台托管网关配置。
	catalog, err := rig.reg.effectiveCatalog()
	if err != nil {
		t.Fatalf("effectiveCatalog: %v", err)
	}
	models, err := rig.reg.buildAppModels(catalog)
	if err != nil {
		t.Fatalf("buildAppModels: %v", err)
	}
	m, ok := models.ChatModel("mu-xi", "ark-code-latest")
	if !ok || m.BaseURL != platformProvider(srv.URL+"/v1", true).BaseURL {
		t.Fatalf("model endpoint should come from platform provider config: %+v, %v", m, ok)
	}
}

// TestUnmanagedProviderRejectedAtCompileTime 锁定"平台托管网关是唯一模型入口"不变量：
// 业务配置引用未托管 provider 时编译期直接拒绝，且错误消息明确指向平台 providers 缺配。
func TestUnmanagedProviderRejectedAtCompileTime(t *testing.T) {
	ctx := context.Background()
	badFile := writeDeclaredAppFile(t, "profiles:\n  helper:\n    provider: shadow-gw\n    model: any-model\n")
	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID: "direct-app", Name: "直连业务", Token: "tok",
			Config: config.DeclaredAppSourceConfig{Mode: "file", File: badFile},
		}}
	})
	err := rig.reg.Start(ctx)
	if !errors.Is(err, ErrConfigValidation) || !strings.Contains(err.Error(), "not managed by platform providers") {
		t.Fatalf("unmanaged provider Start = %v, want ErrConfigValidation with managed-provider message", err)
	}
}

func TestModelSyncFailureKeepsExistingCatalogAndColdStartFallback(t *testing.T) {
	ctx := context.Background()
	gw := &fakeGateway{}
	gw.setFail(true)
	srv := httptest.NewServer(http.HandlerFunc(gw.handler))
	t.Cleanup(srv.Close)

	modelsPath := writeModelsFile(t, `models:
  - provider: mu-xi
    id: static-model
    name: Static Fallback
    api: openai-completions
    baseUrl: https://dictionary.invalid/v1
    contextWindow: 10000
    maxTokens: 2000
`)
	appFile := writeDeclaredAppFile(t, "profiles:\n  helper:\n    provider: mu-xi\n    model: static-model\n")
	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.ModelsFile = modelsPath
		d.Config.Providers = map[string]config.ProviderConfig{
			"mu-xi": platformProvider(srv.URL+"/v1", true),
		}
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID: "fb-app", Name: "降级业务", Token: "tok",
			Config: config.DeclaredAppSourceConfig{Mode: "file", File: appFile},
		}}
	})

	// 冷启动拉取失败不阻塞启动，自动降级沿用 models.yaml 静态模型。
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start should not be blocked by gateway failure: %v", err)
	}

	// 网关恢复后手动同步成功，刷新内存目录并替换受影响 Runtime。
	oldRT, err := rig.reg.GetRuntime("fb-app")
	if err != nil {
		t.Fatalf("GetRuntime before sync: %v", err)
	}
	gw.setFail(false)
	gw.setModels("static-model", "new-model")
	res, err := rig.reg.SyncModels(ctx)
	if err != nil {
		t.Fatalf("SyncModels success case: %v", err)
	}
	if stats := res.Providers["mu-xi"]; stats.Synced != 2 || stats.MatchedCatalog != 1 || stats.FallbackDefault != 1 {
		t.Fatalf("unexpected sync stats: %+v", stats)
	}
	newRT, err := rig.reg.GetRuntime("fb-app")
	if err != nil {
		t.Fatalf("GetRuntime after sync: %v", err)
	}
	if newRT == oldRT {
		t.Fatal("affected app runtime must be rebuilt after successful model sync")
	}

	// 之后网关不可达时手动同步返回失败，且保留上次成功的有效目录。
	gw.setFail(true)
	if _, err := rig.reg.SyncModels(ctx); !errors.Is(err, ErrModelSyncFailed) {
		t.Fatalf("SyncModels failure err = %v, want ErrModelSyncFailed", err)
	}
	catalog, err := rig.reg.effectiveCatalog()
	if err != nil {
		t.Fatalf("effectiveCatalog: %v", err)
	}
	if _, ok := catalog.Find("mu-xi", "new-model"); !ok {
		t.Fatal("previous synced catalog must remain intact after failed sync")
	}
	if _, ok := catalog.Find("mu-xi", "static-model"); !ok {
		t.Fatal("previous synced catalog missing static-model")
	}
}

func TestSyncModelsTimeoutAndInvalidModels(t *testing.T) {
	ctx := context.Background()
	t.Run("timeout", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			select {
			case <-r.Context().Done():
			case <-time.After(2 * time.Second):
			}
		}))
		t.Cleanup(srv.Close)
		rig := newTestRig(t, func(d *RegistryDependencies) {
			d.Config.ModelsFile = writeModelsFile(t, `models:
  - provider: mu-xi
    id: static-model
    api: openai-completions
    baseUrl: https://dictionary.invalid/v1
    contextWindow: 10000
    maxTokens: 2000
`)
			d.Config.Providers = map[string]config.ProviderConfig{
				"mu-xi": platformProvider(srv.URL+"/v1", true),
			}
		})
		if err := rig.reg.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		shortCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
		defer cancel()
		if _, err := rig.reg.SyncModels(shortCtx); !errors.Is(err, ErrModelSyncFailed) {
			t.Fatalf("SyncModels timeout err = %v, want ErrModelSyncFailed", err)
		}
	})
	t.Run("invalid model id", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(`{"data":[{"id":"bad/model"}]}`))
		}))
		t.Cleanup(srv.Close)
		rig := newTestRig(t, func(d *RegistryDependencies) {
			d.Config.ModelsFile = writeModelsFile(t, `models:
  - provider: mu-xi
    id: static-model
    api: openai-completions
    baseUrl: https://dictionary.invalid/v1
    contextWindow: 10000
    maxTokens: 2000
`)
			d.Config.Providers = map[string]config.ProviderConfig{
				"mu-xi": platformProvider(srv.URL+"/v1", true),
			}
		})
		if err := rig.reg.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		if _, err := rig.reg.SyncModels(ctx); !errors.Is(err, ErrModelSyncFailed) {
			t.Fatalf("invalid model id err = %v, want ErrModelSyncFailed", err)
		}
	})
	t.Run("reports every failed provider", func(t *testing.T) {
		handler := func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "down", http.StatusServiceUnavailable) }
		srvA := httptest.NewServer(http.HandlerFunc(handler))
		srvB := httptest.NewServer(http.HandlerFunc(handler))
		t.Cleanup(srvA.Close)
		t.Cleanup(srvB.Close)
		rig := newTestRig(t, func(d *RegistryDependencies) {
			d.Config.ModelsFile = writeModelsFile(t, `models:
  - provider: gw-a
    id: model-a
    api: openai-completions
    baseUrl: https://dictionary.invalid/v1
    contextWindow: 10000
    maxTokens: 2000
`)
			d.Config.Providers = map[string]config.ProviderConfig{
				"gw-a": platformProvider(srvA.URL+"/v1", true),
				"gw-b": platformProvider(srvB.URL+"/v1", true),
			}
		})
		if err := rig.reg.Start(ctx); err != nil {
			t.Fatalf("Start: %v", err)
		}
		_, err := rig.reg.SyncModels(ctx)
		if !errors.Is(err, ErrModelSyncFailed) {
			t.Fatalf("SyncModels err = %v, want ErrModelSyncFailed", err)
		}
		for _, provider := range []string{"gw-a", "gw-b"} {
			if !strings.Contains(err.Error(), provider) {
				t.Fatalf("error should mention provider %q: %v", provider, err)
			}
		}
	})
}

func TestModelCatalogCachePersistsAcrossRestart(t *testing.T) {
	ctx := context.Background()
	gw := &fakeGateway{models: []string{"new-model"}}
	srv := httptest.NewServer(http.HandlerFunc(gw.handler))
	t.Cleanup(srv.Close)

	modelsPath := writeModelsFile(t, `models:
  - provider: mu-xi
    id: static-model
    api: openai-completions
    baseUrl: https://dictionary.invalid/v1
    contextWindow: 10000
    maxTokens: 2000
`)
	configure := func(d *RegistryDependencies) {
		d.Config.ModelsFile = modelsPath
		d.Config.Providers = map[string]config.ProviderConfig{
			"mu-xi": platformProvider(srv.URL+"/v1", true),
		}
	}

	rig1 := newTestRig(t, configure)
	if err := rig1.reg.Start(ctx); err != nil {
		t.Fatalf("first Start: %v", err)
	}
	if _, err := os.Stat(modelsPath + ".cache.json"); err != nil {
		t.Fatalf("expected model catalog cache file: %v", err)
	}

	// 模拟进程重启时网关不可达：应恢复缓存中的模型目录而不是退回 models.yaml。
	gw.setFail(true)
	rig2 := newTestRig(t, configure)
	if err := rig2.reg.Start(ctx); err != nil {
		t.Fatalf("restart Start should not be blocked: %v", err)
	}
	catalog, err := rig2.reg.effectiveCatalog()
	if err != nil {
		t.Fatalf("effectiveCatalog: %v", err)
	}
	if _, ok := catalog.Find("mu-xi", "new-model"); !ok {
		t.Fatal("expected cached synced model after restart")
	}
	if _, ok := catalog.Find("mu-xi", "static-model"); ok {
		t.Fatal("cached synced catalog should take precedence over models.yaml fallback")
	}
}

func TestSyncModelsPreservesMCPReadiness(t *testing.T) {
	ctx := context.Background()
	gw := &fakeGateway{models: []string{"glm-5.3-flash"}}
	gwSrv := httptest.NewServer(http.HandlerFunc(gw.handler))
	t.Cleanup(gwSrv.Close)

	mcpSrv := newFakeMCPServer(t, "query")
	appFile := writeDeclaredAppFile(t, `mcpServers:
  order_api:
    mcpName: sync-order-mcp
    optional: false
profiles:
  ops:
    provider: mu-xi
    model: glm-5.3-flash
    tools: ["order_api__query"]
    systemPrompt: "ops"
`)

	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.DefaultProvider = "mu-xi"
		d.Config.DefaultModel = "glm-5.3-flash"
		d.Config.Providers = map[string]config.ProviderConfig{
			"mu-xi": platformProvider(gwSrv.URL+"/v1", true),
		}
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID:         "sync-mcp-app",
			Name:          "Sync MCP App",
			Token:         "tok-sync-mcp",
			AllowedModels: []string{"mu-xi/glm-5.3-flash"},
			Config:        config.DeclaredAppSourceConfig{Mode: "file", File: appFile},
		}}
	})
	rig.mcpClient.Put("prod", "sync-order-mcp", "", "mcp-streamable", []string{mcpSrv.URL()}, []MCPToolSchema{{
		Name:        "query",
		Description: "查询订单",
		InputSchema: yamlJSONRaw(`{"type":"object","properties":{"order_id":{"type":"string"}}}`),
	}})
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := rig.reg.CheckAgentReady(ctx, "sync-mcp-app", "ops"); err != nil {
		t.Fatalf("CheckAgentReady before SyncModels: %v", err)
	}

	// 手动触发模型目录同步重建 Runtime 后，必需 MCP 必须完成探针建连并保持就绪，不得降级为 503 mcp_unavailable。
	if _, err := rig.reg.SyncModels(ctx); err != nil {
		t.Fatalf("SyncModels: %v", err)
	}
	status, err := rig.reg.RuntimeStatus(ctx, "sync-mcp-app")
	if err != nil {
		t.Fatalf("RuntimeStatus: %v", err)
	}
	if status.Degraded {
		t.Fatalf("expected runtime not degraded after SyncModels, status=%+v", status)
	}
	if err := rig.reg.CheckAgentReady(ctx, "sync-mcp-app", "ops"); err != nil {
		t.Fatalf("CheckAgentReady after SyncModels: %v", err)
	}
}

func ptrString(s string) *string { return &s }
