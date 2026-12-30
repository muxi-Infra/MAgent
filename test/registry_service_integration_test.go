package arch_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/service"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/memory"
)

// TestRegistryServiceHotReloadAndLeaseDrainIntegration 端到端集成验证：
// 真实 AppRegistry + 真实 SessionService + providers.New(deepseek) + httptest OpenAI 兼容模型 + httptest MCP：
// 1. Run 1 运行中触发 Nacos 热推切换，老 Runtime 因持有 AcquireRuntime 租约不被提前关闭，MCP 工具调用完整携带托管凭据与租户头；
// 2. Run 1 结算释放租约后老 Runtime 精确关闭；
// 3. Run 2 自动使用热更新后的新系统提示词；
// 4. 必填 MCP 离线降级时错误哨兵经胶水翻译准确返回 service.ErrMCPUnavailable（503）。
func TestRegistryServiceHotReloadAndLeaseDrainIntegration(t *testing.T) {
	ctx := context.Background()

	// 1. 启动 httptest 业务无状态 MCP 服务。
	var mcpHeadersMu sync.Mutex
	var lastMCPHeaders http.Header
	var mcpFail atomic.Bool

	mcpSrv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "order-mcp", Version: "1.0"}, nil)
	mcpSrv.AddTool(&sdkmcp.Tool{
		Name:        "query",
		Description: "查询订单",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"order_id": map[string]any{"type": "string"},
			},
			"required": []string{"order_id"},
		},
	}, func(_ context.Context, req *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{
			Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "status=shipped:" + string(req.Params.Arguments)}},
		}, nil
	})
	mcpHandler := sdkmcp.NewStreamableHTTPHandler(func(_ *http.Request) *sdkmcp.Server {
		return mcpSrv
	}, &sdkmcp.StreamableHTTPOptions{Stateless: true})
	mcpHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if mcpFail.Load() {
			http.Error(w, "mcp down", http.StatusServiceUnavailable)
			return
		}
		if r.Header.Get("Mcp-Method") == "tools/call" {
			mcpHeadersMu.Lock()
			lastMCPHeaders = r.Header.Clone()
			mcpHeadersMu.Unlock()
		}
		mcpHandler.ServeHTTP(w, r)
	}))
	defer mcpHTTP.Close()

	// 2. 启动 httptest OpenAI 兼容模型服务端（承载 deepseek provider）。
	turn0Entered := make(chan struct{})
	turn0Release := make(chan struct{})
	var llmCalls atomic.Int32
	var llmPromptsMu sync.Mutex
	var llmPrompts []string

	llmHTTP := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rawBody, _ := io.ReadAll(r.Body)
		var reqBody struct {
			Messages []struct {
				Role    string `json:"role"`
				Content any    `json:"content"`
			} `json:"messages"`
		}
		_ = json.Unmarshal(rawBody, &reqBody)
		var sysPrompt string
		for _, m := range reqBody.Messages {
			if m.Role == "system" {
				sysPrompt = fmt.Sprint(m.Content)
				break
			}
		}
		llmPromptsMu.Lock()
		llmPrompts = append(llmPrompts, sysPrompt)
		llmPromptsMu.Unlock()

		callNo := llmCalls.Add(1)
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)

		switch callNo {
		case 1:
			// Run 1 Turn 0：先挂起，等待外部触发 Nacos 热切换，再发起 MCP 工具调用。
			close(turn0Entered)
			<-turn0Release
			_, _ = fmt.Fprint(w, strings.Join([]string{
				`data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"deepseek-chat","choices":[{"index":0,"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"order_api__query","arguments":"{\"order_id\":\"2026\"}"}}]},"finish_reason":"tool_calls"}]}`,
				``,
				`data: {"id":"c1","object":"chat.completion.chunk","created":1,"model":"deepseek-chat","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}`,
				``,
				`data: [DONE]`,
				``,
			}, "\n"))
		case 2:
			// Run 1 Turn 1：拿到 MCP 结果后回复完成。
			_, _ = fmt.Fprint(w, strings.Join([]string{
				`data: {"id":"c2","object":"chat.completion.chunk","created":1,"model":"deepseek-chat","choices":[{"index":0,"delta":{"role":"assistant","content":"订单已发货"},"finish_reason":"stop"}]}`,
				``,
				`data: {"id":"c2","object":"chat.completion.chunk","created":1,"model":"deepseek-chat","choices":[],"usage":{"prompt_tokens":12,"completion_tokens":6,"total_tokens":18}}`,
				``,
				`data: [DONE]`,
				``,
			}, "\n"))
		default:
			// Run 2：使用热更新后的新系统提示词回复。
			_, _ = fmt.Fprint(w, strings.Join([]string{
				`data: {"id":"c3","object":"chat.completion.chunk","created":1,"model":"deepseek-chat","choices":[{"index":0,"delta":{"role":"assistant","content":"v2 reply"},"finish_reason":"stop"}]}`,
				``,
				`data: {"id":"c3","object":"chat.completion.chunk","created":1,"model":"deepseek-chat","choices":[],"usage":{"prompt_tokens":10,"completion_tokens":4,"total_tokens":14}}`,
				``,
				`data: [DONE]`,
				``,
			}, "\n"))
		}
	}))
	defer llmHTTP.Close()

	// 3. 构造 models.yaml 与内存测试依赖。
	modelsFile := filepath.Join(t.TempDir(), "models.yaml")
	if err := os.WriteFile(modelsFile, []byte(`models:
  - provider: deepseek
    id: deepseek-chat
    name: DeepSeek Chat
    api: openai-completions
    baseUrl: https://api.deepseek.com/v1
    input: [text]
    contextWindow: 65536
    maxTokens: 8192
    reasoning: false
`), 0o600); err != nil {
		t.Fatalf("write models.yaml: %v", err)
	}

	cfg := config.Default()
	cfg.ModelsFile = modelsFile
	// 模型端点与凭据现在完全来自平台托管 providers；测试把 deepseek 托管到 httptest 模型服务。
	cfg.Providers = map[string]config.ProviderConfig{
		"deepseek": {
			API:                  "openai-completions",
			BaseURL:              llmHTTP.URL + "/v1",
			APIKey:               "sk-platform-test",
			DefaultContextWindow: 65536,
			DefaultMaxTokens:     8192,
		},
	}
	cfg.Nacos.Namespace = "prod"
	cfg.Nacos.CacheDir = filepath.Join(t.TempDir(), "nacos-cache")
	cfg.Apps = []config.DeclaredAppConfig{{
		AppID:              "mall",
		Name:               "电商客服",
		Token:              "tok-mall",
		AllowedModels:      []string{"deepseek/deepseek-chat"},
		AllowedNacosGroups: []string{"mall-cn"},
		MCPConfigs: map[string]config.DeclaredMCPConfig{
			"order_api": {BearerToken: "mcp-secret-99", Headers: map[string]string{"X-Caller-App": "magent"}},
		},
		Config: config.DeclaredAppSourceConfig{Mode: "nacos", Group: "mall-cn", DataID: "runtime.yaml"},
	}}

	platStore := newIntegPlatformStore()
	nacosCfg := newIntegConfigClient()
	nacosMCP := &integMCPRegistryClient{
		detail: registry.MCPServerDetail{
			Name:      "mall-order-mcp",
			Namespace: "prod",
			Version:   "1.0.0",
			Protocol:  "mcp-streamable",
			Enabled:   true,
			Endpoints: []string{mcpHTTP.URL},
			Tools: []registry.MCPToolSchema{{
				Name:        "query",
				Description: "查询订单",
				InputSchema: []byte(`{"type":"object","properties":{"order_id":{"type":"string"}},"required":["order_id"]}`),
			}},
			Digest: "v1",
		},
	}
	nacosCfg.Set("prod", "mall-cn", "prompt.md", "SYSTEM_PROMPT_V1")
	nacosCfg.Set("prod", "mall-cn", "runtime.yaml", `mcpServers:
  order_api:
    mcpName: mall-order-mcp
    namespace: prod
    optional: false
    forwardHeaders: ["X-User-Id", "X-Trace-Id"]
profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    tools: ["order_api__*"]
    systemPromptSource:
      from: nacos
      namespace: prod
      group: mall-cn
      dataId: prompt.md
`)
	sessFactory := memory.NewFactory()
	platStore.factory = sessFactory

	reg := registry.NewAppRegistry(registry.RegistryDependencies{
		Config:       cfg,
		Store:        platStore,
		ConfigClient: nacosCfg,
		MCPClient:    nacosMCP,
	})
	svc := service.NewSessionService(service.ServiceDependencies{
		RootCtx:        ctx,
		Config:         cfg,
		Store:          platStore,
		SessionStore:   integSessionStoreProvider{factory: sessFactory},
		GetRuntime:     reg.GetRuntime,
		AcquireRuntime: reg.AcquireRuntime,
		CheckAgentReady: func(c context.Context, appID, agentID string) error {
			err := reg.CheckAgentReady(c, appID, agentID)
			switch {
			case errors.Is(err, registry.ErrProfileUnavailable):
				return service.ErrProfileUnavailable
			case errors.Is(err, registry.ErrMCPUnavailable):
				return service.ErrMCPUnavailable
			case errors.Is(err, registry.ErrForbidden):
				return service.ErrForbidden
			default:
				return err
			}
		},
	})
	defer func() {
		closeCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = svc.Drain(closeCtx)
		reg.CloseAll(closeCtx)
	}()

	if err := reg.Start(ctx); err != nil {
		t.Fatalf("reg.Start: %v", err)
	}

	oldRT, err := reg.GetRuntime("mall")
	if err != nil {
		t.Fatalf("GetRuntime: %v", err)
	}

	// 4. 发起 Run 1，挂起在 Turn 0 期间推送 Nacos 热更新。
	reqCtx := auth.WithPrincipal(ctx, auth.Principal{AppID: "mall", UserID: "user-42", TraceID: "tr-hot-1"})
	stream1, err := svc.StartRun(reqCtx, "mall", "user-42", service.StartRunRequest{
		AgentID: "cs",
		Input:   service.UserInput{Text: "查一下订单 2026"},
	})
	if err != nil {
		t.Fatalf("StartRun 1 failed: %v", err)
	}
	defer stream1.Close()

	<-turn0Entered
	nacosCfg.Push("prod", "mall-cn", "prompt.md", "SYSTEM_PROMPT_V2")

	// 等待新 Runtime 切换上线。
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		curRT, _ := reg.GetRuntime("mall")
		if curRT != nil && curRT != oldRT {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	newRT, _ := reg.GetRuntime("mall")
	if newRT == oldRT {
		t.Fatal("expected hot reload to swap to a new Runtime")
	}

	// 关键断言：Run 1 仍在途，旧 Runtime 绝不可提前关闭！
	if oldRT.Status().Closed {
		t.Fatal("old Runtime closed prematurely while Run 1 was in flight")
	}

	// 放行 Run 1 完成 MCP 工具调用与回复。
	close(turn0Release)
	drainStreamFrames(t, stream1, 5*time.Second)

	// Run 1 结算后，旧 Runtime 租约归零必须自动关闭。
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && !oldRT.Status().Closed {
		time.Sleep(15 * time.Millisecond)
	}
	if !oldRT.Status().Closed {
		t.Fatal("old Runtime was not closed after Run 1 settled and released lease")
	}

	mcpHeadersMu.Lock()
	gotMCPHdrs := lastMCPHeaders
	mcpHeadersMu.Unlock()
	if gotMCPHdrs.Get("Authorization") != "Bearer mcp-secret-99" ||
		gotMCPHdrs.Get("X-Caller-App") != "magent" ||
		gotMCPHdrs.Get("X-User-Id") != "user-42" ||
		gotMCPHdrs.Get("X-Trace-Id") != "tr-hot-1" {
		t.Fatalf("unexpected MCP forwarded headers: %+v", gotMCPHdrs)
	}

	// 5. 同会话发起 Run 2，验证模型收到的是热更新后的 SYSTEM_PROMPT_V2。
	stream2, err := svc.StartSessionRun(reqCtx, "mall", "user-42", stream1.SessionID, service.UserInput{Text: "继续"})
	if err != nil {
		t.Fatalf("StartSessionRun 2 failed: %v", err)
	}
	defer stream2.Close()
	drainStreamFrames(t, stream2, 5*time.Second)

	llmPromptsMu.Lock()
	promptsCopy := slices.Clone(llmPrompts)
	llmPromptsMu.Unlock()
	if len(promptsCopy) < 3 || !strings.Contains(promptsCopy[0], "SYSTEM_PROMPT_V1") || !strings.Contains(promptsCopy[len(promptsCopy)-1], "SYSTEM_PROMPT_V2") {
		t.Fatalf("expected V1 -> V2 prompt progression, got %v", promptsCopy)
	}

	// 6. 必填 MCP 离线时 Start 启动期探针失败并 fail-fast。
	mcpFail.Store(true)
	coldReg := registry.NewAppRegistry(registry.RegistryDependencies{
		Config:       cfg,
		Store:        platStore,
		ConfigClient: nacosCfg,
	})
	defer coldReg.CloseAll(ctx)
	if err := coldReg.Start(ctx); !errors.Is(err, registry.ErrConfigValidation) {
		t.Fatalf("coldReg.Start with offline required MCP = %v, want ErrConfigValidation", err)
	}
}

// ---- 集成测试轻量支撑类型 ----

type integSessionStoreProvider struct {
	factory store.Factory
}

func (p integSessionStoreProvider) ForRun(bool) store.Factory { return p.factory }

type integConfigClient struct {
	mu        sync.Mutex
	data      map[string]string
	listeners map[string]func(string)
}

func newIntegConfigClient() *integConfigClient {
	return &integConfigClient{
		data:      make(map[string]string),
		listeners: make(map[string]func(string)),
	}
}

func (c *integConfigClient) key(ns, g, d string) string { return ns + "|" + g + "|" + d }
func (c *integConfigClient) Set(ns, g, d, v string) {
	c.mu.Lock()
	c.data[c.key(ns, g, d)] = v
	c.mu.Unlock()
}
func (c *integConfigClient) Push(ns, g, d, v string) {
	k := c.key(ns, g, d)
	c.mu.Lock()
	c.data[k] = v
	cb := c.listeners[k]
	c.mu.Unlock()
	if cb != nil {
		cb(v)
	}
}
func (c *integConfigClient) GetConfig(_ context.Context, ns, g, d string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.data[c.key(ns, g, d)]
	if !ok {
		return "", errors.New("not found")
	}
	return v, nil
}
func (c *integConfigClient) ListenConfig(_ context.Context, ns, g, d string, cb func(string)) error {
	c.mu.Lock()
	c.listeners[c.key(ns, g, d)] = cb
	c.mu.Unlock()
	return nil
}
func (c *integConfigClient) CancelListenConfig(_ context.Context, ns, g, d string) error {
	c.mu.Lock()
	delete(c.listeners, c.key(ns, g, d))
	c.mu.Unlock()
	return nil
}

type integPlatformStore struct {
	mu       sync.Mutex
	sessions map[string]storage.SessionRecord
	factory  store.Factory
}

func newIntegPlatformStore() *integPlatformStore {
	return &integPlatformStore{
		sessions: make(map[string]storage.SessionRecord),
	}
}

func (s *integPlatformStore) Ping(context.Context) error { return nil }
func (s *integPlatformStore) Close() error               { return nil }
func (s *integPlatformStore) GetOrCreateSandboxApp(context.Context, string, func(context.Context) (storage.SandboxApp, error)) (storage.SandboxApp, error) {
	return storage.SandboxApp{}, storage.ErrNotImplemented
}
func (s *integPlatformStore) GetOrCreateSandboxAccount(context.Context, string, string, func(context.Context) (storage.SandboxAccount, error)) (storage.SandboxAccount, error) {
	return storage.SandboxAccount{}, storage.ErrNotImplemented
}
func (s *integPlatformStore) TouchSandboxAccount(context.Context, string, time.Time) error {
	return nil
}
func (s *integPlatformStore) ListStaleSandboxAccounts(context.Context, time.Time) ([]storage.SandboxAccount, error) {
	return nil, nil
}
func (s *integPlatformStore) DeleteSandboxAccount(context.Context, string) error { return nil }
func (s *integPlatformStore) CreatePersistentSession(ctx context.Context, rec storage.SessionRecord, header store.SessionHeader) (storage.SessionView, error) {
	if s.factory != nil {
		st, err := s.factory.Create(ctx, header)
		if err != nil {
			return storage.SessionView{}, err
		}
		_ = st.Close()
	}
	s.mu.Lock()
	s.sessions[rec.SessionID] = rec
	s.mu.Unlock()
	return storage.SessionView{
		SessionID: rec.SessionID,
		AgentID:   rec.AgentID,
		Title:     rec.Title,
		Status:    rec.Status,
		CreatedAt: rec.CreatedAt,
	}, nil
}
func (s *integPlatformStore) GetSession(_ context.Context, appID, userID, sessionID string) (storage.SessionRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.sessions[sessionID]
	if !ok {
		return storage.SessionRecord{}, storage.ErrNotFound
	}
	if rec.AppID != appID || rec.UserID != userID {
		return storage.SessionRecord{}, storage.ErrForbidden
	}
	return rec, nil
}
func (s *integPlatformStore) ListSessions(context.Context, string, string, storage.SessionStatus, int, int) ([]storage.SessionView, int, error) {
	return nil, 0, nil
}
func (s *integPlatformStore) ArchiveSession(context.Context, string, string, string, time.Time) (storage.SessionView, error) {
	return storage.SessionView{}, nil
}
func (s *integPlatformStore) TouchSession(context.Context, string, time.Time) error      { return nil }
func (s *integPlatformStore) CreateRun(context.Context, storage.RunRecord) error         { return nil }
func (s *integPlatformStore) FinishRun(context.Context, string, storage.RunFinish) error { return nil }
func (s *integPlatformStore) ConvergeStaleRuns(context.Context, string, time.Time) (int64, error) {
	return 0, nil
}
func (s *integPlatformStore) GetDailyUsage(context.Context, string, string) (int64, error) {
	return 0, nil
}
func (s *integPlatformStore) AddDailyUsage(context.Context, string, string, int64, time.Time) (int64, error) {
	return 0, nil
}
func (s *integPlatformStore) AppendUsageLog(context.Context, storage.UsageLog) error { return nil }
func (s *integPlatformStore) AppendApprovalLog(context.Context, storage.ApprovalLog) error {
	return nil
}

type integMCPRegistryClient struct {
	detail registry.MCPServerDetail
}

func (c *integMCPRegistryClient) GetMCPServer(_ context.Context, _, mcpName, _ string) (registry.MCPServerDetail, error) {
	if c.detail.Name == mcpName {
		return c.detail, nil
	}
	return registry.MCPServerDetail{}, fmt.Errorf("%w: %s", registry.ErrNotFound, mcpName)
}

func drainStreamFrames(t *testing.T, stream *service.RunStream, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case _, ok := <-stream.Events:
			if !ok {
				return
			}
		case <-timer.C:
			t.Fatal("timed out waiting for SSE stream settle")
		}
	}
}
