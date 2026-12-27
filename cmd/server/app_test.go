package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/service"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/memory"
)

func validTestServeConfig(t *testing.T) config.Config {
	t.Helper()
	cfg := config.Default()
	cfg.Server.Addr = "127.0.0.1:0"
	cfg.Server.AdminToken = "test-admin-secret"
	cfg.Server.MasterKey = base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	cfg.Server.ShutdownTimeout = 8 * time.Second
	cfg.MySQL.DSN = "root:pass@tcp(127.0.0.1:3306)/magent_test?parseTime=true&loc=UTC"
	cfg.ModelsFile = filepath.Join("..", "..", "configs", "models.yaml")
	cfg.SSRF.AllowedDomains = []string{"api.openai.com"}
	return cfg
}

type fakeServerStore struct {
	storage.PlatformStore
	mu             sync.Mutex
	events         []string
	convergeCalled bool
	convergeMsg    string
	apps           map[string]storage.App
	runs           map[string]storage.RunRecord
	closed         bool
}

func newFakeServerStore() *fakeServerStore {
	return &fakeServerStore{
		apps: map[string]storage.App{
			"app-1": {
				AppID:  "app-1",
				Name:   "test-app",
				Status: storage.AppStatusActive,
				AppPolicy: storage.AppPolicy{
					AllowedModels:         []string{"openai/m1"},
					MaxQPS:                100,
					MaxConcurrentRuns:     10,
					MaxUserConcurrentRuns: 3,
				},
			},
		},
		runs: make(map[string]storage.RunRecord),
	}
}

func (f *fakeServerStore) record(ev string) {
	f.mu.Lock()
	f.events = append(f.events, ev)
	f.mu.Unlock()
}

func (f *fakeServerStore) Ping(context.Context) error { return nil }
func (f *fakeServerStore) Close() error {
	f.mu.Lock()
	f.closed = true
	f.events = append(f.events, "store.Close")
	f.mu.Unlock()
	return nil
}
func (f *fakeServerStore) GetApp(_ context.Context, appID string) (storage.App, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	app, ok := f.apps[appID]
	if !ok {
		return storage.App{}, storage.ErrNotFound
	}
	return app, nil
}
func (f *fakeServerStore) ConvergeStaleRuns(_ context.Context, msg string, _ time.Time) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.convergeCalled = true
	f.convergeMsg = msg
	f.events = append(f.events, "store.ConvergeStaleRuns")
	return 2, nil
}
func (f *fakeServerStore) CreateRun(_ context.Context, run storage.RunRecord) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs[run.RunID] = run
	return nil
}
func (f *fakeServerStore) FinishRun(_ context.Context, runID string, fin storage.RunFinish) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec := f.runs[runID]
	rec.Status = fin.Status
	rec.StopReason = fin.StopReason
	rec.SettledAt = &fin.SettledAt
	f.runs[runID] = rec
	return nil
}
func (f *fakeServerStore) GetDailyUsage(context.Context, string, string) (int64, error) {
	return 0, nil
}
func (f *fakeServerStore) AddDailyUsage(context.Context, string, string, int64, time.Time) (int64, error) {
	return 0, nil
}
func (f *fakeServerStore) AppendUsageLog(context.Context, storage.UsageLog) error { return nil }

type memSessionProvider struct {
	persistent store.Factory
}

func (m memSessionProvider) ForRun(ephemeral bool) store.Factory {
	if ephemeral {
		return memory.NewFactory()
	}
	return m.persistent
}

type fakeCleaner struct {
	mu      sync.Mutex
	calls   []time.Time
	onClean func()
}

func (c *fakeCleaner) CleanupStaleAccounts(ctx context.Context, inactiveBefore time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	c.mu.Lock()
	c.calls = append(c.calls, inactiveBefore)
	cb := c.onClean
	c.mu.Unlock()
	if cb != nil {
		cb()
	}
	return 1, nil
}

type mockModelProvider struct {
	models []*ai.Model
	fn     func(ctx context.Context, model *ai.Model, req ai.RequestContext, sink *ai.AssistantMessageEventSink)
}

func (p *mockModelProvider) ID() ai.ProviderID          { return "openai" }
func (p *mockModelProvider) Name() string               { return "openai" }
func (p *mockModelProvider) BaseURL() string            { return "" }
func (p *mockModelProvider) Headers() map[string]string { return nil }
func (p *mockModelProvider) ChatModels() []*ai.Model    { return p.models }

func (p *mockModelProvider) Stream(model *ai.Model, req ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	stream, sink := ai.NewAssistantMessageEventStream()
	ctx := opts.Ctx
	if ctx == nil {
		ctx = context.Background()
	}
	streamCtx, cancel := context.WithCancel(ctx)
	go func() {
		select {
		case <-stream.Closed():
			cancel()
		case <-streamCtx.Done():
		}
	}()
	go func() {
		defer cancel()
		defer sink.Close()
		p.fn(streamCtx, model, req, sink)
	}()
	return stream
}

func (p *mockModelProvider) StreamSimple(model *ai.Model, req ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	return p.Stream(model, req, opts)
}

type noopControl struct{}

func (noopControl) CreateApp(context.Context, registry.CreateAppInput) (registry.CreateAppResult, error) {
	return registry.CreateAppResult{}, registry.ErrNotImplemented
}
func (noopControl) ListApps(context.Context, storage.AppFilter) ([]storage.AppView, int, error) {
	return nil, 0, registry.ErrNotImplemented
}
func (noopControl) PatchApp(context.Context, string, registry.PatchAppInput) (storage.AppView, error) {
	return storage.AppView{}, registry.ErrNotImplemented
}
func (noopControl) RotateAppToken(context.Context, string) (registry.RotateTokenResult, error) {
	return registry.RotateTokenResult{}, registry.ErrNotImplemented
}
func (noopControl) ListConfigs(context.Context, string, int, int) ([]storage.AppConfigSummary, *int64, int, error) {
	return nil, nil, 0, registry.ErrNotImplemented
}
func (noopControl) CreateConfig(context.Context, string, registry.CreateConfigInput) (registry.ConfigCreateResult, error) {
	return registry.ConfigCreateResult{}, registry.ErrNotImplemented
}
func (noopControl) ActivateConfig(context.Context, string, int64) (registry.ActivateConfigResult, error) {
	return registry.ActivateConfigResult{}, registry.ErrNotImplemented
}
func (noopControl) ValidateConfig(context.Context, string, registry.ValidateConfigInput) (registry.ValidateConfigResult, error) {
	return registry.ValidateConfigResult{}, registry.ErrNotImplemented
}
func (noopControl) RuntimeStatus(context.Context, string) (registry.RuntimeStatus, error) {
	return registry.RuntimeStatus{}, registry.ErrNotImplemented
}
func (noopControl) ListAgents(context.Context, string) ([]registry.AgentSummary, error) {
	return nil, registry.ErrNotImplemented
}
func (noopControl) ListSkills(context.Context, string) ([]registry.SkillSummary, error) {
	return nil, registry.ErrNotImplemented
}
func (noopControl) ListTools(context.Context, string) ([]registry.ToolSummary, error) {
	return nil, registry.ErrNotImplemented
}
func (noopControl) Ready(context.Context) error { return nil }

func TestRunServerValidationAndPendingAdaptersFailFast(t *testing.T) {
	gin.SetMode(gin.TestMode)
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	// 缺少生产必填项（adminToken / masterKey / dsn）在 ValidateForServe 拦截。
	badCfg := config.Default()
	if err := runServer(context.Background(), badCfg, serverDeps{Logger: discard}); err == nil || !strings.Contains(err.Error(), "validate config") {
		t.Fatalf("expected ValidateForServe failure, got %v", err)
	}

	// models.yaml 不存在时启动期 fail-fast。
	missingModels := validTestServeConfig(t)
	missingModels.ModelsFile = filepath.Join(t.TempDir(), "missing.yaml")
	if err := runServer(context.Background(), missingModels, serverDeps{Logger: discard}); err == nil || !strings.Contains(err.Error(), "load model catalog") {
		t.Fatalf("expected models catalog failure, got %v", err)
	}

	// OSS / Nacos 在 Phase A 显式配置但未注入适配器时 fail-fast。
	ossCfg := validTestServeConfig(t)
	ossCfg.OSS = config.OSSConfig{
		Endpoint:        "https://oss.example.com",
		Bucket:          "magent",
		AccessKeyID:     "ak",
		AccessKeySecret: "sk",
	}
	err := runServer(context.Background(), ossCfg, serverDeps{
		Logger:       discard,
		Store:        newFakeServerStore(),
		SessionStore: memSessionProvider{persistent: memory.NewFactory()},
	})
	if err == nil || !strings.Contains(err.Error(), "#67") {
		t.Fatalf("expected OSS pending #67 error, got %v", err)
	}

	nacosCfg := validTestServeConfig(t)
	nacosCfg.Nacos.ServerAddr = "10.0.0.5:8848"
	nacosCfg.Nacos.CacheDir = t.TempDir()
	err = runServer(context.Background(), nacosCfg, serverDeps{
		Logger:       discard,
		Store:        newFakeServerStore(),
		SessionStore: memSessionProvider{persistent: memory.NewFactory()},
	})
	if err == nil || !strings.Contains(err.Error(), "#69") {
		t.Fatalf("expected Nacos pending #69 error, got %v", err)
	}
}

func TestRunServerStartFailureCallsCloseAll(t *testing.T) {
	gin.SetMode(gin.TestMode)
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	cfg := validTestServeConfig(t)
	st := newFakeServerStore()
	closeAllCalled := false

	err := runServer(context.Background(), cfg, serverDeps{
		Logger:       discard,
		Store:        st,
		SessionStore: memSessionProvider{persistent: memory.NewFactory()},
		BuildControl: func(_ context.Context, _ config.Config, _ storage.PlatformStore, _ *service.SessionService) (*controlBundle, error) {
			return &controlBundle{
				Control: noopControl{},
				Start: func(context.Context) error {
					return io.ErrUnexpectedEOF
				},
				CloseAll: func(ctx context.Context) {
					if ctx.Err() != nil {
						t.Errorf("CloseAll received expired ctx: %v", ctx.Err())
					}
					closeAllCalled = true
					st.record("registry.CloseAll")
				},
			}, nil
		},
	})
	if err == nil || !strings.Contains(err.Error(), "start app registry") {
		t.Fatalf("expected start app registry error, got %v", err)
	}
	if !closeAllCalled {
		t.Fatalf("expected CloseAll to be called when ctrl.Start fails")
	}
	st.mu.Lock()
	closed := st.closed
	st.mu.Unlock()
	if !closed {
		t.Fatalf("expected store.Close to be called when ctrl.Start fails")
	}
}

func TestRunServerLifecycleGracefulDrainAndSandboxCleanup(t *testing.T) {
	gin.SetMode(gin.TestMode)
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	cfg := validTestServeConfig(t)
	cfg.ShellBerth.IdleAccountDays = 30
	fixedNow := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)

	st := newFakeServerStore()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	// 构造受控 Mock LLM：进入流式推理后等待 releaseRun，验证收到停机信号后不会被 sigCtx 提前掐断。
	inFlightEntered := make(chan struct{})
	releaseRun := make(chan struct{})
	var releaseRunOnce sync.Once
	releaseInFlight := func() { releaseRunOnce.Do(func() { close(releaseRun) }) }
	t.Cleanup(releaseInFlight)
	provider := &mockModelProvider{
		models: []*ai.Model{
			{
				BaseModel:     ai.BaseModel{ID: "m1", Name: "m1", API: ai.APIOpenAICompletions, Provider: "openai"},
				ContextWindow: 4096,
				MaxTokens:     512,
			},
		},
		fn: func(ctx context.Context, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			close(inFlightEntered)
			select {
			case <-releaseRun:
				sink.Done(&ai.AssistantMessage{
					Provider:   model.Provider,
					Model:      model.ID,
					Content:    []ai.Content{ai.TextContent{Text: "graceful finish"}},
					StopReason: ai.StopReasonStop,
					Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
				})
			case <-ctx.Done():
				sink.Fail(&ai.AssistantMessage{
					Provider:     model.Provider,
					Model:        model.ID,
					StopReason:   ai.StopReasonAborted,
					ErrorMessage: ctx.Err().Error(),
				}, ctx.Err())
			}
		},
	}

	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{provider}})
	rt, err := runtime.New(runtime.Config{
		Models: models,
		Profiles: []runtime.AgentProfile{
			{Name: "assistant", Provider: "openai", Model: "m1"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	cleanedCh := make(chan struct{}, 1)
	cleaner := &fakeCleaner{
		onClean: func() {
			select {
			case cleanedCh <- struct{}{}:
			default:
			}
		},
	}

	readyAddrCh := make(chan string, 1)
	sigCtx, cancelSig := context.WithCancel(context.Background())
	t.Cleanup(cancelSig)

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- runServer(sigCtx, cfg, serverDeps{
			Logger:          discard,
			AutoMigrate:     true,
			Listener:        ln,
			OnReady:         func(addr string) { readyAddrCh <- addr },
			CleanupInterval: 15 * time.Millisecond,
			Now:             func() time.Time { return fixedNow },
			Store:           st,
			SessionStore:    memSessionProvider{persistent: memory.NewFactory()},
			SandboxCleaner:  cleaner,
			MigrateFn: func(context.Context) error {
				st.record("migrate")
				return nil
			},
			BuildControl: func(_ context.Context, _ config.Config, _ storage.PlatformStore, _ *service.SessionService) (*controlBundle, error) {
				return &controlBundle{
					Control: noopControl{},
					AppLookup: func(_ context.Context, hash string) (auth.AppRecord, bool, error) {
						if hash == auth.HashAppToken("app-token-live") {
							return auth.AppRecord{AppID: "app-1", Active: true}, true, nil
						}
						return auth.AppRecord{}, false, nil
					},
					GetRuntime: func(appID string) (*runtime.Runtime, error) {
						if appID == "app-1" {
							return rt, nil
						}
						return nil, registry.ErrNotFound
					},
					CheckAgentReady: func(context.Context, string, string) error { return nil },
					CloseAll: func(context.Context) {
						st.record("registry.CloseAll")
						_ = rt.Close(context.Background())
					},
				}, nil
			},
		})
	}()

	addr := <-readyAddrCh
	baseURL := "http://" + addr

	// 1) 验证后台沉睡沙箱巡检触发，且传入的阈值精确为 now - 30天。
	select {
	case <-cleanedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected sandbox cleanup goroutine to run")
	}
	cleaner.mu.Lock()
	gotBefore := cleaner.calls[0]
	cleaner.mu.Unlock()
	wantBefore := fixedNow.AddDate(0, 0, -30)
	if !gotBefore.Equal(wantBefore) {
		t.Fatalf("CleanupStaleAccounts inactiveBefore=%v, want %v", gotBefore, wantBefore)
	}

	// 2) 发起一条真实 SSE Run，待其进入模型推理后发送停机信号。
	type sseResult struct {
		status int
		body   string
		err    error
	}
	sseCh := make(chan sseResult, 1)
	go func() {
		req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/runs", strings.NewReader(`{"agent_id":"assistant","ephemeral":true,"input":{"text":"hello"}}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set(auth.HeaderAuthorization, "Bearer app-token-live")
		req.Header.Set(auth.HeaderUserID, "u1")
		resp, reqErr := http.DefaultClient.Do(req)
		if reqErr != nil {
			sseCh <- sseResult{err: reqErr}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		var sb strings.Builder
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			sb.WriteString(sc.Text())
			sb.WriteByte('\n')
		}
		sseCh <- sseResult{status: resp.StatusCode, body: sb.String(), err: sc.Err()}
	}()

	<-inFlightEntered

	// 模拟 SIGTERM：/readyz 应立即变为 503，但正在执行的 SSE Run 不应被 sigCtx 直接中止！
	cancelSig()

	deadline := time.Now().Add(2 * time.Second)
	for {
		resp, err := http.Get(baseURL + "/readyz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusServiceUnavailable {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("expected /readyz to turn 503 during drain")
		}
		time.Sleep(15 * time.Millisecond)
	}

	// 在宽限窗口内放行在途 Run，确认其自然以 settled 结束而非被提前 aborted。
	releaseInFlight()
	res := <-sseCh
	if res.err != nil || res.status != http.StatusOK {
		t.Fatalf("SSE request failed during graceful drain: status=%d err=%v body=%s", res.status, res.err, res.body)
	}
	if !strings.Contains(res.body, "event: run_settled") || !strings.Contains(res.body, `"status":"settled"`) {
		t.Fatalf("expected in-flight run to finish with status=settled during drain grace window, got:\n%s", res.body)
	}

	// 验证 runServer 正常返回且启动与停机顺序符合契约。
	select {
	case runErr := <-doneCh:
		if runErr != nil {
			t.Fatalf("runServer returned error: %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("runServer did not exit cleanly after drain")
	}

	st.mu.Lock()
	events := append([]string(nil), st.events...)
	converged := st.convergeCalled
	convergeMsg := st.convergeMsg
	st.mu.Unlock()

	if !converged || convergeMsg != "server restarted" {
		t.Fatalf("expected ConvergeStaleRuns('server restarted'), got called=%v msg=%q", converged, convergeMsg)
	}
	wantOrder := []string{"migrate", "store.ConvergeStaleRuns", "registry.CloseAll", "store.Close"}
	gotOrder, _ := json.Marshal(events)
	wantJSON, _ := json.Marshal(wantOrder)
	if string(gotOrder) != string(wantJSON) {
		t.Fatalf("lifecycle event order = %s, want %s", gotOrder, wantJSON)
	}
}

// TestRunServerCloseAllGetsFreshContextAfterHTTPShutdownTimeout 验证当 srv.Shutdown 超时触发强制关闭后，
// ctrl.CloseAll 仍能拿到独立未过期的超时上下文而非已被耗尽的 httpCtx。
func TestRunServerCloseAllGetsFreshContextAfterHTTPShutdownTimeout(t *testing.T) {
	gin.SetMode(gin.TestMode)
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	cfg := validTestServeConfig(t)
	st := newFakeServerStore()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	stuckEntered := make(chan struct{})
	releaseStuck := make(chan struct{})
	t.Cleanup(func() { close(releaseStuck) })

	ctrl := &blockingListControl{
		onListAgents: func() {
			close(stuckEntered)
			<-releaseStuck
		},
	}

	readyAddrCh := make(chan string, 1)
	sigCtx, cancelSig := context.WithCancel(context.Background())
	t.Cleanup(cancelSig)

	var closeAllCtxErr error
	var closeAllCalled bool
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- runServer(sigCtx, cfg, serverDeps{
			Logger:              discard,
			Listener:            ln,
			OnReady:             func(addr string) { readyAddrCh <- addr },
			HTTPShutdownTimeout: 30 * time.Millisecond,
			Store:               st,
			SessionStore:        memSessionProvider{persistent: memory.NewFactory()},
			BuildControl: func(_ context.Context, _ config.Config, _ storage.PlatformStore, _ *service.SessionService) (*controlBundle, error) {
				return &controlBundle{
					Control: ctrl,
					AppLookup: func(_ context.Context, hash string) (auth.AppRecord, bool, error) {
						if hash == auth.HashAppToken("app-token-live") {
							return auth.AppRecord{AppID: "app-1", Active: true}, true, nil
						}
						return auth.AppRecord{}, false, nil
					},
					CloseAll: func(ctx context.Context) {
						closeAllCalled = true
						closeAllCtxErr = ctx.Err()
					},
				}, nil
			},
		})
	}()

	addr := <-readyAddrCh
	// 发起一个卡住的非 SSE HTTP 请求迫使 srv.Shutdown(30ms) 超时并触发 srv.Close()。
	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		req, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/v1/agents", nil)
		req.Header.Set(auth.HeaderAuthorization, "Bearer app-token-live")
		resp, err := http.DefaultClient.Do(req)
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-stuckEntered

	cancelSig()
	select {
	case err := <-doneCh:
		if err != nil {
			t.Fatalf("runServer returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("runServer did not exit after HTTPShutdownTimeout")
	}
	<-reqDone

	if !closeAllCalled {
		t.Fatal("expected CloseAll to be called")
	}
	if closeAllCtxErr != nil {
		t.Fatalf("CloseAll must receive fresh unexpired context after srv.Shutdown timeout, got err=%v", closeAllCtxErr)
	}
}

type blockingListControl struct {
	noopControl
	onListAgents func()
}

func (b *blockingListControl) ListAgents(context.Context, string) ([]registry.AgentSummary, error) {
	b.onListAgents()
	return []registry.AgentSummary{}, nil
}
