package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/sandbox"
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
	// 平台托管网关是唯一模型入口：serve 配置必须托管 provider 并指定其目录中的默认模型。
	cfg.Providers = map[string]config.ProviderConfig{
		"mu-xi": {
			API:                  "openai-completions",
			BaseURL:              "https://llm-gw.test.internal/v1",
			APIKey:               "test-platform-key",
			DefaultContextWindow: 128000,
			DefaultMaxTokens:     16384,
		},
	}
	cfg.DefaultProvider = "mu-xi"
	cfg.DefaultModel = "glm-5.3-flash"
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

func (noopControl) SyncModels(context.Context) (registry.ModelSyncResult, error) {
	return registry.ModelSyncResult{}, registry.ErrNotImplemented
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

// newTestS3Stub 构造最小 Path-Style S3 桩服务，供 cmd/server 侧验证生产 OSS 装配与读写闭环。
func newTestS3Stub(t *testing.T, bucket string) (*httptest.Server, func() []string) {
	t.Helper()
	var (
		mu      sync.Mutex
		objects = make(map[string][]byte)
		paths   []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		trimmed := strings.TrimPrefix(r.URL.Path, "/")
		if trimmed == bucket && r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		if trimmed == bucket && r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>`+bucket+`</Name><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>`)
			return
		}
		prefix := bucket + "/"
		if !strings.HasPrefix(trimmed, prefix) {
			http.Error(w, "invalid bucket", http.StatusNotFound)
			return
		}
		key := strings.TrimPrefix(trimmed, prefix)

		mu.Lock()
		paths = append(paths, r.Method+" "+r.URL.Path)
		mu.Unlock()

		switch r.Method {
		case http.MethodPut:
			body, err := io.ReadAll(r.Body)
			if err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
			mu.Lock()
			objects[key] = body
			mu.Unlock()
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			mu.Lock()
			data, ok := objects[key]
			mu.Unlock()
			if !ok {
				w.Header().Set("Content-Type", "application/xml")
				w.WriteHeader(http.StatusNotFound)
				_, _ = io.WriteString(w, `<Error><Code>NoSuchKey</Code><Message>not found</Message></Error>`)
				return
			}
			w.Header().Set("Content-Length", strconv.Itoa(len(data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(data)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), paths...)
	}
}

// syncBuffer 为 slog 测试捕获提供并发安全缓冲。
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func TestRunServerValidationFailFast(t *testing.T) {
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
}

func TestResolveOffloadProductionWiring(t *testing.T) {
	ctx := context.Background()

	// 未配置 OSS 时返回 nil。
	emptyCfg := validTestServeConfig(t)
	offload, err := resolveOffload(emptyCfg, serverDeps{})
	if err != nil || offload != nil {
		t.Fatalf("resolveOffload(empty) = (%v, %v), want (nil, nil)", offload, err)
	}

	// 配置 OSS 指向本地 S3 桩：装配真实 *storage.OffloadRepo，并走通 Save/Read 往返。
	s3Srv, getPaths := newTestS3Stub(t, "magent-offload")
	cfg := validTestServeConfig(t)
	cfg.OSS.Endpoint = s3Srv.URL
	cfg.OSS.Bucket = "magent-offload"
	cfg.OSS.AccessKeyID = "ak-test"
	cfg.OSS.AccessKeySecret = "sk-test"
	cfg.OSS.Prefix = "offload"

	offload, err = resolveOffload(cfg, serverDeps{})
	if err != nil {
		t.Fatalf("resolveOffload(oss) failed: %v", err)
	}
	repo, ok := offload.(*storage.OffloadRepo)
	if !ok || repo == nil {
		t.Fatalf("expected *storage.OffloadRepo, got %T", offload)
	}

	scoped := repo.ForSession("app-1", "sess-1")
	ref, err := scoped.Save(ctx, "sess-1", "tc-1", "alpha\nbeta\n")
	if err != nil {
		t.Fatalf("offload Save failed: %v", err)
	}
	if ref != "app-1/sess-1/tc-1" {
		t.Fatalf("unexpected offload ref %q", ref)
	}
	out, err := scoped.Read(ctx, ref, 1, 10)
	if err != nil || !strings.Contains(out, "alpha\nbeta") {
		t.Fatalf("offload Read = (%q, %v), want content containing alpha/beta", out, err)
	}
	gotPaths := getPaths()
	wantPaths := []string{
		"PUT /magent-offload/offload/app-1/sess-1/tc-1",
		"GET /magent-offload/offload/app-1/sess-1/tc-1",
	}
	if !slices.Equal(gotPaths, wantPaths) {
		t.Fatalf("S3 stub requests = %v, want %v", gotPaths, wantPaths)
	}

	// 显式注入 deps.Offload 时优先返回注入实例。
	injected, err := resolveOffload(emptyCfg, serverDeps{Offload: repo})
	if err != nil || injected != repo {
		t.Fatalf("resolveOffload(injected) = (%v, %v), want injected repo", injected, err)
	}
}

func TestResolveNacosProductionWiring(t *testing.T) {
	// 未配置 Nacos 时返回全空。
	emptyCfg := validTestServeConfig(t)
	cfgClient, skillClient, mcpClient, closeFn, err := resolveNacos(emptyCfg, serverDeps{})
	if err != nil || cfgClient != nil || skillClient != nil || mcpClient != nil || closeFn != nil {
		t.Fatalf("resolveNacos(empty) = (%v, %v, %v, closeNil=%v, %v), want all nil", cfgClient, skillClient, mcpClient, closeFn == nil, err)
	}

	// 配置 Nacos 时装配真实 *registry.NacosConfigClient、*registry.Nacos3xSkillClient 与 *registry.Nacos3xMCPClient，且关闭回调幂等生效。
	cfg := validTestServeConfig(t)
	cfg.Nacos.ServerAddr = "127.0.0.1:8848"
	cfg.Nacos.CacheDir = t.TempDir()

	cfgClient, skillClient, mcpClient, closeFn, err = resolveNacos(cfg, serverDeps{})
	if err != nil {
		t.Fatalf("resolveNacos(configured) failed: %v", err)
	}
	nacosCfg, ok := cfgClient.(*registry.NacosConfigClient)
	if !ok || nacosCfg == nil {
		t.Fatalf("expected *registry.NacosConfigClient, got %T", cfgClient)
	}
	nacosSkill, ok := skillClient.(*registry.Nacos3xSkillClient)
	if !ok || nacosSkill == nil {
		t.Fatalf("expected *registry.Nacos3xSkillClient, got %T", skillClient)
	}
	nacosMCP, ok := mcpClient.(*registry.Nacos3xMCPClient)
	if !ok || nacosMCP == nil {
		t.Fatalf("expected *registry.Nacos3xMCPClient, got %T", mcpClient)
	}
	if closeFn == nil {
		t.Fatal("expected non-nil close callback")
	}

	// 连续调用两次关闭回调必须幂等无 panic，且关闭后 GetConfig 立即返回 closed 错误而不建连。
	closeFn()
	closeFn()
	if _, err := nacosCfg.GetConfig(context.Background(), "", "DEFAULT_GROUP", "app.yaml"); err == nil || !strings.Contains(err.Error(), "closed") {
		t.Fatalf("expected closed error after closeFn, got %v", err)
	}

	// 显式注入自定义客户端时不返回生产关闭回调。
	gotCfg, gotSkill, gotMCP, gotClose, err := resolveNacos(cfg, serverDeps{ConfigClient: nacosCfg, SkillClient: nacosSkill, MCPClient: nacosMCP})
	if err != nil || gotCfg != nacosCfg || gotSkill != nacosSkill || gotMCP != nacosMCP || gotClose != nil {
		t.Fatalf("resolveNacos(injected) = (%v, %v, %v, closeNil=%v, %v)", gotCfg, gotSkill, gotMCP, gotClose == nil, err)
	}

	// 非法 serverAddr 失败快退。
	badCfg := validTestServeConfig(t)
	badCfg.Nacos.ServerAddr = "127.0.0.1:65000"
	if _, _, _, _, err := resolveNacos(badCfg, serverDeps{}); err == nil {
		t.Fatal("expected invalid nacos serverAddr error")
	}
}

func TestResolveSandboxProviders(t *testing.T) {
	ctx := context.Background()
	st := newFakeServerStore()

	t.Run("none", func(t *testing.T) {
		cfg := validTestServeConfig(t)
		cfg.Sandbox.Provider = config.SandboxProviderNone
		ws, cleaner, err := resolveSandbox(cfg, st, serverDeps{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil || ws != nil || cleaner != nil {
			t.Fatalf("resolveSandbox(none) = (%v, %v, %v), want all nil", ws, cleaner, err)
		}
	})

	t.Run("local", func(t *testing.T) {
		rootDir := t.TempDir()
		cfg := validTestServeConfig(t)
		cfg.Sandbox.Provider = config.SandboxProviderLocal
		cfg.Sandbox.Local.RootDir = rootDir

		var logBuf syncBuffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))

		wsProvider, cleaner, err := resolveSandbox(cfg, st, serverDeps{}, logger)
		if err != nil {
			t.Fatalf("resolveSandbox(local) failed: %v", err)
		}
		if cleaner != nil {
			t.Fatalf("expected nil cleaner for local sandbox, got %T", cleaner)
		}
		if _, ok := wsProvider.(*sandbox.LocalWorkspaceProvider); !ok {
			t.Fatalf("expected *sandbox.LocalWorkspaceProvider, got %T", wsProvider)
		}

		// 验证显式输出 WARN 告警且携带 root_dir。
		logs := logBuf.String()
		if !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "container isolation") || !strings.Contains(logs, rootDir) {
			t.Fatalf("expected local sandbox WARN log with root_dir=%q, got:\n%s", rootDir, logs)
		}

		// 验证真实 LocalWorkspaceProvider 可完整执行 WriteFile -> ReadFile -> Exec -> Close。
		ws, err := wsProvider.Open(ctx, runtime.WorkspaceOpenRequest{AppID: "app-1", UserID: "u1"})
		if err != nil {
			t.Fatalf("LocalWorkspaceProvider.Open failed: %v", err)
		}
		defer func() { _ = ws.Close() }()

		if err := ws.WriteFile(ctx, "/workspace/hello.txt", []byte("hello-local")); err != nil {
			t.Fatalf("WriteFile failed: %v", err)
		}
		got, err := ws.ReadFile(ctx, "/workspace/hello.txt")
		if err != nil || string(got) != "hello-local" {
			t.Fatalf("ReadFile = (%q, %v), want hello-local", string(got), err)
		}
		execRes, err := ws.Exec(ctx, runtime.ExecRequest{Command: "cat /workspace/hello.txt"})
		if err != nil || execRes.ExitCode != 0 || strings.TrimSpace(execRes.Stdout) != "hello-local" {
			t.Fatalf("Exec = (%+v, %v), want stdout=hello-local", execRes, err)
		}
	})

	t.Run("shellberth", func(t *testing.T) {
		cfg := validTestServeConfig(t)
		cfg.Sandbox.Provider = config.SandboxProviderShellBerth
		cfg.Sandbox.ShellBerth.BaseURL = "http://127.0.0.1:18080"
		cfg.Sandbox.ShellBerth.AdminKey = "sb-secret"

		wsProvider, cleaner, err := resolveSandbox(cfg, st, serverDeps{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err != nil {
			t.Fatalf("resolveSandbox(shellberth) failed: %v", err)
		}
		sbProvider, ok := wsProvider.(*sandbox.ShellBerthProvider)
		if !ok || sbProvider == nil {
			t.Fatalf("expected *sandbox.ShellBerthProvider, got %T", wsProvider)
		}
		if cleaner != sbProvider {
			t.Fatalf("expected cleaner to be same *sandbox.ShellBerthProvider, got %T", cleaner)
		}
	})

	t.Run("unsupported", func(t *testing.T) {
		cfg := validTestServeConfig(t)
		cfg.Sandbox.Provider = "docker"
		_, _, err := resolveSandbox(cfg, st, serverDeps{}, slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err == nil || !strings.Contains(err.Error(), "unsupported sandbox provider") {
			t.Fatalf("expected unsupported sandbox provider error, got %v", err)
		}
	})
}

func TestRunServerStartFailureCallsCloseAll(t *testing.T) {
	gin.SetMode(gin.TestMode)
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	cfg := validTestServeConfig(t)
	cfg.Nacos.ServerAddr = "127.0.0.1:8848"
	cfg.Nacos.CacheDir = t.TempDir()
	st := newFakeServerStore()
	closeAllCalled := false

	err := runServer(context.Background(), cfg, serverDeps{
		Logger:       discard,
		Store:        st,
		SessionStore: memSessionProvider{persistent: memory.NewFactory()},
		OnNacosClose: func() { st.record("nacos.Close") },
		BuildControl: func(_ context.Context, _ config.Config, _ storage.PlatformStore) (*controlBundle, error) {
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
	events := append([]string(nil), st.events...)
	st.mu.Unlock()
	if !closed {
		t.Fatalf("expected store.Close to be called when ctrl.Start fails")
	}
	wantEvents := []string{"store.ConvergeStaleRuns", "registry.CloseAll", "nacos.Close", "store.Close"}
	if !slices.Equal(events, wantEvents) {
		t.Fatalf("start failure cleanup order = %v, want %v", events, wantEvents)
	}
}

func TestRunServerFullWiringAndShutdownOrder(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("local_sandbox_oss_nacos_real_registry", func(t *testing.T) {
		s3Srv, _ := newTestS3Stub(t, "magent-wire")
		rootDir := t.TempDir()

		cfg := validTestServeConfig(t)
		cfg.Sandbox.Provider = config.SandboxProviderLocal
		cfg.Sandbox.Local.RootDir = rootDir
		cfg.OSS.Endpoint = s3Srv.URL
		cfg.OSS.Bucket = "magent-wire"
		cfg.OSS.AccessKeyID = "ak"
		cfg.OSS.AccessKeySecret = "sk"
		cfg.OSS.Prefix = "offload"
		cfg.Nacos.ServerAddr = "127.0.0.1:8848"
		cfg.Nacos.CacheDir = t.TempDir()

		st := newFakeServerStore()
		inlineFile := filepath.Join(t.TempDir(), "wire-app.yaml")
		if err := os.WriteFile(inlineFile, []byte(`profiles:
  assistant:
    description: 联调助手
    provider: mu-xi
    model: glm-5.3-flash
    sandbox: true
    systemPrompt: 你是联调助手
`), 0o600); err != nil {
			t.Fatal(err)
		}
		cfg.Apps = []config.DeclaredAppConfig{{
			AppID:                 "app-1",
			Name:                  "wire-app",
			Token:                 "app-token-wire",
			AllowedModels:         []string{"mu-xi/glm-5.3-flash"},
			MaxQPS:                100,
			MaxConcurrentRuns:     10,
			MaxUserConcurrentRuns: 3,
			Config:                config.DeclaredAppSourceConfig{Mode: "file", File: inlineFile},
		}}

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}

		var logBuf syncBuffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))

		readyAddrCh := make(chan string, 1)
		sigCtx, cancelSig := context.WithCancel(context.Background())
		t.Cleanup(cancelSig)

		doneCh := make(chan error, 1)
		go func() {
			doneCh <- runServer(sigCtx, cfg, serverDeps{
				Logger:       logger,
				Listener:     ln,
				OnReady:      func(addr string) { readyAddrCh <- addr },
				OnNacosClose: func() { st.record("nacos.Close") },
				Store:        st,
				SessionStore: memSessionProvider{persistent: memory.NewFactory()},
			})
		}()

		addr := <-readyAddrCh
		baseURL := "http://" + addr
		testClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

		// 1) 验证 local sandbox 告警已记录且含 root_dir。
		if logs := logBuf.String(); !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, rootDir) {
			t.Fatalf("expected local sandbox WARN log with root_dir=%q, got:\n%s", rootDir, logs)
		}

		// 2) 验证真实 AppRegistry 冷启就绪。
		readyResp, err := testClient.Get(baseURL + "/readyz")
		if err != nil {
			t.Fatalf("GET /readyz failed: %v", err)
		}
		_, _ = io.Copy(io.Discard, readyResp.Body)
		_ = readyResp.Body.Close()
		if readyResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /readyz status = %d, want 200", readyResp.StatusCode)
		}

		// 3) 验证真实 AppRegistry 同时装配了 local sandbox 工具与 OSS offload 工具。
		req, _ := http.NewRequest(http.MethodGet, baseURL+"/v1/agents", nil)
		req.Header.Set(auth.HeaderAuthorization, "Bearer app-token-wire")
		agentsResp, err := testClient.Do(req)
		if err != nil {
			t.Fatalf("GET /v1/agents failed: %v", err)
		}
		bodyBytes, err := io.ReadAll(agentsResp.Body)
		_ = agentsResp.Body.Close()
		if err != nil || agentsResp.StatusCode != http.StatusOK {
			t.Fatalf("GET /v1/agents status=%d err=%v body=%s", agentsResp.StatusCode, err, string(bodyBytes))
		}
		var agentsPayload struct {
			Items []registry.AgentSummary `json:"items"`
		}
		if err := json.Unmarshal(bodyBytes, &agentsPayload); err != nil {
			t.Fatalf("unmarshal /v1/agents failed: %v (body=%s)", err, string(bodyBytes))
		}
		if len(agentsPayload.Items) != 1 {
			t.Fatalf("expected 1 agent, got %+v (body=%s)", agentsPayload.Items, string(bodyBytes))
		}
		ag := agentsPayload.Items[0]
		if ag.AgentID != "assistant" || !ag.Sandbox || !ag.Ready {
			t.Fatalf("unexpected agent summary: %+v", ag)
		}
		for _, wantTool := range []string{"bash", "read_file", "write_file", "read_offload", "grep_offload", "stage_offload"} {
			if !slices.Contains(ag.Tools, wantTool) {
				t.Fatalf("expected wired tool %q in agent tools %v", wantTool, ag.Tools)
			}
		}

		cancelSig()
		select {
		case runErr := <-doneCh:
			if runErr != nil {
				t.Fatalf("runServer returned error: %v", runErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("runServer did not exit cleanly")
		}

		st.mu.Lock()
		events := append([]string(nil), st.events...)
		st.mu.Unlock()
		wantEvents := []string{"store.ConvergeStaleRuns", "nacos.Close", "store.Close"}
		if !slices.Equal(events, wantEvents) {
			t.Fatalf("full wiring lifecycle events = %v, want %v", events, wantEvents)
		}
	})

	t.Run("shutdown_ordering", func(t *testing.T) {
		discard := slog.New(slog.NewTextHandler(io.Discard, nil))
		s3Srv, _ := newTestS3Stub(t, "magent-order")

		cfg := validTestServeConfig(t)
		cfg.OSS.Endpoint = s3Srv.URL
		cfg.OSS.Bucket = "magent-order"
		cfg.OSS.AccessKeyID = "ak"
		cfg.OSS.AccessKeySecret = "sk"
		cfg.Nacos.ServerAddr = "127.0.0.1:8848"
		cfg.Nacos.CacheDir = t.TempDir()
		cfg.Sandbox.ShellBerth.IdleAccountDays = 30

		st := newFakeServerStore()
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}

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
						Content:    []ai.Content{ai.TextContent{Text: "done"}},
						StopReason: ai.StopReasonStop,
						Usage:      ai.Usage{Input: 5, Output: 5, Total: 10},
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
		rt, err := runtime.New(runtime.Config{
			Models: ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{provider}}),
			Profiles: []runtime.AgentProfile{
				{Name: "assistant", Provider: "openai", Model: "m1"},
			},
		})
		if err != nil {
			t.Fatal(err)
		}

		httpEntered := make(chan struct{})
		releaseHTTP := make(chan struct{})
		var releaseHTTPOnce sync.Once
		unblockHTTP := func() { releaseHTTPOnce.Do(func() { close(releaseHTTP) }) }
		t.Cleanup(unblockHTTP)

		cleanerEntered := make(chan struct{})
		var cleanerEnteredOnce sync.Once
		releaseCleaner := make(chan struct{})
		var releaseCleanerOnce sync.Once
		unblockCleaner := func() { releaseCleanerOnce.Do(func() { close(releaseCleaner) }) }
		t.Cleanup(unblockCleaner)

		cleaner := &blockingCleaner{
			onCall: func(ctx context.Context) (int, error) {
				cleanerEnteredOnce.Do(func() { close(cleanerEntered) })
				<-releaseCleaner
				st.record("bgWG.done")
				return 0, ctx.Err()
			},
		}

		closeAllCalled := make(chan struct{})
		readyAddrCh := make(chan string, 1)
		sigCtx, cancelSig := context.WithCancel(context.Background())
		t.Cleanup(cancelSig)

		cfg.Apps = []config.DeclaredAppConfig{{
			AppID:         "app-1",
			Name:          "order-app",
			Token:         "app-token-order",
			AllowedModels: []string{"openai/m1"},
			MaxQPS:        100,
			Config:        config.DeclaredAppSourceConfig{Mode: "file", File: "unused.yaml"},
		}}
		doneCh := make(chan error, 1)
		go func() {
			doneCh <- runServer(sigCtx, cfg, serverDeps{
				Logger:          discard,
				Listener:        ln,
				OnReady:         func(addr string) { readyAddrCh <- addr },
				OnNacosClose:    func() { st.record("nacos.Close") },
				CleanupInterval: 10 * time.Millisecond,
				Store:           st,
				SessionStore:    memSessionProvider{persistent: memory.NewFactory()},
				SandboxCleaner:  cleaner,
				BuildControl: func(_ context.Context, _ config.Config, _ storage.PlatformStore) (*controlBundle, error) {
					return &controlBundle{
						Control: &blockingListControl{
							onListAgents: func() {
								close(httpEntered)
								<-releaseHTTP
							},
						},
						AppLookup: func(_ context.Context, hash string) (auth.AppRecord, bool, error) {
							if hash == auth.HashAppToken("app-token-order") {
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
							close(closeAllCalled)
							_ = rt.Close(context.Background())
						},
					}, nil
				},
			})
		}()

		addr := <-readyAddrCh
		baseURL := "http://" + addr
		probeClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}

		// 1) 启动在途 SSE Run、阻塞 HTTP 请求与后台沙箱巡检协程。
		sseDone := make(chan error, 1)
		go func() {
			req, _ := http.NewRequest(http.MethodPost, baseURL+"/v1/runs", strings.NewReader(`{"agent_id":"assistant","ephemeral":true,"input":{"text":"hi"}}`))
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(auth.HeaderAuthorization, "Bearer app-token-order")
			req.Header.Set(auth.HeaderUserID, "u1")
			resp, err := probeClient.Do(req)
			if err != nil {
				sseDone <- err
				return
			}
			_, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			sseDone <- readErr
		}()

		httpDone := make(chan struct{})
		go func() {
			defer close(httpDone)
			req, _ := http.NewRequest(http.MethodGet, baseURL+"/v1/agents", nil)
			req.Header.Set(auth.HeaderAuthorization, "Bearer app-token-order")
			resp, err := probeClient.Do(req)
			if err == nil {
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		}()

		<-inFlightEntered
		<-httpEntered
		<-cleanerEntered

		// 2) 触发停机信号：先卡在 Drain 阶段，HTTP 仍在服务（/readyz -> 503）。
		cancelSig()
		deadline := time.Now().Add(2 * time.Second)
		for {
			resp, err := probeClient.Get(baseURL + "/readyz")
			if err == nil {
				_ = resp.Body.Close()
				if resp.StatusCode == http.StatusServiceUnavailable {
					break
				}
			}
			if time.Now().After(deadline) {
				t.Fatal("expected /readyz to return 503 during drain")
			}
			time.Sleep(10 * time.Millisecond)
		}

		// 3) 放行在途 Run，Drain 完成后进入 srv.Shutdown（立即关闭监听端口但等待阻塞 HTTP 返回）。
		releaseInFlight()
		if err := <-sseDone; err != nil {
			t.Fatalf("in-flight SSE run failed during drain: %v", err)
		}
		st.record("drain.done")

		deadline = time.Now().Add(2 * time.Second)
		for {
			resp, err := probeClient.Get(baseURL + "/readyz")
			if err != nil {
				break
			}
			_ = resp.Body.Close()
			if time.Now().After(deadline) {
				t.Fatal("expected HTTP listener to close once srv.Shutdown begins")
			}
			time.Sleep(10 * time.Millisecond)
		}

		// 4) 放行阻塞 HTTP 请求，确认 bgWG 未完成前不会提前进入 registry.CloseAll。
		unblockHTTP()
		<-httpDone
		st.record("http.shutdown")

		select {
		case <-closeAllCalled:
			t.Fatal("registry.CloseAll ran before bgWG finished")
		default:
		}

		// 5) 放行后台清理协程，验证完整停机链顺序。
		unblockCleaner()
		select {
		case runErr := <-doneCh:
			if runErr != nil {
				t.Fatalf("runServer returned error: %v", runErr)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("runServer did not exit cleanly")
		}

		st.mu.Lock()
		events := append([]string(nil), st.events...)
		st.mu.Unlock()
		wantOrder := []string{
			"store.ConvergeStaleRuns",
			"drain.done",
			"http.shutdown",
			"bgWG.done",
			"registry.CloseAll",
			"nacos.Close",
			"store.Close",
		}
		if !slices.Equal(events, wantOrder) {
			t.Fatalf("shutdown order = %v, want %v", events, wantOrder)
		}
	})
}

type blockingCleaner struct {
	onCall func(ctx context.Context) (int, error)
}

func (c *blockingCleaner) CleanupStaleAccounts(ctx context.Context, _ time.Time) (int, error) {
	return c.onCall(ctx)
}

func TestRunServerLifecycleGracefulDrainAndSandboxCleanup(t *testing.T) {
	gin.SetMode(gin.TestMode)
	discard := slog.New(slog.NewTextHandler(io.Discard, nil))

	cfg := validTestServeConfig(t)
	cfg.Sandbox.ShellBerth.IdleAccountDays = 30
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

	cfg.Apps = []config.DeclaredAppConfig{{
		AppID:         "app-1",
		Name:          "live-app",
		Token:         "app-token-live",
		AllowedModels: []string{"openai/m1"},
		MaxQPS:        100,
		Config:        config.DeclaredAppSourceConfig{Mode: "file", File: "unused.yaml"},
	}}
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
			BuildControl: func(_ context.Context, _ config.Config, _ storage.PlatformStore) (*controlBundle, error) {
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
			BuildControl: func(_ context.Context, _ config.Config, _ storage.PlatformStore) (*controlBundle, error) {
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

func TestRunServerDeclaredAppsSync(t *testing.T) {
	appFile := filepath.Join(t.TempDir(), "demo.yaml")
	if err := os.WriteFile(appFile, []byte(`profiles:
  demo_agent:
    description: 声明式接入助手
    provider: mu-xi
    model: glm-5.3-flash
    systemPrompt: 你是声明式接入的助手
`), 0o600); err != nil {
		t.Fatal(err)
	}

	cfg := validTestServeConfig(t)
	cfg.Apps = []config.DeclaredAppConfig{
		{
			AppID:         "demo-app",
			Name:          "声明式 Demo",
			Token:         "app-token-declared",
			AllowedModels: []string{"mu-xi/glm-5.3-flash"},
			Config: config.DeclaredAppSourceConfig{
				Mode: "file",
				File: appFile,
			},
		},
	}

	st := newFakeServerStore()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	readyAddrCh := make(chan string, 1)
	sigCtx, cancelSig := context.WithCancel(context.Background())
	t.Cleanup(cancelSig)

	doneCh := make(chan error, 1)
	go func() {
		doneCh <- runServer(sigCtx, cfg, serverDeps{
			Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
			Listener:     ln,
			OnReady:      func(addr string) { readyAddrCh <- addr },
			Store:        st,
			SessionStore: memSessionProvider{persistent: memory.NewFactory()},
		})
	}()

	addr := <-readyAddrCh
	req, _ := http.NewRequest(http.MethodGet, "http://"+addr+"/v1/agents", nil)
	req.Header.Set(auth.HeaderAuthorization, "Bearer app-token-declared")
	resp, err := (&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}).Do(req)
	if err != nil {
		t.Fatalf("GET /v1/agents: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "demo_agent") {
		t.Fatalf("expected declared agent demo_agent with 200 OK, got status=%d body=%s", resp.StatusCode, string(body))
	}

	cancelSig()
	if err := <-doneCh; err != nil {
		t.Fatalf("runServer returned error: %v", err)
	}
}

func TestRunServerStartupDependencyFailFast(t *testing.T) {
	newBrokenS3 := func(status int) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(status)
		}))
		t.Cleanup(srv.Close)
		return srv
	}

	t.Run("OSS HeadBucket failure blocks startup", func(t *testing.T) {
		badOSS := newBrokenS3(http.StatusForbidden)
		cfg := validTestServeConfig(t)
		cfg.OSS = config.OSSConfig{
			Endpoint:        badOSS.URL,
			Bucket:          "magent-offload",
			AccessKeyID:     "bad-ak",
			AccessKeySecret: "bad-sk",
			Timeout:         2 * time.Second,
		}
		err := runServer(t.Context(), cfg, serverDeps{
			Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
			Store:        newFakeServerStore(),
			SessionStore: memSessionProvider{persistent: memory.NewFactory()},
		})
		if err == nil || !strings.Contains(err.Error(), "startup dependency check (oss)") {
			t.Fatalf("expected oss startup probe failure, got: %v", err)
		}
	})

	t.Run("ShellBerth healthz failure blocks startup when enabled", func(t *testing.T) {
		okOSS, _ := newTestS3Stub(t, "magent-offload")
		okAppsS3, _ := newTestS3Stub(t, "sandbox-apps")
		badSB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		t.Cleanup(badSB.Close)

		cfg := validTestServeConfig(t)
		cfg.OSS = config.OSSConfig{
			Endpoint:        okOSS.URL,
			Bucket:          "magent-offload",
			AccessKeyID:     "ak",
			AccessKeySecret: "sk",
			Timeout:         2 * time.Second,
		}
		cfg.Sandbox.Provider = config.SandboxProviderShellBerth
		cfg.Sandbox.ShellBerth = config.ShellBerthConfig{
			BaseURL:         badSB.URL,
			AdminKey:        "sb-admin",
			OfficialDir:     "/official",
			Timeout:         2 * time.Second,
			IdleAccountDays: 30,
			AppsS3: config.OSSConfig{
				Endpoint:        okAppsS3.URL,
				Bucket:          "sandbox-apps",
				AccessKeyID:     "ak",
				AccessKeySecret: "sk",
				Timeout:         2 * time.Second,
			},
		}
		err := runServer(t.Context(), cfg, serverDeps{
			Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
			Store:        newFakeServerStore(),
			SessionStore: memSessionProvider{persistent: memory.NewFactory()},
		})
		if err == nil || !strings.Contains(err.Error(), "startup dependency check (shellberth)") {
			t.Fatalf("expected shellberth healthz failure, got: %v", err)
		}
	})

	t.Run("ShellBerth appsS3 HeadBucket failure blocks startup", func(t *testing.T) {
		okOSS, _ := newTestS3Stub(t, "magent-offload")
		badAppsS3 := newBrokenS3(http.StatusForbidden)
		okSB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/healthz" {
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, `{"status":"ok"}`)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		t.Cleanup(okSB.Close)

		cfg := validTestServeConfig(t)
		cfg.OSS = config.OSSConfig{
			Endpoint:        okOSS.URL,
			Bucket:          "magent-offload",
			AccessKeyID:     "ak",
			AccessKeySecret: "sk",
			Timeout:         2 * time.Second,
		}
		cfg.Sandbox.Provider = config.SandboxProviderShellBerth
		cfg.Sandbox.ShellBerth = config.ShellBerthConfig{
			BaseURL:         okSB.URL,
			AdminKey:        "sb-admin",
			OfficialDir:     "/official",
			Timeout:         2 * time.Second,
			IdleAccountDays: 30,
			AppsS3: config.OSSConfig{
				Endpoint:        badAppsS3.URL,
				Bucket:          "sandbox-apps",
				AccessKeyID:     "bad-ak",
				AccessKeySecret: "bad-sk",
				Timeout:         2 * time.Second,
			},
		}
		err := runServer(t.Context(), cfg, serverDeps{
			Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
			Store:        newFakeServerStore(),
			SessionStore: memSessionProvider{persistent: memory.NewFactory()},
		})
		if err == nil || !strings.Contains(err.Error(), "shellberth appsS3 health check failed") {
			t.Fatalf("expected shellberth appsS3 failure, got: %v", err)
		}
	})
}
