package registry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

type fakePlatformStore struct {
	mu      sync.Mutex
	pingErr error
}

func newFakePlatformStore() *fakePlatformStore {
	return &fakePlatformStore{}
}

func (f *fakePlatformStore) Ping(context.Context) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.pingErr
}
func (f *fakePlatformStore) Close() error { return nil }

func (f *fakePlatformStore) GetOrCreateSandboxApp(context.Context, string, func(context.Context) (storage.SandboxApp, error)) (storage.SandboxApp, error) {
	return storage.SandboxApp{}, storage.ErrNotImplemented
}
func (f *fakePlatformStore) GetOrCreateSandboxAccount(context.Context, string, string, func(context.Context) (storage.SandboxAccount, error)) (storage.SandboxAccount, error) {
	return storage.SandboxAccount{}, storage.ErrNotImplemented
}
func (f *fakePlatformStore) TouchSandboxAccount(context.Context, string, time.Time) error {
	return nil
}
func (f *fakePlatformStore) ListStaleSandboxAccounts(context.Context, time.Time) ([]storage.SandboxAccount, error) {
	return nil, nil
}
func (f *fakePlatformStore) DeleteSandboxAccount(context.Context, string) error { return nil }
func (f *fakePlatformStore) CreatePersistentSession(context.Context, storage.SessionRecord, store.SessionHeader) (storage.SessionView, error) {
	return storage.SessionView{}, storage.ErrNotImplemented
}
func (f *fakePlatformStore) GetSession(context.Context, string, string, string) (storage.SessionRecord, error) {
	return storage.SessionRecord{}, storage.ErrNotImplemented
}
func (f *fakePlatformStore) ListSessions(context.Context, string, string, storage.SessionStatus, int, int) ([]storage.SessionView, int, error) {
	return nil, 0, storage.ErrNotImplemented
}
func (f *fakePlatformStore) ArchiveSession(context.Context, string, string, string, time.Time) (storage.SessionView, error) {
	return storage.SessionView{}, storage.ErrNotImplemented
}
func (f *fakePlatformStore) TouchSession(context.Context, string, time.Time) error { return nil }
func (f *fakePlatformStore) CreateRun(context.Context, storage.RunRecord) error    { return nil }
func (f *fakePlatformStore) FinishRun(context.Context, string, storage.RunFinish) error {
	return nil
}
func (f *fakePlatformStore) ConvergeStaleRuns(context.Context, string, time.Time) (int64, error) {
	return 0, nil
}
func (f *fakePlatformStore) GetDailyUsage(context.Context, string, string) (int64, error) {
	return 0, nil
}
func (f *fakePlatformStore) AddDailyUsage(context.Context, string, string, int64, time.Time) (int64, error) {
	return 0, nil
}
func (f *fakePlatformStore) AppendUsageLog(context.Context, storage.UsageLog) error       { return nil }
func (f *fakePlatformStore) AppendApprovalLog(context.Context, storage.ApprovalLog) error { return nil }

func writeDeclaredAppFile(t *testing.T, yamlContent string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "app.yaml")
	if err := os.WriteFile(path, []byte(yamlContent), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

type fakeConfigClient struct {
	mu           sync.Mutex
	data         map[listenKey]string
	listeners    map[listenKey]func(string)
	listenCount  int
	cancelCount  int
	getErr       error
	getErrByData map[string]error
}

func newFakeConfigClient() *fakeConfigClient {
	return &fakeConfigClient{
		data:         make(map[listenKey]string),
		listeners:    make(map[listenKey]func(string)),
		getErrByData: make(map[string]error),
	}
}

func (c *fakeConfigClient) Set(ns, group, dataID, content string) {
	c.mu.Lock()
	c.data[listenKey{Namespace: ns, Group: group, DataID: dataID}] = content
	c.mu.Unlock()
}

func (c *fakeConfigClient) Push(ns, group, dataID, content string) {
	key := listenKey{Namespace: ns, Group: group, DataID: dataID}
	c.mu.Lock()
	c.data[key] = content
	cb := c.listeners[key]
	c.mu.Unlock()
	if cb != nil {
		cb(content)
	}
}

func (c *fakeConfigClient) GetConfig(_ context.Context, ns, group, dataID string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.getErr != nil {
		return "", c.getErr
	}
	if err := c.getErrByData[dataID]; err != nil {
		return "", err
	}
	val, ok := c.data[listenKey{Namespace: ns, Group: group, DataID: dataID}]
	if !ok {
		return "", fmt.Errorf("config not found: %s/%s/%s", ns, group, dataID)
	}
	return val, nil
}

func (c *fakeConfigClient) ListenConfig(_ context.Context, ns, group, dataID string, onChange func(content string)) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listeners[listenKey{Namespace: ns, Group: group, DataID: dataID}] = onChange
	c.listenCount++
	return nil
}

func (c *fakeConfigClient) CancelListenConfig(_ context.Context, ns, group, dataID string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.listeners, listenKey{Namespace: ns, Group: group, DataID: dataID})
	c.cancelCount++
	return nil
}

func (c *fakeConfigClient) activeListenerCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.listeners)
}

type fakeSkillData struct {
	version string
	files   map[string]string
}

type fakeSkillClient struct {
	mu            sync.Mutex
	skills        map[string]fakeSkillData // key: ns|group|name
	resolveCalls  atomic.Int64
	downloadCalls atomic.Int64
	downloadDelay time.Duration
	resolveErr    error
}

func newFakeSkillClient() *fakeSkillClient {
	return &fakeSkillClient{
		skills: make(map[string]fakeSkillData),
	}
}

func (c *fakeSkillClient) Put(ns, group, name, version string, files map[string]string) {
	c.mu.Lock()
	c.skills[ns+"|"+group+"|"+name] = fakeSkillData{version: version, files: files}
	c.mu.Unlock()
}

func (c *fakeSkillClient) ResolveVersion(_ context.Context, ns, group, skillName string) (string, error) {
	c.resolveCalls.Add(1)
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.resolveErr != nil {
		return "", c.resolveErr
	}
	sk, ok := c.skills[ns+"|"+group+"|"+skillName]
	if !ok {
		return "", ErrNotFound
	}
	return sk.version, nil
}

func (c *fakeSkillClient) DownloadSkill(ctx context.Context, ns, group, skillName, _ string, destDir string) error {
	c.downloadCalls.Add(1)
	c.mu.Lock()
	delay := c.downloadDelay
	sk, ok := c.skills[ns+"|"+group+"|"+skillName]
	c.mu.Unlock()

	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if !ok {
		return ErrNotFound
	}
	for rel, body := range sk.files {
		full := filepath.Join(destDir, rel)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			return err
		}
	}
	return nil
}

type fakeMCPClient struct {
	mu      sync.RWMutex
	servers map[string]MCPServerDetail
	calls   int
}

func newFakeMCPClient() *fakeMCPClient {
	return &fakeMCPClient{servers: make(map[string]MCPServerDetail)}
}

func (c *fakeMCPClient) key(ns, name, version string) string {
	return ns + "|" + name + "|" + version
}

func (c *fakeMCPClient) Put(ns, name, version, protocol string, endpoints []string, tools []MCPToolSchema) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := MCPServerDetail{
		Name:      name,
		Namespace: ns,
		Version:   version,
		Protocol:  protocol,
		Enabled:   true,
		Endpoints: slices.Clone(endpoints),
		Tools:     slices.Clone(tools),
	}
	d.Digest = computeMCPDetailDigest(d)
	c.servers[c.key(ns, name, version)] = d
}

func (c *fakeMCPClient) GetMCPServer(_ context.Context, ns, mcpName, version string) (MCPServerDetail, error) {
	c.mu.Lock()
	c.calls++
	c.mu.Unlock()

	c.mu.RLock()
	defer c.mu.RUnlock()
	if d, ok := c.servers[c.key(ns, mcpName, version)]; ok {
		return d, nil
	}
	if version == "" {
		if d, ok := c.servers[c.key(ns, mcpName, "")]; ok {
			return d, nil
		}
	}
	return MCPServerDetail{}, fmt.Errorf("%w: mcp %s/%s", ErrNotFound, ns, mcpName)
}

type fakeMCPServer struct {
	server    *httptest.Server
	fail      atomic.Bool
	mu        sync.Mutex
	lastHdrs  http.Header
	callCount int
}

func newFakeMCPServer(t *testing.T, toolName string) *fakeMCPServer {
	t.Helper()
	f := &fakeMCPServer{}

	mcpSrv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "test-mcp", Version: "1.0"}, nil)
	mcpSrv.AddTool(&sdkmcp.Tool{
		Name:        toolName,
		Description: "test tool",
		InputSchema: map[string]any{
			"type": "object",
			"properties": map[string]any{
				"order_id": map[string]any{"type": "string"},
			},
		},
	}, func(_ context.Context, req *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{
			Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "ok:" + string(req.Params.Arguments)}},
		}, nil
	})

	handler := sdkmcp.NewStreamableHTTPHandler(func(_ *http.Request) *sdkmcp.Server {
		return mcpSrv
	}, &sdkmcp.StreamableHTTPOptions{Stateless: true})

	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if f.fail.Load() {
			http.Error(w, "mcp unavailable", http.StatusServiceUnavailable)
			return
		}
		f.mu.Lock()
		f.lastHdrs = r.Header.Clone()
		f.callCount++
		f.mu.Unlock()
		handler.ServeHTTP(w, r)
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fakeMCPServer) URL() string { return f.server.URL }

func (f *fakeMCPServer) LastHeaders() http.Header {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.lastHdrs == nil {
		return http.Header{}
	}
	return f.lastHdrs.Clone()
}

type fakeOffloadService struct{}

func (f fakeOffloadService) ForSession(_, _ string) session.OffloadStore {
	return fakeOffloadStore{}
}
func (f fakeOffloadService) DeleteSession(context.Context, string, string) error { return nil }

type fakeOffloadStore struct{}

func (fakeOffloadStore) Save(context.Context, string, string, string) (string, error) {
	return "", storage.ErrOffloadAccessDenied
}
func (fakeOffloadStore) Read(context.Context, string, int, int) (string, error) {
	return "", storage.ErrOffloadAccessDenied
}
func (fakeOffloadStore) Search(context.Context, string, string, int) (string, error) {
	return "", storage.ErrOffloadAccessDenied
}
func (fakeOffloadStore) ReadRaw(context.Context, string) ([]byte, error) {
	return nil, storage.ErrOffloadAccessDenied
}

type fakeWorkspaceProvider struct {
	mu     sync.Mutex
	mounts []runtime.WorkspaceMount
}

func (p *fakeWorkspaceProvider) Open(_ context.Context, req runtime.WorkspaceOpenRequest) (runtime.Workspace, error) {
	p.mu.Lock()
	p.mounts = slices.Clone(req.Mounts)
	p.mu.Unlock()
	return fakeWorkspace{}, nil
}

type fakeWorkspace struct{}

func (fakeWorkspace) Exec(context.Context, runtime.ExecRequest) (runtime.ExecResult, error) {
	return runtime.ExecResult{Stdout: "ok"}, nil
}
func (fakeWorkspace) ReadFile(context.Context, string) ([]byte, error) { return nil, nil }
func (fakeWorkspace) WriteFile(context.Context, string, []byte) error  { return nil }
func (fakeWorkspace) Close() error                                     { return nil }

func writeTestModelsFile(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "models.yaml")
	content := `models:
  - provider: deepseek
    id: deepseek-chat
    name: DeepSeek Chat
    api: openai-completions
    baseUrl: https://api.deepseek.com/v1
    input: [text]
    contextWindow: 65536
    maxTokens: 8192
    reasoning: false
  - provider: openai
    id: gpt-4o-mini
    name: GPT-4o mini
    api: openai-completions
    baseUrl: https://api.openai.com/v1
    input: [text, image]
    contextWindow: 128000
    maxTokens: 16384
    reasoning: false
`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatalf("write models.yaml: %v", err)
	}
	return path
}

type testRig struct {
	reg       *AppRegistry
	store     *fakePlatformStore
	cfgClient *fakeConfigClient
	skClient  *fakeSkillClient
	mcpClient *fakeMCPClient
	ws        *fakeWorkspaceProvider
	cacheDir  string
	nowMu     sync.Mutex
	now       time.Time
}

func newTestRig(t *testing.T, extraOpts ...func(*RegistryDependencies)) *testRig {
	t.Helper()
	cacheDir := filepath.Join(t.TempDir(), "nacos-cache")
	modelsPath := writeTestModelsFile(t)

	cfg := config.Default()
	cfg.ModelsFile = modelsPath
	cfg.DefaultProvider = "deepseek"
	cfg.DefaultModel = "deepseek-chat"
	// 平台托管网关是唯一模型入口：测试 rig 同样必须把 provider 配进平台 providers 才能通过编译校验。
	cfg.Providers = map[string]config.ProviderConfig{
		"deepseek": {
			API:                  "openai-completions",
			BaseURL:              "https://llm-gw.test.internal/v1",
			APIKey:               "test-platform-key",
			DefaultContextWindow: 65536,
			DefaultMaxTokens:     8192,
		},
	}
	cfg.Nacos.Namespace = "prod"
	cfg.Nacos.CacheDir = cacheDir
	cfg.Nacos.SkillTTL = 5 * time.Minute
	cfg.Limits.MaxTurns = 12
	cfg.Limits.MaxToolCalls = 24
	cfg.Limits.MCPToolTimeout = 30 * time.Second
	cfg.Limits.MaxMCPToolTimeout = 60 * time.Second

	rig := &testRig{
		store:     newFakePlatformStore(),
		cfgClient: newFakeConfigClient(),
		skClient:  newFakeSkillClient(),
		mcpClient: newFakeMCPClient(),
		ws:        &fakeWorkspaceProvider{},
		cacheDir:  cacheDir,
		now:       time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC),
	}

	deps := RegistryDependencies{
		Config:            cfg,
		Store:             rig.store,
		WorkspaceProvider: rig.ws,
		Offload:           fakeOffloadService{},
		ConfigClient:      rig.cfgClient,
		SkillClient:       rig.skClient,
		MCPClient:         rig.mcpClient,
	}
	for _, fn := range extraOpts {
		if fn != nil {
			fn(&deps)
		}
	}

	rig.reg = NewAppRegistry(deps)
	rig.reg.nowFn = func() time.Time {
		rig.nowMu.Lock()
		defer rig.nowMu.Unlock()
		return rig.now
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		rig.reg.CloseAll(ctx)
		_ = removeReadOnlyPath(cacheDir)
	})
	return rig
}

func (r *testRig) advance(d time.Duration) {
	r.nowMu.Lock()
	r.now = r.now.Add(d)
	r.nowMu.Unlock()
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

var _ = errors.New
