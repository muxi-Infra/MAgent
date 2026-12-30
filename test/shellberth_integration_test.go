package arch_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/sandbox"
	"github.com/muxi-Infra/MAgent/internal/sandbox/sandboxtest"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

// TestShellBerthEndToEndIntegration 串联 AppRegistry -> ShellBerthProvider -> S3 /official 同步 ->
// Runtime OpenSession（load_skill 路径动态注入、bash $SKILLS_DIR、>1 MiB 分片写、read_file、跨业务隔离与 Close 清场吊销）。
func TestShellBerthEndToEndIntegration(t *testing.T) {
	ctx := t.Context()
	const adminKey = "integ-shellberth-admin-key"

	sb := sandboxtest.NewGateway(t, adminKey)
	st := newShellBerthIntegStore()

	pubSkillDir := t.TempDir()
	mustWriteFile(t, filepath.Join(pubSkillDir, "pdf-parse", "SKILL.md"),
		"---\nname: pdf-parse\ndescription: 公共 PDF 解析技能\n---\nRun scripts/parse.sh\n")
	mustWriteFile(t, filepath.Join(pubSkillDir, "pdf-parse", "scripts", "parse.sh"),
		"#!/bin/sh\necho public-pdf-ok\n")

	cfgClient := newSBIntegConfigClient()
	skillClient := newIntegSkillClient()
	skillClient.put("prod", "mall-g", "order-report", "v1", map[string]string{
		"SKILL.md":       "---\nname: order-report\ndescription: 电商报表技能\n---\nRun scripts/gen.sh\n",
		"scripts/gen.sh": "#!/bin/sh\necho mall-private-report\n",
	})
	skillClient.put("prod", "campus-g", "grade-calc", "v1", map[string]string{
		"SKILL.md":        "---\nname: grade-calc\ndescription: 校园绩点计算\n---\nRun scripts/calc.sh\n",
		"scripts/calc.sh": "#!/bin/sh\necho campus-private-calc\n",
	})

	cfgClient.set("prod", "mall-g", "mall.yaml", `
skillSources:
  - from: nacos
    group: mall-g
profiles:
  assistant:
    provider: deepseek
    model: deepseek-chat
    sandbox: true
    skills: [pdf-parse, order-report]
`)
	cfgClient.set("prod", "campus-g", "campus.yaml", `
skillSources:
  - from: nacos
    group: campus-g
profiles:
  assistant:
    provider: deepseek
    model: deepseek-chat
    sandbox: true
    skills: [pdf-parse, grade-calc]
`)

	modelsFile := filepath.Join(t.TempDir(), "models.yaml")
	mustWriteFile(t, modelsFile, `models:
  - provider: deepseek
    id: deepseek-chat
    api: openai-completions
    contextWindow: 2000000
    maxTokens: 8192
`)

	cfg := config.Default()
	cfg.ModelsFile = modelsFile
	cfg.DefaultProvider = "deepseek"
	cfg.DefaultModel = "deepseek-chat"
	cfg.Providers = map[string]config.ProviderConfig{
		"deepseek": {
			API:                  "openai-completions",
			BaseURL:              "https://llm.internal.example/v1",
			APIKey:               "test-gw-key",
			DefaultContextWindow: 2000000,
			DefaultMaxTokens:     8192,
		},
	}
	cfg.Nacos.Namespace = "prod"
	nacosCacheDir := filepath.Join(t.TempDir(), "nacos-cache")
	cfg.Nacos.CacheDir = nacosCacheDir
	t.Cleanup(func() {
		// Skill 缓存目录被设为 0555 只读，退出前恢复写权限以便 TempDir 清理。
		_ = filepath.WalkDir(nacosCacheDir, func(p string, d os.DirEntry, err error) error {
			if err == nil && d.IsDir() {
				_ = os.Chmod(p, 0o700)
			}
			return nil
		})
	})
	cfg.Sandbox.Provider = config.SandboxProviderShellBerth
	cfg.Sandbox.ShellBerth = config.ShellBerthConfig{
		BaseURL:     sb.Server.URL,
		AdminKey:    adminKey,
		OfficialDir: "/official",
		Timeout:     30 * time.Second,
	}
	cfg.Apps = []config.DeclaredAppConfig{
		{
			AppID:              "mall",
			Name:               "Mall",
			Token:              "tok-mall",
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"mall-g"},
			Config:             config.DeclaredAppSourceConfig{Mode: "nacos", Group: "mall-g", DataID: "mall.yaml"},
		},
		{
			AppID:              "campus-qa",
			Name:               "Campus QA",
			Token:              "tok-campus",
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"campus-g"},
			Config:             config.DeclaredAppSourceConfig{Mode: "nacos", Group: "campus-g", DataID: "campus.yaml"},
		},
	}

	wsProvider, err := sandbox.NewShellBerthProvider(
		cfg.Sandbox.ShellBerth,
		st,
		sb.Server.Client(),
		sandbox.WithAppsS3Client(sb.S3, ""),
	)
	if err != nil {
		t.Fatalf("NewShellBerthProvider: %v", err)
	}

	reg := registry.NewAppRegistry(registry.RegistryDependencies{
		Config:            cfg,
		Store:             st,
		WorkspaceProvider: wsProvider,
		PublicSkills:      runtime.NewSkillRegistryFromFS(os.DirFS(pubSkillDir), "."),
		PublicSkillMounts: []runtime.WorkspaceMount{{HostPath: pubSkillDir, MountPath: "/official", ReadOnly: true}},
		ConfigClient:      cfgClient,
		SkillClient:       skillClient,
	})
	defer reg.CloseAll(context.Background())

	// 1. 启动 AppRegistry：自动在 ShellBerth 注册两个独立应用，并将各自公共+私有 Skill 同步到 S3 <app_id>/official/。
	if err := reg.Start(ctx); err != nil {
		t.Fatalf("AppRegistry.Start: %v", err)
	}
	if sb.CreateAppHits.Load() != 2 {
		t.Fatalf("expected 2 ShellBerth apps created, got %d", sb.CreateAppHits.Load())
	}

	// 2. 在 mall 业务中经真实 Session + Agent 工具循环验证 load_skill、$SKILLS_DIR、跨业务隔离与 >1 MiB 分片写。
	mallRT, releaseMall, err := reg.AcquireRuntime("mall")
	if err != nil {
		t.Fatal(err)
	}
	defer releaseMall()

	const sharedUserID = "2022211234"
	bigContent := strings.Repeat("A", 1200*1024)
	writeArgs, _ := json.Marshal(map[string]string{"path": "reports/big.txt", "content": bigContent})

	mallCalls := []ai.ToolCall{
		{ID: "c1", Name: "load_skill", Arguments: json.RawMessage(`{"name":"order-report"}`)},
		{ID: "c2", Name: "bash", Arguments: json.RawMessage(`{"command":"sh \"$SKILLS_DIR/pdf-parse/scripts/parse.sh\""}`)},
		{ID: "c3", Name: "bash", Arguments: json.RawMessage(`{"command":"sh \"$SKILLS_DIR/order-report/scripts/gen.sh\""}`)},
		{ID: "c4", Name: "read_file", Arguments: json.RawMessage(`{"path":"/official/grade-calc/SKILL.md"}`)},
		{ID: "c5", Name: "write_file", Arguments: writeArgs},
		{ID: "c6", Name: "bash", Arguments: json.RawMessage(`{"command":"wc -c < /workspace/reports/big.txt"}`)},
	}
	mallResults, mallSess := runScriptedSandboxSession(t, ctx, mallRT, sharedUserID, "sess-mall-1", mallCalls)

	if r := mallResults["c1"]; r.IsError || !strings.HasPrefix(r.Text, "Base directory in sandbox: /official/order-report\n\n") || !strings.Contains(r.Text, "Run scripts/gen.sh") {
		t.Fatalf("unexpected load_skill output: %+v", r)
	}
	if r := mallResults["c2"]; r.IsError || !strings.Contains(r.Text, "public-pdf-ok") {
		t.Fatalf("mall bash public skill output = %+v", r)
	}
	if r := mallResults["c3"]; r.IsError || !strings.Contains(r.Text, "mall-private-report") {
		t.Fatalf("mall bash private skill output = %+v", r)
	}
	if r := mallResults["c4"]; !r.IsError {
		t.Fatalf("mall must not see campus-qa private skill, got: %+v", r)
	}
	if r := mallResults["c5"]; r.IsError {
		t.Fatalf("write_file >1MiB failed: %+v", r)
	}
	if r := mallResults["c6"]; r.IsError || !strings.Contains(r.Text, fmt.Sprintf("%d", len(bigContent))) {
		t.Fatalf("merged file byte count mismatch: %+v", r)
	}

	// 3. 同名用户在 campus-qa 业务打开会话：拥有独立 /official 与独立 /workspace，看不到 mall 写入的文件。
	campusRT, releaseCampus, err := reg.AcquireRuntime("campus-qa")
	if err != nil {
		t.Fatal(err)
	}
	defer releaseCampus()

	campusCalls := []ai.ToolCall{
		{ID: "d1", Name: "bash", Arguments: json.RawMessage(`{"command":"sh \"$SKILLS_DIR/grade-calc/scripts/calc.sh\""}`)},
		{ID: "d2", Name: "read_file", Arguments: json.RawMessage(`{"path":"/workspace/reports/big.txt"}`)},
	}
	campusResults, campusSess := runScriptedSandboxSession(t, ctx, campusRT, sharedUserID, "sess-campus-1", campusCalls)

	if r := campusResults["d1"]; r.IsError || !strings.Contains(r.Text, "campus-private-calc") {
		t.Fatalf("campus bash private skill output = %+v", r)
	}
	if r := campusResults["d2"]; !r.IsError {
		t.Fatalf("campus-qa same user must not read mall workspace file, got: %+v", r)
	}

	// 4. 关闭两个会话：验证 /workspace 已清场、所有 Bearer 令牌均被撤销。
	if err := mallSess.Close(ctx); err != nil {
		t.Fatalf("mallSess.Close: %v", err)
	}
	if err := campusSess.Close(ctx); err != nil {
		t.Fatalf("campusSess.Close: %v", err)
	}
	if active := sb.ActiveTokenCount(); active != 0 {
		t.Fatalf("expected 0 active ShellBerth tokens after session close, got %d", active)
	}
	// 确认 mall 与 campus-qa 的物理工作区目录在 Close 后均已清场（无大文件残留）。
	for _, app := range []string{"mall", "campus-qa"} {
		for _, userID := range sb.AppUsers(app) {
			entries, err := os.ReadDir(sb.WorkspaceDir(app, userID))
			if err != nil || len(entries) != 0 {
				t.Fatalf("expected empty workspace for %s/%s after Close, got %d entries err=%v", app, userID, len(entries), err)
			}
		}
	}
}

type scriptedToolOutcome struct {
	Text    string
	IsError bool
}

func runScriptedSandboxSession(
	t *testing.T,
	ctx context.Context,
	rt *runtime.Runtime,
	userID, sessID string,
	calls []ai.ToolCall,
) (map[string]scriptedToolOutcome, *session.Session) {
	t.Helper()
	factory := jsonl.NewFactory(t.TempDir(), jsonl.Options{})
	st, err := factory.Create(ctx, store.SessionHeader{
		ID:        sessID,
		Profile:   "assistant",
		CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("create session store: %v", err)
	}

	var mu sync.Mutex
	step := 0
	outcomes := make(map[string]scriptedToolOutcome, len(calls))

	provider := &scriptedSBProvider{
		id: "deepseek",
		models: []*ai.Model{{
			BaseModel:     ai.BaseModel{Provider: "deepseek", ID: "deepseek-chat"},
			ContextWindow: 2000000,
			MaxTokens:     8192,
		}},
		onStream: func(req ai.RequestContext) *ai.AssistantMessage {
			mu.Lock()
			defer mu.Unlock()
			for _, msg := range req.Messages {
				if tm, ok := msg.(*ai.ToolResultMessage); ok {
					var text string
					if len(tm.Content) > 0 {
						if tc, ok := tm.Content[0].(ai.TextContent); ok {
							text = tc.Text
						}
					}
					outcomes[tm.ToolCallID] = scriptedToolOutcome{Text: text, IsError: tm.IsError}
				}
			}
			if step < len(calls) {
				tc := calls[step]
				step++
				return &ai.AssistantMessage{
					Content:    []ai.Content{tc},
					StopReason: ai.StopReasonToolUse,
				}
			}
			return &ai.AssistantMessage{
				Content:    []ai.Content{ai.TextContent{Text: "done"}},
				StopReason: ai.StopReasonStop,
			}
		},
	}

	sess, err := rt.OpenSession(
		runtime.WithWorkspaceUser(ctx, userID),
		st,
		"assistant",
		func(o *session.Options) {
			o.Models = ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{provider}})
		},
	)
	if err != nil {
		t.Fatalf("OpenSession(%s): %v", sessID, err)
	}

	settled := make(chan error, 1)
	var settledOnce sync.Once
	unsub := sess.Subscribe(func(_ context.Context, ev session.Event) {
		if ev.Type() == session.EventAgentSettled {
			settledOnce.Do(func() {
				if ae, ok := ev.(session.AgentSettled); ok && ae.Err != nil {
					settled <- ae.Err
				} else {
					settled <- nil
				}
			})
		}
	})
	defer unsub()

	if _, err := sess.Prompt(ctx, session.Input{Text: "execute scripted sandbox checks"}); err != nil {
		t.Fatalf("Prompt(%s): %v", sessID, err)
	}
	select {
	case runErr := <-settled:
		if runErr != nil {
			t.Fatalf("run %s failed: %v", sessID, runErr)
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("run %s timed out waiting for settlement", sessID)
	}
	mu.Lock()
	defer mu.Unlock()
	return outcomes, sess
}

type scriptedSBProvider struct {
	id       ai.ProviderID
	models   []*ai.Model
	onStream func(ai.RequestContext) *ai.AssistantMessage
}

func (p *scriptedSBProvider) ID() ai.ProviderID          { return p.id }
func (p *scriptedSBProvider) Name() string               { return string(p.id) }
func (p *scriptedSBProvider) BaseURL() string            { return "" }
func (p *scriptedSBProvider) Headers() map[string]string { return nil }
func (p *scriptedSBProvider) ChatModels() []*ai.Model    { return p.models }
func (p *scriptedSBProvider) Stream(_ *ai.Model, req ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
	stream, sink := ai.NewAssistantMessageEventStream()
	sink.Done(p.onStream(req))
	return stream
}
func (p *scriptedSBProvider) StreamSimple(m *ai.Model, req ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	return p.Stream(m, req, opts)
}

func mustWriteFile(t *testing.T, p, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

type shellBerthIntegStore struct {
	integPlatformStore
	sb *sandboxtest.AccountStore
}

func newShellBerthIntegStore() *shellBerthIntegStore {
	return &shellBerthIntegStore{
		integPlatformStore: *newIntegPlatformStore(),
		sb:                 sandboxtest.NewAccountStore(),
	}
}

func (s *shellBerthIntegStore) GetOrCreateSandboxApp(ctx context.Context, appID string, initFn func(context.Context) (storage.SandboxApp, error)) (storage.SandboxApp, error) {
	return s.sb.GetOrCreateSandboxApp(ctx, appID, initFn)
}

func (s *shellBerthIntegStore) GetOrCreateSandboxAccount(ctx context.Context, appID, userID string, initFn func(context.Context) (storage.SandboxAccount, error)) (storage.SandboxAccount, error) {
	return s.sb.GetOrCreateSandboxAccount(ctx, appID, userID, initFn)
}

func (s *shellBerthIntegStore) TouchSandboxAccount(ctx context.Context, accountID string, at time.Time) error {
	return s.sb.TouchSandboxAccount(ctx, accountID, at)
}

type sbIntegConfigClient struct {
	mu      sync.Mutex
	entries map[string]string
}

func newSBIntegConfigClient() *sbIntegConfigClient {
	return &sbIntegConfigClient{entries: make(map[string]string)}
}

func (c *sbIntegConfigClient) set(ns, group, dataID, content string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[ns+"\x00"+group+"\x00"+dataID] = content
}

func (c *sbIntegConfigClient) GetConfig(_ context.Context, ns, group, dataID string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.entries[ns+"\x00"+group+"\x00"+dataID]
	if !ok {
		return "", registry.ErrNotFound
	}
	return v, nil
}

func (c *sbIntegConfigClient) ListenConfig(context.Context, string, string, string, func(string)) error {
	return nil
}
func (c *sbIntegConfigClient) CancelListenConfig(context.Context, string, string, string) error {
	return nil
}

type integSkillClient struct {
	mu       sync.Mutex
	versions map[string]string
	files    map[string]map[string]string
}

func newIntegSkillClient() *integSkillClient {
	return &integSkillClient{
		versions: make(map[string]string),
		files:    make(map[string]map[string]string),
	}
}

func (c *integSkillClient) put(ns, group, name, ver string, files map[string]string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := ns + "\x00" + group + "\x00" + name
	c.versions[key] = ver
	c.files[key+"\x00"+ver] = files
}

func (c *integSkillClient) ResolveVersion(_ context.Context, ns, group, name string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	ver, ok := c.versions[ns+"\x00"+group+"\x00"+name]
	if !ok {
		return "", registry.ErrNotFound
	}
	return ver, nil
}

func (c *integSkillClient) DownloadSkill(_ context.Context, ns, group, name, ver, destDir string) error {
	c.mu.Lock()
	files, ok := c.files[ns+"\x00"+group+"\x00"+name+"\x00"+ver]
	c.mu.Unlock()
	if !ok {
		return registry.ErrNotFound
	}
	for rel, content := range files {
		full := filepath.Join(destDir, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			return err
		}
	}
	return nil
}
