package runtime

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/runtime/tools"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type stubWorkspace struct {
	files  map[string][]byte
	closed bool
}

func (w *stubWorkspace) Exec(_ context.Context, req ExecRequest) (ExecResult, error) {
	return ExecResult{Stdout: "ran:" + req.Command, ExitCode: 0}, nil
}

func (w *stubWorkspace) ReadFile(_ context.Context, path string) ([]byte, error) {
	data, ok := w.files[path]
	if !ok {
		return nil, errors.New("missing")
	}
	return data, nil
}

func (w *stubWorkspace) WriteFile(_ context.Context, path string, data []byte) error {
	w.files[path] = slices.Clone(data)
	return nil
}

func (w *stubWorkspace) Close() error {
	w.closed = true
	return nil
}

type stubWorkspaceProvider struct {
	opened []*stubWorkspace
	reqs   []WorkspaceOpenRequest
	err    error
}

func (p *stubWorkspaceProvider) Open(_ context.Context, req WorkspaceOpenRequest) (Workspace, error) {
	p.reqs = append(p.reqs, req)
	if p.err != nil {
		return nil, p.err
	}
	ws := &stubWorkspace{files: make(map[string][]byte)}
	p.opened = append(p.opened, ws)
	return ws, nil
}

func TestRuntimeSandboxRequiresWorkspaceProvider(t *testing.T) {
	_, err := NewWithContext(context.Background(), Config{
		Models:          runtimeTestModels(),
		DefaultProvider: "stub",
		DefaultModel:    "m1",
		Profiles:        []AgentProfile{{Name: "coder", Sandbox: true}},
	})
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig when WorkspaceProvider is nil, got %v", err)
	}
}

func TestRuntimeSandboxRejectsConflictingToolAtCompileTime(t *testing.T) {
	_, err := NewWithContext(context.Background(), Config{
		Models:            runtimeTestModels(),
		DefaultProvider:   "stub",
		DefaultModel:      "m1",
		Tools:             []agent.Tool{localEchoTool{name: tools.BashToolName}},
		WorkspaceProvider: &stubWorkspaceProvider{},
		Profiles:          []AgentProfile{{Name: "coder", Tools: []string{"*"}, Sandbox: true}},
	})
	if !errors.Is(err, ErrDuplicateTool) {
		t.Fatalf("expected ErrDuplicateTool at compile time, got %v", err)
	}
}

func TestRuntimeSandboxLifecycleAndTools(t *testing.T) {
	ctx := context.Background()
	provider := &stubWorkspaceProvider{}
	rt, err := NewWithContext(ctx, Config{
		Models:            runtimeTestModels(),
		DefaultProvider:   "stub",
		DefaultModel:      "m1",
		StoreFactory:      jsonl.NewFactory(t.TempDir(), jsonl.Options{}),
		WorkspaceProvider: provider,
		WorkspaceMounts: []WorkspaceMount{
			{HostPath: "/host/skills", MountPath: "/workspace/.skills", ReadOnly: true},
		},
		Profiles: []AgentProfile{
			{Name: "coder", Sandbox: true},
			{Name: "chat", Sandbox: false},
		},
	})
	if err != nil {
		t.Fatalf("NewWithContext failed: %v", err)
	}
	defer func() { _ = rt.Close(ctx) }()

	ptools, ok := rt.ProfileTools("coder")
	if !ok {
		t.Fatal("expected coder profile tools")
	}
	var toolNames []string
	for _, tl := range ptools {
		toolNames = append(toolNames, tl.Declaration().Name)
	}
	for _, want := range []string{tools.BashToolName, tools.ReadFileToolName, tools.WriteFileToolName} {
		if !slices.Contains(toolNames, want) {
			t.Fatalf("ProfileTools(coder) missing %q: %v", want, toolNames)
		}
	}

	chatSess, err := rt.CreateSession(ctx, "chat", SessionCreateOptions{})
	if err != nil {
		t.Fatalf("CreateSession(chat) failed: %v", err)
	}
	_ = chatSess.Close(ctx)
	if len(provider.opened) != 0 {
		t.Fatalf("expected 0 workspaces for non-sandbox profile, got %d", len(provider.opened))
	}

	coderSess, err := rt.CreateSession(ctx, "coder", SessionCreateOptions{ID: "sess-1"})
	if err != nil {
		t.Fatalf("CreateSession(coder) failed: %v", err)
	}
	if len(provider.opened) != 1 || len(provider.reqs[0].Mounts) != 1 {
		t.Fatalf("unexpected workspace open state: opened=%d reqs=%+v", len(provider.opened), provider.reqs)
	}

	sessTools := coderSess.State().Tools
	for _, want := range []string{tools.BashToolName, tools.ReadFileToolName, tools.WriteFileToolName} {
		if !slices.Contains(sessTools, want) {
			t.Fatalf("session tools missing %q: %v", want, sessTools)
		}
	}

	if err := coderSess.Close(ctx); err != nil {
		t.Fatalf("session close failed: %v", err)
	}
	if !provider.opened[0].closed {
		t.Fatal("expected workspace to be closed when session closes")
	}
}

func TestCompositeSkillRegistry(t *testing.T) {
	ctx := context.Background()
	pub := NewMemorySkillRegistry(Skill{
		SkillMeta: SkillMeta{Name: "common", Description: "public skill"},
		Content:   "public body",
	})
	priv := NewMemorySkillRegistry(Skill{
		SkillMeta: SkillMeta{Name: "refund", Description: "private skill"},
		Content:   "private body",
	})
	comp := NewCompositeSkillRegistry(pub, priv)

	metas, err := comp.List(ctx)
	if err != nil || len(metas) != 2 {
		t.Fatalf("List unexpected: (%+v, %v)", metas, err)
	}
	sk, err := comp.Get(ctx, "refund")
	if err != nil || sk.Content != "private body" {
		t.Fatalf("Get unexpected: (%+v, %v)", sk, err)
	}

	dup := NewMemorySkillRegistry(Skill{SkillMeta: SkillMeta{Name: "common"}})
	_, err = NewCompositeSkillRegistry(pub, dup).List(ctx)
	if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "duplicate skill") {
		t.Fatalf("expected duplicate skill error, got %v", err)
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := comp.List(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on List, got %v", err)
	}
	if _, err := comp.Get(canceled, "common"); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled on Get, got %v", err)
	}
}
