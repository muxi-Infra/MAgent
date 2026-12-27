package runtime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	goruntime "runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/runtime/tools"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type stubWorkspace struct {
	mu            sync.Mutex
	rootDir       string
	files         map[string][]byte
	cmds          []string
	maxWriteBytes int
	writeCount    int
	cleaned       bool
	closed        bool
}

func (w *stubWorkspace) hostPath(path string) string {
	rel := strings.TrimPrefix(path, "/workspace")
	rel = strings.TrimPrefix(rel, "/")
	return filepath.Join(w.rootDir, filepath.FromSlash(rel))
}

func (w *stubWorkspace) Exec(ctx context.Context, req ExecRequest) (ExecResult, error) {
	w.mu.Lock()
	w.cmds = append(w.cmds, req.Command)
	rootDir := w.rootDir
	w.mu.Unlock()

	if rootDir != "" {
		// 将沙箱内 /workspace 路径映射到宿主临时目录并在真实 shell 中执行合并/清理命令。
		mapped := strings.ReplaceAll(req.Command, "/workspace/", rootDir+"/")
		cmd := exec.CommandContext(ctx, "sh", "-c", mapped)
		var stdout, stderr bytes.Buffer
		cmd.Stdout = &stdout
		cmd.Stderr = &stderr
		err := cmd.Run()
		exitCode := 0
		if err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				exitCode = exitErr.ExitCode()
				err = nil
			}
		}
		return ExecResult{Stdout: stdout.String(), Stderr: stderr.String(), ExitCode: exitCode}, err
	}
	return ExecResult{Stdout: "ran:" + req.Command, ExitCode: 0}, nil
}

func (w *stubWorkspace) ReadFile(_ context.Context, path string) ([]byte, error) {
	w.mu.Lock()
	rootDir := w.rootDir
	if rootDir == "" {
		defer w.mu.Unlock()
		data, ok := w.files[path]
		if !ok {
			return nil, errors.New("missing")
		}
		return slices.Clone(data), nil
	}
	w.mu.Unlock()
	return os.ReadFile(w.hostPath(path))
}

func (w *stubWorkspace) WriteFile(_ context.Context, path string, data []byte) error {
	w.mu.Lock()
	w.writeCount++
	if len(data) > w.maxWriteBytes {
		w.maxWriteBytes = len(data)
	}
	rootDir := w.rootDir
	if rootDir == "" {
		w.files[path] = slices.Clone(data)
		w.mu.Unlock()
		return nil
	}
	w.mu.Unlock()

	target := w.hostPath(path)
	if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
		return err
	}
	return os.WriteFile(target, data, 0o644)
}

func (w *stubWorkspace) Clean(_ context.Context) error {
	w.mu.Lock()
	w.cleaned = true
	w.mu.Unlock()
	return nil
}

func (w *stubWorkspace) Close() error {
	w.mu.Lock()
	w.closed = true
	w.mu.Unlock()
	return nil
}

type stubWorkspaceProvider struct {
	mu        sync.Mutex
	rootDir   string
	opened    []*stubWorkspace
	reqs      []WorkspaceOpenRequest
	err       error
	openDelay time.Duration
	onOpen    func(context.Context, WorkspaceOpenRequest) error
}

func (p *stubWorkspaceProvider) Open(ctx context.Context, req WorkspaceOpenRequest) (Workspace, error) {
	if p.onOpen != nil {
		if err := p.onOpen(ctx, req); err != nil {
			return nil, err
		}
	}
	if p.openDelay > 0 {
		time.Sleep(p.openDelay)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reqs = append(p.reqs, req)
	if p.err != nil {
		return nil, p.err
	}
	ws := &stubWorkspace{rootDir: p.rootDir, files: make(map[string][]byte)}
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

func TestRuntimeLazyWorkspaceIdentityStageAndIntrospection(t *testing.T) {
	ctx := WithWorkspaceUser(context.Background(), "user-42")
	wsDir := t.TempDir()
	provider := &stubWorkspaceProvider{rootDir: wsDir}
	offload := session.NewFileOffloadStore(t.TempDir())
	smallRef, err := offload.Save(ctx, "sess-lazy", "call-1", "raw-offload-payload")
	if err != nil {
		t.Fatal(err)
	}
	largeContent := strings.Repeat("B", stageOffloadChunkBytes+128)
	largeRef, err := offload.Save(ctx, "sess-lazy", "call-2", largeContent)
	if err != nil {
		t.Fatal(err)
	}

	rt, err := NewWithContext(ctx, Config{
		Models:            runtimeTestModels(),
		DefaultProvider:   "stub",
		DefaultModel:      "m1",
		AppID:             "app-1",
		LazyWorkspace:     true,
		OffloadStore:      offload,
		StoreFactory:      jsonl.NewFactory(t.TempDir(), jsonl.Options{}),
		WorkspaceProvider: provider,
		Skills: NewMemorySkillRegistry(Skill{
			SkillMeta: SkillMeta{Name: "skill-a", Description: "desc"},
			Content:   "body",
		}),
		Tools: []agent.Tool{localEchoTool{name: "echo"}, localEchoTool{name: tools.BashToolName}},
		Profiles: []AgentProfile{
			{Name: "coder", Tools: []string{"echo"}, Skills: []string{"skill-a"}, Sandbox: true},
			{Name: "chat", Tools: []string{tools.BashToolName}, Sandbox: false},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rt.Close(ctx) }()

	// 验证 ProfileTools 如实反映 read_offload、grep_offload 与 stage_offload
	ptools, ok := rt.ProfileTools("coder")
	if !ok {
		t.Fatal("expected coder profile tools")
	}
	var names []string
	for _, tl := range ptools {
		names = append(names, tl.Declaration().Name)
	}
	for _, want := range []string{tools.ReadOffloadToolName, tools.GrepOffloadToolName, tools.StageOffloadToolName} {
		if !slices.Contains(names, want) {
			t.Fatalf("ProfileTools missing %q: %v", want, names)
		}
	}

	// 验证自省只读接口（含非沙箱 Profile 同名本地工具与全局工具清单）
	if skills := rt.Skills(ctx); len(skills) != 1 || skills[0].Name != "skill-a" {
		t.Fatalf("Skills() unexpected: %+v", skills)
	}
	infos, ok := rt.ToolInfos("coder")
	if !ok || len(infos) == 0 {
		t.Fatalf("ToolInfos(coder) failed: %+v", infos)
	}
	var foundStage bool
	for _, info := range infos {
		if info.Declaration.Name == tools.StageOffloadToolName && info.Scope == ToolScopeSandbox && info.Source == string(ToolSourceBuiltin) {
			foundStage = true
		}
	}
	if !foundStage {
		t.Fatalf("expected stage_offload with scope=sandbox source=builtin in %+v", infos)
	}

	chatInfos, ok := rt.ToolInfos("chat")
	if !ok {
		t.Fatal("ToolInfos(chat) failed")
	}
	for _, info := range chatInfos {
		if info.Declaration.Name == tools.BashToolName && (info.Scope != ToolScopeGlobal || info.Source != string(ToolSourceLocal)) {
			t.Fatalf("non-sandbox local bash misclassified: %+v", info)
		}
	}

	globalInfos, ok := rt.ToolInfos("")
	if !ok {
		t.Fatal("ToolInfos(\"\") failed")
	}
	var globalNames []string
	for _, info := range globalInfos {
		globalNames = append(globalNames, info.Declaration.Name)
	}
	for _, want := range []string{tools.LoadSkillToolName, tools.ReadOffloadToolName, tools.GrepOffloadToolName, tools.StageOffloadToolName} {
		if !slices.Contains(globalNames, want) {
			t.Fatalf("global ToolInfos missing %q: %v", want, globalNames)
		}
	}
	if status := rt.Status(); status.Closed {
		t.Fatalf("expected open RuntimeStatus, got %+v", status)
	}

	// 验证 LazyWorkspace 在创建后未调用沙箱工具时不触发 Open
	sessUnused, err := rt.CreateSession(ctx, "coder", SessionCreateOptions{ID: "sess-unused"})
	if err != nil {
		t.Fatal(err)
	}
	_ = sessUnused.Close(ctx)
	if len(provider.opened) != 0 {
		t.Fatalf("closing unused lazy workspace should not open provider, got %d", len(provider.opened))
	}

	// 验证通过 LazyWorkspace 注入的 stage_offload 执行小文件与 > 1 MiB 分片写入，并透传 AppID/UserID
	lazyWS := NewLazyWorkspace(provider, WorkspaceOpenRequest{
		AppID:     "app-1",
		UserID:    workspaceUserFromContext(ctx),
		SessionID: "sess-lazy",
		Profile:   "coder",
	})
	defer func() { _ = lazyWS.Close() }()

	var stageTool agent.Tool
	for _, tl := range workspaceTools(lazyWS, offload) {
		if tl.Declaration().Name == tools.StageOffloadToolName {
			stageTool = tl
		}
	}
	if stageTool == nil {
		t.Fatal("expected stage_offload tool when offload store is configured")
	}

	smallArgs, _ := json.Marshal(map[string]string{"ref": smallRef, "dest_path": "/workspace/small.txt"})
	res, err := stageTool.Execute(ctx, agent.ToolCall{ID: "t1", Name: tools.StageOffloadToolName, Arguments: smallArgs}, nil)
	if err != nil || res.IsError {
		t.Fatalf("small stage_offload failed: (%+v, %v)", res, err)
	}
	if len(provider.opened) != 1 || provider.reqs[0].AppID != "app-1" || provider.reqs[0].UserID != "user-42" {
		t.Fatalf("lazy open request mismatch: opened=%d reqs=%+v", len(provider.opened), provider.reqs)
	}
	smallData, err := lazyWS.ReadFile(ctx, "/workspace/small.txt")
	if err != nil || string(smallData) != "raw-offload-payload" {
		t.Fatalf("staged small file mismatch: (%q, %v)", string(smallData), err)
	}

	ws := provider.opened[0]
	ws.mu.Lock()
	writesBeforeLarge := ws.writeCount
	ws.maxWriteBytes = 0
	ws.mu.Unlock()

	largeArgs, _ := json.Marshal(map[string]string{"ref": largeRef, "dest_path": "/workspace/large.txt"})
	largeRes, err := stageTool.Execute(ctx, agent.ToolCall{ID: "t2", Name: tools.StageOffloadToolName, Arguments: largeArgs}, nil)
	if err != nil || largeRes.IsError {
		t.Fatalf("chunked stage_offload failed: (%+v, %v)", largeRes, err)
	}

	ws.mu.Lock()
	largeWrites := ws.writeCount - writesBeforeLarge
	maxChunk := ws.maxWriteBytes
	ws.mu.Unlock()
	if largeWrites < 2 {
		t.Fatalf("expected large payload to be written in multiple chunks, got %d writes", largeWrites)
	}
	if maxChunk > stageOffloadChunkBytes {
		t.Fatalf("max WriteFile chunk = %d, exceeds limit %d", maxChunk, stageOffloadChunkBytes)
	}

	gotLarge, err := lazyWS.ReadFile(ctx, "/workspace/large.txt")
	if err != nil {
		t.Fatalf("ReadFile(/workspace/large.txt) failed: %v", err)
	}
	if string(gotLarge) != largeContent {
		t.Fatalf("staged large file content mismatch: got %d bytes, want %d bytes", len(gotLarge), len(largeContent))
	}

	dirEntries, err := os.ReadDir(wsDir)
	if err != nil {
		t.Fatalf("ReadDir(wsDir) failed: %v", err)
	}
	var fileNames []string
	for _, entry := range dirEntries {
		fileNames = append(fileNames, entry.Name())
	}
	slices.Sort(fileNames)
	if !slices.Equal(fileNames, []string{"large.txt", "small.txt"}) {
		t.Fatalf("unexpected files remaining in workspace (temp chunks leaked?): %v", fileNames)
	}
}

func TestLazyWorkspace_ConcurrentOpenCleanCloseNoRace(t *testing.T) {
	if _, err := NewLazyWorkspace(nil, WorkspaceOpenRequest{}).Exec(context.Background(), ExecRequest{Command: "ls"}); !errors.Is(err, errWorkspaceProviderNil) {
		t.Fatalf("expected errWorkspaceProviderNil, got %v", err)
	}

	// 1. 确定性屏障测试：Open 尚未返回时调用 Close，返回的底层工作区必须被立即清理且不泄漏。
	t.Run("CloseDuringOpenCleansInFlightWorkspace", func(t *testing.T) {
		openStarted := make(chan struct{})
		releaseOpen := make(chan struct{})
		provider := &stubWorkspaceProvider{
			onOpen: func(_ context.Context, _ WorkspaceOpenRequest) error {
				close(openStarted)
				<-releaseOpen
				return nil
			},
		}
		ws := NewLazyWorkspace(provider, WorkspaceOpenRequest{SessionID: "close-during-open"})
		lw := ws.(*lazyWorkspace)

		execErrCh := make(chan error, 1)
		go func() {
			_, err := ws.Exec(context.Background(), ExecRequest{Command: "echo hi"})
			execErrCh <- err
		}()
		<-openStarted

		closeErrCh := make(chan error, 1)
		go func() {
			closeErrCh <- ws.Close()
		}()
		// 等待 Close 完成置位 w.closed 并阻塞在 opening 通道上，确保 100% 命中 closedDuringOpen 分支。
		for {
			lw.mu.Lock()
			isClosed := lw.closed
			lw.mu.Unlock()
			if isClosed {
				break
			}
			goruntime.Gosched()
		}

		close(releaseOpen)

		if err := <-execErrCh; !errors.Is(err, errWorkspaceClosed) {
			t.Fatalf("Exec during Close = %v, want errWorkspaceClosed", err)
		}
		if err := <-closeErrCh; err != nil {
			t.Fatalf("Close failed: %v", err)
		}
		provider.mu.Lock()
		defer provider.mu.Unlock()
		if len(provider.opened) != 1 || !provider.opened[0].closed {
			t.Fatalf("expected in-flight opened workspace to be closed immediately, opened=%d", len(provider.opened))
		}
	})

	// 2. 确定性屏障测试：Clean 在 Open 进行期间必须等待其完成，并对刚打开的底层工作区执行清理。
	t.Run("CleanWaitsForInFlightOpen", func(t *testing.T) {
		openStarted := make(chan struct{})
		releaseOpen := make(chan struct{})
		provider := &stubWorkspaceProvider{
			onOpen: func(_ context.Context, _ WorkspaceOpenRequest) error {
				close(openStarted)
				<-releaseOpen
				return nil
			},
		}
		ws := NewLazyWorkspace(provider, WorkspaceOpenRequest{SessionID: "clean-waits-open"})
		defer func() { _ = ws.Close() }()
		cleaner := ws.(WorkspaceCleaner)

		execErrCh := make(chan error, 1)
		go func() {
			_, err := ws.Exec(context.Background(), ExecRequest{Command: "echo hi"})
			execErrCh <- err
		}()
		<-openStarted

		// 取消 Clean 的 ctx 应立即解除对在途 Open 的等待。
		cancelCtx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := cleaner.Clean(cancelCtx); !errors.Is(err, context.Canceled) {
			t.Fatalf("Clean with canceled ctx = %v, want context.Canceled", err)
		}

		cleanStarted := make(chan struct{})
		cleanErrCh := make(chan error, 1)
		go func() {
			close(cleanStarted)
			cleanErrCh <- cleaner.Clean(context.Background())
		}()
		<-cleanStarted
		// 确认在 releaseOpen 放行前 Clean 保持阻塞等待在途 Open，而非直接跳过返回。
		select {
		case err := <-cleanErrCh:
			t.Fatalf("Clean returned before in-flight Open finished: %v", err)
		case <-time.After(15 * time.Millisecond):
		}

		close(releaseOpen)

		if err := <-execErrCh; err != nil {
			t.Fatalf("Exec failed: %v", err)
		}
		if err := <-cleanErrCh; err != nil {
			t.Fatalf("Clean failed: %v", err)
		}

		provider.mu.Lock()
		defer provider.mu.Unlock()
		if len(provider.opened) != 1 {
			t.Fatalf("expected 1 opened workspace, got %d", len(provider.opened))
		}
		provider.opened[0].mu.Lock()
		cleaned := provider.opened[0].cleaned
		provider.opened[0].mu.Unlock()
		if !cleaned {
			t.Fatal("expected Clean to wait for in-flight Open and clean the opened workspace")
		}
	})

	// 3. 轻量并发压测，确保高并发 Open/Clean/Close 组合在 -race 下无竞态且无工作区泄漏。
	t.Run("ConcurrentRaceStress", func(t *testing.T) {
		for iter := 0; iter < 8; iter++ {
			provider := &stubWorkspaceProvider{openDelay: time.Millisecond}
			ws := NewLazyWorkspace(provider, WorkspaceOpenRequest{SessionID: "race-sess"})
			cleaner := ws.(WorkspaceCleaner)

			var wg sync.WaitGroup
			for i := 0; i < 6; i++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, _ = ws.Exec(context.Background(), ExecRequest{Command: "echo hi"})
				}()
			}
			wg.Add(2)
			go func() {
				defer wg.Done()
				_ = cleaner.Clean(context.Background())
			}()
			go func() {
				defer wg.Done()
				goruntime.Gosched()
				_ = ws.Close()
			}()
			wg.Wait()
			_ = ws.Close()

			provider.mu.Lock()
			for idx, opened := range provider.opened {
				opened.mu.Lock()
				closed := opened.closed
				opened.mu.Unlock()
				if !closed {
					provider.mu.Unlock()
					t.Fatalf("iter %d: leaked opened workspace[%d]", iter, idx)
				}
			}
			provider.mu.Unlock()
		}
	})
}
