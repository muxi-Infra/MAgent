package runtime

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

var (
	errWorkspaceProviderNil = errors.New("runtime: workspace provider is nil")
	errWorkspaceClosed      = errors.New("runtime: workspace closed")
)

// WorkspaceMount 描述挂载到会话沙箱中的目录映射。
type WorkspaceMount struct {
	HostPath  string
	MountPath string
	ReadOnly  bool
}

// WorkspaceOpenRequest 描述创建或打开会话隔离工作区所需的上下文信息。
type WorkspaceOpenRequest struct {
	AppID     string
	UserID    string
	SessionID string
	Profile   string
	Mounts    []WorkspaceMount
}

// ExecRequest 描述在沙箱工作区中执行命令的参数。
type ExecRequest struct {
	Command string
	Timeout time.Duration
}

// ExecResult 描述沙箱命令执行后的标准输出、标准错误与退出码。
type ExecResult struct {
	Stdout   string
	Stderr   string
	ExitCode int
}

// Workspace 抽象绑定到单个会话生命周期的隔离执行工作区。
type Workspace interface {
	Exec(ctx context.Context, req ExecRequest) (ExecResult, error)
	ReadFile(ctx context.Context, path string) ([]byte, error)
	WriteFile(ctx context.Context, path string, data []byte) error
	Close() error
}

// WorkspaceCleaner 是 Workspace 的可选扩展接口，用于将临时目录清场动作与 Close() 连接释放解耦。
type WorkspaceCleaner interface {
	Clean(ctx context.Context) error
}

// WorkspaceProvider 负责按会话创建并隔离工作区实例（由宿主或中台实现）。
type WorkspaceProvider interface {
	Open(ctx context.Context, req WorkspaceOpenRequest) (Workspace, error)
}

// NewLazyWorkspace 返回延迟打开工作区的包装器：仅在首次调用 Exec/ReadFile/WriteFile 时打开底层工作区，
// 从而使纯问答轮次具备零沙箱冷启开销。所有生命周期操作均并发安全，避免关闭时泄露在途建连。
func NewLazyWorkspace(provider WorkspaceProvider, req WorkspaceOpenRequest) Workspace {
	clonedReq := req
	clonedReq.Mounts = slices.Clone(req.Mounts)
	return &lazyWorkspace{
		provider: provider,
		req:      clonedReq,
	}
}

type lazyWorkspace struct {
	provider WorkspaceProvider
	req      WorkspaceOpenRequest

	mu      sync.Mutex
	opening chan struct{}
	ws      Workspace
	openErr error
	closed  bool
}

func (w *lazyWorkspace) ensureOpen(ctx context.Context) (Workspace, error) {
	if w.provider == nil {
		return nil, errWorkspaceProviderNil
	}
	for {
		w.mu.Lock()
		if w.closed {
			w.mu.Unlock()
			return nil, errWorkspaceClosed
		}
		if w.ws != nil {
			ws := w.ws
			w.mu.Unlock()
			return ws, nil
		}
		if w.openErr != nil {
			err := w.openErr
			w.mu.Unlock()
			return nil, err
		}
		if w.opening != nil {
			ch := w.opening
			w.mu.Unlock()
			select {
			case <-ch:
				continue
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		ch := make(chan struct{})
		w.opening = ch
		w.mu.Unlock()

		ws, err := w.provider.Open(ctx, w.req)

		w.mu.Lock()
		w.opening = nil
		closedDuringOpen := w.closed
		if !closedDuringOpen {
			w.ws = ws
			w.openErr = err
		}
		close(ch)
		w.mu.Unlock()

		if closedDuringOpen {
			if ws != nil {
				_ = ws.Close()
			}
			return nil, errWorkspaceClosed
		}
		if err != nil {
			return nil, err
		}
		return ws, nil
	}
}

func (w *lazyWorkspace) Exec(ctx context.Context, req ExecRequest) (ExecResult, error) {
	ws, err := w.ensureOpen(ctx)
	if err != nil {
		return ExecResult{}, err
	}
	return ws.Exec(ctx, req)
}

func (w *lazyWorkspace) ReadFile(ctx context.Context, path string) ([]byte, error) {
	ws, err := w.ensureOpen(ctx)
	if err != nil {
		return nil, err
	}
	return ws.ReadFile(ctx, path)
}

func (w *lazyWorkspace) WriteFile(ctx context.Context, path string, data []byte) error {
	ws, err := w.ensureOpen(ctx)
	if err != nil {
		return err
	}
	return ws.WriteFile(ctx, path, data)
}

func (w *lazyWorkspace) Clean(ctx context.Context) error {
	w.mu.Lock()
	ch := w.opening
	ws := w.ws
	w.mu.Unlock()
	if ch != nil {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
		w.mu.Lock()
		ws = w.ws
		w.mu.Unlock()
	}
	if ws == nil {
		return nil
	}
	if cleaner, ok := ws.(WorkspaceCleaner); ok {
		return cleaner.Clean(ctx)
	}
	return nil
}

func (w *lazyWorkspace) Close() error {
	w.mu.Lock()
	alreadyClosed := w.closed
	w.closed = true
	ch := w.opening
	ws := w.ws
	w.ws = nil
	w.mu.Unlock()

	if ch != nil {
		<-ch
		w.mu.Lock()
		if ws == nil {
			ws = w.ws
			w.ws = nil
		}
		w.mu.Unlock()
	}
	if alreadyClosed || ws == nil {
		return nil
	}
	return ws.Close()
}
