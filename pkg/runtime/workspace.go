package runtime

import (
	"context"
	"time"
)

// WorkspaceMount 描述挂载到会话沙箱中的目录映射。
type WorkspaceMount struct {
	HostPath  string
	MountPath string
	ReadOnly  bool
}

// WorkspaceOpenRequest 描述创建或打开会话隔离工作区所需的上下文信息。
type WorkspaceOpenRequest struct {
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
	ListDir(ctx context.Context, path string) ([]string, error)
	Close() error
}

// WorkspaceProvider 负责按会话创建并隔离工作区实例（由宿主或中台实现）。
type WorkspaceProvider interface {
	Open(ctx context.Context, req WorkspaceOpenRequest) (Workspace, error)
}
