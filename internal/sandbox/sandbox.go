// Package sandbox 对接 ShellBerth 云端沙箱服务，直接实现 pkg/runtime.WorkspaceProvider。
//
// 接口不变量：
//   - Open 在首次打开前必须确保当前用户的 /workspace 目录已全量清场（保留只读 /official 与 /skills）；
//   - Workspace.Close 在释放句柄前必须全量清空 /workspace，从而配合 runtime.NewLazyWorkspace 在纯问答轮次零开销、沙箱轮次结算即清场；
//   - ReadFile / WriteFile 在宿主边界做路径规范化与前缀校验，拦截 ".." 穿越与软链接逃逸。
package sandbox

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

var ErrNotImplemented = errors.New("sandbox: not implemented")

// AccountStore 声明 sandbox 所需的最小沙箱账号持久化方法（由 storage.PlatformStore 满足）。
type AccountStore interface {
	GetOrCreateSandboxAccount(ctx context.Context, appID, userID string, initFn func(ctx context.Context) (storage.SandboxAccount, error)) (storage.SandboxAccount, error)
	TouchSandboxAccount(ctx context.Context, accountID string, at time.Time) error
	ListStaleSandboxAccounts(ctx context.Context, inactiveBefore time.Time) ([]storage.SandboxAccount, error)
	DeleteSandboxAccount(ctx context.Context, accountID string) error
}

// ShellBerthProvider 对接 ShellBerth Gateway 实现 runtime.WorkspaceProvider。
// 注意：ShellBerth 属于受控内部基础设施，调用它必须使用内网客户端（禁止使用屏蔽内网基础设施的 SSRF 拨号器）。
type ShellBerthProvider struct {
	cfg        config.ShellBerthConfig
	accounts   AccountStore
	httpClient *http.Client
}

var _ runtime.WorkspaceProvider = (*ShellBerthProvider)(nil)

// NewShellBerthProvider 构造 ShellBerth 沙箱工作区提供者（httpClient 为空时按 ShellBerth.Timeout 构造默认客户端）。
func NewShellBerthProvider(cfg config.ShellBerthConfig, accounts AccountStore, httpClient *http.Client) (*ShellBerthProvider, error) {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: cfg.Timeout}
	}
	return &ShellBerthProvider{
		cfg:        cfg,
		accounts:   accounts,
		httpClient: httpClient,
	}, nil
}

// Open 按 (app_id, user_id) 映射隔离账号、挂载只读 Skill 并清场后返回工作区实例。
func (p *ShellBerthProvider) Open(ctx context.Context, _ runtime.WorkspaceOpenRequest) (runtime.Workspace, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, ErrNotImplemented
}

// CleanupStaleAccounts 回收超过指定活跃期限未使用的沉睡沙箱账号。
func (p *ShellBerthProvider) CleanupStaleAccounts(ctx context.Context, _ time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return 0, ErrNotImplemented
}
