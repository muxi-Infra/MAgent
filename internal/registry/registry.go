// Package registry 管理各业务线的配置校验、MCP/Skill 装配与 Runtime 隔离池。
package registry

import (
	"context"
	"errors"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

var ErrNotImplemented = errors.New("registry: not implemented")

// AppRegistry 维护 app_id -> *runtime.Runtime 隔离池。
type AppRegistry struct {
	cfg           config.Config
	store         storage.PlatformStore
	promptHandler runtime.ApprovalPromptHandler
}

// NewAppRegistry 创建多业务隔离注册池骨架（由外层注入 PromptHandler 避免与 service 循环依赖）。
func NewAppRegistry(cfg config.Config, st storage.PlatformStore, promptHandler runtime.ApprovalPromptHandler) *AppRegistry {
	return &AppRegistry{
		cfg:           cfg,
		store:         st,
		promptHandler: promptHandler,
	}
}

// GetRuntime 返回业务当前生效的 Runtime。
func (r *AppRegistry) GetRuntime(_ string) (*runtime.Runtime, error) {
	return nil, ErrNotImplemented
}

// CloseAll 优雅关闭所有活跃 Runtime。
func (r *AppRegistry) CloseAll(_ context.Context) {}
