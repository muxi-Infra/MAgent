// Package service 编排活跃 Session 池、runCtx 生命周期解耦与高风险审批桥接。
package service

import (
	"context"
	"errors"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

var ErrNotImplemented = errors.New("service: not implemented")

// RuntimeProvider 按 app_id 提供当前生效的 Runtime，避免 service 与 registry 构造时循环依赖。
type RuntimeProvider func(appID string) (*runtime.Runtime, error)

// SessionService 管理多业务活跃会话与异步审批队列。
type SessionService struct {
	rootCtx    context.Context
	store      storage.PlatformStore
	getRuntime RuntimeProvider
}

// NewSessionService 创建会话编排服务骨架。
func NewSessionService(rootCtx context.Context, st storage.PlatformStore, getRuntime RuntimeProvider) *SessionService {
	if rootCtx == nil {
		rootCtx = context.Background()
	}
	return &SessionService{
		rootCtx:    rootCtx,
		store:      st,
		getRuntime: getRuntime,
	}
}

// PromptHandler 返回供 runtime.Config 注册的统一审批回调骨架。
func (s *SessionService) PromptHandler() runtime.ApprovalPromptHandler {
	return func(_ context.Context, _ session.ApprovalRequest) (session.Approval, error) {
		return session.Approval{Allow: false, Reason: "not implemented"}, ErrNotImplemented
	}
}

// Ready 检查核心依赖就绪状态（待接入 DB/Registry 探针）。
func (s *SessionService) Ready(_ context.Context) error {
	if s.store != nil {
		return s.store.Ping(s.rootCtx)
	}
	return nil
}
