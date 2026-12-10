package ai

import (
	"context"
	"encoding/json"
	"errors"
)

// ErrNotImplemented 表示动态模型目录刷新接口尚未实现（仅保留 Schema 占位）。
var ErrNotImplemented = errors.New("ai: not implemented")

// ModelRefresher 定义厂商动态拉取模型目录的可选扩展接口。
type ModelRefresher interface {
	Refresh(ctx context.Context, state json.RawMessage) (models []*Model, newState json.RawMessage, err error)
}

// ModelsStore 抽象动态模型目录与 ETag 状态的持久化存储。
type ModelsStore interface{}

// RefreshOptions 配置 Models.Refresh 的刷新行为（占位类型）。
type RefreshOptions struct{}

// RefreshResult 描述一次 Models.Refresh 的结果摘要（占位类型）。
type RefreshResult struct{}

// Refresh 触发动态模型目录刷新（暂未实现，保留 Schema 签名）。
func (m *Models) Refresh(ctx context.Context, opts RefreshOptions) (RefreshResult, error) {
	return RefreshResult{}, ErrNotImplemented
}
