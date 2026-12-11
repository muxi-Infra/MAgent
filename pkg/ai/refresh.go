package ai

import (
	"context"
	"encoding/json"
	"errors"
)

// ErrNotImplemented 表示接口仍未实现；保留给尚未落地的扩展能力使用。
var ErrNotImplemented = errors.New("ai: not implemented")

// ModelRefresher 定义厂商动态拉取模型目录的可选扩展接口。
type ModelRefresher interface {
	Refresh(ctx context.Context, state json.RawMessage) (models []*Model, newState json.RawMessage, err error)
}

// ModelsStore 抽象动态模型目录与 ETag 状态的持久化存储。
type ModelsStore interface {
	Load(ctx context.Context, provider ProviderID) (json.RawMessage, error)
	Save(ctx context.Context, provider ProviderID, state json.RawMessage) error
}

// RefreshOptions 配置 Models.Refresh 的刷新行为。
type RefreshOptions struct {
	Providers []ProviderID // 空表示刷新全部已注册 Provider
	Force     bool         // true 表示忽略 ETag 缓存强制刷新
}

// RefreshResult 描述一次 Models.Refresh 的结果摘要。
type RefreshResult struct {
	Providers []ProviderID
	Models    int
}

// Refresh 触发动态模型目录刷新：按 Provider 读取上次状态，调用 ModelRefresher，
// 持久化新状态，并用返回的模型覆盖同 ID 的静态模型。
func (m *Models) Refresh(ctx context.Context, opts RefreshOptions) (RefreshResult, error) {
	var result RefreshResult
	if m == nil {
		return result, &ModelsError{Code: ModelsErrorValidation, Message: "ai: nil models"}
	}

	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()

	targets := opts.Providers
	if len(targets) == 0 {
		targets = append([]ProviderID(nil), m.order...)
	}

	for _, id := range targets {
		p, ok := m.providers[id]
		if !ok {
			continue
		}
		refresher, ok := p.(ModelRefresher)
		if !ok {
			continue
		}

		var state json.RawMessage
		if m.store != nil {
			loaded, err := m.store.Load(ctx, id)
			if err != nil {
				return result, err
			}
			state = loaded
		}

		models, newState, err := refresher.Refresh(ctx, state)
		if err != nil {
			return result, err
		}
		if m.store != nil && newState != nil {
			if err := m.store.Save(ctx, id, newState); err != nil {
				return result, err
			}
		}

		m.dynamic[id] = models
		result.Providers = append(result.Providers, id)
		result.Models += len(models)
	}
	return result, nil
}
