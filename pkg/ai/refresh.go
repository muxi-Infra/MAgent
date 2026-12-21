package ai

import (
	"context"
	"encoding/json"
	"fmt"
)

// ModelRefresher 定义厂商动态拉取模型目录的可选扩展接口。
// 若模型目录未变更（如命中 ETag 304），可返回 models=nil 以保留已缓存的动态模型。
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
// 持久化新状态，并按来源原子替换该 Provider 的动态模型集合（返回 nil 表示目录未变，保留缓存）。
// 返回的模型会先深拷贝再写入，调用方后续修改不会影响注册表。
func (m *Models) Refresh(ctx context.Context, opts RefreshOptions) (RefreshResult, error) {
	var result RefreshResult
	if m == nil {
		return result, &ModelsError{Code: ModelsErrorValidation, Message: "ai: nil models"}
	}

	m.refreshCallMu.Lock()
	defer m.refreshCallMu.Unlock()

	targets := opts.Providers
	explicit := len(targets) > 0
	if !explicit {
		targets = append([]ProviderID(nil), m.order...)
	}

	for _, id := range targets {
		p, ok := m.providers[id]
		if !ok {
			if explicit {
				return result, &ModelsError{
					Code:    ModelsErrorValidation,
					Message: fmt.Sprintf("ai: unknown provider %q", id),
				}
			}
			continue
		}
		refresher, ok := p.(ModelRefresher)
		if !ok {
			continue
		}

		var state json.RawMessage
		if m.store != nil && !opts.Force {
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

		if models != nil {
			cloned := make([]*Model, 0, len(models))
			for _, mdl := range models {
				if mdl != nil {
					cloned = append(cloned, CloneModel(mdl))
				}
			}
			m.refreshMu.Lock()
			if m.dynamic == nil {
				m.dynamic = make(map[ProviderID][]*Model)
			}
			m.dynamic[id] = cloned
			m.refreshMu.Unlock()
			result.Models += len(cloned)
		}
		result.Providers = append(result.Providers, id)
	}
	return result, nil
}
