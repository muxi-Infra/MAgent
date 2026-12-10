package models

import (
	"errors"
	"fmt"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// ErrNotFound 表示注册表里找不到对应的 provider 或模型。
var ErrNotFound = errors.New("models: not found")

// Registry 管 Provider 和 ModelSpec 的注册与查找，不做路由策略。
type Registry struct {
	providers map[string]ai.Provider
	models    map[string]ai.ModelSpec
}

// New 创建空注册表。
func New() *Registry {
	return &Registry{
		providers: map[string]ai.Provider{},
		models:    map[string]ai.ModelSpec{},
	}
}

// RegisterProvider 注册一个 provider，id 不能为空且不能重复。
func (r *Registry) RegisterProvider(id string, p ai.Provider) error {
	if id == "" || p == nil {
		return fmt.Errorf("models: invalid provider registration")
	}
	if _, ok := r.providers[id]; ok {
		return fmt.Errorf("models: provider %q already registered", id)
	}
	r.providers[id] = p
	return nil
}

// RegisterModel 注册一个模型，Provider 和 ID 都不能为空。
func (r *Registry) RegisterModel(spec ai.ModelSpec) error {
	if spec.Provider == "" || spec.ID == "" {
		return fmt.Errorf("models: model spec needs provider and id")
	}
	key := spec.Provider + "/" + spec.ID
	if _, ok := r.models[key]; ok {
		return fmt.Errorf("models: model %q already registered", key)
	}
	r.models[key] = spec
	return nil
}

// Resolve 按 provider 和模型 id 查找实现与元数据。
func (r *Registry) Resolve(provider, modelID string) (ai.Provider, ai.ModelSpec, error) {
	p, ok := r.providers[provider]
	if !ok {
		return nil, ai.ModelSpec{}, fmt.Errorf("%w: provider %q", ErrNotFound, provider)
	}
	spec, ok := r.models[provider+"/"+modelID]
	if !ok {
		return nil, ai.ModelSpec{}, fmt.Errorf("%w: %s/%s", ErrNotFound, provider, modelID)
	}
	return p, spec, nil
}
