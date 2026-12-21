package ai

import (
	"fmt"
	"sync"
)

// 本文件承载 Models 运行时注册表、Provider/Translator 接口与 ModelsError 错误体系

// ModelsErrorCode 是模型层的结构化错误分类。
type ModelsErrorCode string

const (
	ModelsErrorSource     ModelsErrorCode = "model_source"
	ModelsErrorValidation ModelsErrorCode = "model_validation"
	ModelsErrorProvider   ModelsErrorCode = "provider"
	ModelsErrorStream     ModelsErrorCode = "stream"
	ModelsErrorAuth       ModelsErrorCode = "auth"
)

// ModelsError 是模型层向调用方返回的结构化错误，携带重试判定与根因。
type ModelsError struct {
	Code      ModelsErrorCode
	Message   string
	Cause     error
	Retryable bool
}

// Error 实现 error 接口。
func (e *ModelsError) Error() string {
	if e == nil {
		return ""
	}
	if e.Message != "" {
		return e.Message
	}
	if e.Cause != nil {
		return fmt.Sprintf("ai (%s): %v", e.Code, e.Cause)
	}
	return fmt.Sprintf("ai (%s)", e.Code)
}

// Unwrap 返回底层根因，支持 errors.Is / errors.As。
func (e *ModelsError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Provider 是模型供应商适配器接口。
type Provider interface {
	ID() ProviderID
	Name() string
	BaseURL() string
	Headers() map[string]string
	ChatModels() []*Model
	Stream(model *Model, context RequestContext, opts StreamOptions) *AssistantMessageEventStream
	StreamSimple(model *Model, context RequestContext, opts StreamOptions) *AssistantMessageEventStream
}

// Translator 是按协议类型（API）处理请求转换与流式解析的底层适配器接口，由 Provider 内部路由调用。
type Translator interface {
	Stream(model *Model, context RequestContext, opts StreamOptions) *AssistantMessageEventStream
}

// ModelsOptions 配置 Models 运行时注册表。
type ModelsOptions struct {
	Providers []Provider
	Store     ModelsStore
}

// Models 是模型层的运行时注册表，按 provider 注册并分发模型调用请求。
type Models struct {
	order     []ProviderID
	providers map[ProviderID]Provider
	store     ModelsStore

	refreshMu     sync.RWMutex // 保护 dynamic / registered
	refreshCallMu sync.Mutex   // 串行化 Refresh，不阻塞 ChatModels
	dynamic       map[ProviderID][]*Model
	registered    map[ProviderID][]*Model
}

// NewModels 创建 Models 运行时注册表。
func NewModels(options ModelsOptions) *Models {
	m := &Models{
		providers:  make(map[ProviderID]Provider, len(options.Providers)),
		store:      options.Store,
		dynamic:    make(map[ProviderID][]*Model),
		registered: make(map[ProviderID][]*Model),
	}
	for _, p := range options.Providers {
		if p == nil {
			continue
		}
		id := p.ID()
		if _, exists := m.providers[id]; !exists {
			m.order = append(m.order, id)
		}
		m.providers[id] = p
	}
	return m
}

// Providers 返回按注册顺序排列的所有 Provider。
func (m *Models) Providers() []Provider {
	if m == nil {
		return nil
	}
	out := make([]Provider, 0, len(m.order))
	for _, id := range m.order {
		out = append(out, m.providers[id])
	}
	return out
}

// Provider 按 ID 查找已注册的 Provider。
func (m *Models) Provider(id ProviderID) (Provider, bool) {
	if m == nil {
		return nil, false
	}
	p, ok := m.providers[id]
	return p, ok
}

// Register 静态注册模型（只增不减）；重复的 Provider/ModelID 以后写入者覆盖先前的注册（last write wins）。
// 需要按来源移除已下线的模型时，使用 ReplaceRegistered 原子替换整个 Provider 的注册集合。
func (m *Models) Register(models ...*Model) error {
	if m == nil {
		return &ModelsError{Code: ModelsErrorValidation, Message: "ai: nil models registry"}
	}
	for _, mdl := range models {
		if mdl == nil {
			return &ModelsError{Code: ModelsErrorValidation, Message: "ai: cannot register nil model"}
		}
		if mdl.Provider == "" || mdl.ID == "" {
			return &ModelsError{Code: ModelsErrorValidation, Message: "ai: model provider and id are required"}
		}
	}
	if len(models) == 0 {
		return nil
	}
	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()
	if m.registered == nil {
		m.registered = make(map[ProviderID][]*Model)
	}
	for _, mdl := range models {
		cloned := CloneModel(mdl)
		list := m.registered[cloned.Provider]
		replaced := false
		for i, existing := range list {
			if existing != nil && existing.ID == cloned.ID {
				list[i] = cloned
				replaced = true
				break
			}
		}
		if !replaced {
			list = append(list, cloned)
		}
		m.registered[cloned.Provider] = list
	}
	return nil
}

// ReplaceRegistered 用给定模型集合原子替换某个 Provider 的已注册模型。
// 新集合中不存在的旧注册模型会被移除；models 为空时清空该 Provider 的注册模型。
// 只影响 Register 注册层，不修改 Provider 静态目录和 Refresh 动态目录；
// 读取时仍按静态目录 → Register 注册 → Refresh 动态目录的顺序合并。
func (m *Models) ReplaceRegistered(provider ProviderID, models ...*Model) error {
	if m == nil {
		return &ModelsError{Code: ModelsErrorValidation, Message: "ai: nil models registry"}
	}
	if provider == "" {
		return &ModelsError{Code: ModelsErrorValidation, Message: "ai: provider is required"}
	}

	cloned := make([]*Model, 0, len(models))
	for _, mdl := range models {
		if mdl == nil {
			return &ModelsError{Code: ModelsErrorValidation, Message: "ai: cannot register nil model"}
		}
		if mdl.ID == "" {
			return &ModelsError{Code: ModelsErrorValidation, Message: "ai: model id is required"}
		}
		if mdl.Provider != provider {
			return &ModelsError{
				Code:    ModelsErrorValidation,
				Message: fmt.Sprintf("ai: model %q belongs to provider %q, not %q", mdl.ID, mdl.Provider, provider),
			}
		}
		cloned = append(cloned, CloneModel(mdl))
	}

	m.refreshMu.Lock()
	defer m.refreshMu.Unlock()
	if len(cloned) == 0 {
		delete(m.registered, provider)
		return nil
	}
	if m.registered == nil {
		m.registered = make(map[ProviderID][]*Model)
	}
	m.registered[provider] = cloned
	return nil
}

// ChatModels 返回指定 Provider 下的全部对话模型。
// 合并顺序：Provider 静态目录 → Register 注册（同 ID 覆盖）→ Refresh dynamic（同 ID 覆盖）。
func (m *Models) ChatModels(providerID ProviderID) []*Model {
	p, ok := m.Provider(providerID)
	var base []*Model
	if ok {
		base = p.ChatModels()
	}

	m.refreshMu.RLock()
	defer m.refreshMu.RUnlock()

	registered := m.registered[providerID]
	extra := m.dynamic[providerID]
	if len(registered) == 0 && len(extra) == 0 {
		return base
	}

	out := make([]*Model, 0, len(base)+len(registered)+len(extra))
	index := make(map[ModelID]int, len(base))
	merge := func(list []*Model) {
		for _, model := range list {
			if model == nil {
				continue
			}
			if i, exists := index[model.ID]; exists {
				out[i] = model
				continue
			}
			index[model.ID] = len(out)
			out = append(out, model)
		}
	}
	merge(base)
	merge(registered)
	merge(extra)
	return out
}

// ChatModel 在指定 Provider 下按 ModelID 查找对话模型。
func (m *Models) ChatModel(providerID ProviderID, modelID ModelID) (*Model, bool) {
	for _, mdl := range m.ChatModels(providerID) {
		if mdl != nil && mdl.ID == modelID {
			return mdl, true
		}
	}
	return nil, false
}

// Stream 透传发起流式调用；按契约不消费 opts.ThinkingLevel。
func (m *Models) Stream(model *Model, context RequestContext, opts StreamOptions) *AssistantMessageEventStream {
	opts.ThinkingLevel = ""
	return m.stream(model, context, opts, false)
}

// StreamSimple 发起流式调用，执行 ThinkingLevelMap 映射、参数 clamp 并按 Provider 分发。
func (m *Models) StreamSimple(model *Model, context RequestContext, opts StreamOptions) *AssistantMessageEventStream {
	return m.stream(model, context, opts, true)
}

func (m *Models) stream(model *Model, context RequestContext, opts StreamOptions, simple bool) *AssistantMessageEventStream {
	if model == nil {
		return errorEventStream(&ModelsError{
			Code:    ModelsErrorValidation,
			Message: "ai: model is nil",
		})
	}
	p, ok := m.Provider(model.Provider)
	if !ok {
		return errorEventStream(&ModelsError{
			Code:    ModelsErrorValidation,
			Message: fmt.Sprintf("ai: unknown provider %q", model.Provider),
		})
	}
	resolvedModel := modelWithBaseURL(model, p.BaseURL())
	mergedOpts := mergeStreamOptions(p.Headers(), resolvedModel, opts, simple)
	if simple {
		return p.StreamSimple(resolvedModel, context, mergedOpts)
	}
	return p.Stream(resolvedModel, context, mergedOpts)
}

func modelWithBaseURL(model *Model, fallbackBaseURL string) *Model {
	if model == nil || model.BaseURL != "" || fallbackBaseURL == "" {
		return model
	}
	cloned := *model
	cloned.BaseURL = fallbackBaseURL
	return &cloned
}

func errorEventStream(err error) *AssistantMessageEventStream {
	s, sink := NewAssistantMessageEventStream()
	sink.Fail(nil, err)
	return s
}

// mergeStreamOptions 合并 Provider 默认请求头（保留 opts.Headers 中的 nil 抑制标记），
// 并处理 StreamSimple 的 MaxTokens/ThinkingLevelMap 裁剪。
func mergeStreamOptions(providerHeaders map[string]string, model *Model, opts StreamOptions, simple bool) StreamOptions {
	var modelHeaders map[string]string
	if model != nil {
		modelHeaders = model.Headers
	}
	if len(providerHeaders) > 0 || len(modelHeaders) > 0 || len(opts.Headers) > 0 {
		mergedHeaders := make(map[string]*string, len(providerHeaders)+len(modelHeaders)+len(opts.Headers))
		mergeStringHeaders(mergedHeaders, providerHeaders)
		mergeStringHeaders(mergedHeaders, modelHeaders)
		for k, v := range opts.Headers {
			if v == nil {
				// 保留 nil 墓碑，供下游 Translator 抑制 model.Headers 中的同名默认请求头
				mergedHeaders[k] = nil
				continue
			}
			val := *v
			mergedHeaders[k] = &val
		}
		opts.Headers = mergedHeaders
	}

	if simple {
		// MaxTokens 兜底与上限裁剪（clamp）
		if opts.MaxTokens <= 0 && model.MaxTokens > 0 {
			opts.MaxTokens = model.MaxTokens
		} else if model.MaxTokens > 0 && opts.MaxTokens > model.MaxTokens {
			opts.MaxTokens = model.MaxTokens
		}
		opts.ThinkingLevel = resolveThinkingLevel(model, opts.ThinkingLevel)
	}

	return opts
}

func mergeStringHeaders(dst map[string]*string, src map[string]string) {
	for k, v := range src {
		val := v
		dst[k] = &val
	}
}

var thinkingOrder = []ThinkingLevel{
	ThinkingMinimal,
	ThinkingLow,
	ThinkingMedium,
	ThinkingHigh,
	ThinkingXHigh,
	ThinkingMax,
}

// resolveThinkingLevel 按模型能力与 ThinkingLevelMap 解析或向下 clamp 思考档位。
func resolveThinkingLevel(model *Model, level ThinkingLevel) ThinkingLevel {
	if level == "" || level == ThinkingOff {
		return level
	}
	if !model.Reasoning {
		return ThinkingOff
	}
	if model.ThinkingLevelMap == nil {
		return level
	}
	if mapped, exists := model.ThinkingLevelMap[level]; exists {
		if mapped != nil {
			if *mapped == "" {
				return level
			}
			return ThinkingLevel(*mapped)
		}
		// 当前档位显式为 nil（不支持），向下 clamp 到最近可用的更低档位
		idx := -1
		for i, lv := range thinkingOrder {
			if lv == level {
				idx = i
				break
			}
		}
		for i := idx - 1; i >= 0; i-- {
			cand := thinkingOrder[i]
			if m, ok := model.ThinkingLevelMap[cand]; !ok {
				return cand
			} else if m != nil {
				if *m == "" {
					return cand
				}
				return ThinkingLevel(*m)
			}
		}
		return ThinkingOff
	}
	return level
}
