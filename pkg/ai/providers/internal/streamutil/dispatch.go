package streamutil

import (
	"context"
	"fmt"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// TranslatorProvider 为基于协议路由表的供应商提供通用的 ai.Provider 实现，消除重复包装骨架。
type TranslatorProvider struct {
	id          ai.ProviderID
	name        string
	defaultAPI  ai.API
	translators map[ai.API]ai.Translator
}

// NewSingleAPIProvider 构造绑定单一默认协议与 Translator 的 Provider。
func NewSingleAPIProvider(id ai.ProviderID, name string, api ai.API, tr ai.Translator) *TranslatorProvider {
	return NewTranslatorProvider(id, name, api, map[ai.API]ai.Translator{api: tr})
}

// NewTranslatorProvider 构造绑定多协议路由表的 Provider。
func NewTranslatorProvider(id ai.ProviderID, name string, defaultAPI ai.API, translators map[ai.API]ai.Translator) *TranslatorProvider {
	return &TranslatorProvider{
		id:          id,
		name:        name,
		defaultAPI:  defaultAPI,
		translators: translators,
	}
}

// ID 返回供应商标识。
func (p *TranslatorProvider) ID() ai.ProviderID { return p.id }

// Name 返回供应商展示名称。
func (p *TranslatorProvider) Name() string { return p.name }

// BaseURL 返回供应商级默认 BaseURL（未配置时由模型或环境覆盖）。
func (p *TranslatorProvider) BaseURL() string { return "" }

// Headers 返回供应商级默认请求头。
func (p *TranslatorProvider) Headers() map[string]string { return nil }

// ChatModels 返回静态注册的对话模型列表。
func (p *TranslatorProvider) ChatModels() []*ai.Model { return nil }

// Stream 按契约透传调用（不消费 ThinkingLevel），并按 model.API 路由到 Translator。
func (p *TranslatorProvider) Stream(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	opts.ThinkingLevel = ""
	return Dispatch(model, reqCtx, opts, p.defaultAPI, p.translators, p.id)
}

// StreamSimple 消费 ThinkingLevel 执行流式调用，并按 model.API 路由到 Translator。
func (p *TranslatorProvider) StreamSimple(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	return Dispatch(model, reqCtx, opts, p.defaultAPI, p.translators, p.id)
}

// Dispatch 按 model.API 路由到对应的 Translator，供多协议 Provider 复用。
func Dispatch(
	model *ai.Model,
	reqCtx ai.RequestContext,
	opts ai.StreamOptions,
	defaultAPI ai.API,
	translators map[ai.API]ai.Translator,
	providerID ai.ProviderID,
) *ai.AssistantMessageEventStream {
	api := defaultAPI
	if model != nil && model.API != "" {
		api = model.API
	}
	tr, ok := translators[api]
	if !ok {
		return RunStream(model, opts, func(ctx context.Context, emitter *Emitter) {
			emitter.Fail(ctx, &ai.ModelsError{
				Code:    ai.ModelsErrorValidation,
				Message: fmt.Sprintf("%s: unsupported API %q", providerID, api),
			}, ai.Usage{})
		})
	}
	return tr.Stream(model, reqCtx, opts)
}

// RunStream 统一管理异步事件流创建、消费端关闭监听、传输协议校验与模型空指针校验。
func RunStream(
	model *ai.Model,
	opts ai.StreamOptions,
	fn func(ctx context.Context, emitter *Emitter),
) *ai.AssistantMessageEventStream {
	outStream, sink := ai.NewAssistantMessageEventStream()
	go func() {
		defer sink.Close()
		ctx := opts.Ctx
		if ctx == nil {
			ctx = context.Background()
		}
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		go func() {
			select {
			case <-outStream.Closed():
				cancel()
			case <-ctx.Done():
			}
		}()

		emitter := NewEmitter(model, sink)
		if model == nil {
			emitter.Fail(ctx, &ai.ModelsError{
				Code:    ai.ModelsErrorValidation,
				Message: "ai: model is nil",
			}, ai.Usage{})
			return
		}
		if err := ValidateTransport(opts.Transport); err != nil {
			emitter.Fail(ctx, err, ai.Usage{})
			return
		}
		fn(ctx, emitter)
	}()
	return outStream
}

// ValidateTransport 校验请求的传输协议是否受当前 HTTP/SSE 适配器支持。
func ValidateTransport(t ai.Transport) error {
	switch t {
	case "", ai.TransportAuto, ai.TransportSSE:
		return nil
	default:
		return &ai.ModelsError{
			Code:    ai.ModelsErrorValidation,
			Message: fmt.Sprintf("ai: unsupported transport %q", t),
		}
	}
}
