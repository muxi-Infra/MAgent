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

// Stream 按 model.API 路由到对应的 Translator；不清空 ThinkingLevel，
// 由上层 Models.Stream / Models.StreamSimple 决定是否消费或归一化思考档位。
func (p *TranslatorProvider) Stream(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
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
		return RunStream(model, reqCtx, opts, func(ctx context.Context, emitter *Emitter, _ ai.StreamOptions) {
			emitter.Fail(ctx, &ai.ModelsError{
				Code:    ai.ModelsErrorValidation,
				Message: fmt.Sprintf("%s: unsupported API %q", providerID, api),
			}, ai.Usage{})
		})
	}
	return tr.Stream(model, reqCtx, opts)
}

// RunStream 统一管理异步事件流创建、消费端关闭监听、基础请求参数校验与模型缓存能力降级。
func RunStream(
	model *ai.Model,
	reqCtx ai.RequestContext,
	opts ai.StreamOptions,
	fn func(ctx context.Context, emitter *Emitter, opts ai.StreamOptions),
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
		if err := ai.ValidateStreamRequest(model, reqCtx, opts); err != nil {
			emitter.Fail(ctx, err, ai.Usage{})
			return
		}
		effectiveRetention, diag := ai.ResolveCacheRetention(model, opts.Cache.Retention)
		opts.Cache.Retention = effectiveRetention
		if diag != nil {
			emitter.AddDiagnostic(*diag)
		}
		fn(ctx, emitter, opts)
	}()
	return outStream
}
