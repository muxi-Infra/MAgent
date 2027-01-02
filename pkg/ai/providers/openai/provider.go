package openai

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/internal/streamutil"
	sdk "github.com/openai/openai-go"
	"github.com/openai/openai-go/option"
	"github.com/openai/openai-go/shared"
)

// Option 配置 OpenAI Provider / Translator 实例。
type Option func(*translatorConfig)

type translatorConfig struct {
	httpClient *http.Client
}

// WithHTTPClient 注入自定义 HTTP 客户端，用于复用连接池、代理或测试注入。
func WithHTTPClient(client *http.Client) Option {
	return func(c *translatorConfig) {
		c.httpClient = client
	}
}

// CompletionsTranslator 实现 OpenAI Chat Completions 协议的 ai.Translator。
type CompletionsTranslator struct {
	httpClient *http.Client
}

// NewCompletionsTranslator 创建 OpenAI Chat Completions 协议转换器。
func NewCompletionsTranslator(opts ...Option) *CompletionsTranslator {
	var cfg translatorConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &CompletionsTranslator{httpClient: cfg.httpClient}
}

// Stream 执行 OpenAI Chat Completions 流式调用。
func (t *CompletionsTranslator) Stream(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	return streamutil.RunStream(model, reqCtx, opts, func(ctx context.Context, emitter *streamutil.Emitter, resolvedOpts ai.StreamOptions) {
		reqOpts, err := buildRequestOptions(t.httpClient, model, resolvedOpts, emitter.StatusTracker())
		if err != nil {
			emitter.Fail(ctx, err, ai.Usage{})
			return
		}
		client := sdk.NewClient(reqOpts...)
		streamCompletions(ctx, client, model, reqCtx, resolvedOpts, reqOpts, emitter)
	})
}

// ResponsesTranslator 实现 OpenAI Responses 协议的 ai.Translator。
type ResponsesTranslator struct {
	httpClient *http.Client
}

// NewResponsesTranslator 创建 OpenAI Responses 协议转换器。
func NewResponsesTranslator(opts ...Option) *ResponsesTranslator {
	var cfg translatorConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return &ResponsesTranslator{httpClient: cfg.httpClient}
}

// Stream 执行 OpenAI Responses 流式调用。
func (t *ResponsesTranslator) Stream(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	return streamutil.RunStream(model, reqCtx, opts, func(ctx context.Context, emitter *streamutil.Emitter, resolvedOpts ai.StreamOptions) {
		reqOpts, err := buildRequestOptions(t.httpClient, model, resolvedOpts, emitter.StatusTracker())
		if err != nil {
			emitter.Fail(ctx, err, ai.Usage{})
			return
		}
		client := sdk.NewClient(reqOpts...)
		streamResponses(ctx, client, model, reqCtx, resolvedOpts, reqOpts, emitter)
	})
}

// Provider 实现 OpenAI 供应商的 ai.Provider，内部按 model.API 路由到对应 Translator。
type Provider struct {
	*streamutil.TranslatorProvider
}

// New 创建 OpenAI Provider 实例。
func New(opts ...Option) *Provider {
	return &Provider{
		TranslatorProvider: streamutil.NewTranslatorProvider(
			"openai",
			"OpenAI",
			ai.APIOpenAICompletions,
			map[ai.API]ai.Translator{
				ai.APIOpenAICompletions: NewCompletionsTranslator(opts...),
				ai.APIOpenAIResponses:   NewResponsesTranslator(opts...),
			},
		),
	}
}

func buildRequestOptions(httpClient *http.Client, model *ai.Model, opts ai.StreamOptions, tracker *streamutil.StatusTracker) ([]option.RequestOption, error) {
	resolved, err := streamutil.ResolveCommonOptions(httpClient, model, opts, tracker, "OPENAI_API_KEY", "OPENAI_BASE_URL")
	if err != nil {
		return nil, err
	}
	var reqOpts []option.RequestOption
	if resolved.HTTPClient != nil {
		reqOpts = append(reqOpts, option.WithHTTPClient(resolved.HTTPClient))
	}
	if resolved.APIKey != "" {
		reqOpts = append(reqOpts, option.WithAPIKey(resolved.APIKey))
	}
	if resolved.BaseURL != "" {
		reqOpts = append(reqOpts, option.WithBaseURL(strings.TrimRight(resolved.BaseURL, "/")+"/"))
	}
	for k, v := range resolved.Headers {
		reqOpts = append(reqOpts, option.WithHeader(k, v))
	}
	for k, v := range resolved.SamplingParams {
		reqOpts = append(reqOpts, option.WithJSONSet(k, v))
	}
	return reqOpts, nil
}

// reasoningEffort 将统一的 ThinkingLevel 映射到 OpenAI reasoning_effort。
func reasoningEffort(level ai.ThinkingLevel) (shared.ReasoningEffort, bool) {
	switch level {
	case ai.ThinkingMinimal, ai.ThinkingLow:
		return shared.ReasoningEffortLow, true
	case ai.ThinkingMedium:
		return shared.ReasoningEffortMedium, true
	case ai.ThinkingHigh, ai.ThinkingXHigh, ai.ThinkingMax:
		return shared.ReasoningEffortHigh, true
	default:
		return "", false
	}
}

// openaiErrorDetail 从 OpenAI SDK API 错误或 SSE 流内错误帧提取状态码、错误码、类型与消息，供共享溢出判定使用。
func openaiErrorDetail(err error) streamutil.ErrorDetail {
	var apiErr *sdk.Error
	if errors.As(err, &apiErr) && apiErr != nil {
		msg := apiErr.Message
		if msg == "" {
			msg = apiErr.RawJSON()
		}
		if msg == "" {
			msg = apiErr.Error()
		}
		return streamutil.ErrorDetail{
			StatusCode:   apiErr.StatusCode,
			ProviderCode: apiErr.Code,
			ErrorType:    apiErr.Type,
			Message:      msg,
		}
	}
	if err == nil {
		return streamutil.ErrorDetail{}
	}
	// openai-go 在 HTTP 200 SSE 流内遇到 {"error":{...}} 时返回
	// "received error while streaming: <json>" 普通错误，此处兜底提取结构化字段。
	rawMsg := err.Error()
	idx := strings.IndexByte(rawMsg, '{')
	if idx < 0 {
		return streamutil.ErrorDetail{Message: rawMsg}
	}
	rawJSON := rawMsg[idx:]
	var payload struct {
		Code    string `json:"code"`
		Type    string `json:"type"`
		Message string `json:"message"`
		Error   *struct {
			Code    string `json:"code"`
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal([]byte(rawJSON), &payload) != nil {
		return streamutil.ErrorDetail{Message: rawMsg}
	}
	detail := streamutil.ErrorDetail{
		ProviderCode: payload.Code,
		ErrorType:    payload.Type,
		Message:      payload.Message,
	}
	if payload.Error != nil {
		if detail.ProviderCode == "" {
			detail.ProviderCode = payload.Error.Code
		}
		if detail.ErrorType == "" {
			detail.ErrorType = payload.Error.Type
		}
		if detail.Message == "" {
			detail.Message = payload.Error.Message
		}
	}
	if detail.Message == "" {
		detail.Message = rawMsg
	}
	return detail
}
