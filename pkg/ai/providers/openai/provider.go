package openai

import (
	"context"
	"fmt"
	"iter"
	"net/http"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/internal/streamutil"
	sdk "github.com/openai/openai-go"
	"github.com/openai/openai-go/option"
	"github.com/openai/openai-go/shared"
)

// Option 配置 Provider 实例。
type Option func(*Provider)

// WithHTTPClient 注入自定义 HTTP 客户端，用于复用连接池、代理或测试注入。
func WithHTTPClient(client *http.Client) Option {
	return func(p *Provider) {
		p.httpClient = client
	}
}

// Provider 实现 OpenAI Completions 与 Responses 协议的 ai.Provider。
// 实例本身无状态，凭据与 BaseURL 在每次 Stream 调用时按 ai.Request 动态生效。
type Provider struct {
	httpClient *http.Client
}

// New 创建 OpenAI Provider 实例。
func New(opts ...Option) *Provider {
	p := &Provider{}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
}

// Stream 按 req.Model.API 分发至 Completions 或 Responses 流式接口。
func (p *Provider) Stream(ctx context.Context, req ai.Request) iter.Seq2[ai.StreamEvent, error] {
	return func(yield func(ai.StreamEvent, error) bool) {
		opts := p.buildRequestOptions(req)
		client := sdk.NewClient(opts...)

		switch req.Model.API {
		case ai.APIOpenAICompletions, "":
			streamCompletions(ctx, client, req, opts, yield)
		case ai.APIOpenAIResponses:
			streamResponses(ctx, client, req, opts, yield)
		default:
			emitter := streamutil.NewEmitter(req, yield)
			emitter.Fail(ctx, fmt.Errorf("openai: unsupported APIKind %q", req.Model.API), ai.Usage{})
		}
	}
}

func (p *Provider) buildRequestOptions(req ai.Request) []option.RequestOption {
	var opts []option.RequestOption
	if p.httpClient != nil {
		opts = append(opts, option.WithHTTPClient(p.httpClient))
	}
	if req.APIKey != "" {
		opts = append(opts, option.WithAPIKey(req.APIKey))
	}
	if req.Model.BaseURL != "" {
		opts = append(opts, option.WithBaseURL(strings.TrimRight(req.Model.BaseURL, "/")+"/"))
	}
	for k, v := range req.Model.Headers {
		opts = append(opts, option.WithHeader(k, v))
	}
	for k, v := range req.Headers {
		opts = append(opts, option.WithHeader(k, v))
	}
	for k, v := range req.SamplingParams {
		opts = append(opts, option.WithJSONSet(k, v))
	}
	return opts
}

// reasoningEffort 将统一的 ThinkingLevel 映射到 OpenAI reasoning_effort。
func reasoningEffort(level ai.ThinkingLevel) (shared.ReasoningEffort, bool) {
	switch level {
	case ai.ThinkingMinimal, ai.ThinkingLow:
		return shared.ReasoningEffortLow, true
	case ai.ThinkingMedium:
		return shared.ReasoningEffortMedium, true
	case ai.ThinkingHigh:
		return shared.ReasoningEffortHigh, true
	default:
		return "", false
	}
}
