// Package providers 提供按 model.API 路由的通用模型供应商构造器，
// 支持为任意自定义 ProviderID（如 deepseek 或聚合网关）复用四大协议 Translator。
package providers

import (
	"net/http"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/anthropic"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/google"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/internal/streamutil"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/openai"
)

// Option 配置通用协议路由 Provider。
type Option func(*config)

type config struct {
	name       string
	httpClient *http.Client
}

// WithName 设置供应商展示名称；未设置时默认使用 ProviderID 字符串。
func WithName(name string) Option {
	return func(c *config) {
		c.name = strings.TrimSpace(name)
	}
}

// WithHTTPClient 注入自定义 HTTP 客户端（例如携带 SSRF 防护拨号器的出站客户端）。
func WithHTTPClient(client *http.Client) Option {
	return func(c *config) {
		c.httpClient = client
	}
}

// New 创建按 model.API 自动路由到对应协议 Translator 的通用 ai.Provider。
func New(id ai.ProviderID, opts ...Option) ai.Provider {
	var cfg config
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	name := cfg.name
	if name == "" {
		name = string(id)
	}
	var (
		openaiOpts    []openai.Option
		anthropicOpts []anthropic.Option
		googleOpts    []google.Option
	)
	if cfg.httpClient != nil {
		openaiOpts = append(openaiOpts, openai.WithHTTPClient(cfg.httpClient))
		anthropicOpts = append(anthropicOpts, anthropic.WithHTTPClient(cfg.httpClient))
		googleOpts = append(googleOpts, google.WithHTTPClient(cfg.httpClient))
	}
	return streamutil.NewTranslatorProvider(
		id,
		name,
		ai.APIOpenAICompletions,
		map[ai.API]ai.Translator{
			ai.APIOpenAICompletions: openai.NewCompletionsTranslator(openaiOpts...),
			ai.APIOpenAIResponses:   openai.NewResponsesTranslator(openaiOpts...),
			ai.APIAnthropicMessages: anthropic.NewTranslator(anthropicOpts...),
			ai.APIGoogleGenAI:       google.NewTranslator(googleOpts...),
		},
	)
}
