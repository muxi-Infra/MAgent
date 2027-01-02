package openai

import (
	"fmt"
	"net/url"
	"os"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/internal/streamutil"
	"github.com/openai/openai-go/option"
)

// 本文件承载 OpenAI 兼容端点的方言开关

// MaxTokensField 是最大输出 token 的字段名。
type MaxTokensField string

// MaxTokensFieldMaxTokens 等是字段名的合法取值。
const (
	MaxTokensFieldMaxTokens           MaxTokensField = "max_tokens"
	MaxTokensFieldMaxCompletionTokens MaxTokensField = "max_completion_tokens"
)

// ThinkingFormat 是推理内容的方言格式。
type ThinkingFormat string

// ThinkingFormatOpenAI 等是推理格式的合法取值。
const (
	ThinkingFormatOpenAI       ThinkingFormat = "openai"
	ThinkingFormatDeepSeek     ThinkingFormat = "deepseek"
	ThinkingFormatQwen         ThinkingFormat = "qwen"
	ThinkingFormatZai          ThinkingFormat = "zai"
	ThinkingFormatOpenRouter   ThinkingFormat = "openrouter"
	ThinkingFormatChatTemplate ThinkingFormat = "chat_template"
)

// PromptCacheKeyMode 是 prompt cache key 的发送策略。
type PromptCacheKeyMode string

// PromptCacheKeyAuto 等是发送策略的合法取值。
const (
	PromptCacheKeyAuto     PromptCacheKeyMode = "auto"
	PromptCacheKeyEnabled  PromptCacheKeyMode = "enabled"
	PromptCacheKeyDisabled PromptCacheKeyMode = "disabled"
)

// Compat 是 OpenAI 兼容端点的方言开关。
// 开关为 nil、枚举为空串表示未配置，由 Resolve 填充默认值。
type Compat struct {
	MaxTokensField                      MaxTokensField     `json:"max_tokens_field,omitempty" yaml:"max_tokens_field,omitempty"`
	SupportsDeveloperRole               *bool              `json:"supports_developer_role,omitempty" yaml:"supports_developer_role,omitempty"`
	SupportsUsageInStreaming            *bool              `json:"supports_usage_in_streaming,omitempty" yaml:"supports_usage_in_streaming,omitempty"`
	SupportsFinishReason                *bool              `json:"supports_finish_reason,omitempty" yaml:"supports_finish_reason,omitempty"`
	SupportsStrictTools                 *bool              `json:"supports_strict_tools,omitempty" yaml:"supports_strict_tools,omitempty"`
	RequiresNonNullAssistantContent     *bool              `json:"requires_non_null_assistant_content,omitempty" yaml:"requires_non_null_assistant_content,omitempty"`
	RequiresToolResultName              *bool              `json:"requires_tool_result_name,omitempty" yaml:"requires_tool_result_name,omitempty"`
	RequiresAssistantAfterToolResult    *bool              `json:"requires_assistant_after_tool_result,omitempty" yaml:"requires_assistant_after_tool_result,omitempty"`
	RequiresReasoningContentOnAssistant *bool              `json:"requires_reasoning_content_on_assistant,omitempty" yaml:"requires_reasoning_content_on_assistant,omitempty"`
	ThinkingFormat                      ThinkingFormat     `json:"thinking_format,omitempty" yaml:"thinking_format,omitempty"`
	PromptCacheKeyMode                  PromptCacheKeyMode `json:"prompt_cache_key_mode,omitempty" yaml:"prompt_cache_key_mode,omitempty"`
}

// Resolve 返回补齐默认值后的副本：未配置的字段取 OpenAI 官方端点的默认语义，
// 返回后所有开关均非 nil，可直接解引用。
func (c Compat) Resolve() Compat {
	out := c
	if out.MaxTokensField == "" {
		out.MaxTokensField = MaxTokensFieldMaxTokens
	}
	if out.ThinkingFormat == "" {
		out.ThinkingFormat = ThinkingFormatOpenAI
	}
	if out.PromptCacheKeyMode == "" {
		out.PromptCacheKeyMode = PromptCacheKeyAuto
	}
	out.SupportsDeveloperRole = orDefault(out.SupportsDeveloperRole, false)
	out.SupportsUsageInStreaming = orDefault(out.SupportsUsageInStreaming, true)
	out.SupportsFinishReason = orDefault(out.SupportsFinishReason, true)
	out.SupportsStrictTools = orDefault(out.SupportsStrictTools, false)
	out.RequiresNonNullAssistantContent = orDefault(out.RequiresNonNullAssistantContent, false)
	out.RequiresToolResultName = orDefault(out.RequiresToolResultName, false)
	out.RequiresAssistantAfterToolResult = orDefault(out.RequiresAssistantAfterToolResult, false)
	out.RequiresReasoningContentOnAssistant = orDefault(out.RequiresReasoningContentOnAssistant, false)
	return out
}

// ResolveCompat 解析并补齐最终生效的 Compat：
// 按 model.Provider / model.BaseURL 做轻量厂商推断，并由 Compat.Resolve() 补齐 OpenAI 官方默认值。
func ResolveCompat(model *ai.Model) (Compat, error) {
	var c Compat
	if model == nil {
		return c.Resolve(), nil
	}
	c = applyVendorDefaults(c, model)
	return c.Resolve(), nil
}

func applyVendorDefaults(c Compat, model *ai.Model) Compat {
	hint := strings.ToLower(string(model.Provider) + " " + model.BaseURL)
	switch {
	case strings.Contains(hint, "deepseek"):
		if c.ThinkingFormat == "" {
			c.ThinkingFormat = ThinkingFormatDeepSeek
		}
		if c.RequiresReasoningContentOnAssistant == nil {
			c.RequiresReasoningContentOnAssistant = orDefault(nil, true)
		}
	case strings.Contains(hint, "dashscope") || strings.Contains(hint, "qwen"):
		if c.ThinkingFormat == "" {
			c.ThinkingFormat = ThinkingFormatQwen
		}
	case strings.Contains(hint, "bigmodel") || strings.Contains(hint, "zhipu") || strings.Contains(hint, "zai"):
		if c.ThinkingFormat == "" {
			c.ThinkingFormat = ThinkingFormatZai
		}
	case strings.Contains(hint, "openrouter"):
		if c.ThinkingFormat == "" {
			c.ThinkingFormat = ThinkingFormatOpenRouter
		}
	}
	return c
}

func orDefault(v *bool, def bool) *bool {
	if v != nil {
		return v
	}
	return &def
}

// cacheRequestPolicy 收口 OpenAI Chat Completions 与 Responses 共用的缓存请求参数决策。
type cacheRequestPolicy struct {
	sendKey        bool
	retentionValue string // "" 或 "24h"
	diagnostic     *ai.Diagnostic
}

func resolveCacheRequestPolicy(model *ai.Model, opts ai.StreamOptions, compat Compat) cacheRequestPolicy {
	if opts.Cache.Retention == ai.CacheRetentionNone {
		return cacheRequestPolicy{}
	}

	resolvedBase := strings.TrimSpace(streamutil.ResolveBaseURL(model, opts, "OPENAI_BASE_URL"))
	if resolvedBase == "" {
		// 对齐 openai-go DefaultClientOptions 对进程级 OPENAI_BASE_URL 的兜底解析，避免误把第三方网关当成官方端点。
		resolvedBase = strings.TrimSpace(os.Getenv("OPENAI_BASE_URL"))
	}
	endpointSupportsCache := false
	switch compat.PromptCacheKeyMode {
	case PromptCacheKeyEnabled:
		endpointSupportsCache = true
	case PromptCacheKeyDisabled:
		endpointSupportsCache = false
	default: // PromptCacheKeyAuto: 仅对确认支持的 OpenAI 官方端点默认发送
		endpointSupportsCache = isOfficialOpenAIEndpoint(resolvedBase)
	}

	switch opts.Cache.Retention {
	case ai.CacheRetentionLong:
		if endpointSupportsCache {
			return cacheRequestPolicy{
				sendKey:        opts.SessionID != "",
				retentionValue: "24h",
			}
		}
		target := sanitizeEndpointForDiagnostic(resolvedBase)
		return cacheRequestPolicy{
			diagnostic: &ai.Diagnostic{
				Code: ai.DiagnosticCodeCacheRetentionDowngraded,
				Message: fmt.Sprintf(
					"openai: prompt_cache_retention=%q is not supported for endpoint %q (prompt_cache_key_mode=%s); downgraded to default",
					"24h", target, compat.PromptCacheKeyMode,
				),
			},
		}
	default: // "" 或 short：沿用默认短期缓存，不发送可能被兼容网关拒收的 prompt_cache_retention
		return cacheRequestPolicy{
			sendKey: endpointSupportsCache && opts.SessionID != "",
		}
	}
}

func isOfficialOpenAIEndpoint(raw string) bool {
	if raw == "" {
		return true
	}
	u, err := url.Parse(raw)
	if err != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	return (scheme == "http" || scheme == "https") && strings.EqualFold(u.Hostname(), "api.openai.com")
}

// sanitizeEndpointForDiagnostic 剥离 URL 中的凭据、查询参数与片段，避免降级诊断随会话落盘泄露敏感信息。
func sanitizeEndpointForDiagnostic(raw string) string {
	if raw == "" {
		return "default"
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "<invalid-url>"
	}
	clean := url.URL{
		Scheme: u.Scheme,
		Host:   u.Host,
		Path:   u.Path,
	}
	return clean.String()
}

func buildCacheRequestOptions(model *ai.Model, opts ai.StreamOptions, compat Compat) ([]option.RequestOption, *ai.Diagnostic) {
	policy := resolveCacheRequestPolicy(model, opts, compat)
	var extraOpts []option.RequestOption
	if policy.sendKey {
		extraOpts = append(extraOpts, option.WithJSONSet("prompt_cache_key", opts.SessionID))
	}
	if policy.retentionValue != "" {
		extraOpts = append(extraOpts, option.WithJSONSet("prompt_cache_retention", policy.retentionValue))
	}
	return extraOpts, policy.diagnostic
}
