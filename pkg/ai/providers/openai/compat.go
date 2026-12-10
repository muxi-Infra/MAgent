package openai

import (
	"encoding/json"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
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
// 1. 优先从 spec.ProviderOptions 解码显式配置；
// 2. 对未显式指定的字段，按 spec.Provider / spec.BaseURL 做轻量厂商推断；
// 3. 其余字段由 Compat.Resolve() 补齐 OpenAI 官方默认值。
func ResolveCompat(spec ai.ModelSpec) (Compat, error) {
	var c Compat
	if len(spec.ProviderOptions) > 0 && string(spec.ProviderOptions) != "null" {
		if err := json.Unmarshal(spec.ProviderOptions, &c); err != nil {
			return Compat{}, err
		}
	}
	c = applyVendorDefaults(c, spec)
	return c.Resolve(), nil
}

func applyVendorDefaults(c Compat, spec ai.ModelSpec) Compat {
	hint := strings.ToLower(spec.Provider + " " + spec.BaseURL)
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
