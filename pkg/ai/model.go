package ai

// 本文件承载 Model、Usage、StopReason

// 协议类型
type APIKind string

const (
	APIOpenAICompletions APIKind = "openai-completions"
	APIOpenAIResponses   APIKind = "openai-responses"
	APIAnthropicMessages APIKind = "anthropic-messages"
	APIGoogleGenAI       APIKind = "google-generative-ai"
)

// 思考档位
type ThinkingLevel string

const (
	ThinkingOff     ThinkingLevel = "off"
	ThinkingMinimal ThinkingLevel = "minimal"
	ThinkingLow     ThinkingLevel = "low"
	ThinkingMedium  ThinkingLevel = "medium"
	ThinkingHigh    ThinkingLevel = "high"
)

// 终止原因
type StopReason string

const (
	StopNormal  StopReason = "stop"
	StopLength  StopReason = "length"
	StopToolUse StopReason = "toolUse"
	StopAborted StopReason = "aborted"
	StopError   StopReason = "error"
)

type CostRates struct {
	Input      float64 `json:"input" yaml:"input"`
	Output     float64 `json:"output" yaml:"output"`
	CacheRead  float64 `json:"cache_read" yaml:"cache_read"`
	CacheWrite float64 `json:"cache_write" yaml:"cache_write"`
}

type CostBreakdown struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	CacheRead  float64 `json:"cache_read"`
	CacheWrite float64 `json:"cache_write"`
	Total      float64 `json:"total"`
}

type Usage struct {
	Input       int           `json:"input"`
	Output      int           `json:"output"`
	CacheRead   int           `json:"cache_read"`
	CacheWrite  int           `json:"cache_write"`
	Reasoning   int           `json:"reasoning,omitempty"`
	TotalTokens int           `json:"total_tokens"`
	Cost        CostBreakdown `json:"cost"`
}

type ModelSpec struct {
	ID            string            `json:"id" yaml:"id"`
	Name          string            `json:"name" yaml:"name"`
	Provider      string            `json:"provider" yaml:"provider"`
	API           APIKind           `json:"api" yaml:"api"`
	BaseURL       string            `json:"base_url" yaml:"base_url"`
	Reasoning     bool              `json:"reasoning" yaml:"reasoning"`
	SupportsImage bool              `json:"supports_image" yaml:"supports_image"`
	ContextWindow int               `json:"context_window" yaml:"context_window"`
	MaxTokens     int               `json:"max_tokens" yaml:"max_tokens"`
	Pricing       CostRates         `json:"pricing" yaml:"pricing"`
	Headers       map[string]string `json:"headers,omitempty" yaml:"headers,omitempty"`
	Compat        *OpenAICompat     `json:"compat,omitempty" yaml:"compat,omitempty"`
}

type OpenAICompat struct {
	MaxTokensField                      string `json:"max_tokens_field" yaml:"max_tokens_field"`
	SupportsDeveloperRole               bool   `json:"supports_developer_role" yaml:"supports_developer_role"`
	SupportsUsageInStreaming            bool   `json:"supports_usage_in_streaming" yaml:"supports_usage_in_streaming"`
	SupportsFinishReason                bool   `json:"supports_finish_reason" yaml:"supports_finish_reason"`
	SupportsStrictTools                 bool   `json:"supports_strict_tools" yaml:"supports_strict_tools"`
	RequiresNonNullAssistantContent     bool   `json:"requires_non_null_assistant_content" yaml:"requires_non_null_assistant_content"`
	RequiresToolResultName              bool   `json:"requires_tool_result_name" yaml:"requires_tool_result_name"`
	RequiresAssistantAfterToolResult    bool   `json:"requires_assistant_after_tool_result" yaml:"requires_assistant_after_tool_result"`
	RequiresReasoningContentOnAssistant bool   `json:"requires_reasoning_content_on_assistant" yaml:"requires_reasoning_content_on_assistant"`
	ThinkingFormat                      string `json:"thinking_format" yaml:"thinking_format"`
	PromptCacheKeyMode                  string `json:"prompt_cache_key_mode" yaml:"prompt_cache_key_mode"`
}
