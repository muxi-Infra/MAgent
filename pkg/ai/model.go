package ai

import (
	"encoding/json"
	"time"
)

// 本文件承载 Model、Usage、StopReason

// APIKind 是协议类型，决定用哪个适配器。
type APIKind string

// APIOpenAICompletions 等是已支持的协议类型。
const (
	APIOpenAICompletions APIKind = "openai-completions"
	APIOpenAIResponses   APIKind = "openai-responses"
	APIAnthropicMessages APIKind = "anthropic-messages"
	APIGoogleGenAI       APIKind = "google-generative-ai"
)

// ThinkingLevel 是统一的思考档位。
type ThinkingLevel string

// ThinkingOff 等是思考档位，由适配器落地成 provider 参数。
const (
	ThinkingOff     ThinkingLevel = "off"
	ThinkingMinimal ThinkingLevel = "minimal"
	ThinkingLow     ThinkingLevel = "low"
	ThinkingMedium  ThinkingLevel = "medium"
	ThinkingHigh    ThinkingLevel = "high"
)

// StopReason 是统一后的终止原因。
type StopReason string

// StopNormal 等是终止原因。
const (
	StopNormal  StopReason = "stop"
	StopLength  StopReason = "length"
	StopToolUse StopReason = "toolUse"
	StopAborted StopReason = "aborted"
	StopError   StopReason = "error"
)

// Millis 是以毫秒为单位的时长，time.Duration默认是纳秒，这里转换为毫秒。
type Millis time.Duration

// MarshalJSON 实现 json.Marshaler，输出整数毫秒。
func (m Millis) MarshalJSON() ([]byte, error) {
	return json.Marshal(int64(time.Duration(m) / time.Millisecond))
}

// UnmarshalJSON 实现 json.Unmarshaler，读取整数毫秒。
func (m *Millis) UnmarshalJSON(data []byte) error {
	var v int64
	if err := json.Unmarshal(data, &v); err != nil {
		return err
	}
	*m = Millis(time.Duration(v) * time.Millisecond)
	return nil
}

// CostRates 是四个方向的单价。
type CostRates struct {
	Input      float64 `json:"input" yaml:"input"`
	Output     float64 `json:"output" yaml:"output"`
	CacheRead  float64 `json:"cache_read" yaml:"cache_read"`
	CacheWrite float64 `json:"cache_write" yaml:"cache_write"`
}

// CostBreakdown 是这次调用的成本明细。
type CostBreakdown struct {
	Input      float64 `json:"input"`
	Output     float64 `json:"output"`
	CacheRead  float64 `json:"cache_read"`
	CacheWrite float64 `json:"cache_write"`
	Total      float64 `json:"total"`
}

// Usage 是一次调用的用量统计。
type Usage struct {
	Input       int           `json:"input"`
	Output      int           `json:"output"`
	CacheRead   int           `json:"cache_read"`
	CacheWrite  int           `json:"cache_write"`
	Reasoning   int           `json:"reasoning,omitempty"`
	TotalTokens int           `json:"total_tokens"`
	Cost        CostBreakdown `json:"cost"`
}

// ModelSpec 描述一个模型的能力和价格。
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

// OpenAICompat 是 OpenAI 兼容端点的方言开关。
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
