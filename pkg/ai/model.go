package ai

import (
	"encoding/json"
	"time"
)

// 本文件承载 Model、Usage、StopReason

// APIKind 是协议类型，决定用哪个适配器。
type APIKind string

// APIOpenAICompletions 等是已定义的协议类型，对应适配器尚未实现。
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
	StopToolUse StopReason = "tool_use"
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

// CostRates 是四个方向的单价，单位为人民币元 / 1M tokens。
type CostRates struct {
	Input      float64 `json:"input" yaml:"input"`
	Output     float64 `json:"output" yaml:"output"`
	CacheRead  float64 `json:"cache_read" yaml:"cache_read"`
	CacheWrite float64 `json:"cache_write" yaml:"cache_write"`
}

// CostBreakdown 是这次调用的成本明细，单位为人民币元。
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
	Reasoning   int           `json:"reasoning,omitempty"` // Output 的子集
	TotalTokens int           `json:"total_tokens"`
	Cost        CostBreakdown `json:"cost"`
}

// ComputeCost 按每百万 token 单价计算本次调用的成本明细。
func (u Usage) ComputeCost(rates CostRates) CostBreakdown {
	const perMillion = 1_000_000.0
	input := float64(u.Input) / perMillion * rates.Input
	output := float64(u.Output) / perMillion * rates.Output
	cacheRead := float64(u.CacheRead) / perMillion * rates.CacheRead
	cacheWrite := float64(u.CacheWrite) / perMillion * rates.CacheWrite
	return CostBreakdown{
		Input:      input,
		Output:     output,
		CacheRead:  cacheRead,
		CacheWrite: cacheWrite,
		Total:      input + output + cacheRead + cacheWrite,
	}
}

// WithCost 返回填充好 Cost 明细的 Usage 副本；若 TotalTokens 为 0 则按各分项自动补齐。
func (u Usage) WithCost(rates CostRates) Usage {
	if u.TotalTokens == 0 {
		u.TotalTokens = u.Input + u.Output + u.CacheRead + u.CacheWrite
	}
	u.Cost = u.ComputeCost(rates)
	return u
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
	// ProviderOptions 是 Provider 私有配置，由对应适配器自行解码；YAML 配置需在装配层先转成 JSON。
	ProviderOptions json.RawMessage `json:"provider_options,omitempty"`
}
