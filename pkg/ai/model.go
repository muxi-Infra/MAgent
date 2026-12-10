package ai

import (
	"encoding/json"
	"time"
)

// 本文件承载 Model、Usage、Diagnostic、StopReason 等核心基础类型

// API 是协议类型，决定路由到哪个 Translator。
type API string

// 已定义的协议类型常量。
const (
	APIOpenAICompletions API = "openai-completions"
	APIOpenAIResponses   API = "openai-responses"
	APIAnthropicMessages API = "anthropic-messages"
	APIGoogleGenAI       API = "google-generative-ai"
)

// ProviderID 是供应商标识。
type ProviderID string

// ModelID 是模型标识。
type ModelID string

// Modality 是模型支持的输入模态。
type Modality string

// ModalityText 等是输入模态常量。
const (
	ModalityText  Modality = "text"
	ModalityImage Modality = "image"
)

// ThinkingLevel 是统一的思考档位。
type ThinkingLevel string

// ThinkingOff 等是思考档位常量，由 StreamSimple/适配器落地成 provider 参数。
const (
	ThinkingOff     ThinkingLevel = "off"
	ThinkingMinimal ThinkingLevel = "minimal"
	ThinkingLow     ThinkingLevel = "low"
	ThinkingMedium  ThinkingLevel = "medium"
	ThinkingHigh    ThinkingLevel = "high"
	ThinkingXHigh   ThinkingLevel = "xhigh"
	ThinkingMax     ThinkingLevel = "max"
)

// Transport 是模型请求的传输协议。
type Transport string

// TransportSSE 等是传输协议常量。
const (
	TransportSSE       Transport = "sse"
	TransportWebSocket Transport = "websocket"
	TransportAuto      Transport = "auto"
)

// CacheRetention 是提示缓存的保留策略。
type CacheRetention string

// CacheRetentionNone 等是缓存保留策略常量。
const (
	CacheRetentionNone  CacheRetention = "none"
	CacheRetentionShort CacheRetention = "short"
	CacheRetentionLong  CacheRetention = "long"
)

// StopReason 是统一后的终止原因。
type StopReason string

// StopReasonPending 等是终止原因常量。
const (
	StopReasonPending StopReason = "pending" // 仅用于流开始前的内存占位，绝不出现在已完成消息或 DoneEvent / ErrorEvent 中
	StopReasonStop    StopReason = "stop"
	StopReasonLength  StopReason = "length"
	StopReasonToolUse StopReason = "toolUse"
	StopReasonError   StopReason = "error"
	StopReasonAborted StopReason = "aborted"
)

// Diagnostic 记录一次模型调用过程中的结构化诊断信息（如上下文溢出或重试次数）。
type Diagnostic struct {
	Code     string `json:"code"`
	Message  string `json:"message"`
	Overflow bool   `json:"overflow,omitempty"`
	Attempts int    `json:"attempts,omitempty"`
}

// UsageCost 是本次调用的成本明细，单位为人民币元。
type UsageCost struct {
	Input             float64 `json:"input"`
	Output            float64 `json:"output"`
	CacheRead         float64 `json:"cacheRead"`
	CacheWrite        float64 `json:"cacheWrite"`
	Total             float64 `json:"total"`
	TotalFromProvider bool    `json:"totalFromProvider,omitempty"`
}

// Usage 是一次调用的用量统计。
type Usage struct {
	Input      int       `json:"input"`
	Output     int       `json:"output"`
	CacheRead  int       `json:"cacheRead"`
	CacheWrite int       `json:"cacheWrite"`
	Reasoning  *int      `json:"reasoning,omitempty"` // Output 的子集；未报告时为 nil
	Total      int       `json:"total"`
	Cost       UsageCost `json:"cost"`
}

// ModelCostTier 是按输入 token 阈值分档的阶梯单价，单位为人民币元 / 1M tokens。
type ModelCostTier struct {
	InputTokensAbove int     `json:"inputTokensAbove" yaml:"inputTokensAbove"`
	Input            float64 `json:"input" yaml:"input"`
	Output           float64 `json:"output" yaml:"output"`
	CacheRead        float64 `json:"cacheRead" yaml:"cacheRead"`
	CacheWrite       float64 `json:"cacheWrite" yaml:"cacheWrite"`
}

// ModelCost 是四个方向的单价及可选阶梯定价，单位为人民币元 / 1M tokens。
type ModelCost struct {
	Input      float64         `json:"input" yaml:"input"`
	Output     float64         `json:"output" yaml:"output"`
	CacheRead  float64         `json:"cacheRead" yaml:"cacheRead"`
	CacheWrite float64         `json:"cacheWrite" yaml:"cacheWrite"`
	Tiers      []ModelCostTier `json:"tiers,omitempty" yaml:"tiers,omitempty"`
}

// ratesForInput 根据输入 token 数匹配适用的阶梯单价；无匹配阶梯时返回基础单价。
func (c ModelCost) ratesForInput(inputTokens int) (in, out, cacheRead, cacheWrite float64) {
	in, out, cacheRead, cacheWrite = c.Input, c.Output, c.CacheRead, c.CacheWrite
	bestThreshold := -1
	for _, tier := range c.Tiers {
		if inputTokens > tier.InputTokensAbove && tier.InputTokensAbove >= bestThreshold {
			bestThreshold = tier.InputTokensAbove
			in, out, cacheRead, cacheWrite = tier.Input, tier.Output, tier.CacheRead, tier.CacheWrite
		}
	}
	return in, out, cacheRead, cacheWrite
}

// ComputeCost 按每百万 token 单价（含阶梯定价）计算本次调用的成本明细。
func (u Usage) ComputeCost(cost ModelCost) UsageCost {
	const perMillion = 1_000_000.0
	rIn, rOut, rCacheRead, rCacheWrite := cost.ratesForInput(u.Input)
	input := float64(u.Input) / perMillion * rIn
	output := float64(u.Output) / perMillion * rOut
	cacheRead := float64(u.CacheRead) / perMillion * rCacheRead
	cacheWrite := float64(u.CacheWrite) / perMillion * rCacheWrite
	return UsageCost{
		Input:      input,
		Output:     output,
		CacheRead:  cacheRead,
		CacheWrite: cacheWrite,
		Total:      input + output + cacheRead + cacheWrite,
	}
}

// WithCost 返回填充好 Cost 明细的 Usage 副本；若 Total 为 0 则按各分项自动补齐。
func (u Usage) WithCost(cost ModelCost) Usage {
	if u.Total == 0 {
		u.Total = u.Input + u.Output + u.CacheRead + u.CacheWrite
	}
	u.Cost = u.ComputeCost(cost)
	return u
}

// ModelPromptCache 描述模型支持的提示缓存保留时长。
type ModelPromptCache struct {
	Short time.Duration `json:"short,omitempty" yaml:"short,omitempty"` // 零值 = 未知，不预热；JSON 中为纳秒
	Long  time.Duration `json:"long,omitempty" yaml:"long,omitempty"`
}

// BaseModel 是模型的基础描述字段。
type BaseModel struct {
	ID       ModelID           `json:"id" yaml:"id"`
	Name     string            `json:"name" yaml:"name"`
	API      API               `json:"api" yaml:"api"`
	Provider ProviderID        `json:"provider" yaml:"provider"`
	BaseURL  string            `json:"baseUrl" yaml:"baseUrl"`
	Headers  map[string]string `json:"headers,omitempty" yaml:"headers,omitempty"`
	Input    []Modality        `json:"input,omitempty" yaml:"input,omitempty"`
	Cost     ModelCost         `json:"cost" yaml:"cost"`
}

// Model 描述一个对话模型的能力、思考映射、缓存与采样配置。
type Model struct {
	BaseModel        `yaml:",inline"`
	ContextWindow    int                        `json:"contextWindow" yaml:"contextWindow"`
	MaxTokens        int                        `json:"maxTokens" yaml:"maxTokens"`
	Reasoning        bool                       `json:"reasoning" yaml:"reasoning"`
	ThinkingLevelMap map[ThinkingLevel]*string  `json:"thinkingLevelMap,omitempty" yaml:"thinkingLevelMap,omitempty"`
	PromptCache      ModelPromptCache           `json:"promptCache,omitempty" yaml:"promptCache,omitempty"`
	SamplingParams   map[string]json.RawMessage `json:"samplingParams,omitempty" yaml:"samplingParams,omitempty"`
}

// SupportsImage 判断模型是否声明支持图片输入。
func (m *Model) SupportsImage() bool {
	if m == nil {
		return false
	}
	for _, mod := range m.Input {
		if mod == ModalityImage {
			return true
		}
	}
	return false
}
