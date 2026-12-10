package ai

// 本文件承载一次模型调用的输入

// ToolChoice 是工具选择策略。
type ToolChoice string

// ToolChoiceAuto 等是工具选择策略的合法取值。
const (
	ToolChoiceAuto ToolChoice = "auto"
	ToolChoiceNone ToolChoice = "none"
)

// CacheRetention 是提示缓存的保留策略。
type CacheRetention string

// CacheRetentionNone 等是缓存保留策略的合法取值。
const (
	CacheRetentionNone  CacheRetention = "none"
	CacheRetentionShort CacheRetention = "short"
	CacheRetentionLong  CacheRetention = "long"
)

// Request 是一次模型调用的完整输入。
// System 和 Tools 显式分离，消息流里只放三类对话消息。
type Request struct {
	Model          ModelSpec
	System         string
	Tools          []ToolDecl
	Messages       []Message
	APIKey         string            `json:"-"`
	Headers        map[string]string `json:"-"`
	Temperature    *float64
	MaxTokens      *int
	Thinking       ThinkingLevel
	ToolChoice     ToolChoice
	SessionID      string // 供支持 Prompt Cache Key / 会话亲和的端点使用
	CacheRetention CacheRetention
	SamplingParams map[string]any // 透传 top_p 等额外采样参数
}
