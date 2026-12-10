package ai

// Request 是一次模型调用的完整输入。
// System 和 Tools 显式分离，消息流里只放三类对话消息。
type Request struct {
	Model          ModelSpec
	System         string
	Tools          []ToolDecl
	Messages       []Message
	APIKey         string
	Headers        map[string]string
	Temperature    *float64
	MaxTokens      *int
	Thinking       ThinkingLevel
	ToolChoice     string
	SessionID      string
	CacheRetention string
	SamplingParams map[string]any
}
