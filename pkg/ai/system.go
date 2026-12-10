package ai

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
