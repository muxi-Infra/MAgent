package ai

import (
	"context"
	"encoding/json"
	"strings"
)

// 本文件承载一次模型调用的上下文快照（RequestContext）与流选项（StreamOptions）

// SystemState 是当前请求的完整系统状态快照（导言 + 有序分段 + 当前运行时可用工具声明）。
type SystemState struct {
	Text     string          `json:"text"`
	Sections []PromptSection `json:"sections,omitempty"`
	Tools    []Tool          `json:"tools,omitempty"`
}

// FullText 按声明顺序将导言 Text 与非空 Sections 拼接为完整的系统提示词。
func (s SystemState) FullText() string {
	if len(s.Sections) == 0 {
		return s.Text
	}
	parts := make([]string, 0, 1+len(s.Sections))
	if t := strings.TrimSpace(s.Text); t != "" {
		parts = append(parts, s.Text)
	}
	for _, sec := range s.Sections {
		if strings.TrimSpace(sec.Text) != "" {
			parts = append(parts, sec.Text)
		}
	}
	return strings.Join(parts, "\n\n")
}

// RequestContext 是一次模型调用经过 ConvertToLlm 与 NormalizeContext 处理后真正发给 provider 的输入快照。
type RequestContext struct {
	System   SystemState `json:"system"`
	Messages []Message   `json:"messages"`
}

// ClientIdentity 描述调用方客户端身份，用于请求头与遥测归因。
type ClientIdentity struct {
	UserAgent   string            `json:"userAgent,omitempty"`
	Attribution map[string]string `json:"attribution,omitempty"`
}

// StreamOptions 是一次模型调用的可选控制参数与回调。
type StreamOptions struct {
	Ctx                   context.Context            `json:"-"` // nil = context.Background()
	APIKey                string                     `json:"-"` // 空 = 由 Models 凭据解析
	SessionID             string                     `json:"sessionId,omitempty"`
	Identity              ClientIdentity             `json:"identity,omitempty"`
	ThinkingLevel         ThinkingLevel              `json:"thinkingLevel,omitempty"` // 只被 StreamSimple 消费；"off" 或空表示关闭/不传
	ThinkingBudgets       map[ThinkingLevel]int      `json:"thinkingBudgets,omitempty"`
	Temperature           *float64                   `json:"temperature,omitempty"` // nil = 使用模型/provider 默认值
	MaxTokens             int                        `json:"maxTokens,omitempty"`   // 0 = 使用 Model.MaxTokens
	Transport             Transport                  `json:"transport,omitempty"`   // 空 = TransportAuto
	CacheRetention        CacheRetention             `json:"cacheRetention,omitempty"`
	SamplingParams        map[string]json.RawMessage `json:"samplingParams,omitempty"`
	Headers               map[string]*string         `json:"-"` // nil 值抑制同名默认请求头
	Env                   map[string]string          `json:"-"` // provider 级环境覆盖
	MaxRetryDelayMs       int                        `json:"maxRetryDelayMs,omitempty"`
	MaxTransportRetries   *int                       `json:"maxTransportRetries,omitempty"` // nil = 默认 2；*0 = 不重试
	OnPayload             func(json.RawMessage)      `json:"-"`
	OnResponse            func(json.RawMessage)      `json:"-"`
	OnProviderStreamEvent func(json.RawMessage)      `json:"-"`
}

// NormalizeContext 对系统状态与消息列表做防御性拷贝与契约规范化，
// 过滤掉 UserMessage / ToolResultMessage 中非 TextContent / ImageContent 的内容块。
func NormalizeContext(system SystemState, messages []Message) RequestContext {
	sys := SystemState{
		Text: system.Text,
	}
	if len(system.Sections) > 0 {
		sys.Sections = append([]PromptSection(nil), system.Sections...)
	}
	if len(system.Tools) > 0 {
		sys.Tools = append([]Tool(nil), system.Tools...)
	}

	out := make([]Message, 0, len(messages))
	for _, m := range messages {
		if m == nil {
			continue
		}
		switch msg := m.(type) {
		case *UserMessage:
			out = append(out, &UserMessage{
				Content:   filterUserOrToolContent(msg.Content),
				Timestamp: msg.Timestamp,
			})
		case *ToolResultMessage:
			out = append(out, &ToolResultMessage{
				ToolCallID: msg.ToolCallID,
				ToolName:   msg.ToolName,
				Content:    filterUserOrToolContent(msg.Content),
				Details:    msg.Details,
				Usage:      msg.Usage,
				IsError:    msg.IsError,
				Timestamp:  msg.Timestamp,
				Duration:   msg.Duration,
			})
		case *AssistantMessage:
			out = append(out, msg)
		}
	}

	return RequestContext{
		System:   sys,
		Messages: out,
	}
}

func filterUserOrToolContent(in []Content) []Content {
	if len(in) == 0 {
		return nil
	}
	out := make([]Content, 0, len(in))
	for _, c := range in {
		switch c.(type) {
		case TextContent, ImageContent:
			out = append(out, c)
		}
	}
	return out
}

// EstimateTokens 估算消息列表的本地 token 占用。
// 文本按 Schema 文档 §4.4 的规则估算：ASCII 4 字符/token，非 ASCII 1.5 字符/token；
// 每条消息加固定开销，图片按固定 token 估算，避免 base64 长度把结果放大。
func EstimateTokens(messages []Message) int {
	total := 0
	for _, m := range messages {
		switch v := m.(type) {
		case *UserMessage:
			if v == nil {
				continue
			}
			total += 4 + estimateContent(v.Content)
		case *AssistantMessage:
			if v == nil {
				continue
			}
			total += 4 + estimateContent(v.Content)
		case *ToolResultMessage:
			if v == nil {
				continue
			}
			total += 4 + estimateString(v.ToolName) + estimateContent(v.Content)
		}
	}
	return total
}

func estimateContent(blocks []Content) int {
	total := 0
	for _, b := range blocks {
		switch v := b.(type) {
		case TextContent:
			total += estimateString(v.Text)
		case ThinkingContent:
			total += estimateString(v.Thinking)
		case ImageContent:
			total += 85
		case ToolCall:
			total += 8 + estimateString(v.Name) + estimateString(string(v.Arguments))
		}
	}
	return total
}

func estimateString(s string) int {
	ascii, nonASCII := 0, 0
	for _, r := range s {
		if r < 0x80 {
			ascii++
		} else {
			nonASCII++
		}
	}
	// 与 Schema 文档 §4.4 一致：ASCII 4 字符/token，非 ASCII 1.5 字符/token。
	return (ascii+3)/4 + (nonASCII*2+2)/3
}
