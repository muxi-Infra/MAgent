// Package ai 定义全系统共用的模型层契约（消息、内容块、工具声明、模型描述等），
// 并将不同 Provider 的协议差异收口在这一层。
package ai

// 本文件承载消息、内容块与 PromptSection 类型定义

import (
	"encoding/json"
	"time"
)

// ContentType 是内容块的类型。
type ContentType string

// ContentTypeText 等是内容块的四种类型。
const (
	ContentTypeText     ContentType = "text"
	ContentTypeThinking ContentType = "thinking"
	ContentTypeImage    ContentType = "image"
	ContentTypeToolCall ContentType = "toolCall"
)

// Content 是消息内容的封闭接口，只有四种实现。
type Content interface {
	Type() ContentType
	isContent()
}

// TextContent 是文本内容块。
type TextContent struct {
	Text      string `json:"text"`
	Signature string `json:"signature,omitempty"` // provider 回放签名，不参与展示
}

// ThinkingContent 是思考内容块。
type ThinkingContent struct {
	Thinking  string `json:"thinking"`
	Signature string `json:"signature,omitempty"`
	Redacted  bool   `json:"redacted,omitempty"` // 为 true 时 Signature 保存加密载荷
}

// ImageContent 是图片内容块。
type ImageContent struct {
	Data     []byte `json:"data"` // JSON 中编码为 base64
	MIMEType string `json:"mimeType"`
}

// ToolCall 是工具调用内容块。
type ToolCall struct {
	ID               string          `json:"id"`
	Name             string          `json:"name"`
	Arguments        json.RawMessage `json:"arguments"`                 // 模型原始参数，不保证是合法 JSON 对象；ArgumentsError 非空时不可用
	ArgumentsError   string          `json:"argumentsError,omitempty"`  // 非空时工具调用必须直接失败并把该错误交给模型
	Namespace        string          `json:"namespace,omitempty"`
	ThoughtSignature string          `json:"thoughtSignature,omitempty"`
}

// Type 返回内容块类型。
func (TextContent) Type() ContentType { return ContentTypeText }

// Type 返回内容块类型。
func (ThinkingContent) Type() ContentType { return ContentTypeThinking }

// Type 返回内容块类型。
func (ImageContent) Type() ContentType { return ContentTypeImage }

// Type 返回内容块类型。
func (ToolCall) Type() ContentType { return ContentTypeToolCall }

func (TextContent) isContent()     {}
func (ThinkingContent) isContent() {}
func (ImageContent) isContent()    {}
func (ToolCall) isContent()        {}

// PromptSection 是提示词分段（快照值类型，Text 为非指针 string）。
type PromptSection struct {
	Name string `json:"name"`
	Text string `json:"text"`
}

// Role 是消息角色。
type Role string

// RoleUser 等是三种消息角色。
const (
	RoleUser       Role = "user"
	RoleAssistant  Role = "assistant"
	RoleToolResult Role = "toolResult"
)

// Message 是对话消息的封闭接口，只有三种指针实现。
type Message interface {
	Role() Role
	isMessage()
}

// UserMessage 表示用户输入的消息。
// 契约只允许 TextContent / ImageContent；NormalizeContext 与 UnmarshalJSON 拒绝其余块。
type UserMessage struct {
	Content   []Content `json:"content"`
	Timestamp time.Time `json:"timestamp"`
}

// AssistantMessage 表示模型（LLM）返回的一条助手回复。
type AssistantMessage struct {
	Content       []Content     `json:"content"`
	API           API           `json:"api"`
	Provider      ProviderID    `json:"provider"`
	Model         ModelID       `json:"model"`
	ResponseModel string        `json:"responseModel,omitempty"`
	ResponseID    string        `json:"responseId,omitempty"`
	Usage         Usage         `json:"usage"`
	StopReason    StopReason    `json:"stopReason"`
	ErrorMessage  string        `json:"errorMessage,omitempty"`
	RawStopReason string        `json:"rawStopReason,omitempty"`
	Diagnostics   []Diagnostic  `json:"diagnostics,omitempty"`
	Timestamp     time.Time     `json:"timestamp"`
	Duration      time.Duration `json:"duration,omitempty"`
}

// ToolResultMessage 表示工具执行完成后返回给模型的“工具执行结果”消息。
// 契约只允许 TextContent / ImageContent；NormalizeContext 与 UnmarshalJSON 拒绝其余块。
type ToolResultMessage struct {
	ToolCallID string          `json:"toolCallId"`
	ToolName   string          `json:"toolName"`
	Content    []Content       `json:"content"`
	Details    json.RawMessage `json:"details,omitempty"` // 只给产品消费，不进模型上下文
	Usage      *Usage          `json:"usage,omitempty"`
	IsError    bool            `json:"isError,omitempty"`
	Timestamp  time.Time       `json:"timestamp"`
	Duration   time.Duration   `json:"duration,omitempty"`
}

// Role 返回消息角色。
func (*UserMessage) Role() Role { return RoleUser }

// Role 返回消息角色。
func (*AssistantMessage) Role() Role { return RoleAssistant }

// Role 返回消息角色。
func (*ToolResultMessage) Role() Role { return RoleToolResult }

func (*UserMessage) isMessage()       {}
func (*AssistantMessage) isMessage()  {}
func (*ToolResultMessage) isMessage() {}

// NewUserText 构造一条只含文本的用户消息。
func NewUserText(text string) *UserMessage {
	return &UserMessage{
		Content:   []Content{TextContent{Text: text}},
		Timestamp: time.Now(),
	}
}
