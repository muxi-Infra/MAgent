// Package ai 定义全系统共用的模型层契约（消息、内容块、工具声明、模型描述等），
// 并将不同 Provider 的协议差异收口在这一层。
package ai

// 本文件承载消息与内容块类型定义

import (
	"encoding/json"
	"time"
)

// BlockType 是内容块的类型。
type BlockType string

// BlockTypeText 等是内容块的四种类型。
const (
	BlockTypeText     BlockType = "text"
	BlockTypeThinking BlockType = "thinking"
	BlockTypeImage    BlockType = "image"
	BlockTypeToolCall BlockType = "tool_call"
)

// Block 是消息内容的封闭接口，只有四种实现。
type Block interface {
	BlockType() BlockType
	isBlock()
}

// TextBlock 是文本块。
type TextBlock struct {
	Text          string `json:"text"`
	TextSignature string `json:"text_signature,omitempty"`
}

// ThinkingBlock 是思考块。
type ThinkingBlock struct {
	Thinking          string `json:"thinking"`
	ThinkingSignature string `json:"thinking_signature,omitempty"` // 供应商推理字段名或签名
	Redacted          bool   `json:"redacted,omitempty"`
}

// ImageBlock 是图片块。
type ImageBlock struct {
	Data     string `json:"data"`      // base64
	MIMEType string `json:"mime_type"` // 例如 "image/png"
}

// ToolCallBlock 是工具调用块。
type ToolCallBlock struct {
	ID               string          `json:"id"`
	Name             string          `json:"name"`
	Arguments        json.RawMessage `json:"arguments"`                 // JSON object
	ArgumentsError   string          `json:"arguments_error,omitempty"` // 流结束时非法 JSON 诊断，供校验层显式报错
	ThoughtSignature string          `json:"thought_signature,omitempty"`
}

// BlockType 返回块的类型。
func (TextBlock) BlockType() BlockType { return BlockTypeText }

// BlockType 返回块的类型。
func (ThinkingBlock) BlockType() BlockType { return BlockTypeThinking }

// BlockType 返回块的类型。
func (ImageBlock) BlockType() BlockType { return BlockTypeImage }

// BlockType 返回块的类型。
func (ToolCallBlock) BlockType() BlockType { return BlockTypeToolCall }

func (TextBlock) isBlock()     {}
func (ThinkingBlock) isBlock() {}
func (ImageBlock) isBlock()    {}
func (ToolCallBlock) isBlock() {}

// Role 是消息角色。
type Role string

// RoleUser 等是三种消息角色。
const (
	RoleUser       Role = "user"
	RoleAssistant  Role = "assistant"
	RoleToolResult Role = "tool_result"
)

// Message 是对话消息的封闭接口，只有三种实现。
type Message interface {
	Role() Role
	Timestamp() time.Time
	isMessage()
}

// UserMessage 是用户消息。
type UserMessage struct {
	Content []Block   `json:"content"`
	At      time.Time `json:"timestamp"`
}

// AssistantMessage 是模型回复，包含内容、用量与终止原因。
type AssistantMessage struct {
	Content       []Block       `json:"content"`
	API           APIKind       `json:"api"`
	Provider      string        `json:"provider"`
	Model         string        `json:"model"`
	ResponseModel string        `json:"response_model,omitempty"`
	ResponseID    string        `json:"response_id,omitempty"`
	ThinkingLevel ThinkingLevel `json:"thinking_level,omitempty"`
	Usage         Usage         `json:"usage"`
	StopReason    StopReason    `json:"stop_reason"`
	RawStopReason string        `json:"raw_stop_reason,omitempty"`
	ErrorMessage  string        `json:"error_message,omitempty"`
	Duration      Millis        `json:"duration_ms,omitempty"`
	At            time.Time     `json:"timestamp"`
}

// ToolResultMessage 是工具结果消息。
type ToolResultMessage struct {
	ToolCallID string          `json:"tool_call_id"`
	ToolName   string          `json:"tool_name"`
	Content    []Block         `json:"content"`
	Details    json.RawMessage `json:"details,omitempty"` // 供 UI/日志消费，不发给模型
	// StructuredContent 与 Usage 仅供程序化消费与持久化，Provider 适配器不应把它们发给模型。
	StructuredContent json.RawMessage `json:"structured_content,omitempty"`
	Usage             *Usage          `json:"usage,omitempty"`
	IsError           bool            `json:"is_error,omitempty"`
	Duration          Millis          `json:"duration_ms,omitempty"`
	At                time.Time       `json:"timestamp"`
}

// Role 返回消息角色。
func (*UserMessage) Role() Role { return RoleUser }

// Role 返回消息角色。
func (*AssistantMessage) Role() Role { return RoleAssistant }

// Role 返回消息角色。
func (*ToolResultMessage) Role() Role { return RoleToolResult }

// Timestamp 返回消息的创建时间。
func (m *UserMessage) Timestamp() time.Time { return m.At }

// Timestamp 返回消息的创建时间。
func (m *AssistantMessage) Timestamp() time.Time { return m.At }

// Timestamp 返回消息的创建时间。
func (m *ToolResultMessage) Timestamp() time.Time { return m.At }

func (*UserMessage) isMessage()       {}
func (*AssistantMessage) isMessage()  {}
func (*ToolResultMessage) isMessage() {}

// NewUserText 构造一条只含文本的用户消息。
func NewUserText(text string) *UserMessage {
	return &UserMessage{
		Content: []Block{TextBlock{Text: text}},
		At:      time.Now(),
	}
}
