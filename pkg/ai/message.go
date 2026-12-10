// Package ai 定义全系统共用的模型层契约（消息、内容块、工具声明、模型描述等），
// 并将不同 Provider 的协议差异收口在这一层。
package ai

// 本文件承载消息与内容块类型定义

import (
	"encoding/json"
	"time"
)

// 内容块类型
type BlockType string

const (
	BlockTypeText     BlockType = "text"
	BlockTypeThinking BlockType = "thinking"
	BlockTypeImage    BlockType = "image"
	BlockTypeToolCall BlockType = "toolCall"
)

type Block interface {
	BlockType() BlockType
	isBlock()
}

type TextBlock struct {
	Text          string `json:"text"`
	TextSignature string `json:"text_signature,omitempty"`
}

type ThinkingBlock struct {
	Thinking          string `json:"thinking"`
	ThinkingSignature string `json:"thinking_signature,omitempty"`
	Redacted          bool   `json:"redacted,omitempty"`
}

type ImageBlock struct {
	Data     string `json:"data"`
	MIMEType string `json:"mime_type"`
}

type ToolCallBlock struct {
	ID               string          `json:"id"`
	Name             string          `json:"name"`
	Arguments        json.RawMessage `json:"arguments"`
	ArgumentsError   string          `json:"arguments_error,omitempty"`
	ThoughtSignature string          `json:"thought_signature,omitempty"`
}

func (TextBlock) BlockType() BlockType     { return BlockTypeText }
func (ThinkingBlock) BlockType() BlockType { return BlockTypeThinking }
func (ImageBlock) BlockType() BlockType    { return BlockTypeImage }
func (ToolCallBlock) BlockType() BlockType { return BlockTypeToolCall }

func (TextBlock) isBlock()     {}
func (ThinkingBlock) isBlock() {}
func (ImageBlock) isBlock()    {}
func (ToolCallBlock) isBlock() {}

type Role string

const (
	RoleUser       Role = "user"
	RoleAssistant  Role = "assistant"
	RoleToolResult Role = "toolResult"
)

type Message interface {
	Role() Role
	Timestamp() time.Time
	isMessage()
}

type UserMessage struct {
	Content []Block   `json:"content"`
	At      time.Time `json:"timestamp"`
}

// 诊断信息放在这里了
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
	Duration      time.Duration `json:"duration_ms,omitempty"`
	At            time.Time     `json:"timestamp"`
}

type ToolResultMessage struct {
	ToolCallID string          `json:"tool_call_id"`
	ToolName   string          `json:"tool_name"`
	Content    []Block         `json:"content"`
	Details    json.RawMessage `json:"details,omitempty"`
	IsError    bool            `json:"is_error,omitempty"`
	Duration   time.Duration   `json:"duration_ms,omitempty"`
	At         time.Time       `json:"timestamp"`
}

func (*UserMessage) Role() Role       { return RoleUser }
func (*AssistantMessage) Role() Role  { return RoleAssistant }
func (*ToolResultMessage) Role() Role { return RoleToolResult }

func (m *UserMessage) Timestamp() time.Time       { return m.At }
func (m *AssistantMessage) Timestamp() time.Time  { return m.At }
func (m *ToolResultMessage) Timestamp() time.Time { return m.At }

func (*UserMessage) isMessage()       {}
func (*AssistantMessage) isMessage()  {}
func (*ToolResultMessage) isMessage() {}
