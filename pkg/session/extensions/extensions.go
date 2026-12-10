package extensions

import (
	"context"
	"encoding/json"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// ToolCallEvent 承载扩展 OnToolCall 钩子的调用入参。
type ToolCallEvent struct {
	ToolCallID string
	ToolName   string
	Arguments  json.RawMessage
}

// ToolCallDecision 表示扩展 OnToolCall 返回的拦截决策。
type ToolCallDecision struct {
	Block     bool
	Reason    string
	Terminate bool
}

// ToolResultEvent 承载扩展 OnToolResult 钩子的工具输出载荷。
type ToolResultEvent struct {
	ToolCallID        string
	ToolName          string
	Content           []ai.Content
	Details           any
	StructuredContent any
	Usage             *ai.Usage
	IsError           bool
	Terminate         bool
}

// InputEvent 承载扩展 OnInput 钩子的用户输入载荷。
type InputEvent struct {
	Text   string
	Images []ai.ImageContent
}

// SystemPromptEvent 承载扩展 OnSystemPrompt 钩子的系统提示词载荷。
type SystemPromptEvent struct {
	Text     string
	Sections []ai.PromptSection
}

// ContextEvent 承载扩展 OnContext 钩子的消息列表（不触碰头部 System）。
type ContextEvent struct {
	Messages []agent.AgentMessage
}

// StartEvent 承载扩展 OnAgentStart 钩子的启动类型标识。
type StartEvent struct {
	Prompt bool
}

// ExtensionContext 为扩展提供受限的只读状态视图与入队/异步交互能力。
type ExtensionContext interface {
	SessionID() string
	Model() *ai.Model
	ThinkingLevel() ai.ThinkingLevel
	GetSystemPrompt() string
	IsIdle() bool
	ActivePath(ctx context.Context) (store.Entries, error)

	SendSteer(text string, images ...ai.ImageContent) error
	SendFollowUp(text string, images ...ai.ImageContent) error
	RequestAbort()
	RequestCompact(customInstructions string)

	Select(ctx context.Context, title string, options []string) (int, error)
	Confirm(ctx context.Context, title, message string) (bool, error)
	PromptInput(ctx context.Context, title, placeholder string) (string, error)
	Notify(level, message string)
}

// Registry 维护已注册的扩展回调集合。
type Registry struct{}
