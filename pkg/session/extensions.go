package session

import (
	"context"
	"encoding/json"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/extensions"
)

// 将 pkg/session/extensions 载荷与能力视图别名导出，避免循环依赖。
type (
	ToolCallEvent     = extensions.ToolCallEvent
	ToolCallDecision  = extensions.ToolCallDecision
	ToolResultEvent   = extensions.ToolResultEvent
	InputEvent        = extensions.InputEvent
	SystemPromptEvent = extensions.SystemPromptEvent
	ContextEvent      = extensions.ContextEvent
	StartEvent        = extensions.StartEvent
	ExtensionContext  = extensions.ExtensionContext
)

// SystemPromptBuilder 在每次 run 启动前构建结构化系统提示词。
type SystemPromptBuilder interface {
	Build(ctx context.Context, state SystemPromptState) (SystemPrompt, error)
}

// SystemPrompt 表示结构化的系统提示词导言与有序分段。
type SystemPrompt struct {
	Text     string
	Sections []ai.PromptSection
}

// SystemPromptState 传递构建系统提示词所需的运行时上下文。
type SystemPromptState struct {
	SessionID     string
	Model         *ai.Model
	ThinkingLevel ThinkingLevel
	Tools         []ai.Tool
}

// StaticSystemPrompt 构造返回固定文本的 SystemPromptBuilder（暂未实现，保留 Schema 签名）。
func StaticSystemPrompt(text string) SystemPromptBuilder {
	return nil
}

// TemplateSystemPrompt 构造基于模板的 SystemPromptBuilder（暂未实现，保留 Schema 签名）。
func TemplateSystemPrompt(tmpl string) SystemPromptBuilder {
	return nil
}

// Approver 在扩展 OnToolCall 之后对高风险工具调用做 fail-closed 审批。
type Approver interface {
	Approve(ctx context.Context, req ApprovalRequest) (Approval, error)
}

// ApprovalRequest 封装已通过参数准备与 JSON Schema 校验的审批请求。
type ApprovalRequest struct {
	ToolCallID string
	ToolName   string
	Arguments  json.RawMessage
}

// Approval 表示审批器的放行或拒绝结果。
type Approval struct {
	Allow  bool
	Reason string
}

// Extension 是向 Session 注册生命周期与拦截钩子的扩展入口函数。
type Extension func(Registrar)

// Registrar 为扩展提供强类型的决策型、链式转换与通知订阅注册接口。
type Registrar interface {
	OnToolCall(fn func(ctx context.Context, ec ExtensionContext, ev ToolCallEvent) (ToolCallDecision, error))
	OnInput(fn func(ctx context.Context, ec ExtensionContext, ev InputEvent) (InputEvent, error))
	OnSystemPrompt(fn func(ctx context.Context, ec ExtensionContext, ev SystemPromptEvent) (SystemPromptEvent, error))
	OnContext(fn func(ctx context.Context, ec ExtensionContext, ev ContextEvent) (ContextEvent, error))
	OnToolResult(fn func(ctx context.Context, ec ExtensionContext, ev ToolResultEvent) (ToolResultEvent, error))
	OnAgentStart(fn func(ctx context.Context, ec ExtensionContext, ev StartEvent) error)
	OnEvent(fn func(ec ExtensionContext, ev Event))
}

// MessageRole 注册自定义 AgentMessage 角色与模型边界转换规则。
type MessageRole struct {
	Role    string
	New     func() agent.AgentMessage
	Convert func(agent.AgentMessage) []ai.Message
}
