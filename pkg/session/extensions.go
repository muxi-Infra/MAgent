package session

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"text/template"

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

type promptBuilder func(SystemPromptState) (SystemPrompt, error)

func (build promptBuilder) Build(ctx context.Context, state SystemPromptState) (SystemPrompt, error) {
	if err := ctx.Err(); err != nil {
		return SystemPrompt{}, err
	}
	return build(state)
}

// StaticSystemPrompt 构造返回固定文本的 SystemPromptBuilder。
func StaticSystemPrompt(text string) SystemPromptBuilder {
	return promptBuilder(func(SystemPromptState) (SystemPrompt, error) {
		return SystemPrompt{Text: text}, nil
	})
}

// TemplateSystemPrompt 使用 SystemPromptState 渲染 Go 文本模板，解析与执行错误由 Build 返回。
func TemplateSystemPrompt(tmpl string) SystemPromptBuilder {
	t, err := template.New("system").Option("missingkey=error").Parse(tmpl)
	return promptBuilder(func(state SystemPromptState) (SystemPrompt, error) {
		if err != nil {
			return SystemPrompt{}, err
		}
		var buf bytes.Buffer
		if err := t.Execute(&buf, state); err != nil {
			return SystemPrompt{}, err
		}
		return SystemPrompt{Text: buf.String()}, nil
	})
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
// 仅在初始化时同步注册，初始化后的注册不影响当前会话。
type Registrar interface {
	OnToolCall(fn func(ctx context.Context, ec ExtensionContext, ev ToolCallEvent) (ToolCallDecision, error))
	OnInput(fn func(ctx context.Context, ec ExtensionContext, ev InputEvent) (InputEvent, error))
	OnSystemPrompt(fn func(ctx context.Context, ec ExtensionContext, ev SystemPromptEvent) (SystemPromptEvent, error))
	OnContext(fn func(ctx context.Context, ec ExtensionContext, ev ContextEvent) (ContextEvent, error))
	OnToolResult(fn func(ctx context.Context, ec ExtensionContext, ev ToolResultEvent) (ToolResultEvent, error))
	OnAgentStart(fn func(ctx context.Context, ec ExtensionContext, ev StartEvent) error)
	OnEvent(fn func(ec ExtensionContext, ev Event))
}

// registrar 将依赖 session.Event 的回调留在门面层，避免 extensions 反向依赖。
type registrar struct {
	extensions.Registry
	events []func(ExtensionContext, Event)
}

func (r *registrar) OnEvent(fn func(ExtensionContext, Event)) {
	r.events = append(r.events, fn)
}

func (s *Session) notifyExtensions(event Event) {
	for i, fn := range s.extEvents {
		// 通知回调相互隔离，单个扩展 panic 不影响其余监听者。
		func() {
			defer func() {
				if recover() != nil {
					slog.Error("session: OnEvent panicked", "handler", i)
				}
			}()
			fn(s.extCtx, snapshotEvent(event))
		}()
	}
}

// Reason 和钩子返回的错误都可能进入模型上下文，内部故障统一使用固定文案。
var errToolAuthorization = errors.New("tool authorization failed")

// beforeToolCall 只将扩展放行的调用交给审批器，两个环节均不能改写已校验参数。
func (s *Session) beforeToolCall(ctx context.Context, call ToolCall) (decision agent.ToolCallDecision, err error) {
	blocked := agent.ToolCallDecision{Block: true, Reason: errToolAuthorization.Error()}
	hook := "OnToolCall"
	defer func() {
		if v := recover(); v != nil {
			slog.ErrorContext(ctx, "session: tool authorization panicked", "hook", hook, "panic_type", fmt.Sprintf("%T", v))
			decision, err = blocked, errToolAuthorization
		}
	}()
	d, err := s.ext.ToolCall(ctx, s.extCtx, ToolCallEvent{
		ToolCallID: call.ID, ToolName: call.Name, Arguments: call.Arguments,
	})
	if err != nil {
		blocked.Terminate = d.Terminate
		return blocked, errToolAuthorization
	}
	decision = agent.ToolCallDecision(d)
	if decision.Block || s.opts.Approver == nil {
		return decision, nil
	}
	hook = "Approver.Approve"
	approval, err := s.opts.Approver.Approve(ctx, ApprovalRequest{
		ToolCallID: call.ID, ToolName: call.Name, Arguments: bytes.Clone(call.Arguments),
	})
	if err != nil {
		slog.ErrorContext(ctx, "session: tool authorization failed", "hook", hook, "error", err)
		return blocked, errToolAuthorization
	}
	if !approval.Allow {
		decision.Block = true
		decision.Reason = approval.Reason
	}
	return decision, nil
}

// MessageRole 注册自定义 AgentMessage 角色与模型边界转换规则。
type MessageRole struct {
	Role    string
	New     func() agent.AgentMessage
	Convert func(agent.AgentMessage) []ai.Message
}
