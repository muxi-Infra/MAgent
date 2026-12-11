package extensions

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"slices"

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
// Details 和 StructuredContent 由业务方定义，扩展应返回替换值，避免原地修改。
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
// 标准消息和 SDK 内置消息按快照传递，业务自定义消息按只读对象使用。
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

type transform[T any] = func(context.Context, ExtensionContext, T) (T, error)

// Registry 按注册顺序派发扩展回调。会话初始化时注册，运行期间只读。
type Registry struct {
	toolCalls []func(context.Context, ExtensionContext, ToolCallEvent) (ToolCallDecision, error)
	inputs    []transform[InputEvent]
	prompts   []transform[SystemPromptEvent]
	contexts  []transform[ContextEvent]
	results   []transform[ToolResultEvent]
	starts    []func(context.Context, ExtensionContext, StartEvent) error
}

// OnToolCall 注册工具执行前的拦截回调。
func (r *Registry) OnToolCall(fn func(context.Context, ExtensionContext, ToolCallEvent) (ToolCallDecision, error)) {
	r.toolCalls = append(r.toolCalls, fn)
}

// OnInput 注册用户输入转换。
func (r *Registry) OnInput(fn transform[InputEvent]) {
	r.inputs = append(r.inputs, fn)
}

// OnSystemPrompt 注册系统提示词转换。
func (r *Registry) OnSystemPrompt(fn transform[SystemPromptEvent]) {
	r.prompts = append(r.prompts, fn)
}

// OnContext 注册消息列表转换。
func (r *Registry) OnContext(fn transform[ContextEvent]) {
	r.contexts = append(r.contexts, fn)
}

// OnToolResult 注册工具结果转换。
func (r *Registry) OnToolResult(fn transform[ToolResultEvent]) {
	r.results = append(r.results, fn)
}

// OnAgentStart 注册会话启动通知。
func (r *Registry) OnAgentStart(fn func(context.Context, ExtensionContext, StartEvent) error) {
	r.starts = append(r.starts, fn)
}

// ToolCall 在首个拦截或错误处停止，内部错误交给 Session 处理，不写入拒绝理由。
func (r *Registry) ToolCall(ctx context.Context, ec ExtensionContext, ev ToolCallEvent) (ToolCallDecision, error) {
	for i, fn := range r.toolCalls {
		input := ev
		input.Arguments = bytes.Clone(ev.Arguments)
		d, err := fn(ctx, ec, input)
		if err != nil {
			slog.ErrorContext(ctx, "session: extension failed", "hook", "OnToolCall", "handler", i, "error", err)
			return ToolCallDecision{Block: true, Terminate: d.Terminate}, err
		}
		if d.Block {
			return d, nil
		}
	}
	return ToolCallDecision{}, nil
}

// chain 跳过返回错误的处理器，panic 交由 Session 或 Agent 的运行边界处理。
func chain[T any](ctx context.Context, ec ExtensionContext, hook string, ev T, handlers []transform[T], clone func(T) T) T {
	for i, fn := range handlers {
		next, err := fn(ctx, ec, clone(ev))
		if err != nil {
			slog.ErrorContext(ctx, "session: extension failed", "hook", hook, "handler", i, "error", err)
			continue
		}
		ev = next
	}
	return ev
}

// Input 依次转换用户输入。
func (r *Registry) Input(ctx context.Context, ec ExtensionContext, ev InputEvent) InputEvent {
	return chain(ctx, ec, "OnInput", ev, r.inputs, func(v InputEvent) InputEvent {
		v.Images = slices.Clone(v.Images)
		for i := range v.Images {
			v.Images[i] = v.Images[i].Clone()
		}
		return v
	})
}

// SystemPrompt 依次转换系统导言与有序分段。
func (r *Registry) SystemPrompt(ctx context.Context, ec ExtensionContext, ev SystemPromptEvent) SystemPromptEvent {
	return chain(ctx, ec, "OnSystemPrompt", ev, r.prompts, func(v SystemPromptEvent) SystemPromptEvent {
		v.Sections = slices.Clone(v.Sections)
		return v
	})
}

// Context 仅转换消息列表，系统提示词由会话单独持有。
func (r *Registry) Context(ctx context.Context, ec ExtensionContext, ev ContextEvent) ContextEvent {
	return chain(ctx, ec, "OnContext", ev, r.contexts, func(v ContextEvent) ContextEvent {
		v.Messages = slices.Clone(v.Messages)
		for i, message := range v.Messages {
			v.Messages[i] = cloneAgentMessage(message)
		}
		return v
	})
}

// ToolResult 将每次成功返回的完整结果传给下一个扩展。
func (r *Registry) ToolResult(ctx context.Context, ec ExtensionContext, ev ToolResultEvent) ToolResultEvent {
	return chain(ctx, ec, "OnToolResult", ev, r.results, func(v ToolResultEvent) ToolResultEvent {
		v.Content = ai.CloneContents(v.Content)
		v.Usage = v.Usage.Clone()
		return v
	})
}

// AgentStart 隔离单个通知回调的错误和 panic。
func (r *Registry) AgentStart(ctx context.Context, ec ExtensionContext, ev StartEvent) {
	for i, fn := range r.starts {
		func() {
			defer func() {
				if recover() != nil {
					slog.ErrorContext(ctx, "session: OnAgentStart panicked", "handler", i)
				}
			}()
			if err := fn(ctx, ec, ev); err != nil {
				slog.ErrorContext(ctx, "session: extension failed", "hook", "OnAgentStart", "handler", i, "error", err)
			}
		}()
	}
}
