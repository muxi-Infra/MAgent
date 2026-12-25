package agent

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

var (
	ErrInvalidRequest = errors.New("agent: invalid request")
	ErrAborted        = errors.New("agent: aborted")
)

// AgentMessage 是 Agent 转录中的开放消息接口，支持标准 ai.Message 与业务自定义消息共存。
type AgentMessage interface {
	AgentRole() string
}

// StandardMessage 将模型层标准 ai.Message 显式适配为 AgentMessage。
type StandardMessage struct {
	Message ai.Message
}

// AgentRole 返回底层模型消息的角色标识。
func (m StandardMessage) AgentRole() string {
	if m.Message == nil {
		return ""
	}
	return string(m.Message.Role())
}

// WrapMessage 将模型层消息适配为 AgentMessage。
func WrapMessage(m ai.Message) AgentMessage {
	if m == nil {
		return nil
	}
	return StandardMessage{Message: m}
}

// standardMessage 取出 StandardMessage 包装的模型层消息；自定义消息或 nil 包装返回 nil。
func standardMessage(msg AgentMessage) ai.Message {
	switch v := msg.(type) {
	case StandardMessage:
		return v.Message
	case *StandardMessage:
		if v != nil {
			return v.Message
		}
	}
	return nil
}

// AgentContext 表示单次 run 内部的局部上下文快照，仅在 loop 内流转。
type AgentContext struct {
	System   ai.SystemState
	Messages []AgentMessage
	Tools    []Tool
}

// ToolExecutionMode 定义同批次工具调用的执行方式。
type ToolExecutionMode string

const (
	// ExecParallel 允许批内工具并发执行（默认）。
	ExecParallel ToolExecutionMode = "parallel"
	// ExecSequential 要求批内工具按声明顺序串行执行。
	ExecSequential ToolExecutionMode = "sequential"
)

// QueueMode 定义从 steering / followUp 队列取消息的消费模式。
type QueueMode string

const (
	// QueueAll 一次性取出当前队列中的全部消息。
	QueueAll QueueMode = "all"
	// QueueOneAtATime 每次只取出队首一条消息（零值即默认）。
	QueueOneAtATime QueueMode = "one-at-a-time"
)

// ToolCallDecision 表示 BeforeToolCall 钩子的拦截决策，零值表示放行。
type ToolCallDecision struct {
	Block     bool // true = 阻止执行，Reason 成为错误结果文本
	Reason    string
	Terminate bool
}

// RequestSnapshot 在每次模型请求前预填充当前运行时参数，仅对当次请求生效。
type RequestSnapshot struct {
	Model          *ai.Model
	ThinkingLevel  ai.ThinkingLevel
	Temperature    *float64
	MaxTokens      int
	CacheRetention ai.CacheRetention
	SamplingParams map[string]json.RawMessage
}

// TurnSnapshot 封装本轮助手回复与工具执行结果，供 FinishTurn / PrepareNextTurn 消费。
type TurnSnapshot struct {
	TurnIndex          int
	Message            *ai.AssistantMessage
	ToolResults        []ToolResult
	HasPendingSteering bool
}

// NextTurnSnapshot 允许 PrepareNextTurn 替换下一轮上下文、模型、思考级别并追加消息。
// 可选替换字段使用指针：nil 表示保持当前值不变，避免 Go 零值与“清空”混淆。
// Context.System 会被忽略：单次 Run 内 System 保持为 RunRequest.System。
type NextTurnSnapshot struct {
	Context       *AgentContext
	Model         *ai.Model
	ThinkingLevel *ai.ThinkingLevel
	Messages      []AgentMessage
}

// TurnAction 表示 FinishTurn 返回的控制流动作。
type TurnAction string

const (
	// TurnActionContinue 在没有其他待处理请求时再发起一次仅带当前上下文的请求。
	TurnActionContinue TurnAction = "continue"
	// TurnActionEnd 直接结束本次 run。
	TurnActionEnd TurnAction = "end"
)

// TurnDecision 表示 FinishTurn 的决策结果。
type TurnDecision struct {
	Action TurnAction
}

// RunErrorKind 分类一次 run 失败的根因边界。
type RunErrorKind string

const (
	RunErrorModel     RunErrorKind = "model"
	RunErrorAborted   RunErrorKind = "aborted"
	RunErrorListener  RunErrorKind = "listener"
	RunErrorHook      RunErrorKind = "hook"
	RunErrorTransform RunErrorKind = "transform"
	RunErrorAuth      RunErrorKind = "auth"  // GetAPIKey 返回错误或 panic。
	RunErrorQueue     RunErrorKind = "queue" // PollSteering 或 PollFollowUp 发生 panic。
	RunErrorLimit     RunErrorKind = "limit" // 超过 MaxTurns / MaxToolCalls / MaxRepeatedToolCalls 护栏。
)

// RunError 是 Agent 层对外暴露的结构化运行错误。
type RunError struct {
	Kind    RunErrorKind
	Message string
	Cause   error
}

// Error 返回带错误分类前缀的错误描述。
func (e *RunError) Error() string {
	if e == nil {
		return "<nil>"
	}
	if e.Message != "" && e.Cause != nil {
		return fmt.Sprintf("agent (%s): %s: %v", e.Kind, e.Message, e.Cause)
	}
	if e.Message != "" {
		return fmt.Sprintf("agent (%s): %s", e.Kind, e.Message)
	}
	if e.Cause != nil {
		return fmt.Sprintf("agent (%s): %v", e.Kind, e.Cause)
	}
	return fmt.Sprintf("agent (%s)", e.Kind)
}

// Unwrap 返回底层原因错误以便 errors.Is / errors.As 解包。
func (e *RunError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}
