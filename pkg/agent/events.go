package agent

import (
	"encoding/json"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// AgentEventType 标识 Agent 向会话层广播的 10 种固定生命周期事件类型。
type AgentEventType string

const (
	EventAgentStart          AgentEventType = "agent_start"
	EventAgentEnd            AgentEventType = "agent_end"
	EventTurnStart           AgentEventType = "turn_start"
	EventTurnEnd             AgentEventType = "turn_end"
	EventMessageStart        AgentEventType = "message_start"
	EventMessageUpdate       AgentEventType = "message_update"
	EventMessageEnd          AgentEventType = "message_end"
	EventToolExecutionStart  AgentEventType = "tool_execution_start"
	EventToolExecutionUpdate AgentEventType = "tool_execution_update"
	EventToolExecutionEnd    AgentEventType = "tool_execution_end"
)

// AgentEvent 是 Agent 通过 RunRequest.OnEvent 向调用方透出的只读生命周期事件。
type AgentEvent interface {
	Type() AgentEventType
	isAgentEvent()
}

type (
	// AgentStart 表示一次 run 开始。
	AgentStart struct{}

	// AgentEnd 表示一次 run 结束，携带本次 Run 新产生的消息切片（不含调用前已有的历史上下文）。
	AgentEnd struct {
		Messages []AgentMessage
	}

	// TurnStart 表示单轮推理开始。
	TurnStart struct {
		TurnIndex int
	}

	// TurnEnd 表示单轮助手回复与工具结果均已落定。
	TurnEnd struct {
		TurnIndex   int
		Message     *ai.AssistantMessage
		ToolResults []*ai.ToolResultMessage
	}

	// MessageStart 表示一条消息开始进入本次运行流。
	MessageStart struct {
		Message AgentMessage
	}

	// MessageUpdate 携带截至当前为止的完整助手消息快照，供消费方整体替换显示。
	MessageUpdate struct {
		Partial *ai.AssistantMessage
	}

	// MessageEnd 表示一条消息已完成产出，上层可在此事件节点持久化。
	MessageEnd struct {
		Message AgentMessage
	}

	// ToolExecutionStart 表示单个工具调用开始执行（携带模型原始未校验参数）。
	ToolExecutionStart struct {
		ToolCallID string
		ToolName   string
		Arguments  json.RawMessage
	}

	// ToolExecutionUpdate 透传工具执行期间通过 onUpdate 汇报的局部进度。
	ToolExecutionUpdate struct {
		ToolCallID string
		Partial    PartialResult
	}

	// ToolExecutionEnd 表示单个工具调用结束。
	ToolExecutionEnd struct {
		ToolCallID string
		ToolName   string
		Result     ToolResult
	}
)

func (AgentStart) Type() AgentEventType          { return EventAgentStart }
func (AgentEnd) Type() AgentEventType            { return EventAgentEnd }
func (TurnStart) Type() AgentEventType           { return EventTurnStart }
func (TurnEnd) Type() AgentEventType             { return EventTurnEnd }
func (MessageStart) Type() AgentEventType        { return EventMessageStart }
func (MessageUpdate) Type() AgentEventType       { return EventMessageUpdate }
func (MessageEnd) Type() AgentEventType          { return EventMessageEnd }
func (ToolExecutionStart) Type() AgentEventType  { return EventToolExecutionStart }
func (ToolExecutionUpdate) Type() AgentEventType { return EventToolExecutionUpdate }
func (ToolExecutionEnd) Type() AgentEventType    { return EventToolExecutionEnd }

func (AgentStart) isAgentEvent()          {}
func (AgentEnd) isAgentEvent()            {}
func (TurnStart) isAgentEvent()           {}
func (TurnEnd) isAgentEvent()             {}
func (MessageStart) isAgentEvent()        {}
func (MessageUpdate) isAgentEvent()       {}
func (MessageEnd) isAgentEvent()          {}
func (ToolExecutionStart) isAgentEvent()  {}
func (ToolExecutionUpdate) isAgentEvent() {}
func (ToolExecutionEnd) isAgentEvent()    {}
