package agent

import (
	"encoding/json"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// AgentEvent 是 Runner.Run 向调用方（如 pkg/session、CLI、SSE 服务端）推送的只读生命周期事件。
// 事件仅用于观察与持久化，不承载控制流或拦截决策。
type AgentEvent interface{ isAgentEvent() }

type (
	// AgentStartEvent 表示一次 Runner.Run 执行开始。
	AgentStartEvent struct{}

	// AgentEndEvent 表示一次 Runner.Run 执行结束，携带本轮新产生的全部对话消息。
	AgentEndEvent struct {
		NewMessages []ai.Message
	}

	// TurnStartEvent 表示单轮推理开始。
	TurnStartEvent struct {
		TurnIndex int
	}

	// TurnEndEvent 表示单轮助手回复与工具执行均已落定。
	TurnEndEvent struct {
		TurnIndex   int
		Assistant   *ai.AssistantMessage
		ToolResults []*ai.ToolResultMessage
	}

	// MessageStartEvent 表示一条消息开始进入本次运行流。
	MessageStartEvent struct {
		Message ai.Message
	}

	// MessageUpdateEvent 透传模型流式增量事件，供 UI 逐字渲染。
	MessageUpdateEvent struct {
		StreamEvent ai.StreamEvent
	}

	// MessageEndEvent 表示一条消息已完成产出，上层可在此事件节点追加持久化。
	MessageEndEvent struct {
		Message ai.Message
	}

	// ToolExecStartEvent 表示单个工具调用开始执行。
	ToolExecStartEvent struct {
		ToolCallID string
		ToolName   string
		Args       json.RawMessage
	}

	// ToolExecUpdateEvent 透传工具执行期间通过 OnUpdate 汇报的局部进度。
	ToolExecUpdateEvent struct {
		ToolCallID string
		ToolName   string
		Partial    ToolResult
	}

	// ToolExecEndEvent 表示单个工具调用结束，携带最终 ToolResult 与执行耗时。
	ToolExecEndEvent struct {
		ToolCallID string
		ToolName   string
		Result     ToolResult
		Duration   time.Duration
	}
)

func (AgentStartEvent) isAgentEvent()     {}
func (AgentEndEvent) isAgentEvent()       {}
func (TurnStartEvent) isAgentEvent()      {}
func (TurnEndEvent) isAgentEvent()        {}
func (MessageStartEvent) isAgentEvent()   {}
func (MessageUpdateEvent) isAgentEvent()  {}
func (MessageEndEvent) isAgentEvent()     {}
func (ToolExecStartEvent) isAgentEvent()  {}
func (ToolExecUpdateEvent) isAgentEvent() {}
func (ToolExecEndEvent) isAgentEvent()    {}
