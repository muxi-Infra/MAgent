package session

import (
	"encoding/json"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// Input 表示用户输入或干预消息的文本与图片载荷。
type Input struct {
	Text   string
	Images []ai.ImageContent
}

// Disposition 表示 Prompt / Continue / Steer / FollowUp 的受理结果。
type Disposition string

const (
	DispositionStarted Disposition = "started"
	DispositionQueued  Disposition = "queued"
)

// State 是 Session 对外暴露的只读运行时状态快照。
type State struct {
	SessionID        string
	Model            *ai.Model
	ThinkingLevel    ThinkingLevel
	Tools            []string
	LeafID           store.EntryID
	IsStreaming      bool
	StreamingMessage *ai.AssistantMessage
	PendingToolCalls []string
	ErrorMessage     string
}

// EventType 标识 Session 向订阅者广播的 21 种事件类型（9 种桥接事件 + 12 种产品事件）。
type EventType string

const (
	EventAgentStart          EventType = EventType(agent.EventAgentStart)
	EventTurnStart           EventType = EventType(agent.EventTurnStart)
	EventTurnEnd             EventType = EventType(agent.EventTurnEnd)
	EventMessageStart        EventType = EventType(agent.EventMessageStart)
	EventMessageUpdate       EventType = EventType(agent.EventMessageUpdate)
	EventMessageEnd          EventType = EventType(agent.EventMessageEnd)
	EventToolExecutionStart  EventType = EventType(agent.EventToolExecutionStart)
	EventToolExecutionUpdate EventType = EventType(agent.EventToolExecutionUpdate)
	EventToolExecutionEnd    EventType = EventType(agent.EventToolExecutionEnd)

	EventAgentSettled         EventType = "agent_settled"
	EventCompactionStart      EventType = "compaction_start"
	EventCompactionEnd        EventType = "compaction_end"
	EventToolOutputOffloaded  EventType = "tool_output_offloaded"
	EventContextPruned        EventType = "context_pruned"
	EventRetryStart           EventType = "retry_start"
	EventRetryEnd             EventType = "retry_end"
	EventQueueUpdate          EventType = "queue_update"
	EventLeafChanged          EventType = "leaf_changed"
	EventToolsChanged         EventType = "tools_changed"
	EventThinkingLevelChanged EventType = "thinking_level_changed"
	EventModelChanged         EventType = "model_changed"
)

// Event 是 Session 向调用方广播的统一生命周期与产品事件接口。
type Event interface {
	Type() EventType
	isEvent()
}

type (
	// Agent 桥接事件（9 种）
	AgentStart struct{}
	TurnStart  struct{ TurnIndex int }
	TurnEnd    struct {
		TurnIndex   int
		Message     *ai.AssistantMessage
		ToolResults []*ai.ToolResultMessage
	}
	MessageStart       struct{ Message agent.AgentMessage }
	MessageUpdate      struct{ Partial *ai.AssistantMessage }
	MessageEnd         struct{ Message agent.AgentMessage }
	ToolExecutionStart struct {
		ToolCallID string
		ToolName   string
		Arguments  json.RawMessage
	}
	ToolExecutionUpdate struct {
		ToolCallID string
		Partial    PartialResult
	}
	ToolExecutionEnd struct {
		ToolCallID string
		ToolName   string
		Result     ToolResult
	}

	// 会话层产品事件（12 种）
	AgentSettled    struct{ Err *RunError }
	CompactionStart struct {
		Reason       CompactionReason
		TokensBefore int
	}
	CompactionEnd struct {
		Reason                    CompactionReason
		TokensBefore, TokensAfter int
		Usage                     *ai.Usage
		Provider                  ai.ProviderID
		ModelID                   ai.ModelID
		Error                     string
	}
	ToolOutputOffloaded struct {
		ToolCallID    string
		ToolName      string
		OriginalChars int
		PreviewChars  int
		OffloadRef    string
	}
	ContextPruned struct {
		TokensBefore      int
		TokensAfter       int
		PrunedToolResults int
		PrunedToolCalls   int
	}
	RetryStart struct {
		Attempt int
		Error   string
	}
	RetryEnd struct {
		Attempt int
		Error   string
	}
	QueueUpdate          struct{ Steering, FollowUp int }
	LeafChanged          struct{ LeafID store.EntryID }
	ToolsChanged         struct{ Tools []string }
	ThinkingLevelChanged struct{ Level ThinkingLevel }
	ModelChanged         struct{ Model *ai.Model }
)

func (AgentStart) Type() EventType           { return EventAgentStart }
func (TurnStart) Type() EventType            { return EventTurnStart }
func (TurnEnd) Type() EventType              { return EventTurnEnd }
func (MessageStart) Type() EventType         { return EventMessageStart }
func (MessageUpdate) Type() EventType        { return EventMessageUpdate }
func (MessageEnd) Type() EventType           { return EventMessageEnd }
func (ToolExecutionStart) Type() EventType   { return EventToolExecutionStart }
func (ToolExecutionUpdate) Type() EventType  { return EventToolExecutionUpdate }
func (ToolExecutionEnd) Type() EventType     { return EventToolExecutionEnd }
func (AgentSettled) Type() EventType         { return EventAgentSettled }
func (CompactionStart) Type() EventType      { return EventCompactionStart }
func (CompactionEnd) Type() EventType        { return EventCompactionEnd }
func (ToolOutputOffloaded) Type() EventType  { return EventToolOutputOffloaded }
func (ContextPruned) Type() EventType        { return EventContextPruned }
func (RetryStart) Type() EventType           { return EventRetryStart }
func (RetryEnd) Type() EventType             { return EventRetryEnd }
func (QueueUpdate) Type() EventType          { return EventQueueUpdate }
func (LeafChanged) Type() EventType          { return EventLeafChanged }
func (ToolsChanged) Type() EventType         { return EventToolsChanged }
func (ThinkingLevelChanged) Type() EventType { return EventThinkingLevelChanged }
func (ModelChanged) Type() EventType         { return EventModelChanged }

func (AgentStart) isEvent()           {}
func (TurnStart) isEvent()            {}
func (TurnEnd) isEvent()              {}
func (MessageStart) isEvent()         {}
func (MessageUpdate) isEvent()        {}
func (MessageEnd) isEvent()           {}
func (ToolExecutionStart) isEvent()   {}
func (ToolExecutionUpdate) isEvent()  {}
func (ToolExecutionEnd) isEvent()     {}
func (AgentSettled) isEvent()         {}
func (CompactionStart) isEvent()      {}
func (CompactionEnd) isEvent()        {}
func (ToolOutputOffloaded) isEvent()  {}
func (ContextPruned) isEvent()        {}
func (RetryStart) isEvent()           {}
func (RetryEnd) isEvent()             {}
func (QueueUpdate) isEvent()          {}
func (LeafChanged) isEvent()          {}
func (ToolsChanged) isEvent()         {}
func (ThinkingLevelChanged) isEvent() {}
func (ModelChanged) isEvent()         {}
