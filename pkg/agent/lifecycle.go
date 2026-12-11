package agent

import (
	"slices"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// 回调即使失败也可能已被观察到，必须在调用之前登记事件，避免收尾重复交付。
type eventTracker struct {
	agentOpen, turnOpen bool
	messageOpen         bool
	message             AgentMessage
	partial             *ai.AssistantMessage
	openTools           []ToolExecutionStart
	turnResults         []*ai.ToolResultMessage
	turnMessages        int
}

func (s *runState) emit(event AgentEvent) (err error) {
	switch e := event.(type) {
	case AgentStart:
		s.agentOpen = true
	case AgentEnd:
		s.agentOpen = false
	case TurnStart:
		s.turnOpen, s.turnResults, s.partial, s.turnMessages = true, nil, nil, 0
	case TurnEnd:
		s.turnOpen = false
	case MessageStart:
		s.messageOpen, s.message, s.turnMessages = true, e.Message, s.turnMessages+1
	case MessageUpdate:
		s.partial = e.Partial
	case MessageEnd:
		s.messageOpen, s.message = false, nil
		s.record(e.Message)
	case ToolExecutionStart:
		s.openTools = append(s.openTools, e)
	case ToolExecutionEnd:
		for i, start := range s.openTools {
			if start.ToolCallID == e.ToolCallID {
				s.openTools = slices.Delete(s.openTools, i, i+1)
				break
			}
		}
	}
	if s.req.OnEvent == nil {
		return nil
	}
	defer func() {
		if p := recover(); p != nil {
			if _, start := event.(AgentStart); start {
				s.agentOpen = false
			}
			err = panicCause(p)
		}
		if err != nil {
			err = &RunError{Kind: RunErrorListener, Cause: err}
		}
	}()
	return s.req.OnEvent(s.ctx, event)
}

func (s *runState) record(msg AgentMessage) {
	s.result.AddedMessages = append(s.result.AddedMessages, msg)
	switch v := standardMessage(msg).(type) {
	case *ai.AssistantMessage:
		s.result.FinalAssistant = v
		if s.turnOpen {
			s.partial = v
		}
	case *ai.ToolResultMessage:
		if s.turnOpen {
			s.turnResults = append(s.turnResults, v)
		}
	}
}

func (s *runState) closeOpenEvents(cause error) {
	for len(s.openTools) > 0 {
		start := s.openTools[0]
		_ = s.emit(ToolExecutionEnd{ToolCallID: start.ToolCallID, ToolName: start.ToolName, Result: toolFailure(cause.Error())})
	}
	var failed *ai.AssistantMessage
	if s.turnOpen {
		failed = &ai.AssistantMessage{}
		if s.partial != nil {
			*failed = *s.partial
		}
		failed.StopReason, failed.ErrorMessage = ai.StopReasonError, cause.Error()
	}
	switch {
	case s.messageOpen:
		message := s.message
		if _, ok := standardMessage(message).(*ai.AssistantMessage); ok && failed != nil {
			message = WrapMessage(failed)
		}
		_ = s.emit(MessageEnd{Message: message})
	case failed != nil && s.turnMessages == 0:
		// 本轮还没发出过任何消息事件，合成的错误 assistant 需要自己补齐一对。
		_ = s.emit(MessageStart{Message: WrapMessage(failed)})
		_ = s.emit(MessageEnd{Message: WrapMessage(failed)})
	}
	if failed != nil {
		if s.result.FinalAssistant != failed {
			s.record(WrapMessage(failed))
		}
		_ = s.emit(TurnEnd{TurnIndex: s.index, Message: failed, ToolResults: s.turnResults})
	}
}
