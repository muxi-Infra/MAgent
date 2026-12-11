package agent

import (
	"errors"
	"slices"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// 回调即使失败也可能已被观察到，必须在调用之前登记事件，避免收尾重复交付。
type eventTracker struct {
	agentOpen, turnOpen bool
	messageOpen         bool
	message             AgentMessage
	partial             *ai.AssistantMessage
	turnAssistant       *ai.AssistantMessage // 本轮已经结束并登记的助手消息
	openTools           []ToolExecutionStart
	turnTools           map[string]bool // 本轮已经发出 ToolExecutionStart 的工具调用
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
		s.turnOpen, s.turnMessages = true, 0
		s.turnResults, s.partial, s.turnAssistant = nil, nil, nil
		s.turnTools = map[string]bool{}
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
		s.turnTools[e.ToolCallID] = true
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
			s.partial, s.turnAssistant = v, v
		}
	case *ai.ToolResultMessage:
		if s.turnOpen {
			s.turnResults = append(s.turnResults, v)
		}
	}
}

func (s *runState) closeOpenEvents(cause error) error {
	cause = primary(cause)
	var errs []error
	for len(s.openTools) > 0 {
		start := s.openTools[0]
		errs = append(errs, s.emit(ToolExecutionEnd{ToolCallID: start.ToolCallID, ToolName: start.ToolName, Result: toolFailure(cause.Error())}))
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
		errs = append(errs, s.emit(MessageEnd{Message: message}))
	case failed != nil && s.turnMessages == 0:
		// 本轮还没发出过任何消息事件，合成的错误 assistant 需要自己补齐一对。
		errs = append(errs, s.emit(MessageStart{Message: WrapMessage(failed)}), s.emit(MessageEnd{Message: WrapMessage(failed)}))
	}
	if failed != nil {
		errs = append(errs, s.closeToolResults(cause)...)
		if s.turnAssistant != nil {
			s.replaceAssistant(failed)
		}
		errs = append(errs, s.emit(TurnEnd{TurnIndex: s.index, Message: failed, ToolResults: s.turnResults}))
	}
	return errors.Join(errs...)
}

// closeToolResults 为本轮还没有结果消息的工具调用补发失败结果，
// 使转录里的每个 toolCall 都有对应结果；从未启动的调用同时补齐成对的工具事件。
func (s *runState) closeToolResults(cause error) []error {
	failure := toolFailure(cause.Error())
	var errs []error
	for _, call := range toolCalls(s.turnAssistant) {
		if slices.ContainsFunc(s.turnResults, func(m *ai.ToolResultMessage) bool { return m.ToolCallID == call.ID }) {
			continue
		}
		if !s.turnTools[call.ID] {
			errs = append(errs,
				s.emit(ToolExecutionStart{ToolCallID: call.ID, ToolName: call.Name, Arguments: call.Arguments}),
				s.emit(ToolExecutionEnd{ToolCallID: call.ID, ToolName: call.Name, Result: failure}))
		}
		m := WrapMessage(&ai.ToolResultMessage{ToolCallID: call.ID, ToolName: call.Name, Content: failure.Content, IsError: true, Timestamp: time.Now()})
		errs = append(errs, s.emit(MessageStart{Message: m}), s.emit(MessageEnd{Message: m}))
	}
	return errs
}

// replaceAssistant 让失败副本取代本轮已结束的助手消息，AddedMessages 与消息事件保持一一对应。
func (s *runState) replaceAssistant(failed *ai.AssistantMessage) {
	for i, msg := range s.result.AddedMessages {
		if standardMessage(msg) == ai.Message(s.turnAssistant) {
			s.result.AddedMessages[i] = WrapMessage(failed)
			break
		}
	}
	s.result.FinalAssistant, s.turnAssistant = failed, failed
}
