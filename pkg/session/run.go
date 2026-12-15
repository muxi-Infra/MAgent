package session

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func inputMessage(in Input) agent.AgentMessage {
	m := &ai.UserMessage{Timestamp: time.Now()}
	if in.Text != "" {
		m.Content = append(m.Content, ai.TextContent{Text: in.Text})
	}
	for _, image := range in.Images {
		m.Content = append(m.Content, image.Clone())
	}
	return agent.WrapMessage(m)
}

func standardMessage(msg agent.AgentMessage) ai.Message {
	switch m := msg.(type) {
	case agent.StandardMessage:
		return m.Message
	case *agent.StandardMessage:
		if m != nil {
			return m.Message
		}
	}
	return nil
}

// execute 持有本次结算，AgentEnd 只结束内层 Run。
func (s *Session) execute(r *sessionRun, in *Input) {
	err := s.settle(r, in)
	s.mu.Lock()
	r.finishing = true
	if r.ctx.Err() != nil && (err == nil || err.Kind != RunErrorStorage) {
		err = &RunError{Kind: RunErrorAborted, Cause: r.ctx.Err()}
	}
	if err == nil || err.Kind != RunErrorStorage {
		s.uncommitted = nil
	}
	r.err = err
	cleared := r.clearedQueue
	s.mu.Unlock()

	if cleared {
		s.emit(r.ctx, QueueUpdate{})
	}
	if err != nil {
		message := err.Error()
		s.mu.Lock()
		s.state.ErrorMessage = message
		s.mu.Unlock()
	}
	s.emit(r.ctx, AgentSettled{Err: err})
	r.cancel()
	s.mu.Lock()
	s.lastErr, s.settling = err, nil
	// AgentSettled 回调中发起的压缩属于独立的空闲操作。
	if err == nil && r.compact != nil {
		s.startCompactLocked(*r.compact)
	}
	close(r.done)
	s.mu.Unlock()
}

func (s *Session) prepareInput(r *sessionRun, in *Input) (input agent.AgentMessage, failure *RunError) {
	ctx := r.ctx
	defer func() {
		if v := recover(); v != nil {
			failure = &RunError{Kind: RunErrorTransform, Message: fmt.Sprintf("session: callback panicked (%T)", v)}
		}
	}()
	if in != nil {
		ev := s.ext.Input(ctx, s.extCtx, InputEvent(*in))
		if !validInput(Input(ev)) {
			return nil, &RunError{Kind: RunErrorTransform, Cause: ErrInvalidInput}
		}
		input = inputMessage(Input(ev))
	}
	s.ext.AgentStart(ctx, s.extCtx, StartEvent{Prompt: in != nil})
	return input, nil
}

func (s *Session) runOnce(r *sessionRun, input agent.AgentMessage, a *runAttempt) (failure *RunError) {
	ctx := r.ctx
	kind := RunErrorSystemPrompt
	defer func() {
		if v := recover(); v != nil {
			failure = &RunError{Kind: kind, Message: fmt.Sprintf("session: callback panicked (%T)", v)}
		}
	}()
	if ctx.Err() != nil {
		return &RunError{Kind: RunErrorAborted, Cause: ctx.Err()}
	}
	if s.model == nil {
		return &RunError{Kind: RunErrorModel, Message: "session: model unavailable"}
	}
	system, err := s.buildSystem(ctx)
	if err != nil {
		return &RunError{Kind: kind, Cause: err}
	}
	a.system = system
	s.mu.Lock()
	s.systemPrompt = system.FullText()
	s.mu.Unlock()
	kind = RunErrorStorage
	history, err := s.transcriptAt(s.leafID)
	if err != nil {
		return &RunError{Kind: kind, Cause: err}
	}
	if !s.hasCommittedAssistant && len(s.uncommitted) == 0 {
		s.uncommitted = s.firstChanges(history)
	} else if len(s.uncommitted) > 0 {
		// 首轮重试时重放暂存消息，不再广播输入事件。
		pending, err := s.replayMessages(s.uncommitted)
		if err != nil {
			return &RunError{Kind: kind, Cause: err}
		}
		history.Messages = append(history.Messages, pending.Messages...)
	}
	if input != nil {
		history.Messages = append(history.Messages, input)
	}
	if ctx.Err() != nil {
		return &RunError{Kind: RunErrorAborted, Cause: ctx.Err()}
	}

	var storageErr error
	retries := *s.opts.Retry.MaxTransportRetries
	if a.recovery {
		retries = 0
	}
	defaults := cloneStreamDefaults(s.opts.StreamDefaults)
	defaults.SessionID = s.header.ID
	if s.opts.Retry != nil && s.opts.Retry.MaxTransportRetries != nil {
		retries = *s.opts.Retry.MaxTransportRetries
		if a.recovery {
			retries = 0
		}
		defaults.MaxTransportRetries = &retries
	}
	defaults.Env = maps.Clone(s.opts.ProviderEnv)
	toolTimeout := s.opts.ToolTimeout
	if toolTimeout < 0 {
		toolTimeout = 0
	}
	req := agent.RunRequest{
		Model: cloneModel(s.model), ThinkingLevel: s.thinkingLevel, Tools: slices.Clone(s.tools),
		System: system, Messages: history.Messages,
		StreamFn:             s.opts.Models.StreamSimple,
		StreamDefaults:       defaults,
		GetAPIKey:            s.opts.GetAPIKey,
		ToolExecution:        s.opts.ToolExecution,
		SteeringMode:         s.opts.SteeringMode,
		FollowUpMode:         s.opts.FollowUpMode,
		MaxTurns:             s.opts.MaxTurns,
		MaxToolCalls:         s.opts.MaxToolCalls,
		MaxParallel:          s.opts.MaxParallel,
		MaxRepeatedToolCalls: normalizedRepeatLimit(s.opts.MaxRepeatedToolCalls),
		ToolTimeout:          toolTimeout,
		ConvertToLlm:         s.roles.convertToLlm,
		TransformContext: func(ctx context.Context, msgs []agent.AgentMessage) ([]agent.AgentMessage, error) {
			ev := s.ext.Context(ctx, s.extCtx, ContextEvent{Messages: msgs})
			return ev.Messages, nil
		},
		BeforeToolCall: s.beforeToolCall,
		AfterToolCall:  s.afterToolCall,
		PollSteering: func() []agent.AgentMessage {
			msgs := s.poll(r, &s.steering)
			if len(msgs) > 0 {
				a.steered = true
			}
			return msgs
		},
		PrepareNextTurn: func(ctx context.Context, turn agent.TurnSnapshot) (agent.NextTurnSnapshot, error) {
			return s.prepareNextTurn(ctx, a, turn)
		},
		PollFollowUp: func() []agent.AgentMessage { return s.poll(r, &s.followUp) },
		OnEvent: func(_ context.Context, event agent.AgentEvent) error {
			switch e := event.(type) {
			case agent.TurnStart:
				a.steered = false
			case agent.MessageEnd:
				if m, ok := standardMessage(e.Message).(*ai.AssistantMessage); ok {
					a.overflow = hasOverflow(m)
				}
			}
			if storageErr == nil {
				storageErr = s.onAgentEvent(r, input, event)
			}
			return storageErr
		},
	}
	kind = RunErrorHook
	result, err := s.runAgent(ctx, req)
	if result.FinalAssistant != nil {
		a.overflow = hasOverflow(result.FinalAssistant)
	}
	if storageErr != nil {
		return &RunError{Kind: RunErrorStorage, Cause: storageErr}
	}
	if result.Aborted {
		return &RunError{Kind: RunErrorAborted, Cause: err}
	}
	if err != nil {
		var runErr *RunError
		if errors.As(err, &runErr) {
			return runErr
		}
		return &RunError{Kind: RunErrorModel, Cause: err}
	}
	return nil
}

// onAgentEvent 只将写入失败返回给 Agent。Agent 只为新增消息发事件，首条输入由 Session 补齐。
func (s *Session) onAgentEvent(r *sessionRun, input agent.AgentMessage, event agent.AgentEvent) error {
	ctx := r.ctx
	var msg agent.AgentMessage
	switch e := event.(type) {
	case agent.AgentStart:
		if !r.agentStarted {
			r.agentStarted = true
			s.emit(ctx, AgentStart{})
		}
		if input != nil {
			s.emit(ctx, MessageStart{Message: input})
			msg = input
		}
	case agent.AgentEnd:
		return nil
	case agent.TurnStart:
		s.emit(ctx, TurnStart(e))
	case agent.TurnEnd:
		e.Message = s.replyForEvent(ctx, e.Message)
		s.emit(ctx, TurnEnd(e))
	case agent.MessageStart:
		s.emit(ctx, MessageStart(e))
	case agent.MessageUpdate:
		s.emit(ctx, MessageUpdate(e))
	case agent.MessageEnd:
		msg = e.Message
	case agent.ToolExecutionStart:
		s.emit(ctx, ToolExecutionStart(e))
	case agent.ToolExecutionUpdate:
		s.emit(ctx, ToolExecutionUpdate(e))
	case agent.ToolExecutionEnd:
		s.emit(ctx, ToolExecutionEnd(e))
	}
	if msg != nil {
		if err := s.recordMessage(ctx, msg); err != nil {
			return err
		}
		if reply, ok := standardMessage(msg).(*ai.AssistantMessage); ok {
			msg = agent.WrapMessage(s.replyForEvent(ctx, reply))
		}
		s.emit(ctx, MessageEnd{Message: msg})
	}
	return nil
}

// replyForEvent 在提交前取消时仍配对发送结束事件，不能把未落盘的回复报告为成功。
func (s *Session) replyForEvent(ctx context.Context, reply *ai.AssistantMessage) *ai.AssistantMessage {
	if reply == nil || s.hasCommittedAssistant || ctx.Err() == nil || !validReply(reply.StopReason) {
		return reply
	}
	aborted := *reply
	aborted.StopReason, aborted.ErrorMessage = ai.StopReasonAborted, ctx.Err().Error()
	return &aborted
}

func (s *Session) buildSystem(ctx context.Context) (system ai.SystemState, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("session: system prompt callback panicked (%T)", v)
		}
	}()
	tools := make([]ai.Tool, len(s.tools))
	for i, t := range s.tools {
		tools[i] = t.Declaration()
	}
	tools = cloneDeclarations(tools)
	prompt, err := s.opts.SystemPromptBuilder.Build(ctx, SystemPromptState{
		SessionID: s.header.ID, Model: cloneModel(s.model), ThinkingLevel: s.thinkingLevel, Tools: cloneDeclarations(tools),
	})
	if err != nil {
		return ai.SystemState{}, err
	}
	ev := s.ext.SystemPrompt(ctx, s.extCtx, SystemPromptEvent(prompt))
	return ai.SystemState{Text: ev.Text, Sections: slices.Clone(ev.Sections), Tools: tools}, nil
}

func (s *Session) afterToolCall(ctx context.Context, call ToolCall, result ToolResult) (ToolResult, error) {
	ev := s.ext.ToolResult(ctx, s.extCtx, ToolResultEvent{
		ToolCallID: call.ID, ToolName: call.Name, Content: result.Content, Details: result.Details,
		StructuredContent: result.StructuredContent, Usage: result.Usage, IsError: result.IsError, Terminate: result.Terminate,
	})
	return ToolResult{Content: ev.Content, Details: ev.Details, StructuredContent: ev.StructuredContent,
		Usage: ev.Usage, IsError: ev.IsError, Terminate: ev.Terminate}, nil
}
