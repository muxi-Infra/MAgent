package agent

import (
	"context"
	"fmt"
	"slices"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type runState struct {
	ctx      context.Context
	req      RunRequest
	current  AgentContext
	model    *ai.Model
	thinking ai.ThinkingLevel
	index    int
	result   RunResult
	eventTracker
}

type turnOutcome struct {
	snapshot      TurnSnapshot
	action        TurnAction
	moreToolCalls bool
}

func newRunState(ctx context.Context, req RunRequest) *runState {
	req.Tools = slices.Clone(req.Tools)
	return &runState{
		ctx:      ctx,
		req:      req,
		model:    req.Model,
		thinking: req.ThinkingLevel,
		current: AgentContext{
			Messages: slices.Clone(req.Messages),
			Tools:    req.Tools,
			System:   cloneSystem(req.System),
		},
	}
}

func validTools(tools []Tool) (valid bool) {
	// 自定义工具的声明也可能不可用，此时运行尚未开始。
	defer func() {
		if recover() != nil {
			valid = false
		}
	}()
	names := make(map[string]bool, len(tools))
	for _, tool := range tools {
		if tool == nil {
			return false
		}
		name := tool.Declaration().Name
		if names[name] {
			return false
		}
		names[name] = true
	}
	return true
}

func cloneSystem(system ai.SystemState) ai.SystemState {
	system.Sections = slices.Clone(system.Sections)
	system.Tools = slices.Clone(system.Tools)
	return system
}

func poll(fn func() []AgentMessage) ([]AgentMessage, error) {
	if fn == nil {
		return nil, nil
	}
	return invoke(RunErrorQueue, func() ([]AgentMessage, error) { return fn(), nil })
}

func (s *runState) canceled() error {
	if err := s.ctx.Err(); err != nil {
		return &RunError{Kind: RunErrorAborted, Cause: fmt.Errorf("%w: %w", ErrAborted, err)}
	}
	return nil
}

func (s *runState) loop() error {
	if err := s.emit(AgentStart{}); err != nil {
		return err
	}
	pending, err := poll(s.req.PollSteering)
	if err != nil {
		return err
	}
	if err := s.deliver(pending, RunErrorQueue); err != nil {
		return err
	}

	for ; ; s.index++ {
		if err := s.canceled(); err != nil {
			return err
		}
		turn, err := s.runTurn()
		if err != nil {
			return err
		}
		if err := s.canceled(); err != nil {
			return err
		}
		if turn.action == TurnActionEnd {
			return nil
		}

		pending, err = poll(s.req.PollSteering)
		if err != nil {
			return err
		}
		if s.req.PrepareNextTurn != nil && s.ctx.Err() == nil {
			next, hookErr := invoke(RunErrorHook, func() (NextTurnSnapshot, error) {
				return s.req.PrepareNextTurn(s.ctx, turn.snapshot)
			})
			if hookErr != nil {
				// 检查点 B 已经出队的消息不能因后续钩子失败而丢失。
				_ = s.deliver(pending, RunErrorQueue)
				if err := s.canceled(); err != nil {
					return err
				}
				return hookErr
			}
			if err := s.apply(next); err != nil {
				return err
			}
		}
		// 检查点 C：仅在 B 未取到消息时再拉一次，避免 one-at-a-time 在一圈内交付两条。
		if len(pending) == 0 && s.ctx.Err() == nil {
			pending, err = poll(s.req.PollSteering)
			if err != nil {
				return err
			}
		}
		if err := s.deliver(pending, RunErrorQueue); err != nil {
			return err
		}
		if turn.moreToolCalls || len(pending) > 0 || turn.action == TurnActionContinue {
			continue
		}
		if err := s.canceled(); err != nil {
			return err
		}
		// 本轮有工具调用就不拉 followUp：只在无工具、无 steering、本要停下时才拉取。
		if len(turn.snapshot.ToolResults) > 0 {
			return nil
		}
		followUp, err := poll(s.req.PollFollowUp)
		if err != nil {
			return err
		}
		if len(followUp) == 0 {
			return s.canceled()
		}
		if err := s.deliver(followUp, RunErrorQueue); err != nil {
			return err
		}
	}
}

func (s *runState) apply(next NextTurnSnapshot) error {
	// Context 非 nil 即整体替换 System；Messages/Tools 为 nil 表示保持当前值，空切片表示清空。
	if c := next.Context; c != nil {
		s.current.System = cloneSystem(c.System)
		if c.Messages != nil {
			s.current.Messages = slices.Clone(c.Messages)
		}
		if c.Tools != nil {
			if !validTools(c.Tools) {
				return &RunError{Kind: RunErrorHook, Cause: ErrInvalidRequest}
			}
			s.current.Tools = slices.Clone(c.Tools)
		}
	}
	if next.Model != nil {
		s.model = next.Model
	}
	if next.ThinkingLevel != nil {
		s.thinking = *next.ThinkingLevel
	}
	return s.deliver(next.Messages, RunErrorHook)
}

func (s *runState) deliver(messages []AgentMessage, source RunErrorKind) error {
	for _, msg := range messages {
		if a, ok := standardMessage(msg).(*ai.AssistantMessage); ok && a != nil && a.StopReason == ai.StopReasonPending {
			return &RunError{Kind: source, Message: "cannot deliver a pending assistant message"}
		}
		if err := s.emit(MessageStart{Message: msg}); err != nil {
			return err
		}
		if err := s.emit(MessageEnd{Message: msg}); err != nil {
			return err
		}
		s.current.Messages = append(s.current.Messages, msg)
	}
	return nil
}

func (s *runState) runTurn() (turnOutcome, error) {
	turn := turnOutcome{snapshot: TurnSnapshot{TurnIndex: s.index}}
	if err := s.emit(TurnStart{TurnIndex: s.index}); err != nil {
		return turn, err
	}
	request, err := s.buildRequest()
	if err != nil {
		return turn, err
	}
	msg, streamErr := s.streamTurn(request)
	if msg == nil {
		return turn, streamErr
	}
	if err := s.emit(MessageEnd{Message: WrapMessage(msg)}); err != nil {
		return turn, err
	}
	turn.snapshot.Message = msg
	if streamErr == nil {
		streamErr = s.canceled()
	}
	if streamErr == nil {
		turn.snapshot.ToolResults, turn.moreToolCalls, err = s.runTools(msg)
		if err != nil {
			return turn, err
		}
	}
	if s.req.FinishTurn != nil {
		decision, err := invoke(RunErrorHook, func() (TurnDecision, error) {
			return s.req.FinishTurn(s.ctx, turn.snapshot)
		})
		// 硬退出路径也会调用 FinishTurn，但它的错误不得覆盖原始 RunError。
		if err != nil && streamErr == nil {
			return turn, err
		}
		turn.action = decision.Action
	}
	endErr := s.emit(TurnEnd{TurnIndex: s.index, Message: msg, ToolResults: s.turnResults})
	if streamErr != nil {
		return turn, streamErr
	}
	return turn, endErr
}

func (s *runState) runTools(msg *ai.AssistantMessage) ([]ToolResult, bool, error) {
	var calls []ai.ToolCall
	for _, content := range msg.Content {
		switch c := content.(type) {
		case ai.ToolCall:
			calls = append(calls, c)
		case *ai.ToolCall:
			if c != nil {
				calls = append(calls, *c)
			}
		}
	}
	truncated := len(calls) > 0 && msg.StopReason == ai.StopReasonLength
	// 被截断的 assistant 与合成结果不进入工作上下文，下一轮模型请求看不到。
	if !truncated {
		s.current.Messages = append(s.current.Messages, WrapMessage(msg))
	}
	if len(calls) == 0 {
		return nil, false, nil
	}
	var outcomes []toolOutcome
	var err error
	if truncated {
		outcomes, err = truncatedToolBatch(calls, s.emit)
	} else {
		outcomes, err = toolBatchRunner(s.ctx, s.current.Tools, calls, s.req.ToolExecution,
			s.req.MaxParallelToolCalls, s.req.BeforeToolCall, s.req.AfterToolCall, s.emit)
	}
	if err != nil {
		return nil, false, err
	}
	results := make([]ToolResult, 0, len(outcomes))
	more := false
	for _, outcome := range outcomes {
		results = append(results, outcome.Result)
		if !truncated {
			s.current.Messages = append(s.current.Messages, WrapMessage(outcome.Message))
			more = more || !outcome.Result.Terminate
		}
	}
	return results, more, nil
}
