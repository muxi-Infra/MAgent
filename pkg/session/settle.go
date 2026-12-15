package session

import (
	"context"
	"errors"
	"slices"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// runAttempt 只在一次 agent.Run 内使用，恢复轮重新构建系统提示与传输配置。
type runAttempt struct {
	system   ai.SystemState
	recovery bool
	overflow bool
	steered  bool
}

func hasOverflow(m *ai.AssistantMessage) bool {
	return m != nil && slices.ContainsFunc(m.Diagnostics, func(d ai.Diagnostic) bool { return d.Overflow })
}

func (a runAttempt) canRetry(err *RunError) bool {
	var modelErr *ai.ModelsError
	return err.Kind == RunErrorModel && (a.overflow || errors.As(err.Cause, &modelErr) && modelErr.Retryable)
}

// settle 在同一次请求内完成恢复、压缩和队列排空。
func (s *Session) settle(r *sessionRun, in *Input) *RunError {
	input, err := s.prepareInput(r, in)
	if err != nil {
		return err
	}
	ctx := r.ctx
	attempts := 0
	recovery := false
	for {
		a := runAttempt{recovery: recovery}
		failure := s.runOnce(r, input, &a)
		input = nil
		if ctx.Err() != nil && (failure == nil || failure.Kind != RunErrorStorage) {
			failure = &RunError{Kind: RunErrorAborted, Cause: ctx.Err()}
		}
		if a.overflow && failure == nil {
			failure = &RunError{Kind: RunErrorModel, Message: "context overflow"}
		}
		if recovery {
			end := RetryEnd{Attempt: attempts}
			if failure != nil {
				end.Error = failure.Error()
			}
			s.emit(ctx, end)
		}
		if ctx.Err() != nil {
			return failure
		}
		if failure != nil {
			if attempts >= *s.opts.Retry.MaxRunRetries || !a.canRetry(failure) {
				return failure
			}
			if a.overflow {
				if s.opts.Compaction.Disabled {
					return failure
				}
				if _, err := s.compact(ctx, CompactionOverflow, a.system, s.opts.Compaction.CustomInstructions); err != nil {
					return &RunError{Kind: RunErrorCompaction, Cause: err}
				}
				if ctx.Err() != nil {
					return failure
				}
			}
			attempts++
			recovery = true
			s.emit(ctx, RetryStart{Attempt: attempts, Error: failure.Error()})
			continue
		}
		recovery = false
		reason, instructions := CompactionThreshold, s.opts.Compaction.CustomInstructions
		s.mu.Lock()
		if r.compact != nil {
			reason, instructions = CompactionManual, r.compact.CustomInstructions
			r.compact = nil
		}
		s.mu.Unlock()
		// 回答已完成，阈值及扩展请求的压缩失败只通过 CompactionEnd 通知。
		_, _ = s.compact(ctx, reason, a.system, instructions)

		// 与入队共用同一把锁，避免最后一次检查到 AgentSettled 之间接受却遗留消息。
		s.mu.Lock()
		queue := &s.steering
		if len(*queue) == 0 {
			queue = &s.followUp
		}
		if ctx.Err() != nil || len(*queue) == 0 {
			r.finishing = true
			s.mu.Unlock()
			return nil
		}
		queued := s.dequeueLocked(queue)
		msg, ok := s.transformQueuedInput(r, queued)
		if !ok {
			return &RunError{Kind: RunErrorTransform, Cause: ErrInvalidInput}
		}
		input = msg
	}
}

// prepareNextTurn 只在还有下一轮时预压缩，保持本次 Run 锁定的 System 不变。
func (s *Session) prepareNextTurn(ctx context.Context, a *runAttempt, turn agent.TurnSnapshot) (agent.NextTurnSnapshot, error) {
	s.mu.Lock()
	queued := len(s.steering)+len(s.followUp) > 0
	s.mu.Unlock()
	if !queued && !a.steered && len(turn.ToolResults) == 0 {
		return agent.NextTurnSnapshot{}, nil
	}
	result, err := s.compact(ctx, CompactionNextTurn, a.system, s.opts.Compaction.CustomInstructions)
	if err != nil || result.EntryID == "" {
		return agent.NextTurnSnapshot{}, ctx.Err()
	}
	history, err := s.transcriptAt(s.leafID)
	if err != nil {
		return agent.NextTurnSnapshot{}, err
	}
	return agent.NextTurnSnapshot{Context: &agent.AgentContext{System: a.system, Messages: history.Messages}}, nil
}
