package session

import (
	"context"
	"errors"
	"slices"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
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
	lastOverflowAfter := -1
	for {
		s.applyPendingTools(ctx)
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
				compactRes, err := s.compactor.Compact(ctx, CompactionOverflow, a.system, s.opts.Compaction.CustomInstructions)
				if err != nil {
					if errors.Is(err, ErrInvalidState) {
						return failure
					}
					return &RunError{Kind: RunErrorCompaction, Cause: err}
				}
				// 防抖动保护：若连续溢出压缩后体积仍未降至阈值以下且无实质缩减，中止重试。
				if model := s.history.Model(); model != nil && model.ContextWindow > 0 &&
					compaction.ShouldCompact(compactRes.TokensAfter, model.ContextWindow, s.opts.Compaction.ReserveTokens) &&
					lastOverflowAfter >= 0 && compactRes.TokensAfter >= lastOverflowAfter {
					return &RunError{Kind: RunErrorCompaction, Message: "compaction thrashing: context remains over limit"}
				}
				lastOverflowAfter = compactRes.TokensAfter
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
		if manual := s.life.TakeManualCompact(r); manual != nil {
			reason, instructions = CompactionManual, manual.CustomInstructions
		}
		// 回答已完成，阈值及扩展请求的压缩失败只通过 CompactionEnd 通知。
		_, _ = s.compactor.Compact(ctx, reason, a.system, instructions)

		// 与入队共用同一把锁，避免最后一次检查到 AgentSettled 之间接受却遗留消息。
		queued, notice, ok := s.life.TryDequeueForSettle(r, s.queue)
		if !ok {
			return nil
		}
		s.events.EmitQueueUpdate(ctx, notice)
		msg, ok := s.transformQueuedInput(r, queued)
		if !ok {
			return &RunError{Kind: RunErrorTransform, Cause: ErrInvalidInput}
		}
		input = msg
	}
}

// prepareNextTurn 只在还有下一轮时预压缩或应用投影裁剪，保持本次 Run 锁定的 System 不变。
func (s *Session) prepareNextTurn(ctx context.Context, a *runAttempt, turn agent.TurnSnapshot) (agent.NextTurnSnapshot, error) {
	queued := s.queue.HasPending()
	if !queued && !a.steered && !turn.HasPendingSteering && len(turn.ToolResults) == 0 {
		return agent.NextTurnSnapshot{}, nil
	}
	if s.opts.BeforeNextTurn != nil {
		if err := s.opts.BeforeNextTurn(ctx, turn); err != nil {
			return agent.NextTurnSnapshot{}, err
		}
	}
	result, err := s.compactor.Compact(ctx, CompactionNextTurn, a.system, s.opts.Compaction.CustomInstructions)
	if err != nil {
		return agent.NextTurnSnapshot{}, ctx.Err()
	}
	history, err := s.history.TranscriptAt(s.history.LeafID())
	if err != nil {
		return agent.NextTurnSnapshot{}, err
	}
	prunedMsgs, hasPruned, _ := projectContext(ctx, history.Messages, s.history.Model(), s.opts.Compaction.ReserveTokens, s.opts.Context, s.events)
	pendingTools, hasPendingTools := s.life.TakePendingTools()
	if hasPendingTools {
		names, setErr := s.history.SetTools(pendingTools)
		if setErr != nil {
			return agent.NextTurnSnapshot{}, setErr
		}
		s.emit(ctx, ToolsChanged{Tools: names})
	}
	if result.EntryID == "" && !hasPruned && !hasPendingTools {
		return agent.NextTurnSnapshot{}, nil
	}
	nextCtx := &agent.AgentContext{System: a.system}
	if result.EntryID != "" || hasPruned {
		nextCtx.Messages = prunedMsgs
	}
	if hasPendingTools {
		nextCtx.Tools = pendingTools
	}
	return agent.NextTurnSnapshot{Context: nextCtx}, nil
}
