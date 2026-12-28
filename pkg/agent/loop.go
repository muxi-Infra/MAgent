package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	steering runQueue
	followUp runQueue
	eventTracker

	toolCalls         int
	lastToolSignature string
	repeatCount       int
}

// runQueue 在检查点向调用方拉取消息；one-at-a-time 下回调多返回的消息留到后续检查点逐条交付。
type runQueue struct {
	mode QueueMode
	fn   func() []AgentMessage
	rest []AgentMessage
}

func (q *runQueue) poll() ([]AgentMessage, error) {
	if len(q.rest) > 0 {
		head := q.rest[0]
		q.rest = q.rest[1:]
		return []AgentMessage{head}, nil
	}
	batch, err := poll(q.fn)
	if err != nil {
		return nil, err
	}
	if q.mode != QueueAll && len(batch) > 1 {
		q.rest = slices.Clone(batch[1:])
		batch = batch[:1]
	}
	return batch, nil
}

func (q *runQueue) flush() []AgentMessage {
	rest := q.rest
	q.rest = nil
	return rest
}

// join 把收尾阶段的二次错误接在原始错误之后，原始错误始终排在首位。
func join(err, secondary error) error {
	if secondary == nil {
		return err
	}
	return errors.Join(err, secondary)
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
		steering: runQueue{mode: req.SteeringMode, fn: req.PollSteering},
		followUp: runQueue{mode: req.FollowUpMode, fn: req.PollFollowUp},
	}
}

// declarationName 捕获工具声明阶段的 panic，交给调用方区分工具实现缺陷与入参非法。
func declarationName(index int, tool Tool) (name string, err error) {
	defer func() {
		if p := recover(); p != nil {
			err = fmt.Errorf("agent: tool %d (%T) Declaration panicked: %w", index, tool, panicCause(p))
		}
	}()
	return tool.Declaration().Name, nil
}

func validTools(tools []Tool) (valid bool, err error) {
	names := make(map[string]bool, len(tools))
	for i, tool := range tools {
		if tool == nil {
			return false, nil
		}
		name, err := declarationName(i, tool)
		if err != nil {
			return false, err
		}
		if names[name] {
			return false, nil
		}
		names[name] = true
	}
	return true, nil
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
	pending, err := s.steering.poll()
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
		if s.req.MaxTurns > 0 && s.index >= s.req.MaxTurns {
			return &RunError{Kind: RunErrorLimit, Message: "max turns exceeded"}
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

		pending, err = s.steering.poll()
		if err != nil {
			return err
		}
		turn.snapshot.HasPendingSteering = len(pending) > 0
		if s.req.PrepareNextTurn != nil && s.ctx.Err() == nil {
			next, hookErr := invoke(RunErrorHook, func() (NextTurnSnapshot, error) {
				return s.req.PrepareNextTurn(s.ctx, turn.snapshot)
			})
			if hookErr != nil {
				// 检查点 B 已经出队的消息不能因后续钩子失败而丢失。
				return join(hookErr, s.deliver(pending, RunErrorQueue))
			}
			if err := s.apply(next); err != nil {
				return err
			}
		}
		// 检查点 C：仅在 B 未取到消息时再拉一次，避免 one-at-a-time 在一圈内交付两条。
		if len(pending) == 0 && s.ctx.Err() == nil {
			pending, err = s.steering.poll()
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
		followUp, err := s.followUp.poll()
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

// flushQueues 交付已出队但尚未轮到的消息，避免运行结束时丢失。
func (s *runState) flushQueues() error {
	return join(s.deliver(s.steering.flush(), RunErrorQueue), s.deliver(s.followUp.flush(), RunErrorQueue))
}

func (s *runState) apply(next NextTurnSnapshot) error {
	// Context 非 nil 时 Messages/Tools 为 nil 表示保持当前值，空切片表示清空；System 不被替换。
	if c := next.Context; c != nil {
		if c.Messages != nil {
			s.current.Messages = slices.Clone(c.Messages)
		}
		if c.Tools != nil {
			valid, err := validTools(c.Tools)
			if err != nil {
				return &RunError{Kind: RunErrorHook, Cause: err}
			}
			if !valid {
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
		return turn, join(streamErr, err)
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
		if s.req.FinishTurn != nil {
			decision, err := invoke(RunErrorHook, func() (TurnDecision, error) {
				return s.req.FinishTurn(s.ctx, turn.snapshot)
			})
			if err != nil {
				return turn, err
			}
			turn.action = decision.Action
		}
	}
	// 流失败是根因，收尾事件的监听器错误接在它后面。
	return turn, join(streamErr, s.emit(TurnEnd{TurnIndex: s.index, Message: msg, ToolResults: s.turnResults}))
}

func toolCalls(msg *ai.AssistantMessage) []ai.ToolCall {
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
	return calls
}

func toolCallSignature(call ai.ToolCall) string {
	args := canonicalJSON(call.Arguments)
	return call.Name + "\x00" + string(args)
}

func canonicalJSON(raw json.RawMessage) []byte {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return trimmed
	}
	out, err := json.Marshal(v)
	if err != nil {
		return trimmed
	}
	return out
}

func (s *runState) runTools(msg *ai.AssistantMessage) ([]ToolResult, bool, error) {
	calls := toolCalls(msg)
	truncated := len(calls) > 0 && msg.StopReason == ai.StopReasonLength
	// 被截断的 assistant 与合成结果不进入工作上下文，下一轮模型请求看不到。
	if !truncated {
		s.current.Messages = append(s.current.Messages, WrapMessage(msg))
	}
	if len(calls) == 0 {
		return nil, false, nil
	}
	if s.req.MaxToolCalls > 0 && s.toolCalls+len(calls) > s.req.MaxToolCalls {
		return nil, false, &RunError{Kind: RunErrorLimit, Message: "max tool calls exceeded"}
	}
	if !truncated && s.req.MaxRepeatedToolCalls > 0 {
		last, count := s.lastToolSignature, s.repeatCount
		for _, call := range calls {
			sig := toolCallSignature(call)
			if sig == last {
				count++
			} else {
				last, count = sig, 1
			}
			if count >= s.req.MaxRepeatedToolCalls {
				// 预检失败不落地本次计数，避免影响后续独立调用。
				return nil, false, &RunError{Kind: RunErrorLimit, Message: "repeated identical tool call detected"}
			}
		}
		s.lastToolSignature, s.repeatCount = last, count
	}
	if !truncated {
		s.toolCalls += len(calls)
	}
	var outcomes []toolOutcome
	var err error
	if truncated {
		outcomes, err = truncatedToolBatch(calls, s.emit)
	} else {
		run := s.req.batchRunner
		if run != nil {
			outcomes, err = run(s.ctx, s.current.Tools, calls, s.req.ToolExecution,
				s.req.BeforeToolCall, s.req.AfterToolCall, s.emit)
		} else {
			outcomes, err = runToolBatchConfig(s.ctx, calls, batchConfig{
				Tools: s.current.Tools, Mode: s.req.ToolExecution,
				MaxParallel: s.req.MaxParallel, ToolTimeout: s.req.ToolTimeout,
				TraceConfig:    s.req.TraceConfig,
				BeforeToolCall: s.req.BeforeToolCall, AfterToolCall: s.req.AfterToolCall,
				Emit: s.emit,
			})
		}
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
