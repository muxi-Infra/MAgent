package session

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type delivery struct {
	ctx   context.Context
	event Event
	done  chan struct{}
}

type updateCoalescer struct {
	last    time.Time
	pending *ai.AssistantMessage
	timer   *time.Timer
}

// Subscribe 按注册顺序同步通知。回调可读取状态或入队，不能等待本次结算。
func (s *Session) Subscribe(fn func(context.Context, Event)) func() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if fn == nil || s.closed {
		return func() {}
	}
	s.nextSubID++
	id := s.nextSubID
	s.subs = append(s.subs, sessionSubscriber{id: id, fn: fn})
	return func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.subs = slices.DeleteFunc(s.subs, func(sub sessionSubscriber) bool { return sub.id == id })
	}
}

// emit 为 Agent 保留背压。定时器和入队通知共享同一个派发序列。
func (s *Session) emit(ctx context.Context, event Event) {
	s.mu.Lock()
	c := &s.coalescer
	if update, ok := event.(MessageUpdate); ok {
		if update.Partial == nil {
			s.mu.Unlock()
			return
		}
		c.pending = ai.CloneMessage(update.Partial).(*ai.AssistantMessage)
		if delay := time.Second/30 - time.Since(c.last); delay > 0 {
			if c.timer == nil {
				var timer *time.Timer
				timer = time.AfterFunc(delay, func() {
					s.mu.Lock()
					if c.timer != timer {
						s.mu.Unlock()
						return
					}
					s.flushLocked(ctx)
					s.dispatchLocked(false)
				})
				c.timer = timer
			}
			s.mu.Unlock()
			return
		}
		s.flushLocked(ctx)
	} else {
		s.flushLocked(ctx)
		c.last = time.Time{}
		s.deliveries = append(s.deliveries, delivery{ctx: ctx, event: event})
	}
	s.dispatchLocked(true)
}

func (s *Session) flushLocked(ctx context.Context) {
	c := &s.coalescer
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	if c.pending != nil {
		// 慢订阅者尚未取走上一帧时，只替换队尾的连续快照，保留等待者和其他事件的顺序。
		update := MessageUpdate{Partial: c.pending}
		last := len(s.deliveries) - 1
		if last >= 0 && s.deliveries[last].event.Type() == EventMessageUpdate {
			s.deliveries[last].event = update
		} else {
			s.deliveries = append(s.deliveries, delivery{ctx: ctx, event: update})
		}
		c.last, c.pending = time.Now(), nil
	}
}

// queueChanged 由持锁的入队、出队路径调用。回调中再次入队时只追加通知，避免自等。
func (s *Session) queueChanged() {
	ctx := s.settling.ctx
	s.flushLocked(ctx)
	s.coalescer.last = time.Time{}
	s.deliveries = append(s.deliveries, delivery{ctx: ctx, event: QueueUpdate{Steering: len(s.steering), FollowUp: len(s.followUp)}})
	s.dispatchLocked(false)
}

// dispatchLocked 进入时持有 mu，返回时已释放。只有一个调用者负责排空通知。
func (s *Session) dispatchLocked(wait bool) {
	if s.dispatching {
		if !wait {
			s.mu.Unlock()
			return
		}
		done := make(chan struct{})
		s.deliveries[len(s.deliveries)-1].done = done
		s.mu.Unlock()
		<-done
		return
	}
	s.dispatching = true
	for len(s.deliveries) > 0 {
		d := s.deliveries[0]
		s.deliveries[0] = delivery{}
		s.deliveries = s.deliveries[1:]
		s.reduce(d.event)
		subs := slices.Clone(s.subs)
		s.mu.Unlock()
		s.notifyExtensions(d.event)
		for _, sub := range subs {
			func() {
				defer func() {
					if recover() != nil {
						slog.ErrorContext(d.ctx, "session: subscriber panicked", "subscriber", sub.id)
					}
				}()
				sub.fn(d.ctx, snapshotEvent(d.event))
			}()
		}
		if d.done != nil {
			close(d.done)
		}
		s.mu.Lock()
	}
	s.dispatching = false
	s.mu.Unlock()
}

func (s *Session) reduce(event Event) {
	switch e := event.(type) {
	case MessageUpdate:
		s.state.StreamingMessage = ai.CloneMessage(e.Partial).(*ai.AssistantMessage)
	case MessageStart:
		if m, ok := standardMessage(e.Message).(*ai.AssistantMessage); ok {
			s.state.StreamingMessage = ai.CloneMessage(m).(*ai.AssistantMessage)
		}
	case MessageEnd:
		if m, ok := standardMessage(e.Message).(*ai.AssistantMessage); ok {
			s.state.StreamingMessage = nil
			s.state.ErrorMessage = m.ErrorMessage
		}
	case ToolExecutionStart:
		s.state.PendingToolCalls = append(s.state.PendingToolCalls, e.ToolCallID)
	case ToolExecutionEnd:
		s.state.PendingToolCalls = slices.DeleteFunc(s.state.PendingToolCalls, func(id string) bool { return id == e.ToolCallID })
	case AgentSettled:
		s.state.IsStreaming = false
		s.state.StreamingMessage, s.state.PendingToolCalls = nil, nil
	}
}

// snapshotEvent 隔离监听者可修改的标准载荷。业务自定义消息和工具 Details 按只读契约传递。
func snapshotEvent(event Event) Event {
	switch e := event.(type) {
	case MessageStart:
		if m := standardMessage(e.Message); m != nil {
			e.Message = agent.WrapMessage(ai.CloneMessage(m))
		}
		return e
	case MessageEnd:
		if m := standardMessage(e.Message); m != nil {
			e.Message = agent.WrapMessage(ai.CloneMessage(m))
		}
		return e
	case MessageUpdate:
		e.Partial = ai.CloneMessage(e.Partial).(*ai.AssistantMessage)
		return e
	case TurnEnd:
		e.Message = ai.CloneMessage(e.Message).(*ai.AssistantMessage)
		e.ToolResults = slices.Clone(e.ToolResults)
		for i, result := range e.ToolResults {
			e.ToolResults[i] = ai.CloneMessage(result).(*ai.ToolResultMessage)
		}
		return e
	case ToolExecutionStart:
		e.Arguments = bytes.Clone(e.Arguments)
		return e
	case ToolExecutionUpdate:
		e.Partial.Content = ai.CloneContents(e.Partial.Content)
		return e
	case ToolExecutionEnd:
		e.Result.Content = ai.CloneContents(e.Result.Content)
		e.Result.Usage = e.Result.Usage.Clone()
		return e
	case ModelChanged:
		e.Model = cloneModel(e.Model)
		return e
	case ToolsChanged:
		e.Tools = slices.Clone(e.Tools)
		return e
	case AgentSettled:
		if e.Err != nil {
			v := *e.Err
			e.Err = &v
		}
		return e
	}
	return event
}
