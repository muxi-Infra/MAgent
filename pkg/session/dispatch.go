package session

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type sessionSubscriber struct {
	id uint64
	fn func(context.Context, Event)
}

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

// observationState 保存由事件流和运行态驱动的实时观测快照。
type observationState struct {
	IsStreaming      bool
	StreamingMessage *ai.AssistantMessage
	PendingToolCalls []string
	ErrorMessage     string
}

// eventDispatcher 独立管理订阅者、消息合并与背压派发，不与 Session 共享锁。
type eventDispatcher struct {
	mu           sync.Mutex
	closed       bool
	nextSubID    uint64
	subs         []sessionSubscriber
	coalescer    updateCoalescer
	dispatching  bool
	deliveries   []delivery
	obs          observationState
	lastQueueSeq uint64
	onEvent      func(Event)
}

func newEventDispatcher(onEvent func(Event)) *eventDispatcher {
	return &eventDispatcher{onEvent: onEvent}
}

// Subscribe 按注册顺序同步通知。回调可读取状态或入队，不能等待本次结算。
func (d *eventDispatcher) Subscribe(fn func(context.Context, Event)) func() {
	d.mu.Lock()
	defer d.mu.Unlock()
	if fn == nil || d.closed {
		return func() {}
	}
	d.nextSubID++
	id := d.nextSubID
	d.subs = append(d.subs, sessionSubscriber{id: id, fn: fn})
	return func() {
		d.mu.Lock()
		defer d.mu.Unlock()
		d.subs = slices.DeleteFunc(d.subs, func(sub sessionSubscriber) bool { return sub.id == id })
	}
}

// Close 停止接受新订阅并清理尚未触发的合并定时器。
func (d *eventDispatcher) Close() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.closed = true
	if d.coalescer.timer != nil {
		d.coalescer.timer.Stop()
		d.coalescer.timer = nil
	}
}

// Emit 派发事件并保留背压，直到该事件通知完所有订阅者后返回。
func (d *eventDispatcher) Emit(ctx context.Context, event Event) {
	d.emit(ctx, event, true)
}

// EmitAsync 入队并异步/非阻塞推进派发，适用于回调内部触发的队列更新等场景。
func (d *eventDispatcher) EmitAsync(ctx context.Context, event Event) {
	d.emit(ctx, event, false)
}

// EmitQueueUpdate 按生命周期生成的单调序号异步派发队列更新，丢弃过期或结算后的迟到事件。
func (d *eventDispatcher) EmitQueueUpdate(ctx context.Context, notice queueNotice) {
	d.mu.Lock()
	if !d.obs.IsStreaming || notice.seq <= d.lastQueueSeq {
		d.mu.Unlock()
		return
	}
	d.lastQueueSeq = notice.seq
	d.flushLocked(ctx)
	d.coalescer.last = time.Time{}
	d.deliveries = append(d.deliveries, delivery{
		ctx:   ctx,
		event: QueueUpdate{Steering: notice.steering, FollowUp: notice.followUp},
	})
	d.dispatchLocked(false)
}

// BeginRun 在新运行启动时原子重置流式观测状态与队列序号。
func (d *eventDispatcher) BeginRun() {
	d.mu.Lock()
	d.obs.IsStreaming = true
	d.obs.ErrorMessage = ""
	d.lastQueueSeq = 0
	d.mu.Unlock()
}

func (d *eventDispatcher) emit(ctx context.Context, event Event, wait bool) {
	d.mu.Lock()
	c := &d.coalescer
	if update, ok := event.(MessageUpdate); ok {
		if update.Partial == nil {
			d.mu.Unlock()
			return
		}
		c.pending = ai.CloneMessage(update.Partial).(*ai.AssistantMessage)
		if delay := time.Second/30 - time.Since(c.last); delay > 0 {
			if c.timer == nil {
				var timer *time.Timer
				timer = time.AfterFunc(delay, func() {
					d.mu.Lock()
					if c.timer != timer {
						d.mu.Unlock()
						return
					}
					d.flushLocked(ctx)
					d.dispatchLocked(false)
				})
				c.timer = timer
			}
			d.mu.Unlock()
			return
		}
		d.flushLocked(ctx)
	} else {
		d.flushLocked(ctx)
		c.last = time.Time{}
		d.deliveries = append(d.deliveries, delivery{ctx: ctx, event: event})
	}
	d.dispatchLocked(wait)
}

func (d *eventDispatcher) flushLocked(ctx context.Context) {
	c := &d.coalescer
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	if c.pending != nil {
		// 慢订阅者尚未取走上一帧时，只替换队尾的连续快照，保留等待者和其他事件的顺序。
		update := MessageUpdate{Partial: c.pending}
		last := len(d.deliveries) - 1
		if last >= 0 && d.deliveries[last].event.Type() == EventMessageUpdate {
			d.deliveries[last].event = update
		} else {
			d.deliveries = append(d.deliveries, delivery{ctx: ctx, event: update})
		}
		c.last, c.pending = time.Now(), nil
	}
}

// dispatchLocked 进入时持有 mu，返回时已释放。只有一个调用者负责排空通知。
func (d *eventDispatcher) dispatchLocked(wait bool) {
	if d.dispatching {
		if !wait {
			d.mu.Unlock()
			return
		}
		done := make(chan struct{})
		d.deliveries[len(d.deliveries)-1].done = done
		d.mu.Unlock()
		<-done
		return
	}
	d.dispatching = true
	for len(d.deliveries) > 0 {
		item := d.deliveries[0]
		d.deliveries[0] = delivery{}
		d.deliveries = d.deliveries[1:]
		d.reduceLocked(item.event)
		subs := slices.Clone(d.subs)
		onEvent := d.onEvent
		d.mu.Unlock()
		if onEvent != nil {
			onEvent(item.event)
		}
		for _, sub := range subs {
			func() {
				defer func() {
					if recover() != nil {
						slog.ErrorContext(item.ctx, "session: subscriber panicked", "subscriber", sub.id)
					}
				}()
				sub.fn(item.ctx, snapshotEvent(item.event))
			}()
		}
		if item.done != nil {
			close(item.done)
		}
		d.mu.Lock()
	}
	d.dispatching = false
	d.mu.Unlock()
}

func (d *eventDispatcher) reduceLocked(event Event) {
	switch e := event.(type) {
	case MessageUpdate:
		d.obs.StreamingMessage = ai.CloneMessage(e.Partial).(*ai.AssistantMessage)
	case MessageStart:
		if m, ok := standardMessage(e.Message).(*ai.AssistantMessage); ok {
			d.obs.StreamingMessage = ai.CloneMessage(m).(*ai.AssistantMessage)
		}
	case MessageEnd:
		if m, ok := standardMessage(e.Message).(*ai.AssistantMessage); ok {
			d.obs.StreamingMessage = nil
			d.obs.ErrorMessage = m.ErrorMessage
		}
	case ToolExecutionStart:
		d.obs.PendingToolCalls = append(d.obs.PendingToolCalls, e.ToolCallID)
	case ToolExecutionEnd:
		d.obs.PendingToolCalls = slices.DeleteFunc(d.obs.PendingToolCalls, func(id string) bool { return id == e.ToolCallID })
	case AgentSettled:
		d.obs.IsStreaming = false
		d.obs.StreamingMessage, d.obs.PendingToolCalls = nil, nil
	}
}

func (d *eventDispatcher) SetStreaming(streaming bool) {
	d.mu.Lock()
	d.obs.IsStreaming = streaming
	d.mu.Unlock()
}

func (d *eventDispatcher) SetErrorMessage(msg string) {
	d.mu.Lock()
	d.obs.ErrorMessage = msg
	d.mu.Unlock()
}

func (d *eventDispatcher) SnapshotObservation() observationState {
	d.mu.Lock()
	defer d.mu.Unlock()
	obs := d.obs
	obs.PendingToolCalls = slices.Clone(obs.PendingToolCalls)
	if obs.StreamingMessage != nil {
		obs.StreamingMessage = ai.CloneMessage(obs.StreamingMessage).(*ai.AssistantMessage)
	}
	return obs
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
		e.Model = ai.CloneModel(e.Model)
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
