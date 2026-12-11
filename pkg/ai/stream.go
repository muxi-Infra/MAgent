package ai

import (
	"errors"
	"sync"
)

// ErrIncompleteStream 表示流正常结束但未产出 StreamDoneEvent 或 StreamErrorEvent。
var ErrIncompleteStream = errors.New("ai: stream ended without done message")

// EventType 是统一流事件的 12 种类型。
type EventType string

const (
	EventStart         EventType = "start"
	EventTextStart     EventType = "text_start"
	EventTextDelta     EventType = "text_delta"
	EventTextEnd       EventType = "text_end"
	EventThinkingStart EventType = "thinking_start"
	EventThinkingDelta EventType = "thinking_delta"
	EventThinkingEnd   EventType = "thinking_end"
	EventToolCallStart EventType = "toolcall_start"
	EventToolCallDelta EventType = "toolcall_delta"
	EventToolCallEnd   EventType = "toolcall_end"
	EventDone          EventType = "done"
	EventError         EventType = "error"
)

// AssistantMessageEvent 是模型调用流中的统一事件接口。
type AssistantMessageEvent interface {
	Type() EventType
	isAssistantMessageEvent()
}

type (
	// StreamStartEvent 表示流开始，携带半成品消息。
	StreamStartEvent struct{ Partial *AssistantMessage }
	// TextStartEvent 表示正文块开始。
	TextStartEvent struct{ Index int }
	// TextDeltaEvent 表示正文增量。
	TextDeltaEvent struct {
		Index int
		Delta string
	}
	// TextEndEvent 表示正文块结束。
	TextEndEvent struct {
		Index   int
		Content string
	}
	// ThinkingStartEvent 表示思考块开始。
	ThinkingStartEvent struct{ Index int }
	// ThinkingDeltaEvent 表示思考增量。
	ThinkingDeltaEvent struct {
		Index int
		Delta string
	}
	// ThinkingEndEvent 表示思考块结束。
	ThinkingEndEvent struct {
		Index   int
		Content string
	}
	// ToolCallStartEvent 表示工具调用开始。
	ToolCallStartEvent struct {
		Index    int
		ID, Name string
	}
	// ToolCallDeltaEvent 表示工具参数增量。
	ToolCallDeltaEvent struct {
		Index int
		Delta string
	}
	// ToolCallEndEvent 表示工具调用结束。
	ToolCallEndEvent struct {
		Index    int
		ToolCall ToolCall
	}
	// StreamDoneEvent 表示流正常结束，携带完整消息与用量。
	StreamDoneEvent struct{ Message *AssistantMessage }
	// StreamErrorEvent 表示流异常结束，携带已产出的半成品消息与错误。
	StreamErrorEvent struct {
		Partial *AssistantMessage
		Err     error
	}
)

func (StreamStartEvent) Type() EventType   { return EventStart }
func (TextStartEvent) Type() EventType     { return EventTextStart }
func (TextDeltaEvent) Type() EventType     { return EventTextDelta }
func (TextEndEvent) Type() EventType       { return EventTextEnd }
func (ThinkingStartEvent) Type() EventType { return EventThinkingStart }
func (ThinkingDeltaEvent) Type() EventType { return EventThinkingDelta }
func (ThinkingEndEvent) Type() EventType   { return EventThinkingEnd }
func (ToolCallStartEvent) Type() EventType { return EventToolCallStart }
func (ToolCallDeltaEvent) Type() EventType { return EventToolCallDelta }
func (ToolCallEndEvent) Type() EventType   { return EventToolCallEnd }
func (StreamDoneEvent) Type() EventType    { return EventDone }
func (StreamErrorEvent) Type() EventType   { return EventError }

func (StreamStartEvent) isAssistantMessageEvent()   {}
func (TextStartEvent) isAssistantMessageEvent()     {}
func (TextDeltaEvent) isAssistantMessageEvent()     {}
func (TextEndEvent) isAssistantMessageEvent()       {}
func (ThinkingStartEvent) isAssistantMessageEvent() {}
func (ThinkingDeltaEvent) isAssistantMessageEvent() {}
func (ThinkingEndEvent) isAssistantMessageEvent()   {}
func (ToolCallStartEvent) isAssistantMessageEvent() {}
func (ToolCallDeltaEvent) isAssistantMessageEvent() {}
func (ToolCallEndEvent) isAssistantMessageEvent()   {}
func (StreamDoneEvent) isAssistantMessageEvent()    {}
func (StreamErrorEvent) isAssistantMessageEvent()   {}

// AssistantMessageEventStream 是消费端读取模型流事件的句柄。
type AssistantMessageEventStream struct {
	ch         chan AssistantMessageEvent
	closed     chan struct{}
	done       chan struct{}
	cancelOnce sync.Once

	mu        sync.Mutex
	resultMsg *AssistantMessage
	resultErr error
}

// AssistantMessageEventSink 是生产端向流写入事件的句柄。
type AssistantMessageEventSink struct {
	stream   *AssistantMessageEventStream
	closing  chan struct{} // 通知阻塞中的 Send 提前退出，避免 Close 持锁等待通道写入引发死锁
	mu       sync.Mutex
	wg       sync.WaitGroup
	closed   bool
	terminal bool
}

// NewAssistantMessageEventStream 创建一对绑定的流与写入端。
func NewAssistantMessageEventStream() (*AssistantMessageEventStream, *AssistantMessageEventSink) {
	s := &AssistantMessageEventStream{
		ch:     make(chan AssistantMessageEvent, 64),
		closed: make(chan struct{}),
		done:   make(chan struct{}),
	}
	return s, &AssistantMessageEventSink{
		stream:  s,
		closing: make(chan struct{}),
	}
}

// Next 读取下一个流事件；流结束时返回 (nil, false)。
func (s *AssistantMessageEventStream) Next() (AssistantMessageEvent, bool) {
	select {
	case ev := <-s.ch:
		return ev, true
	case <-s.done:
		select {
		case ev := <-s.ch:
			return ev, true
		default:
			return nil, false
		}
	}
}

// Result 排空剩余事件并等待流结束，返回最终消息或错误。
func (s *AssistantMessageEventStream) Result() (*AssistantMessage, error) {
	for {
		if _, ok := s.Next(); !ok {
			break
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.resultMsg, s.resultErr
}

// Close 由消费端调用，通知生产端提前中止发送。
func (s *AssistantMessageEventStream) Close() {
	s.cancelOnce.Do(func() {
		close(s.closed)
	})
}

// Closed 返回一个在消费端调用 Close 时关闭的只读通道。
func (s *AssistantMessageEventStream) Closed() <-chan struct{} {
	return s.closed
}

// Send 向流发送事件；若消费端或写入端已关闭则返回 false。
// 仅在短临界区内检查状态并登记活跃写者，不在通道阻塞期间持锁，避免与 Close 互相死锁。
func (k *AssistantMessageEventSink) Send(ev AssistantMessageEvent) bool {
	s := k.stream

	k.mu.Lock()
	if k.closed {
		k.mu.Unlock()
		return false
	}
	select {
	case <-s.closed:
		k.mu.Unlock()
		return false
	default:
	}
	k.wg.Add(1)
	k.mu.Unlock()
	defer k.wg.Done()

	select {
	case s.ch <- ev:
	case <-s.closed:
		return false
	case <-k.closing:
		return false
	}

	// 只有事件真正写入通道后才提交终态结果，避免“返回 false 但结果已被改写”。
	switch e := ev.(type) {
	case StreamDoneEvent:
		s.mu.Lock()
		s.resultMsg = e.Message
		s.resultErr = nil
		s.mu.Unlock()
		k.mu.Lock()
		k.terminal = true
		k.mu.Unlock()
	case StreamErrorEvent:
		s.mu.Lock()
		s.resultMsg = e.Partial
		if e.Err != nil {
			s.resultErr = e.Err
		} else {
			s.resultErr = ErrIncompleteStream
		}
		s.mu.Unlock()
		k.mu.Lock()
		k.terminal = true
		k.mu.Unlock()
	}
	return true
}

// Done 发送 StreamDoneEvent 并关闭写入端。
func (k *AssistantMessageEventSink) Done(msg *AssistantMessage) bool {
	ok := k.Send(StreamDoneEvent{Message: msg})
	k.Close()
	return ok
}

// Fail 发送 StreamErrorEvent 并关闭写入端。
func (k *AssistantMessageEventSink) Fail(partial *AssistantMessage, err error) bool {
	ok := k.Send(StreamErrorEvent{Partial: partial, Err: err})
	k.Close()
	return ok
}

// Close 关闭写入端（幂等）。先唤醒阻塞中的 Send 并等待其退出，再设置未完成错误并关闭 done。
func (k *AssistantMessageEventSink) Close() {
	k.mu.Lock()
	if k.closed {
		k.mu.Unlock()
		return
	}
	k.closed = true
	close(k.closing)
	k.mu.Unlock()

	k.wg.Wait()

	k.mu.Lock()
	terminal := k.terminal
	k.mu.Unlock()

	s := k.stream
	if !terminal {
		s.mu.Lock()
		if s.resultErr == nil {
			s.resultErr = ErrIncompleteStream
		}
		s.mu.Unlock()
	}
	close(s.done)
}
