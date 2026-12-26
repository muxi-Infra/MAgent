package service

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

type streamSub struct {
	ch chan StreamFrame
}

type blockDiffState struct {
	kind     ai.ContentType
	text     string
	thinking string
	toolID   string
	toolName string
	toolArgs string
}

// runBroadcaster 作为单个活跃 Run 的唯一事件消费者，负责增量差分、固定容量环形缓冲与非阻塞 SSE 扇出。
type runBroadcaster struct {
	runID     string
	sessionID string
	capacity  int
	newID     func(prefix string) string

	mu               sync.Mutex
	nextID           int64
	ring             []StreamFrame
	subs             map[uint64]*streamSub
	nextSubID        uint64
	settled          bool
	streamingMessage json.RawMessage

	// 异步事件 intake 队列，保证 Session.Subscribe 回调 O(1) 非阻塞。
	qMu      sync.Mutex
	queue    []queueItem
	qNotify  chan struct{}
	qClosed  bool
	loopDone chan struct{}

	// 仅在消费协程内部访问的差分状态。
	turnIndex  int
	messageID  string
	prevBlocks []blockDiffState
}

func newRunBroadcaster(sessionID, runID string, capacity int, newID func(string) string) *runBroadcaster {
	if capacity <= 0 {
		capacity = 256
	}
	b := &runBroadcaster{
		runID:     runID,
		sessionID: sessionID,
		capacity:  capacity,
		newID:     newID,
		nextID:    1,
		ring:      make([]StreamFrame, 0, capacity),
		subs:      make(map[uint64]*streamSub),
		qNotify:   make(chan struct{}, 1),
		loopDone:  make(chan struct{}),
	}
	go b.consumeLoop()
	return b
}

type queueItem struct {
	ev    session.Event
	flush chan struct{}
}

// Enqueue 由 Session.Subscribe 回调调用，绝不阻塞推理循环。
func (b *runBroadcaster) Enqueue(ev session.Event) {
	b.qMu.Lock()
	if b.qClosed {
		b.qMu.Unlock()
		return
	}
	b.queue = append(b.queue, queueItem{ev: ev})
	b.qMu.Unlock()

	select {
	case b.qNotify <- struct{}{}:
	default:
	}
}

// Flush 等待当前已入队的全部会话事件被消费协程发布完毕，用于跨协程事件保序（如 approval_required）。
func (b *runBroadcaster) Flush() {
	done := make(chan struct{})
	b.qMu.Lock()
	if b.qClosed {
		b.qMu.Unlock()
		<-b.loopDone
		return
	}
	b.queue = append(b.queue, queueItem{flush: done})
	b.qMu.Unlock()

	select {
	case b.qNotify <- struct{}{}:
	default:
	}
	select {
	case <-done:
	case <-b.loopDone:
	}
}

// Drain 通知消费协程处理完已入队的全部业务事件后退出，确保 run_settled 恒为最后一帧。
func (b *runBroadcaster) Drain() {
	b.qMu.Lock()
	if !b.qClosed {
		b.qClosed = true
	}
	b.qMu.Unlock()

	select {
	case b.qNotify <- struct{}{}:
	default:
	}
	<-b.loopDone
}

func (b *runBroadcaster) consumeLoop() {
	defer close(b.loopDone)
	for {
		b.qMu.Lock()
		if len(b.queue) == 0 {
			if b.qClosed {
				b.qMu.Unlock()
				return
			}
			b.qMu.Unlock()
			<-b.qNotify
			continue
		}
		batch := b.queue
		b.queue = nil
		b.qMu.Unlock()

		for _, item := range batch {
			if item.flush != nil {
				close(item.flush)
				continue
			}
			b.handleSessionEvent(item.ev)
		}
	}
}

func (b *runBroadcaster) handleSessionEvent(ev session.Event) {
	switch e := ev.(type) {
	case session.TurnStart:
		b.turnIndex = e.TurnIndex
	case session.MessageStart:
		b.messageID = b.newID("msg")
		b.prevBlocks = nil
	case session.MessageUpdate:
		if e.Partial == nil {
			return
		}
		if b.messageID == "" {
			b.messageID = b.newID("msg")
		}
		b.emitDiffs(e.Partial)
	case session.MessageEnd:
		if b.messageID == "" {
			b.messageID = b.newID("msg")
		}
		msgID := b.messageID
		b.messageID = ""
		b.prevBlocks = nil
		role, content := encodeAgentMessageForEvent(e.Message)
		if role == "" {
			b.setStreamingMessage(nil)
			return
		}
		// 在同一把 b.mu 内原子清空 streamingMessage 并发布 message_end，避免快照与游标撕裂。
		b.publishWithStreaming("message_end", MessageEndEvent{
			RunID:     b.runID,
			MessageID: msgID,
			TurnIndex: b.turnIndex,
			Role:      role,
			Content:   content,
		}, nil, true)
	case session.ToolExecutionStart:
		args := e.Arguments
		if len(args) == 0 || !json.Valid(args) {
			args = json.RawMessage("{}")
		}
		b.Publish("tool_start", ToolStartEvent{
			RunID:      b.runID,
			ToolCallID: e.ToolCallID,
			ToolName:   e.ToolName,
			Arguments:  bytes.Clone(args),
		})
	case session.ToolExecutionEnd:
		b.Publish("tool_end", ToolEndEvent{
			RunID:      b.runID,
			ToolCallID: e.ToolCallID,
			ToolName:   e.ToolName,
			IsError:    e.Result.IsError,
			Result:     marshalContentBlocks(e.Result.Content),
		})
	}
}

func encodeStreamingMessage(partial *ai.AssistantMessage) json.RawMessage {
	if partial == nil {
		return nil
	}
	raw, err := json.Marshal(struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	}{
		Role:    string(ai.RoleAssistant),
		Content: marshalContentBlocks(partial.Content),
	})
	if err != nil {
		return nil
	}
	return raw
}

func (b *runBroadcaster) setStreamingMessage(partial *ai.AssistantMessage) {
	raw := encodeStreamingMessage(partial)
	b.mu.Lock()
	b.streamingMessage = raw
	b.mu.Unlock()
}

// SnapshotState 在同一把锁内原子读取 last_event_id 与 streaming_message，防止 410 快照恢复重拼增量。
func (b *runBroadcaster) SnapshotState() (int64, json.RawMessage) {
	b.mu.Lock()
	defer b.mu.Unlock()
	var msg json.RawMessage
	if len(b.streamingMessage) > 0 {
		msg = bytes.Clone(b.streamingMessage)
	}
	return b.nextID - 1, msg
}

func (b *runBroadcaster) emitDiffs(partial *ai.AssistantMessage) {
	if len(partial.Content) > len(b.prevBlocks) {
		grow := make([]blockDiffState, len(partial.Content))
		copy(grow, b.prevBlocks)
		b.prevBlocks = grow
	}
	var deltas []MessageDeltaEvent
	for idx, block := range partial.Content {
		prev := &b.prevBlocks[idx]
		switch v := block.(type) {
		case ai.TextContent:
			delta := stringDelta(prev.text, v.Text)
			prev.kind = ai.ContentTypeText
			prev.text = v.Text
			if delta != "" {
				deltas = append(deltas, MessageDeltaEvent{
					RunID:       b.runID,
					MessageID:   b.messageID,
					TurnIndex:   b.turnIndex,
					BlockIndex:  idx,
					ContentType: "text",
					Delta:       delta,
				})
			}
		case ai.ThinkingContent:
			delta := stringDelta(prev.thinking, v.Thinking)
			prev.kind = ai.ContentTypeThinking
			prev.thinking = v.Thinking
			if delta != "" {
				deltas = append(deltas, MessageDeltaEvent{
					RunID:       b.runID,
					MessageID:   b.messageID,
					TurnIndex:   b.turnIndex,
					BlockIndex:  idx,
					ContentType: "thinking",
					Thinking:    delta,
				})
			}
		case ai.ToolCall:
			curArgs := string(v.Arguments)
			delta := toolArgsDelta(prev.toolArgs, curArgs)
			prev.kind = ai.ContentTypeToolCall
			prev.toolID = v.ID
			prev.toolName = v.Name
			prev.toolArgs = curArgs
			if delta != "" {
				deltas = append(deltas, MessageDeltaEvent{
					RunID:       b.runID,
					MessageID:   b.messageID,
					TurnIndex:   b.turnIndex,
					BlockIndex:  idx,
					ContentType: "tool_call",
					ToolCall: &ToolCallDelta{
						ID:             v.ID,
						Name:           v.Name,
						ArgumentsDelta: delta,
					},
				})
			}
		}
	}

	partialJSON := encodeStreamingMessage(partial)
	if len(deltas) == 0 {
		b.mu.Lock()
		if !b.settled {
			b.streamingMessage = partialJSON
		}
		b.mu.Unlock()
		return
	}
	// 在同一把锁内批量发布本帧全部 delta 并原子更新 streamingMessage，确保快照永不领先于 last_event_id。
	rawDeltas := make([]json.RawMessage, len(deltas))
	for i, d := range deltas {
		raw, err := json.Marshal(d)
		if err != nil {
			raw = json.RawMessage("{}")
		}
		rawDeltas[i] = raw
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.settled {
		return
	}
	for _, raw := range rawDeltas {
		b.publishLocked("message_delta", raw, false)
	}
	b.streamingMessage = partialJSON
}

func stringDelta(prev, cur string) string {
	if cur == prev {
		return ""
	}
	if strings.HasPrefix(cur, prev) {
		return cur[len(prev):]
	}
	return cur
}

// toolArgsDelta 对流式工具参数做增量差分，兼容 Provider 在 ToolCallEnd 时对首尾空白执行 TrimSpace 的场景，避免重发整段 JSON。
func toolArgsDelta(prev, cur string) string {
	if cur == prev || strings.TrimSpace(cur) == strings.TrimSpace(prev) {
		return ""
	}
	if strings.HasPrefix(cur, prev) {
		return cur[len(prev):]
	}
	if trimmedPrev := strings.TrimLeft(prev, " \t\r\n"); strings.HasPrefix(cur, trimmedPrev) {
		return cur[len(trimmedPrev):]
	}
	return cur
}

func (b *runBroadcaster) publishWithStreaming(event string, payload any, streaming json.RawMessage, updateStreaming bool) int64 {
	raw, err := json.Marshal(payload)
	if err != nil {
		raw = json.RawMessage("{}")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.settled {
		return b.nextID - 1
	}
	id := b.publishLocked(event, raw, false)
	if updateStreaming {
		b.streamingMessage = streaming
	}
	return id
}

// Publish 序列化业务事件、分配单调递增帧 ID、写入环形缓冲并向所有活跃订阅者非阻塞扇出。
func (b *runBroadcaster) Publish(event string, payload any) int64 {
	raw, err := json.Marshal(payload)
	if err != nil {
		raw = json.RawMessage("{}")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.settled {
		return b.nextID - 1
	}
	return b.publishLocked(event, raw, false)
}

// PublishSettled 发布最终 run_settled 帧并关闭所有订阅通道。
func (b *runBroadcaster) PublishSettled(ev RunSettledEvent) int64 {
	raw, err := json.Marshal(ev)
	if err != nil {
		raw = json.RawMessage("{}")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.settled {
		return b.nextID - 1
	}
	b.streamingMessage = nil
	return b.publishLocked("run_settled", raw, true)
}

func (b *runBroadcaster) publishLocked(event string, raw json.RawMessage, terminal bool) int64 {
	id := b.nextID
	b.nextID++
	frame := StreamFrame{
		ID:    id,
		Event: event,
		Data:  raw,
	}
	if len(b.ring) >= b.capacity {
		copy(b.ring, b.ring[1:])
		b.ring[len(b.ring)-1] = frame
	} else {
		b.ring = append(b.ring, frame)
	}
	for subID, sub := range b.subs {
		select {
		case sub.ch <- frame:
		default:
			// Q3：慢订阅者队列已满，主动关闭该路连接，迫使其走标准重连补帧或 410 快照对齐。
			delete(b.subs, subID)
			close(sub.ch)
		}
	}
	if terminal {
		b.settled = true
		for subID, sub := range b.subs {
			delete(b.subs, subID)
			close(sub.ch)
		}
	}
	return id
}

// Subscribe 按 afterEventID 订阅事件流；游标越界淘汰返回 ErrCursorExpired，Run 已结算返回 ErrRunNotActive。
func (b *runBroadcaster) Subscribe(afterEventID int64) (*RunStream, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.settled {
		return nil, ErrRunNotActive
	}
	if afterEventID < 0 {
		return nil, fmt.Errorf("%w: after_event_id must be non-negative", ErrInvalidArgument)
	}

	var replay []StreamFrame
	if len(b.ring) > 0 {
		oldestID := b.ring[0].ID
		if afterEventID > 0 && afterEventID < oldestID-1 {
			return nil, fmt.Errorf("%w: cursor %d evicted (oldest available %d)", ErrCursorExpired, afterEventID, oldestID)
		}
		for _, f := range b.ring {
			if f.ID > afterEventID {
				replay = append(replay, f)
			}
		}
	}

	subCap := b.capacity + len(replay)
	ch := make(chan StreamFrame, subCap)
	for _, f := range replay {
		ch <- f
	}

	b.nextSubID++
	subID := b.nextSubID
	sub := &streamSub{ch: ch}
	b.subs[subID] = sub

	var once sync.Once
	closeFn := func() {
		once.Do(func() {
			b.mu.Lock()
			if s, ok := b.subs[subID]; ok {
				delete(b.subs, subID)
				close(s.ch)
			}
			b.mu.Unlock()
		})
	}
	return NewRunStream(b.sessionID, b.runID, ch, closeFn), nil
}

func (b *runBroadcaster) LastEventID() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.nextID - 1
}

func encodeAgentMessageForEvent(msg agent.AgentMessage) (string, json.RawMessage) {
	if msg == nil {
		return "", nil
	}
	switch m := msg.(type) {
	case agent.StandardMessage:
		return encodeAIMessageForEvent(m.Message)
	case *agent.StandardMessage:
		if m != nil {
			return encodeAIMessageForEvent(m.Message)
		}
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return string(msg.AgentRole()), json.RawMessage("[]")
	}
	return string(msg.AgentRole()), raw
}

func encodeAIMessageForEvent(msg ai.Message) (string, json.RawMessage) {
	switch m := msg.(type) {
	case *ai.UserMessage:
		return string(ai.RoleUser), marshalContentBlocks(m.Content)
	case *ai.AssistantMessage:
		return string(ai.RoleAssistant), marshalContentBlocks(m.Content)
	case *ai.ToolResultMessage:
		return string(ai.RoleToolResult), marshalContentBlocks(m.Content)
	default:
		return "", nil
	}
}
