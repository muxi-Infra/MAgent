package session

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestEventDispatcher_SubscribeAndUnsubscribe(t *testing.T) {
	var extEvents []EventType
	d := newEventDispatcher(func(ev Event) {
		extEvents = append(extEvents, ev.Type())
	})

	var order []string
	unsub1 := d.Subscribe(func(_ context.Context, ev Event) {
		order = append(order, "sub1:"+string(ev.Type()))
	})
	d.Subscribe(func(_ context.Context, ev Event) {
		order = append(order, "sub2:"+string(ev.Type()))
	})

	d.Emit(t.Context(), AgentStart{})
	unsub1()
	d.Emit(t.Context(), AgentSettled{})
	d.Close()

	// Close 后再订阅应为空操作，不触发回调。
	d.Subscribe(func(_ context.Context, ev Event) {
		t.Fatalf("unexpected event after close: %v", ev)
	})

	wantOrder := []string{
		"sub1:" + string(EventAgentStart),
		"sub2:" + string(EventAgentStart),
		"sub2:" + string(EventAgentSettled),
	}
	if !slices.Equal(order, wantOrder) {
		t.Fatalf("order = %v, want %v", order, wantOrder)
	}
	wantExt := []EventType{EventAgentStart, EventAgentSettled}
	if !slices.Equal(extEvents, wantExt) {
		t.Fatalf("extEvents = %v, want %v", extEvents, wantExt)
	}
}

func TestEventDispatcher_CoalescingAndOrdering(t *testing.T) {
	d := newEventDispatcher(nil)
	defer d.Close()

	var got []string
	d.Subscribe(func(_ context.Context, ev Event) {
		switch e := ev.(type) {
		case MessageUpdate:
			got = append(got, "update:"+e.Partial.Content[0].(ai.TextContent).Text)
		case ToolExecutionStart:
			got = append(got, "tool:"+e.ToolCallID)
		}
	})

	partial := func(txt string) *ai.AssistantMessage {
		return &ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: txt}}}
	}

	// 第一条立即派发，后续紧邻的被合并，遇到非 update 事件时 flush 最后一条。
	d.Emit(t.Context(), MessageUpdate{Partial: partial("1")})
	d.Emit(t.Context(), MessageUpdate{Partial: partial("2")})
	d.Emit(t.Context(), MessageUpdate{Partial: partial("3")})
	d.Emit(t.Context(), ToolExecutionStart{ToolCallID: "call-1"})

	want := []string{"update:1", "update:3", "tool:call-1"}
	if !slices.Equal(got, want) {
		t.Fatalf("got = %v, want %v", got, want)
	}
}

func TestEventDispatcher_BackpressureAndAsyncEmit(t *testing.T) {
	d := newEventDispatcher(nil)
	defer d.Close()

	var events []EventType
	var nestedDone atomic.Bool
	d.Subscribe(func(ctx context.Context, ev Event) {
		events = append(events, ev.Type())
		if ev.Type() == EventTurnStart {
			// 在回调中以非阻塞方式派发事件，不应自等死锁。
			d.EmitAsync(ctx, QueueUpdate{Steering: 1})
			nestedDone.Store(true)
		}
	})

	// 阻塞型 Emit 直到订阅者全部执行完毕才返回。
	done := make(chan struct{})
	go func() {
		d.Emit(t.Context(), TurnStart{})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Emit timed out")
	}

	if !nestedDone.Load() {
		t.Fatal("nested EmitAsync did not complete")
	}
	want := []EventType{EventTurnStart, EventQueueUpdate}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestEventDispatcher_SubscriberPanicAndSnapshotIsolation(t *testing.T) {
	d := newEventDispatcher(nil)
	defer d.Close()

	d.Subscribe(func(_ context.Context, _ Event) {
		panic("boom")
	})

	var secondSaw string
	d.Subscribe(func(_ context.Context, ev Event) {
		if u, ok := ev.(MessageUpdate); ok {
			u.Partial.Content[0] = ai.TextContent{Text: "mutated"}
		}
	})
	d.Subscribe(func(_ context.Context, ev Event) {
		if u, ok := ev.(MessageUpdate); ok {
			secondSaw = u.Partial.Content[0].(ai.TextContent).Text
		}
	})

	d.SetStreaming(true)
	d.Emit(t.Context(), MessageUpdate{
		Partial: &ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: "original"}}},
	})

	if secondSaw != "original" {
		t.Fatalf("second subscriber saw %q, want %q", secondSaw, "original")
	}
	obs := d.SnapshotObservation()
	if !obs.IsStreaming {
		t.Fatal("expected IsStreaming=true")
	}
	if got := obs.StreamingMessage.Content[0].(ai.TextContent).Text; got != "original" {
		t.Fatalf("snapshot StreamingMessage = %q, want %q", got, "original")
	}
}

func TestEventDispatcher_ConcurrentEmitAndStateSnapshot(t *testing.T) {
	d := newEventDispatcher(nil)
	defer d.Close()

	var count atomic.Int64
	unsub := d.Subscribe(func(_ context.Context, _ Event) {
		count.Add(1)
	})
	defer unsub()

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 20 {
				if j%2 == 0 {
					d.Emit(t.Context(), MessageUpdate{
						Partial: &ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: "x"}}},
					})
				} else {
					d.EmitAsync(t.Context(), ToolExecutionStart{ToolCallID: "t"})
					d.Emit(t.Context(), ToolExecutionEnd{ToolCallID: "t"})
				}
				_ = d.SnapshotObservation()
			}
			_ = id
		}(i)
	}
	wg.Wait()
	if count.Load() == 0 {
		t.Fatal("expected events to be delivered")
	}
}

func TestEventDispatcher_EmitQueueUpdateOrderingAndPostSettleDrop(t *testing.T) {
	d := newEventDispatcher(nil)
	defer d.Close()

	var got []QueueUpdate
	d.Subscribe(func(_ context.Context, ev Event) {
		if q, ok := ev.(QueueUpdate); ok {
			got = append(got, q)
		}
	})

	d.BeginRun()
	// seq=2 先到达，seq=1 随后到达时应被丢弃，防止旧计数覆盖新状态。
	d.EmitQueueUpdate(t.Context(), queueNotice{seq: 2, steering: 0, followUp: 1})
	d.EmitQueueUpdate(t.Context(), queueNotice{seq: 1, steering: 1, followUp: 1})
	d.Emit(t.Context(), AgentSettled{})
	// 结算后迟到的队列更新应被忽略。
	d.EmitQueueUpdate(t.Context(), queueNotice{seq: 3, steering: 9, followUp: 9})

	want := []QueueUpdate{{Steering: 0, FollowUp: 1}}
	if !slices.Equal(got, want) {
		t.Fatalf("got = %+v, want %+v", got, want)
	}
}
