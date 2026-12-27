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

	// Close 后再订阅应为空操作，后续 Emit 不会触发新订阅回调；已有订阅者仍可收到收尾事件。
	d.Subscribe(func(_ context.Context, ev Event) {
		t.Fatalf("unexpected event after close: %v", ev)
	})
	d.Emit(t.Context(), TurnStart{})

	wantOrder := []string{
		"sub1:" + string(EventAgentStart),
		"sub2:" + string(EventAgentStart),
		"sub2:" + string(EventAgentSettled),
		"sub2:" + string(EventTurnStart),
	}
	if !slices.Equal(order, wantOrder) {
		t.Fatalf("order = %v, want %v", order, wantOrder)
	}
	wantExt := []EventType{EventAgentStart, EventAgentSettled, EventTurnStart}
	if !slices.Equal(extEvents, wantExt) {
		t.Fatalf("extEvents = %v, want %v", extEvents, wantExt)
	}
}

func TestEventDispatcher_BackpressureAndAsyncEmit(t *testing.T) {
	d := newEventDispatcher(nil)
	defer d.Close()

	d.BeginRun()
	var events []EventType
	var nestedDone atomic.Bool
	d.Subscribe(func(ctx context.Context, ev Event) {
		events = append(events, ev.Type())
		if ev.Type() == EventTurnStart {
			// 在回调中通过生产真实的非阻塞入口派发队列更新，不应自等死锁。
			d.EmitQueueUpdate(ctx, queueNotice{seq: 1, steering: 1})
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
		t.Fatal("nested EmitQueueUpdate did not complete")
	}
	want := []EventType{EventTurnStart, EventQueueUpdate}
	if !slices.Equal(events, want) {
		t.Fatalf("events = %v, want %v", events, want)
	}
}

func TestEventDispatcher_ConcurrentEmitAndStateSnapshot(t *testing.T) {
	d := newEventDispatcher(nil)
	defer d.Close()

	d.BeginRun()
	var count atomic.Int64
	unsub := d.Subscribe(func(_ context.Context, _ Event) {
		count.Add(1)
	})
	defer unsub()

	var seq atomic.Uint64
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 20 {
				if j%2 == 0 {
					d.Emit(t.Context(), MessageUpdate{
						Partial: &ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: "x"}}},
					})
				} else {
					d.EmitQueueUpdate(t.Context(), queueNotice{seq: seq.Add(1), steering: 1})
					d.Emit(t.Context(), ToolExecutionStart{ToolCallID: "t"})
					d.Emit(t.Context(), ToolExecutionEnd{ToolCallID: "t"})
				}
				_ = d.SnapshotObservation()
			}
		}()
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
