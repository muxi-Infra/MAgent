package ai

import (
	"errors"
	"testing"
	"testing/synctest"
)

func TestSinkCloseUnblocksBlockedSendWithoutDeadlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, sink := NewAssistantMessageEventStream()
		// 填满通道缓冲，确保下一次 Send 确定阻塞在通道写入分支
		for i := range cap(s.ch) {
			if !sink.Send(TextDeltaEvent{Index: 0, Delta: "x"}) {
				t.Fatalf("send %d failed unexpectedly", i)
			}
		}

		sendDone := make(chan bool, 1)
		go func() {
			sendDone <- sink.Send(StreamDoneEvent{Message: &AssistantMessage{Model: "late"}})
		}()

		// 确定性等待发送协程阻塞在 select 上，再调用 Close 验证不会互相死锁
		synctest.Wait()

		sink.Close()

		if ok := <-sendDone; ok {
			t.Fatal("blocked Send after Close returned true")
		}

		msg, err := s.Result()
		if msg != nil || !errors.Is(err, ErrIncompleteStream) {
			t.Fatalf("Result() = (%v, %v), want (nil, ErrIncompleteStream)", msg, err)
		}
	})
}
