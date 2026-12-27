package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

func TestReconnectCursorHit410EvictionAndUncommittedFirstTurn(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, func(e *testEnv) {
		e.cfg.Limits.RunEventBufferSize = 4
	})

	startEmit := make(chan struct{})
	deltaAck := make(chan StreamFrame, 32)
	phase1Ready := make(chan struct{})
	phase2Go := make(chan struct{})
	phase2Ready := make(chan struct{})
	finishGo := make(chan struct{})
	testDone := make(chan struct{})
	defer close(testDone)

	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		func(sctx context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			waitSignal := func(ch <-chan struct{}) bool {
				select {
				case <-ch:
					return true
				case <-sctx.Done():
					return false
				case <-testDone:
					return false
				}
			}
			// 每发送一个增量后等待观测订阅者确认广播器真正产出独立帧，避免依赖 30Hz 窗口的脆弱 sleep。
			sendDeltaAndWait := func(delta string) bool {
				_ = sink.Send(ai.TextDeltaEvent{Index: 0, Delta: delta})
				select {
				case <-deltaAck:
					return true
				case <-sctx.Done():
					return false
				case <-testDone:
					return false
				}
			}

			if !waitSignal(startEmit) {
				return
			}
			_ = sink.Send(ai.StreamStartEvent{Partial: &ai.AssistantMessage{Provider: model.Provider, Model: model.ID}})
			_ = sink.Send(ai.TextStartEvent{Index: 0})
			if !sendDeltaAndWait("你") || !sendDeltaAndWait("好") {
				return
			}
			close(phase1Ready)

			if !waitSignal(phase2Go) {
				return
			}
			for _, tok := range []string{"A", "B", "C", "D", "E", "F"} {
				if !sendDeltaAndWait(tok) {
					return
				}
			}
			close(phase2Ready)

			if !waitSignal(finishGo) {
				return
			}
			_ = sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "!"})
			_ = sink.Send(ai.TextEndEvent{Index: 0, Content: "你好ABCDEF!"})
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "你好ABCDEF!"}},
				StopReason: ai.StopReasonStop,
				Usage:      ai.Usage{Input: 10, Output: 10, Total: 20},
			})
		},
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1"},
	})

	// slowSub 故意不消费，用于验证 Q3 慢客户端写满队列被主动踢断。
	slowSub, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "assistant",
		Input:   UserInput{Text: "首轮未落盘提问"},
	})
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}
	defer slowSub.Close()

	// 挂载独立观测订阅者实时消费所有事件，确认每个 delta 已真正通过 runBroadcaster 发布。
	obsSub, err := env.svc.SubscribeEvents(ctx, "app1", "u1", slowSub.SessionID, slowSub.RunID, 0)
	if err != nil {
		t.Fatalf("observer SubscribeEvents failed: %v", err)
	}
	var obsWG sync.WaitGroup
	obsWG.Add(1)
	go func() {
		defer obsWG.Done()
		for f := range obsSub.Events {
			if f.Event == "message_delta" {
				select {
				case deltaAck <- f:
				case <-testDone:
					return
				}
			}
		}
	}()
	defer func() {
		obsSub.Close()
		obsWG.Wait()
	}()

	close(startEmit)
	<-phase1Ready

	snap1, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", slowSub.SessionID)
	if err != nil || snap1.LastEventID < 2 || !strings.Contains(string(snap1.StreamingMessage), "你好") {
		t.Fatalf("unexpected phase1 snapshot: snap=%+v err=%v", snap1, err)
	}

	// 1. 首轮未落盘期间：ListMessages 必须合并内存首轮用户消息，并附带 active_run_id 与 after_event_id。
	page, err := env.svc.ListMessages(ctx, "app1", "u1", slowSub.SessionID, "", 50)
	if err != nil {
		t.Fatalf("ListMessages during active first turn failed: %v", err)
	}
	if page.ActiveRunID != slowSub.RunID || page.AfterEventID == nil || *page.AfterEventID < 2 {
		t.Fatalf("unexpected active page cursor: %+v", page)
	}
	if len(page.Messages) != 1 || page.Messages[0].Role != "user" || !strings.Contains(string(page.Messages[0].Content), "首轮未落盘提问") {
		t.Fatalf("expected uncommitted first-turn user message, got %+v", page.Messages)
	}

	// 2. 运行期间禁止归档；跨用户订阅返回 403。
	if _, err := env.svc.ArchiveSession(ctx, "app1", "u1", slowSub.SessionID); !errors.Is(err, ErrSessionBusy) {
		t.Fatalf("ArchiveSession while active err=%v, want ErrSessionBusy", err)
	}
	if _, err := env.svc.SubscribeEvents(ctx, "app1", "u2", slowSub.SessionID, slowSub.RunID, 0); !errors.Is(err, ErrForbidden) {
		t.Fatalf("cross-user SubscribeEvents err=%v, want ErrForbidden", err)
	}

	// 3. 游标命中环形缓冲：从 after_event_id=1 重连，必须先补发 frame id=2（无跳帧）。
	hitSub, err := env.svc.SubscribeEvents(ctx, "app1", "u1", slowSub.SessionID, slowSub.RunID, 1)
	if err != nil {
		t.Fatalf("SubscribeEvents cursor hit failed: %v", err)
	}
	select {
	case f := <-hitSub.Events:
		if f.ID != 2 {
			t.Fatalf("replayed frame ID = %d, want 2", f.ID)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for replayed frame 2")
	}
	hitSub.Close()

	// 4. 触发环形缓冲溢出（容量 4，再发 6 帧），验证慢客户端被主动踢断且旧游标返回 410。
	close(phase2Go)
	<-phase2Ready

	snap2, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", slowSub.SessionID)
	if err != nil || snap2.LastEventID < 8 || !strings.Contains(string(snap2.StreamingMessage), "你好ABCDEF") {
		t.Fatalf("unexpected phase2 snapshot: snap=%+v err=%v", snap2, err)
	}

	// 排空 slowSub 缓冲区内残留帧后，通道应当已被关闭且最后一条不是 run_settled。
	var slowFrames []StreamFrame
	slowClosed := false
	drainTimer := time.NewTimer(2 * time.Second)
	defer drainTimer.Stop()
	for !slowClosed {
		select {
		case f, ok := <-slowSub.Events:
			if !ok {
				slowClosed = true
				break
			}
			slowFrames = append(slowFrames, f)
		case <-drainTimer.C:
			t.Fatal("slow subscriber channel was not evicted/closed on overflow")
		}
	}
	if len(slowFrames) > 0 && slowFrames[len(slowFrames)-1].Event == "run_settled" {
		t.Fatal("evicted slow subscriber must not receive premature run_settled")
	}

	// 携带旧游标 1 重连应返回 410 cursor_expired。
	if _, err := env.svc.SubscribeEvents(ctx, "app1", "u1", slowSub.SessionID, slowSub.RunID, 1); !errors.Is(err, ErrCursorExpired) {
		t.Fatalf("expired cursor err=%v, want ErrCursorExpired", err)
	}

	// 5. 410 标准恢复闭环：拉快照拿到完整 streaming_message 与最新 last_event_id，再按该游标续流直到 run_settled。
	snap, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", slowSub.SessionID)
	if err != nil {
		t.Fatalf("recovery GetSessionSnapshot failed: %v", err)
	}
	if !strings.Contains(string(snap.StreamingMessage), "你好ABCDEF") {
		t.Fatalf("snapshot streaming_message missing full prefix: %s", snap.StreamingMessage)
	}
	recoveredSub, err := env.svc.SubscribeEvents(ctx, "app1", "u1", slowSub.SessionID, "", snap.LastEventID)
	if err != nil {
		t.Fatalf("recovery SubscribeEvents failed: %v", err)
	}

	close(finishGo)
	recoveredFrames := collectStream(t, recoveredSub, 5*time.Second)
	settled := decodeSettled(t, recoveredFrames)
	if settled.Status != "settled" {
		t.Fatalf("recovered run_settled = %+v", settled)
	}

	// 结算后订阅应返回 409 run_not_active。
	if _, err := env.svc.SubscribeEvents(ctx, "app1", "u1", slowSub.SessionID, slowSub.RunID, 0); !errors.Is(err, ErrRunNotActive) {
		t.Fatalf("SubscribeEvents after settle err=%v, want ErrRunNotActive", err)
	}
}

func TestSteerAndAbortActiveRun(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	toolEntered := make(chan struct{})
	toolRelease := make(chan struct{})
	var sawSteered bool
	var mu sync.Mutex

	holdTool := &funcTool{
		decl: ai.Tool{
			Name:        "check_order",
			Description: "查询订单",
			Parameters:  json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}}}`),
		},
		exec: func(ctx context.Context, _ json.RawMessage) (agent.ToolResult, error) {
			close(toolEntered)
			select {
			case <-toolRelease:
				return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "订单已发货"}}}, nil
			case <-ctx.Done():
				return agent.ToolResult{IsError: true, Content: []ai.Content{ai.TextContent{Text: "aborted"}}}, ctx.Err()
			}
		},
	}

	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		// Turn 0：调用 check_order
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider: model.Provider,
				Model:    model.ID,
				Content: []ai.Content{
					ai.ToolCall{ID: "c1", Name: "check_order", Arguments: json.RawMessage(`{"id":"1"}`)},
				},
				StopReason: ai.StopReasonToolUse,
				Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
			})
		},
		// Turn 1：检查是否收到 Steer 插话消息
		func(_ context.Context, _ int, model *ai.Model, req ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			for _, m := range req.Messages {
				if um, ok := m.(*ai.UserMessage); ok {
					for _, c := range um.Content {
						if tc, ok := c.(ai.TextContent); ok && strings.Contains(tc.Text, "改查物流") {
							mu.Lock()
							sawSteered = true
							mu.Unlock()
						}
					}
				}
			}
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "已按新要求核对物流"}},
				StopReason: ai.StopReasonStop,
				Usage:      ai.Usage{Input: 20, Output: 10, Total: 30},
			})
		},
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1", Tools: []string{"check_order"}},
	}, holdTool)

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "assistant",
		Input:   UserInput{Text: "帮我处理订单"},
	})
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}

	<-toolEntered
	steerRes, err := env.svc.Steer(ctx, "app1", "u1", stream.SessionID, UserInput{Text: "先别退款，改查物流"})
	if err != nil {
		t.Fatalf("Steer failed: %v", err)
	}
	if steerRes.RunID != stream.RunID || steerRes.Disposition != "queued" {
		t.Fatalf("unexpected SteerResult: %+v", steerRes)
	}
	close(toolRelease)

	settled := decodeSettled(t, collectStream(t, stream, 5*time.Second))
	if settled.Status != "settled" {
		t.Fatalf("steered run status = %q, want settled", settled.Status)
	}
	mu.Lock()
	gotSteer := sawSteered
	mu.Unlock()
	if !gotSteer {
		t.Fatal("Turn 1 did not receive steered message")
	}

	// 无活跃 Run 时 Steer/Abort 均返回 409 run_not_active。
	if _, err := env.svc.Steer(ctx, "app1", "u1", stream.SessionID, UserInput{Text: "idle"}); !errors.Is(err, ErrRunNotActive) {
		t.Fatalf("idle Steer err=%v, want ErrRunNotActive", err)
	}
	if _, err := env.svc.Abort(ctx, "app1", "u1", stream.SessionID); !errors.Is(err, ErrRunNotActive) {
		t.Fatalf("idle Abort err=%v, want ErrRunNotActive", err)
	}

	// 测试 Abort（含 ephemeral 运行期控制）：阻塞流式响应直到被 Abort。
	streamStarted := make(chan struct{})
	env.provider.fallback = func(sctx context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
		_ = sink.Send(ai.StreamStartEvent{Partial: &ai.AssistantMessage{Provider: model.Provider, Model: model.ID}})
		_ = sink.Send(ai.TextStartEvent{Index: 0})
		_ = sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "正在处理"})
		close(streamStarted)
		<-sctx.Done()
	}

	abortStream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID:   "assistant",
		Ephemeral: true,
		Input:     UserInput{Text: "会中途取消的请求"},
	})
	if err != nil {
		t.Fatalf("ephemeral StartRun for abort failed: %v", err)
	}
	<-streamStarted

	// ephemeral 运行期也支持 GetSessionSnapshot。
	ephSnap, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", abortStream.SessionID)
	if err != nil || !ephSnap.IsStreaming || ephSnap.ActiveRunID != abortStream.RunID {
		t.Fatalf("ephemeral active snapshot = (%+v, %v)", ephSnap, err)
	}

	abortRes, err := env.svc.Abort(ctx, "app1", "u1", abortStream.SessionID)
	if err != nil || !abortRes.Aborted || abortRes.RunID != abortStream.RunID {
		t.Fatalf("Abort = (%+v, %v)", abortRes, err)
	}

	abortSettled := decodeSettled(t, collectStream(t, abortStream, 5*time.Second))
	if abortSettled.Status != "aborted" || abortSettled.StopReason != "aborted" {
		t.Fatalf("abort settled = %+v, want status=aborted stop_reason=aborted", abortSettled)
	}
	env.store.mu.Lock()
	abortRec := env.store.runs[abortStream.RunID]
	env.store.mu.Unlock()
	if abortRec.Status != storage.RunStatusAborted {
		t.Fatalf("platform_runs status = %q, want aborted", abortRec.Status)
	}
}

type funcTool struct {
	decl ai.Tool
	exec func(ctx context.Context, args json.RawMessage) (agent.ToolResult, error)
}

func (f *funcTool) Declaration() ai.Tool { return f.decl }
func (f *funcTool) Execute(ctx context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	return f.exec(ctx, call.Arguments)
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}
