package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

func TestStartRunStreamingDeltaToolAndSettleOrder(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1"},
	})

	// 记录严格收尾顺序：FinishRun(落账) -> Workspace.Close(清沙箱) -> 收到 run_settled。
	var orderMu sync.Mutex
	var order []string
	record := func(step string) {
		orderMu.Lock()
		order = append(order, step)
		orderMu.Unlock()
	}
	env.store.onFinishRun = func(_ string, _ storage.RunFinish) {
		record("finish_run")
	}
	env.workspace.onClose = func(_ string) {
		record("workspace_close")
	}

	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		// Turn 0：流式思考 + 文本 + 工具调用（bash 触发 LazyWorkspace 打开）。
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			msg := &ai.AssistantMessage{
				Provider: model.Provider,
				Model:    model.ID,
				Content: []ai.Content{
					ai.ThinkingContent{Thinking: "先想"},
				},
			}
			_ = sink.Send(ai.StreamStartEvent{Partial: msg})
			_ = sink.Send(ai.ThinkingStartEvent{Index: 0})
			_ = sink.Send(ai.ThinkingDeltaEvent{Index: 0, Delta: "先想"})
			_ = sink.Send(ai.ThinkingDeltaEvent{Index: 0, Delta: "一下"})
			_ = sink.Send(ai.ThinkingEndEvent{Index: 0, Content: "先想一下"})

			_ = sink.Send(ai.TextStartEvent{Index: 1})
			_ = sink.Send(ai.TextDeltaEvent{Index: 1, Delta: "正在"})
			_ = sink.Send(ai.TextDeltaEvent{Index: 1, Delta: "执行"})
			_ = sink.Send(ai.TextEndEvent{Index: 1, Content: "正在执行"})

			_ = sink.Send(ai.ToolCallStartEvent{Index: 2, ID: "call_1", Name: "bash"})
			_ = sink.Send(ai.ToolCallDeltaEvent{Index: 2, Delta: `{"command":`})
			_ = sink.Send(ai.ToolCallDeltaEvent{Index: 2, Delta: `"echo hi"}`})
			_ = sink.Send(ai.ToolCallEndEvent{
				Index: 2,
				ToolCall: ai.ToolCall{
					ID:        "call_1",
					Name:      "bash",
					Arguments: json.RawMessage(`{"command":"echo hi"}`),
				},
			})

			sink.Done(&ai.AssistantMessage{
				Provider: model.Provider,
				Model:    model.ID,
				Content: []ai.Content{
					ai.ThinkingContent{Thinking: "先想一下"},
					ai.TextContent{Text: "正在执行"},
					ai.ToolCall{ID: "call_1", Name: "bash", Arguments: json.RawMessage(`{"command":"echo hi"}`)},
				},
				StopReason: ai.StopReasonToolUse,
				Usage:      ai.Usage{Input: 100, Output: 20, CacheRead: 10, Total: 130},
			})
		},
		// Turn 1：最终回复。
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			_ = sink.Send(ai.StreamStartEvent{Partial: &ai.AssistantMessage{Provider: model.Provider, Model: model.ID}})
			_ = sink.Send(ai.TextStartEvent{Index: 0})
			_ = sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "已"})
			_ = sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "完成"})
			_ = sink.Send(ai.TextEndEvent{Index: 0, Content: "已完成"})
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "已完成"}},
				StopReason: ai.StopReasonStop,
				Usage:      ai.Usage{Input: 120, Output: 30, Total: 150},
			})
		},
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "coder", Provider: "openai", Model: "m1", Sandbox: true},
	})

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "coder",
		Title:   "执行脚本",
		Input:   UserInput{Text: "跑一下 echo hi"},
	})
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}
	if stream.SessionID == "" || stream.RunID == "" {
		t.Fatalf("expected non-empty session/run IDs, got %+v", stream)
	}

	frames := collectStream(t, stream, 5*time.Second)
	record("received_run_settled")

	// 1. 验证帧序号从 1 严格连续递增。
	for i, f := range frames {
		if f.ID != int64(i+1) {
			t.Fatalf("frame[%d].ID = %d, want %d (event=%s)", i, f.ID, i+1, f.Event)
		}
	}

	// 2. 验证增量差分：拼接 thinking/text/tool_call arguments 还原出原文（无重复快照）。
	var gotThinking, gotTextTurn0, gotTextTurn1, gotToolArgs strings.Builder
	var sawToolStart, sawToolEnd bool
	for _, f := range frames {
		switch f.Event {
		case "message_delta":
			var d MessageDeltaEvent
			if err := json.Unmarshal(f.Data, &d); err != nil {
				t.Fatalf("unmarshal message_delta: %v", err)
			}
			switch d.ContentType {
			case "thinking":
				gotThinking.WriteString(d.Thinking)
			case "text":
				if d.TurnIndex == 0 {
					gotTextTurn0.WriteString(d.Delta)
				} else {
					gotTextTurn1.WriteString(d.Delta)
				}
			case "tool_call":
				if d.ToolCall != nil {
					gotToolArgs.WriteString(d.ToolCall.ArgumentsDelta)
				}
			}
		case "tool_start":
			sawToolStart = true
		case "tool_end":
			sawToolEnd = true
		}
	}
	if gotThinking.String() != "先想一下" {
		t.Fatalf("diffed thinking = %q, want %q", gotThinking.String(), "先想一下")
	}
	if gotTextTurn0.String() != "正在执行" || gotTextTurn1.String() != "已完成" {
		t.Fatalf("diffed text = (%q, %q), want (%q, %q)", gotTextTurn0.String(), gotTextTurn1.String(), "正在执行", "已完成")
	}
	if gotToolArgs.String() != `{"command":"echo hi"}` {
		t.Fatalf("diffed tool args = %q, want %q", gotToolArgs.String(), `{"command":"echo hi"}`)
	}
	if !sawToolStart || !sawToolEnd {
		t.Fatalf("expected tool_start and tool_end events, got start=%v end=%v", sawToolStart, sawToolEnd)
	}

	// 3. 验证 run_settled 载荷与累计 Token 用量。
	settled := decodeSettled(t, frames)
	if settled.Status != "settled" || settled.StopReason != "end_turn" || settled.LeafID == "" || settled.Error != nil {
		t.Fatalf("unexpected run_settled: %+v", settled)
	}
	if settled.Usage.InputTokens != 220 || settled.Usage.OutputTokens != 50 || settled.Usage.CacheReadTokens != 10 {
		t.Fatalf("unexpected settled usage: %+v", settled.Usage)
	}

	// 4. 验证租户用户透传到沙箱工作区，且严格按 落账 -> 清沙箱 -> 收到 run_settled 顺序执行。
	if len(env.workspace.opens) != 1 || env.workspace.opens[0].UserID != "u1" || env.workspace.opens[0].AppID != "app1" {
		t.Fatalf("unexpected workspace opens: %+v", env.workspace.opens)
	}
	orderMu.Lock()
	gotOrder := strings.Join(order, " -> ")
	orderMu.Unlock()
	if gotOrder != "finish_run -> workspace_close -> received_run_settled" {
		t.Fatalf("settle order = %q, want %q", gotOrder, "finish_run -> workspace_close -> received_run_settled")
	}

	// 5. 验证计量落库（platform_runs + platform_usage_logs + platform_daily_usage）。
	env.store.mu.Lock()
	runRec := env.store.runs[stream.RunID]
	usageCount := len(env.store.usageLogs)
	var totalDaily int64
	for _, v := range env.store.dailyUsage {
		totalDaily += v
	}
	env.store.mu.Unlock()
	if runRec.Status != storage.RunStatusSettled || usageCount != 2 || totalDaily != 280 {
		t.Fatalf("billing mismatch: run=%+v usageLogs=%d daily=%d", runRec, usageCount, totalDaily)
	}

	// 6. 收到 run_settled 后立刻发下一轮续聊不应撞上 ErrSessionBusy。
	stream2, err := env.svc.StartSessionRun(ctx, "app1", "u1", stream.SessionID, UserInput{Text: "下一轮"})
	if err != nil {
		t.Fatalf("immediate follow-up StartSessionRun failed: %v", err)
	}
	settled2 := decodeSettled(t, collectStream(t, stream2, 5*time.Second))
	if settled2.Status != "settled" {
		t.Fatalf("follow-up settled status = %q", settled2.Status)
	}
}

func TestStartRunEphemeralAndOverrideRestoredModel(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1"},
	})

	var seenModels []ai.ModelID
	var mu sync.Mutex
	env.provider.fallback = func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
		mu.Lock()
		seenModels = append(seenModels, model.ID)
		mu.Unlock()
		sink.Done(&ai.AssistantMessage{
			Provider:   model.Provider,
			Model:      model.ID,
			Content:    []ai.Content{ai.TextContent{Text: "reply"}},
			StopReason: ai.StopReasonStop,
			Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
		})
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1"},
	})

	// 1. ephemeral: true 不写 platform_sessions，结算后查历史返回 404，但计费记录落库。
	ephStream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID:   "assistant",
		Ephemeral: true,
		Input:     UserInput{Text: "一次性问答"},
	})
	if err != nil {
		t.Fatalf("ephemeral StartRun failed: %v", err)
	}
	settled := decodeSettled(t, collectStream(t, ephStream, 5*time.Second))
	if settled.Status != "settled" {
		t.Fatalf("ephemeral settled = %+v", settled)
	}
	if _, err := env.svc.ListMessages(ctx, "app1", "u1", ephStream.SessionID, "", 10); !errors.Is(err, ErrNotFound) {
		t.Fatalf("ephemeral ListMessages after settle err=%v, want ErrNotFound", err)
	}
	env.store.mu.Lock()
	_, runExists := env.store.runs[ephStream.RunID]
	env.store.mu.Unlock()
	if !runExists {
		t.Fatal("ephemeral run must still persist platform_runs record")
	}

	// 2. 持久化会话首轮用 m1，配置升级到 m2 后再发一轮必须以 m2 覆盖恢复的模型。
	sess, err := env.svc.CreateSession(ctx, "app1", "u1", "assistant", "模型升级测试")
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	s1, err := env.svc.StartSessionRun(ctx, "app1", "u1", sess.SessionID, UserInput{Text: "第一轮"})
	if err != nil {
		t.Fatalf("round 1 failed: %v", err)
	}
	collectStream(t, s1, 5*time.Second)

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m2"},
	})
	s2, err := env.svc.StartSessionRun(ctx, "app1", "u1", sess.SessionID, UserInput{Text: "第二轮"})
	if err != nil {
		t.Fatalf("round 2 failed: %v", err)
	}
	collectStream(t, s2, 5*time.Second)

	mu.Lock()
	gotModels := append([]ai.ModelID(nil), seenModels...)
	mu.Unlock()
	if len(gotModels) != 3 || gotModels[1] != "m1" || gotModels[2] != "m2" {
		t.Fatalf("expected OverrideRestoredModel m1 -> m2, got models=%v", gotModels)
	}

	// 3. Profile 删除后继续发起 Run 报 409 agent_profile_unavailable；MCP 未就绪报 503 mcp_unavailable；归档后报 ErrSessionArchived。
	env.readyErr["app1/assistant"] = ErrMCPUnavailable
	if _, err := env.svc.StartSessionRun(ctx, "app1", "u1", sess.SessionID, UserInput{Text: "mcp down"}); !errors.Is(err, ErrMCPUnavailable) {
		t.Fatalf("MCP down err=%v, want ErrMCPUnavailable", err)
	}
	delete(env.readyErr, "app1/assistant")

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "other", Provider: "openai", Model: "m2"},
	})
	if _, err := env.svc.StartSessionRun(ctx, "app1", "u1", sess.SessionID, UserInput{Text: "deleted profile"}); !errors.Is(err, ErrProfileUnavailable) {
		t.Fatalf("deleted profile err=%v, want ErrProfileUnavailable", err)
	}

	if _, err := env.svc.ArchiveSession(ctx, "app1", "u1", sess.SessionID); err != nil {
		t.Fatalf("ArchiveSession failed: %v", err)
	}
	if _, err := env.svc.StartSessionRun(ctx, "app1", "u1", sess.SessionID, UserInput{Text: "archived"}); !errors.Is(err, ErrSessionArchived) {
		t.Fatalf("archived session err=%v, want ErrSessionArchived", err)
	}
}

func TestStartRunAcquireRuntimeLeaseLifecycle(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1"},
	})

	var activeLeases atomic.Int64
	var acquiredCount atomic.Int64
	var releasedCount atomic.Int64

	origGet := env.svc.deps.GetRuntime
	env.svc.deps.AcquireRuntime = func(appID string) (*runtime.Runtime, func(), error) {
		rt, err := origGet(appID)
		if err != nil {
			return nil, nil, err
		}
		acquiredCount.Add(1)
		activeLeases.Add(1)
		var once sync.Once
		return rt, func() {
			once.Do(func() {
				activeLeases.Add(-1)
				releasedCount.Add(1)
			})
		}, nil
	}

	releaseModel := make(chan struct{})
	modelEntered := make(chan struct{})
	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			close(modelEntered)
			<-releaseModel
			msg := &ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				StopReason: ai.StopReasonStop,
				Content:    []ai.Content{ai.TextContent{Text: "lease ok"}},
				Usage:      ai.Usage{Input: 5, Output: 5, Total: 10},
			}
			sink.Done(msg)
		},
	}

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID:   "assistant",
		Ephemeral: true,
		Input:     UserInput{Text: "hello"},
	})
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}
	defer stream.Close()

	<-modelEntered
	if got := activeLeases.Load(); got != 1 {
		t.Fatalf("activeLeases during run = %d, want 1", got)
	}
	close(releaseModel)
	collectStream(t, stream, 3*time.Second)

	if got := activeLeases.Load(); got != 0 {
		t.Fatalf("activeLeases after settle = %d, want 0", got)
	}
	if acquiredCount.Load() != 1 || releasedCount.Load() != 1 {
		t.Fatalf("acquired=%d released=%d, want 1/1", acquiredCount.Load(), releasedCount.Load())
	}

	// 准入失败路径也必须释放已借出的 Runtime 租约（例如日配额已满）。
	env.store.mu.Lock()
	env.store.dailyUsage["app1|"+env.svc.statDate(env.svc.now().UTC())] = 10_000_000
	env.store.mu.Unlock()
	if _, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID:   "assistant",
		Ephemeral: true,
		Input:     UserInput{Text: "quota hit"},
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("expected ErrQuotaExceeded, got %v", err)
	}
	if got := activeLeases.Load(); got != 0 {
		t.Fatalf("activeLeases after quota reject = %d, want 0", got)
	}
}
