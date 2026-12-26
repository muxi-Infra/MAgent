package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

func TestBroadcasterTrimSpaceToolArgsNoDuplicateDelta(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	noopTool := &funcTool{
		decl: ai.Tool{
			Name:        "query",
			Description: "查询",
			Parameters:  json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}}}`),
		},
		exec: func(context.Context, json.RawMessage) (agent.ToolResult, error) {
			return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
		},
	}

	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		// 模拟真实 Provider：流式参数含首尾空白/换行，ToolCallEndEvent 时经过 strings.TrimSpace。
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			_ = sink.Send(ai.StreamStartEvent{Partial: &ai.AssistantMessage{Provider: model.Provider, Model: model.ID}})
			_ = sink.Send(ai.ToolCallStartEvent{Index: 0, ID: "c1", Name: "query"})
			_ = sink.Send(ai.ToolCallDeltaEvent{Index: 0, Delta: " {\"id\":\"1\"}\n"})
			time.Sleep(40 * time.Millisecond)
			_ = sink.Send(ai.ToolCallEndEvent{
				Index: 0,
				ToolCall: ai.ToolCall{
					ID:        "c1",
					Name:      "query",
					Arguments: json.RawMessage(`{"id":"1"}`),
				},
			})
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.ToolCall{ID: "c1", Name: "query", Arguments: json.RawMessage(`{"id":"1"}`)}},
				StopReason: ai.StopReasonToolUse,
				Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
			})
		},
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "done"}},
				StopReason: ai.StopReasonStop,
				Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
			})
		},
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1", Tools: []string{"query"}},
	}, noopTool)

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "assistant",
		Input:   UserInput{Text: "查 1"},
	})
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}
	frames := collectStream(t, stream, 5*time.Second)

	var combined strings.Builder
	for _, f := range frames {
		if f.Event != "message_delta" {
			continue
		}
		var d MessageDeltaEvent
		if err := json.Unmarshal(f.Data, &d); err != nil {
			t.Fatal(err)
		}
		if d.ContentType == "tool_call" && d.ToolCall != nil {
			combined.WriteString(d.ToolCall.ArgumentsDelta)
		}
	}
	var parsed map[string]string
	if err := json.Unmarshal([]byte(combined.String()), &parsed); err != nil || parsed["id"] != "1" {
		t.Fatalf("combined tool_call arguments_delta must be valid single JSON, got %q (err=%v)", combined.String(), err)
	}
}

func TestAllowedModelsGateStartRun404ContentNullAndLimitStopReason(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	// 故意置空 CheckAgentReady，验证 service 自身在准入层强校验 allowed_models 与 404/409 区分。
	env.svc.deps.CheckAgentReady = nil

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1", MaxToolCalls: 1},
		{Name: "other", Provider: "openai", Model: "m2"},
	})

	// 1. C6：POST /v1/runs（StartRun）传入不存在的 agent_id 必须返回 404 ErrNotFound（而非 409 ErrProfileUnavailable）。
	if _, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "nonexistent-agent",
		Input:   UserInput{Text: "hi"},
	}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("StartRun unknown agent err=%v, want ErrNotFound (404)", err)
	}

	// 2. A1：管理员从 allowed_models 撤回 openai/m1 后，即使未注入 CheckAgentReady，service 自身也必须拦截返回 403 ErrForbidden。
	env.store.putApp(storage.App{
		AppID:  "app1",
		Name:   "App 1",
		Status: storage.AppStatusActive,
		AppPolicy: storage.AppPolicy{
			AllowedModels:         []string{"openai/m2"},
			MaxQPS:                100,
			MaxConcurrentRuns:     10,
			MaxUserConcurrentRuns: 3,
			DailyTokenLimit:       100000,
		},
	})
	if _, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "assistant",
		Input:   UserInput{Text: "blocked model"},
	}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("revoked model StartRun err=%v, want ErrForbidden (403)", err)
	}

	// 恢复白名单测试后续项。
	env.store.putApp(storage.App{
		AppID:  "app1",
		Name:   "App 1",
		Status: storage.AppStatusActive,
		AppPolicy: storage.AppPolicy{
			AllowedModels:         []string{"openai/m1", "openai/m2"},
			MaxQPS:                100,
			MaxConcurrentRuns:     10,
			MaxUserConcurrentRuns: 3,
			DailyTokenLimit:       100000,
		},
	})

	// 3. C8：历史消息中 content 为 null 的失败 AssistantMessage，ListMessages 必须归一化为 JSON 数组 []，不得返回内部对象。
	sess, err := env.svc.CreateSession(ctx, "app1", "u1", "assistant", "空内容测试")
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	st, err := env.store.ForRun(false).Open(ctx, sess.SessionID)
	if err != nil {
		t.Fatalf("open store failed: %v", err)
	}
	rawFailed, _ := json.Marshal(&ai.AssistantMessage{
		Provider:     "openai",
		Model:        "m1",
		Content:      nil,
		StopReason:   ai.StopReasonError,
		ErrorMessage: "upstream timeout",
	})
	if err := st.Append(ctx, &store.MessageEntry{
		BaseEntry: store.BaseEntry{ID: "e_null", Timestamp: time.Now().UTC()},
		Role:      "assistant",
		Payload:   rawFailed,
	}); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	page, err := env.svc.ListMessages(ctx, "app1", "u1", sess.SessionID, "", 10)
	if err != nil || len(page.Messages) != 1 {
		t.Fatalf("ListMessages failed: page=%+v err=%v", page, err)
	}
	if strings.TrimSpace(string(page.Messages[0].Content)) != "[]" {
		t.Fatalf("content: null message must serialize as [], got %s", page.Messages[0].Content)
	}

	// 4. C9：达到 max tool calls 上限时 stop_reason 应为 max_tool_calls 而非硬编码 max_turns。
	noopTool := &funcTool{
		decl: ai.Tool{Name: "t1", Description: "t1", Parameters: json.RawMessage(`{"type":"object"}`)},
		exec: func(context.Context, json.RawMessage) (agent.ToolResult, error) {
			return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
		},
	}
	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "limited", Provider: "openai", Model: "m1", Tools: []string{"t1"}, MaxToolCalls: 1},
	}, noopTool)
	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider: model.Provider,
				Model:    model.ID,
				Content: []ai.Content{
					ai.ToolCall{ID: "c1", Name: "t1", Arguments: json.RawMessage(`{}`)},
					ai.ToolCall{ID: "c2", Name: "t1", Arguments: json.RawMessage(`{}`)},
				},
				StopReason: ai.StopReasonToolUse,
				Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
			})
		},
	}
	limStream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID:   "limited",
		Ephemeral: true,
		Input:     UserInput{Text: "触发工具次数护栏"},
	})
	if err != nil {
		t.Fatalf("StartRun limited failed: %v", err)
	}
	limSettled := decodeSettled(t, collectStream(t, limStream, 5*time.Second))
	if limSettled.Status != "error" || limSettled.StopReason != "max_tool_calls" {
		t.Fatalf("max tool calls settled = %+v, want status=error stop_reason=max_tool_calls", limSettled)
	}
}

func TestSnapshotAtomicityNoDuplicateOnReconnect(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	// 发射 25 个带延迟的增量字，同时并发高频抓取 GetSessionSnapshot，
	// 断言快照中的 streaming_message 绝不会领先于同一次返回的 last_event_id（防止 410 重连后拼出重字）。
	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			_ = sink.Send(ai.StreamStartEvent{Partial: &ai.AssistantMessage{Provider: model.Provider, Model: model.ID}})
			_ = sink.Send(ai.TextStartEvent{Index: 0})
			var acc strings.Builder
			for i := 0; i < 12; i++ {
				_ = sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "字"})
				acc.WriteString("字")
				time.Sleep(35 * time.Millisecond)
			}
			_ = sink.Send(ai.TextEndEvent{Index: 0, Content: acc.String()})
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: acc.String()}},
				StopReason: ai.StopReasonStop,
				Usage:      ai.Usage{Input: 10, Output: 12, Total: 22},
			})
		},
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1"},
	})

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "assistant",
		Input:   UserInput{Text: "原子快照测试"},
	})
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}

	// 并发高频拉取快照并在拿到首个非空 streaming_message 时立刻从 snap.LastEventID 续流，
	// 验证 "快照已有前缀 + 续流收到的后续 delta" 严格等于最终 12 个字，绝不重复、绝不漏字。
	var recovered *RunStream
	var snapPrefix string
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", stream.SessionID)
		if err != nil || !snap.IsStreaming {
			break
		}
		if len(snap.StreamingMessage) > 0 {
			var sm struct {
				Content []struct {
					Text string `json:"text"`
				} `json:"content"`
			}
			if err := json.Unmarshal(snap.StreamingMessage, &sm); err == nil && len(sm.Content) > 0 && len([]rune(sm.Content[0].Text)) >= 3 {
				sub, subErr := env.svc.SubscribeEvents(ctx, "app1", "u1", stream.SessionID, snap.ActiveRunID, snap.LastEventID)
				if subErr == nil {
					recovered = sub
					snapPrefix = sm.Content[0].Text
					break
				}
			}
		}
		time.Sleep(2 * time.Millisecond)
	}

	if recovered == nil {
		t.Fatal("failed to capture mid-stream snapshot and resubscribe")
	}
	recFrames := collectStream(t, recovered, 5*time.Second)
	collectStream(t, stream, 5*time.Second)

	var tail strings.Builder
	for _, f := range recFrames {
		if f.Event != "message_delta" {
			continue
		}
		var d MessageDeltaEvent
		if err := json.Unmarshal(f.Data, &d); err == nil && d.ContentType == "text" {
			tail.WriteString(d.Delta)
		}
	}
	reconstructed := snapPrefix + tail.String()
	want := strings.Repeat("字", 12)
	if reconstructed != want {
		t.Fatalf("snapshot(%q) + tail(%q) = %q, want %q (len %d vs 12)",
			snapPrefix, tail.String(), reconstructed, want, len([]rune(reconstructed)))
	}
}

func TestListMessagesFlushesBroadcasterNoDuplicateMessageEnd(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	toolEntered := make(chan struct{})
	toolRelease := make(chan struct{})
	holdTool := &funcTool{
		decl: ai.Tool{Name: "wait_step", Description: "等待", Parameters: json.RawMessage(`{"type":"object"}`)},
		exec: func(context.Context, json.RawMessage) (agent.ToolResult, error) {
			close(toolEntered)
			<-toolRelease
			return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "step_ok"}}}, nil
		},
	}

	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		// Turn 0：先落盘 UserMessage + AssistantMessage（含 tool_call），随后阻塞在工具执行中。
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider: model.Provider,
				Model:    model.ID,
				Content: []ai.Content{
					ai.TextContent{Text: "TURN0_ASSISTANT"},
					ai.ToolCall{ID: "c1", Name: "wait_step", Arguments: json.RawMessage(`{}`)},
				},
				StopReason: ai.StopReasonToolUse,
				Usage:      ai.Usage{Input: 10, Output: 10, Total: 20},
			})
		},
		// Turn 1：最终回复。
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "TURN1_FINAL"}},
				StopReason: ai.StopReasonStop,
				Usage:      ai.Usage{Input: 20, Output: 10, Total: 30},
			})
		},
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1", Tools: []string{"wait_step"}},
	}, holdTool)

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "assistant",
		Input:   UserInput{Text: "TURN0_USER"},
	})
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}
	<-toolEntered

	// 此时 Turn 0 的 User + Assistant 已落盘：ListMessages 必须先 Flush 广播器再返回 after_event_id。
	page, err := env.svc.ListMessages(ctx, "app1", "u1", stream.SessionID, "", 50)
	if err != nil {
		t.Fatalf("ListMessages failed: %v", err)
	}
	if page.AfterEventID == nil || len(page.Messages) < 2 {
		t.Fatalf("expected >=2 persisted messages and non-nil after_event_id, got %+v", page)
	}

	reconnected, err := env.svc.SubscribeEvents(ctx, "app1", "u1", stream.SessionID, page.ActiveRunID, *page.AfterEventID)
	if err != nil {
		t.Fatalf("SubscribeEvents from ListMessages cursor failed: %v", err)
	}
	close(toolRelease)

	recFrames := collectStream(t, reconnected, 5*time.Second)
	collectStream(t, stream, 5*time.Second)

	// 续流中不得重复收到已在 ListMessages 中返回的 Turn 0 user / assistant message_end。
	for _, f := range recFrames {
		if f.Event != "message_end" {
			continue
		}
		if strings.Contains(string(f.Data), "TURN0_USER") || strings.Contains(string(f.Data), "TURN0_ASSISTANT") {
			t.Fatalf("reconnected stream duplicated already-listed Turn 0 message_end: %s", f.Data)
		}
	}
	if settled := decodeSettled(t, recFrames); settled.Status != "settled" {
		t.Fatalf("reconnected settled = %+v", settled)
	}
}
