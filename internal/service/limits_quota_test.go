package service

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

func TestFourLevelRateAndConcurrencyLimits(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	// 固定时钟，确定性测试令牌桶（无需真实等待）。
	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	env.svc.nowFn = func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		curTime = curTime.Add(d)
		clockMu.Unlock()
	}

	// 配置：max_qps=2, max_concurrent_runs=4, max_user_concurrent_runs=2, 沙箱固定=1。
	env.store.putApp(storage.App{
		AppID:  "app1",
		Name:   "App 1",
		Status: storage.AppStatusActive,
		AppPolicy: storage.AppPolicy{
			MaxQPS:                2,
			MaxConcurrentRuns:     4,
			MaxUserConcurrentRuns: 2,
			DailyTokenLimit:       100000,
		},
	})

	release := make(chan struct{})
	env.provider.fallback = func(sctx context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
		select {
		case <-release:
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "done"}},
				StopReason: ai.StopReasonStop,
				Usage:      ai.Usage{Input: 5, Output: 5, Total: 10},
			})
		case <-sctx.Done():
		}
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "chat", Provider: "openai", Model: "m1", Sandbox: false},
		{Name: "coder", Provider: "openai", Model: "m1", Sandbox: true},
	})

	// 1. max_qps=2：同一时刻放行 2 个请求，第 3 个立刻触发 ErrRateLimited (429)。
	s1, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{AgentID: "chat", Ephemeral: true, Input: UserInput{Text: "r1"}})
	if err != nil {
		t.Fatalf("r1 failed: %v", err)
	}
	s2, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{AgentID: "chat", Ephemeral: true, Input: UserInput{Text: "r2"}})
	if err != nil {
		t.Fatalf("r2 failed: %v", err)
	}
	if _, err := env.svc.StartRun(ctx, "app1", "u2", StartRunRequest{AgentID: "chat", Ephemeral: true, Input: UserInput{Text: "r3-qps"}}); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("3rd burst request err=%v, want ErrRateLimited", err)
	}

	// 推进时钟 1 秒补充令牌，测试单用户非沙箱并发上限 (2)：u1 第 3 个非沙箱 Run 应触发 ErrConcurrencyLimited。
	advance(time.Second)
	if _, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{AgentID: "chat", Ephemeral: true, Input: UserInput{Text: "u1-3rd-chat"}}); !errors.Is(err, ErrConcurrencyLimited) {
		t.Fatalf("u1 3rd non-sandbox err=%v, want ErrConcurrencyLimited", err)
	}

	// 2. 单用户沙箱并发固定为 1：u1 发起第 1 个沙箱 Run 成功，第 2 个沙箱 Run 触发 ErrSandboxConcurrency。
	advance(time.Second)
	sb1, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{AgentID: "coder", Ephemeral: true, Input: UserInput{Text: "u1-sb1"}})
	if err != nil {
		t.Fatalf("u1 first sandbox run failed: %v", err)
	}
	if _, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{AgentID: "coder", Ephemeral: true, Input: UserInput{Text: "u1-sb2"}}); !errors.Is(err, ErrSandboxConcurrency) {
		t.Fatalf("u1 2nd sandbox err=%v, want ErrSandboxConcurrency", err)
	}

	// 3. 业务级总并发上限 (4)：u2 再开 1 个达到 4/4，第 5 个（来自 u3）触发 ErrConcurrencyLimited。
	advance(time.Second)
	s4, err := env.svc.StartRun(ctx, "app1", "u2", StartRunRequest{AgentID: "chat", Ephemeral: true, Input: UserInput{Text: "u2-r1"}})
	if err != nil {
		t.Fatalf("4th app run failed: %v", err)
	}
	if _, err := env.svc.StartRun(ctx, "app1", "u3", StartRunRequest{AgentID: "chat", Ephemeral: true, Input: UserInput{Text: "u3-over-app"}}); !errors.Is(err, ErrConcurrencyLimited) {
		t.Fatalf("5th app run err=%v, want ErrConcurrencyLimited", err)
	}

	// 放行全部在途 Run，确认收到 run_settled 后并发槽位全部释放。
	close(release)
	for _, st := range []*RunStream{s1, s2, sb1, s4} {
		if settled := decodeSettled(t, collectStream(t, st, 5*time.Second)); settled.Status != "settled" {
			t.Fatalf("expected settled, got %+v", settled)
		}
	}

	advance(time.Second)
	sbAfter, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{AgentID: "coder", Ephemeral: true, Input: UserInput{Text: "after-release"}})
	if err != nil {
		t.Fatalf("sandbox run after slot release failed: %v", err)
	}
	collectStream(t, sbAfter, 5*time.Second)
}

func TestDailyQuotaEntryGateMidRunBreakerAndZeroUnlimited(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	// 设置日配额软上限为 100 tokens。
	env.store.putApp(storage.App{
		AppID:  "app1",
		Name:   "App 1",
		Status: storage.AppStatusActive,
		AppPolicy: storage.AppPolicy{
			MaxQPS:                100,
			MaxConcurrentRuns:     10,
			MaxUserConcurrentRuns: 3,
			DailyTokenLimit:       100,
		},
	})

	noopTool := &funcTool{
		decl: ai.Tool{
			Name:        "ping",
			Description: "ping",
			Parameters:  json.RawMessage(`{"type":"object"}`),
		},
		exec: func(context.Context, json.RawMessage) (agent.ToolResult, error) {
			return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "pong"}}}, nil
		},
	}

	turn2Called := false
	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		// Turn 0 消耗 110 tokens（含 CacheRead=30，按 Q2 全口径计入），且请求调用工具触发下一轮。
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider: model.Provider,
				Model:    model.ID,
				Content: []ai.Content{
					ai.ToolCall{ID: "c1", Name: "ping", Arguments: json.RawMessage(`{}`)},
				},
				StopReason: ai.StopReasonToolUse,
				Usage:      ai.Usage{Input: 60, Output: 20, CacheRead: 30}, // Total=0 -> 按四维求和=110
			})
		},
		// Turn 1 不应被调用，因为 BeforeNextTurn 必须熔断。
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			turn2Called = true
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "should not run"}},
				StopReason: ai.StopReasonStop,
			})
		},
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1", Tools: []string{"ping"}},
	}, noopTool)

	// 1. 入口当日用量 0 < 100 放行；Turn 0 结束后累加到 110 >= 100，BeforeNextTurn 阻断 Turn 1。
	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "assistant",
		Input:   UserInput{Text: "触发轮间配额熔断"},
	})
	if err != nil {
		t.Fatalf("StartRun should pass entry gate, got err=%v", err)
	}
	settled := decodeSettled(t, collectStream(t, stream, 5*time.Second))
	if turn2Called {
		t.Fatal("Turn 1 must be blocked by BeforeNextTurn quota circuit breaker")
	}
	if settled.Status != "error" || settled.StopReason != "quota_exceeded" || settled.Error == nil || settled.Error.Code != "quota_exceeded" {
		t.Fatalf("unexpected quota-broken run_settled: %+v", settled)
	}

	// 2. 再次发起新 Run，入口直接拦截返回 ErrQuotaExceeded (429)，且不产生空持久化会话。
	beforeSessions, _, _ := env.svc.ListSessions(ctx, "app1", "u1", storage.SessionStatusActive, 1, 100)
	if _, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "assistant",
		Input:   UserInput{Text: "应被入口拦截"},
	}); !errors.Is(err, ErrQuotaExceeded) {
		t.Fatalf("entry quota gate err=%v, want ErrQuotaExceeded", err)
	}
	afterSessions, _, _ := env.svc.ListSessions(ctx, "app1", "u1", storage.SessionStatusActive, 1, 100)
	if len(afterSessions) != len(beforeSessions) {
		t.Fatalf("rejected StartRun leaked persistent session: before=%d after=%d", len(beforeSessions), len(afterSessions))
	}

	// 3. Q2：限额配置为 0 时视为不限制，可立即放行。
	env.store.putApp(storage.App{
		AppID:  "app1",
		Name:   "App 1",
		Status: storage.AppStatusActive,
		AppPolicy: storage.AppPolicy{
			MaxQPS:                0,
			MaxConcurrentRuns:     0,
			MaxUserConcurrentRuns: 0,
			DailyTokenLimit:       0,
		},
	})
	env.provider.handlers = nil
	unlimitedStream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID:   "assistant",
		Ephemeral: true,
		Input:     UserInput{Text: "不限制放行"},
	})
	if err != nil {
		t.Fatalf("zero-limit unlimited StartRun failed: %v", err)
	}
	if s := decodeSettled(t, collectStream(t, unlimitedStream, 5*time.Second)); s.Status != "settled" {
		t.Fatalf("unlimited run status = %q, want settled", s.Status)
	}
}

func TestCompactionUsageRecordedToUsageLogsAndDailyUsage(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	// 构造一个小 ContextWindow 模型并启用自动压缩，触发真实的 CompactionEnd 计费链路。
	env.provider.models = []*ai.Model{
		{BaseModel: ai.BaseModel{Provider: "openai", ID: "m1"}, ContextWindow: 400, MaxTokens: 100},
	}
	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		// 第 1 次模型调用：主回答（故意返回大 Input 触发阈值压缩）
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "这是一条较长的回复，用来推动上下文超过阈值触发 L2 摘要压缩。"}},
				StopReason: ai.StopReasonStop,
				Usage:      ai.Usage{Input: 350, Output: 40, Total: 390},
			})
		},
		// 第 2 次模型调用：L2 Compaction 摘要调用
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "对话摘要"}},
				StopReason: ai.StopReasonStop,
				Usage:      ai.Usage{Input: 80, Output: 25, Total: 105},
			})
		},
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{
			Name:     "assistant",
			Provider: "openai",
			Model:    "m1",
			Compaction: &session.CompactionPolicy{
				Disabled:         false,
				ReserveTokens:    50,
				KeepRecentTokens: 10,
			},
		},
	})

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "assistant",
		Input:   UserInput{Text: "请详细总结以下长段内容并保留关键要点，好让后续轮次触发压缩。"},
	})
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}
	settled := decodeSettled(t, collectStream(t, stream, 5*time.Second))
	if settled.Status != "settled" {
		t.Fatalf("settled = %+v", settled)
	}

	env.store.mu.Lock()
	var infCount, compCount int
	var dailyTotal int64
	for _, l := range env.store.usageLogs {
		switch l.UsageType {
		case storage.UsageTypeInference:
			infCount++
		case storage.UsageTypeCompaction:
			compCount++
		}
	}
	for _, v := range env.store.dailyUsage {
		dailyTotal += v
	}
	env.store.mu.Unlock()

	if infCount != 1 || compCount != 1 {
		t.Fatalf("usage log counts inference=%d compaction=%d, want 1 and 1", infCount, compCount)
	}
	if dailyTotal != 495 {
		t.Fatalf("dailyTotal = %d, want 495 (390 inference + 105 compaction)", dailyTotal)
	}
}
