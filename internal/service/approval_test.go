package service

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

func TestParallelApprovalApproveRejectDuplicateAndEventOrder(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	safeExecuted := make(chan struct{})
	var refundACalled, refundBCalled atomic.Int32

	safeTool := &funcTool{
		decl: ai.Tool{Name: "safe_query", Description: "安全查询", Parameters: json.RawMessage(`{"type":"object"}`)},
		exec: func(context.Context, json.RawMessage) (agent.ToolResult, error) {
			close(safeExecuted)
			return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "query_ok"}}}, nil
		},
	}
	refundTool := &funcTool{
		decl: ai.Tool{Name: "refund", Description: "高风险退款", Parameters: json.RawMessage(`{"type":"object","properties":{"id":{"type":"string"}}}`)},
		exec: func(_ context.Context, args json.RawMessage) (agent.ToolResult, error) {
			var p struct {
				ID string `json:"id"`
			}
			_ = json.Unmarshal(args, &p)
			switch p.ID {
			case "A":
				refundACalled.Add(1)
			case "B":
				refundBCalled.Add(1)
			}
			return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "refunded_" + p.ID}}}, nil
		},
	}

	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		// Turn 0：同批并发调用 1 个安全工具 + 2 个需审批高风险工具。
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider: model.Provider,
				Model:    model.ID,
				Content: []ai.Content{
					ai.ToolCall{ID: "call_safe", Name: "safe_query", Arguments: json.RawMessage(`{}`)},
					ai.ToolCall{ID: "call_ref_a", Name: "refund", Arguments: json.RawMessage(`{"id":"A"}`)},
					ai.ToolCall{ID: "call_ref_b", Name: "refund", Arguments: json.RawMessage(`{"id":"B"}`)},
				},
				StopReason: ai.StopReasonToolUse,
				Usage:      ai.Usage{Input: 20, Output: 10, Total: 30},
			})
		},
		// Turn 1：总结执行结果。
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "A 已退款，B 已取消"}},
				StopReason: ai.StopReasonStop,
				Usage:      ai.Usage{Input: 30, Output: 10, Total: 40},
			})
		},
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{
			Name:     "after-sales",
			Provider: "openai",
			Model:    "m1",
			Tools:    []string{"safe_query", "refund"},
			Approval: &runtime.ApprovalPolicy{
				Default: runtime.ApprovalAllow,
				Rules: map[string]runtime.ApprovalAction{
					"refund": runtime.ApprovalAsk,
				},
			},
		},
	}, safeTool, refundTool)

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "after-sales",
		Input:   UserInput{Text: "查一下并退两笔"},
	})
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}

	// 1. 安全工具不被高风险审批阻塞，必须立即执行。
	select {
	case <-safeExecuted:
	case <-time.After(2 * time.Second):
		t.Fatal("safe_query was blocked by pending approvals")
	}

	// 2. 等待两个高风险工具都进入挂起审批快照。
	waitUntil(t, 2*time.Second, func() bool {
		snap, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", stream.SessionID)
		return err == nil && len(snap.PendingApprovals) == 2
	})

	// 校验错误码边界：跨用户 403、未知 tool_call_id 404、错误 run_id 409。
	if _, err := env.svc.SubmitApproval(ctx, "app1", "u2", stream.SessionID, stream.RunID, "call_ref_a", ApprovalInput{Allow: true}); !errors.Is(err, ErrForbidden) {
		t.Fatalf("cross-user SubmitApproval err=%v, want ErrForbidden", err)
	}
	if _, err := env.svc.SubmitApproval(ctx, "app1", "u1", stream.SessionID, stream.RunID, "call_unknown", ApprovalInput{Allow: true}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown tool_call_id err=%v, want ErrNotFound", err)
	}
	if _, err := env.svc.SubmitApproval(ctx, "app1", "u1", stream.SessionID, "run_wrong", "call_ref_a", ApprovalInput{Allow: true}); !errors.Is(err, ErrRunNotActive) {
		t.Fatalf("wrong run_id err=%v, want ErrRunNotActive", err)
	}

	// 3. 批准 call_ref_a；重复提交或冲突提交（allow=false）均返回 ErrApprovalAlreadyResolved (409)。
	resA, err := env.svc.SubmitApproval(ctx, "app1", "u1", stream.SessionID, stream.RunID, "call_ref_a", ApprovalInput{
		Allow:  true,
		Reason: "用户已确认 A",
	})
	if err != nil || !resA.Allow || resA.ToolCallID != "call_ref_a" {
		t.Fatalf("SubmitApproval A = (%+v, %v)", resA, err)
	}
	if _, err := env.svc.SubmitApproval(ctx, "app1", "u1", stream.SessionID, stream.RunID, "call_ref_a", ApprovalInput{Allow: true}); !errors.Is(err, ErrApprovalAlreadyResolved) {
		t.Fatalf("duplicate SubmitApproval err=%v, want ErrApprovalAlreadyResolved", err)
	}
	if _, err := env.svc.SubmitApproval(ctx, "app1", "u1", stream.SessionID, stream.RunID, "call_ref_a", ApprovalInput{Allow: false, Reason: "反悔"}); !errors.Is(err, ErrApprovalAlreadyResolved) {
		t.Fatalf("conflicting SubmitApproval err=%v, want ErrApprovalAlreadyResolved", err)
	}

	// 4. 拒绝 call_ref_b。
	resB, err := env.svc.SubmitApproval(ctx, "app1", "u1", stream.SessionID, stream.RunID, "call_ref_b", ApprovalInput{
		Allow:  false,
		Reason: "金额不符",
	})
	if err != nil || resB.Allow || resB.ToolCallID != "call_ref_b" {
		t.Fatalf("SubmitApproval B = (%+v, %v)", resB, err)
	}

	frames := collectStream(t, stream, 5*time.Second)
	settled := decodeSettled(t, frames)
	if settled.Status != "settled" {
		t.Fatalf("settled = %+v", settled)
	}

	if refundACalled.Load() != 1 || refundBCalled.Load() != 0 {
		t.Fatalf("refund execution counts A=%d B=%d, want 1 and 0", refundACalled.Load(), refundBCalled.Load())
	}

	// 5. 校验 SSE 时序不变量：call_ref_a 必为 approval_required -> tool_start -> tool_end；call_ref_b 被拒不得出现 tool_start/tool_end。
	var idxReqA, idxStartA, idxEndA int
	for _, f := range frames {
		switch f.Event {
		case "approval_required":
			var ev ApprovalRequiredEvent
			_ = json.Unmarshal(f.Data, &ev)
			if ev.ToolCallID == "call_ref_a" {
				idxReqA = int(f.ID)
			}
		case "tool_start":
			var ev ToolStartEvent
			_ = json.Unmarshal(f.Data, &ev)
			if ev.ToolCallID == "call_ref_a" {
				idxStartA = int(f.ID)
			}
			if ev.ToolCallID == "call_ref_b" {
				t.Fatal("rejected tool call_ref_b must not emit tool_start")
			}
		case "tool_end":
			var ev ToolEndEvent
			_ = json.Unmarshal(f.Data, &ev)
			if ev.ToolCallID == "call_ref_a" {
				idxEndA = int(f.ID)
			}
			if ev.ToolCallID == "call_ref_b" {
				t.Fatal("rejected tool call_ref_b must not emit tool_end")
			}
		}
	}
	if idxReqA <= 0 || idxReqA >= idxStartA || idxStartA >= idxEndA {
		t.Fatalf("invalid approval event order for A: req=%d start=%d end=%d", idxReqA, idxStartA, idxEndA)
	}

	// 6. 校验 platform_approval_logs 落库 2 条审计记录。
	env.store.mu.Lock()
	logs := append([]storage.ApprovalLog(nil), env.store.approvalLogs...)
	env.store.mu.Unlock()
	if len(logs) != 2 {
		t.Fatalf("approvalLogs count = %d, want 2: %+v", len(logs), logs)
	}
	decisions := map[string]storage.ApprovalDecision{}
	for _, l := range logs {
		decisions[l.ToolCallID] = l.Decision
	}
	if decisions["call_ref_a"] != storage.ApprovalDecisionApproved || decisions["call_ref_b"] != storage.ApprovalDecisionRejected {
		t.Fatalf("unexpected approval decisions: %+v", decisions)
	}
}

func TestApprovalTimeoutAndAbortRace(t *testing.T) {
	ctx := context.Background()

	// 子测试 1：审批超时 fail-closed，且超时后补交返回 409 approval_expired。
	t.Run("timeout_and_expired_submit", func(t *testing.T) {
		env := newTestEnv(t, func(e *testEnv) {
			e.cfg.Limits.ApprovalTimeout = 80 * time.Millisecond
		})

		holdDone := make(chan struct{})
		holdTool := &funcTool{
			decl: ai.Tool{Name: "slow_safe", Description: "慢安全工具", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(context.Context, json.RawMessage) (agent.ToolResult, error) {
				<-holdDone
				return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
			},
		}
		var refundRan atomic.Int32
		refundTool := &funcTool{
			decl: ai.Tool{Name: "refund", Description: "退款", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(context.Context, json.RawMessage) (agent.ToolResult, error) {
				refundRan.Add(1)
				return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "should_not_run"}}}, nil
			},
		}

		env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
			func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
				sink.Done(&ai.AssistantMessage{
					Provider: model.Provider,
					Model:    model.ID,
					Content: []ai.Content{
						ai.ToolCall{ID: "call_hold", Name: "slow_safe", Arguments: json.RawMessage(`{}`)},
						ai.ToolCall{ID: "call_timeout", Name: "refund", Arguments: json.RawMessage(`{}`)},
					},
					StopReason: ai.StopReasonToolUse,
					Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
				})
			},
			func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
				sink.Done(&ai.AssistantMessage{
					Provider:   model.Provider,
					Model:      model.ID,
					Content:    []ai.Content{ai.TextContent{Text: "超时未批准，已终止退款"}},
					StopReason: ai.StopReasonStop,
					Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
				})
			},
		}

		env.mountRuntime("app1", []runtime.AgentProfile{
			{
				Name:     "after-sales",
				Provider: "openai",
				Model:    "m1",
				Tools:    []string{"slow_safe", "refund"},
				Approval: &runtime.ApprovalPolicy{
					Default: runtime.ApprovalAllow,
					Rules:   map[string]runtime.ApprovalAction{"refund": runtime.ApprovalAsk},
				},
			},
		}, holdTool, refundTool)

		stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
			AgentID: "after-sales",
			Input:   UserInput{Text: "超时测试"},
		})
		if err != nil {
			t.Fatalf("StartRun failed: %v", err)
		}

		// 等待 timeout 审计记录落库（此时 slow_safe 仍保持 Run 活跃，可验证补交返回 ErrApprovalExpired）。
		waitUntil(t, 2*time.Second, func() bool {
			env.store.mu.Lock()
			defer env.store.mu.Unlock()
			return len(env.store.approvalLogs) == 1 && env.store.approvalLogs[0].Decision == storage.ApprovalDecisionTimeout
		})

		if _, err := env.svc.SubmitApproval(ctx, "app1", "u1", stream.SessionID, stream.RunID, "call_timeout", ApprovalInput{Allow: true}); !errors.Is(err, ErrApprovalExpired) {
			t.Fatalf("late SubmitApproval after timeout err=%v, want ErrApprovalExpired", err)
		}

		close(holdDone)
		settled := decodeSettled(t, collectStream(t, stream, 5*time.Second))
		if settled.Status != "settled" {
			t.Fatalf("settled = %+v", settled)
		}
		if refundRan.Load() != 0 {
			t.Fatal("timed-out tool must not execute")
		}
	})

	// 子测试 2：审批挂起与 Abort / SubmitApproval 并发竞争，严格单次落库且无 -race 竞态。
	t.Run("abort_race", func(t *testing.T) {
		env := newTestEnv(t, func(e *testEnv) {
			e.cfg.Limits.ApprovalTimeout = 5 * time.Second
		})
		refundTool := &funcTool{
			decl: ai.Tool{Name: "refund", Description: "退款", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(context.Context, json.RawMessage) (agent.ToolResult, error) {
				return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
			},
		}
		env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
			func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
				sink.Done(&ai.AssistantMessage{
					Provider:   model.Provider,
					Model:      model.ID,
					Content:    []ai.Content{ai.ToolCall{ID: "call_abort", Name: "refund", Arguments: json.RawMessage(`{}`)}},
					StopReason: ai.StopReasonToolUse,
					Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
				})
			},
		}
		// 若 SubmitApproval(false) 抢先于 Abort 生效并进入 Turn 1，让 Turn 1 阻塞等待取消，
		// 确保无论哪一侧先赢，Run 都确定性以 aborted 结算且审批日志仅落库 1 条。
		env.provider.fallback = func(sctx context.Context, _ int, _ *ai.Model, _ ai.RequestContext, _ *ai.AssistantMessageEventSink) {
			<-sctx.Done()
		}
		env.mountRuntime("app1", []runtime.AgentProfile{
			{
				Name:     "after-sales",
				Provider: "openai",
				Model:    "m1",
				Tools:    []string{"refund"},
				Approval: &runtime.ApprovalPolicy{
					Default: runtime.ApprovalAsk,
				},
			},
		}, refundTool)

		stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
			AgentID: "after-sales",
			Input:   UserInput{Text: "中止审批竞争"},
		})
		if err != nil {
			t.Fatalf("StartRun failed: %v", err)
		}

		waitUntil(t, 2*time.Second, func() bool {
			snap, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", stream.SessionID)
			return err == nil && len(snap.PendingApprovals) == 1
		})

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, _ = env.svc.Abort(ctx, "app1", "u1", stream.SessionID)
		}()
		go func() {
			defer wg.Done()
			_, _ = env.svc.SubmitApproval(ctx, "app1", "u1", stream.SessionID, stream.RunID, "call_abort", ApprovalInput{Allow: false, Reason: "race"})
		}()
		wg.Wait()

		settled := decodeSettled(t, collectStream(t, stream, 5*time.Second))
		if settled.Status != "aborted" {
			t.Fatalf("aborted run status = %q, want aborted", settled.Status)
		}

		env.store.mu.Lock()
		logCount := len(env.store.approvalLogs)
		env.store.mu.Unlock()
		if logCount != 1 {
			t.Fatalf("approval audit log must be recorded exactly once under race, got %d", logCount)
		}
	})
}
