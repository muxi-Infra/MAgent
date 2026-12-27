package service

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

func TestDrainGracefulShutdown(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, func(e *testEnv) {
		e.cfg.Limits.ApprovalTimeout = 5 * time.Second
	})

	refundTool := &funcTool{
		decl: ai.Tool{Name: "refund", Description: "退款", Parameters: json.RawMessage(`{"type":"object"}`)},
		exec: func(context.Context, json.RawMessage) (agent.ToolResult, error) {
			return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
		},
	}

	fastRelease := make(chan struct{})
	stuckTurn1Entered := make(chan struct{})

	env.provider.fallback = func(sctx context.Context, _ int, model *ai.Model, req ai.RequestContext, sink *ai.AssistantMessageEventSink) {
		// 通过首条用户消息识别三条并发测试路径。
		tag := ""
		for _, m := range req.Messages {
			if um, ok := m.(*ai.UserMessage); ok {
				for _, c := range um.Content {
					if tc, ok := c.(ai.TextContent); ok {
						tag = tc.Text
					}
				}
			}
		}
		hasToolResult := false
		for _, m := range req.Messages {
			if _, ok := m.(*ai.ToolResultMessage); ok {
				hasToolResult = true
			}
		}

		switch tag {
		case "approval-run":
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.ToolCall{ID: "call_drain_app", Name: "refund", Arguments: json.RawMessage(`{}`)}},
				StopReason: ai.StopReasonToolUse,
				Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
			})
		case "fast-run":
			select {
			case <-fastRelease:
				sink.Done(&ai.AssistantMessage{
					Provider:   model.Provider,
					Model:      model.ID,
					Content:    []ai.Content{ai.TextContent{Text: "fast finished"}},
					StopReason: ai.StopReasonStop,
					Usage:      ai.Usage{Input: 10, Output: 10, Total: 20},
				})
			case <-sctx.Done():
			}
		case "stuck-sandbox-run":
			if !hasToolResult {
				// Turn 0 触发 bash 打开沙箱工作区。
				sink.Done(&ai.AssistantMessage{
					Provider:   model.Provider,
					Model:      model.ID,
					Content:    []ai.Content{ai.ToolCall{ID: "call_sb", Name: "bash", Arguments: json.RawMessage(`{"command":"echo init"}`)}},
					StopReason: ai.StopReasonToolUse,
					Usage:      ai.Usage{Input: 15, Output: 5, Total: 20},
				})
				return
			}
			// Turn 1 无限挂起，等待 Drain 宽限期满后强停。
			close(stuckTurn1Entered)
			<-sctx.Done()
		default:
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "default"}},
				StopReason: ai.StopReasonStop,
			})
		}
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{
			Name:     "approval-agent",
			Provider: "openai",
			Model:    "m1",
			Tools:    []string{"refund"},
			Approval: &runtime.ApprovalPolicy{Default: runtime.ApprovalAsk},
		},
		{
			Name:     "fast-agent",
			Provider: "openai",
			Model:    "m1",
		},
		{
			Name:     "sandbox-agent",
			Provider: "openai",
			Model:    "m1",
			Sandbox:  true,
		},
	}, refundTool)

	// 启动三条并发 Run：挂起审批、窗口内自然结束、超时强停沙箱。
	appStream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{AgentID: "approval-agent", Input: UserInput{Text: "approval-run"}})
	if err != nil {
		t.Fatalf("start approval-run failed: %v", err)
	}
	fastStream, err := env.svc.StartRun(ctx, "app1", "u2", StartRunRequest{AgentID: "fast-agent", Input: UserInput{Text: "fast-run"}})
	if err != nil {
		t.Fatalf("start fast-run failed: %v", err)
	}
	stuckStream, err := env.svc.StartRun(ctx, "app1", "u3", StartRunRequest{AgentID: "sandbox-agent", Input: UserInput{Text: "stuck-sandbox-run"}})
	if err != nil {
		t.Fatalf("start stuck-sandbox-run failed: %v", err)
	}

	// 等待审批挂起与沙箱工作区已打开进入 Turn 1。
	waitUntil(t, 2*time.Second, func() bool {
		snap, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", appStream.SessionID)
		return err == nil && len(snap.PendingApprovals) == 1
	})
	<-stuckTurn1Entered

	// 并发收集三条流帧，主协程按三阶段显式推进并校验每阶段边界。
	type streamCapture struct {
		frames []StreamFrame
		err    error
	}
	captureAsync := func(stream *RunStream) <-chan streamCapture {
		ch := make(chan streamCapture, 1)
		go func() {
			defer stream.Close()
			var frames []StreamFrame
			timer := time.NewTimer(5 * time.Second)
			defer timer.Stop()
			for {
				select {
				case f, ok := <-stream.Events:
					if !ok {
						ch <- streamCapture{frames: frames}
						return
					}
					frames = append(frames, f)
				case <-timer.C:
					ch <- streamCapture{frames: frames, err: errors.New("stream timed out")}
					return
				}
			}
		}()
		return ch
	}
	awaitSettled := func(name string, ch <-chan streamCapture) RunSettledEvent {
		t.Helper()
		select {
		case res := <-ch:
			if res.err != nil {
				t.Fatalf("%s collect failed: %v", name, res.err)
			}
			return decodeSettled(t, res.frames)
		case <-time.After(5 * time.Second):
			t.Fatalf("%s did not settle in time", name)
			return RunSettledEvent{}
		}
	}

	appCh := captureAsync(appStream)
	fastCh := captureAsync(fastStream)
	stuckCh := captureAsync(stuckStream)

	drainCtx, cancelDrain := context.WithCancel(ctx)
	defer cancelDrain()

	drainDone := make(chan error, 1)
	go func() {
		drainDone <- env.svc.Drain(drainCtx)
	}()

	// Drain 启动后 Ready 立即返回 ErrServiceDraining，新请求被拒收。
	waitUntil(t, 2*time.Second, func() bool {
		return errors.Is(env.svc.Ready(ctx), ErrServiceDraining)
	})
	if _, err := env.svc.StartRun(ctx, "app1", "u4", StartRunRequest{AgentID: "fast-agent", Input: UserInput{Text: "rejected"}}); !errors.Is(err, ErrServiceDraining) {
		t.Fatalf("StartRun during drain err=%v, want ErrServiceDraining", err)
	}

	// 阶段 1：在未取消 drainCtx 且未放行 fast-run 之前，approval-run 必须已被立即中止。
	appSettled := awaitSettled("approval-run", appCh)
	if appSettled.Status != "aborted" {
		t.Fatalf("approval-run status = %q, want aborted", appSettled.Status)
	}

	// 阶段 2：在宽限期内放行 fast-run，使其自然以 settled 收尾。
	close(fastRelease)
	fastSettled := awaitSettled("fast-run", fastCh)
	if fastSettled.Status != "settled" {
		t.Fatalf("fast-run status = %q, want settled (grace window completion)", fastSettled.Status)
	}

	// 阶段 3：显式结束宽限期，触发强停仍在途的 stuck-sandbox-run 并等待 Drain 清洁返回。
	cancelDrain()
	stuckSettled := awaitSettled("stuck-sandbox-run", stuckCh)
	if stuckSettled.Status != "aborted" {
		t.Fatalf("stuck-sandbox-run status = %q, want aborted", stuckSettled.Status)
	}
	select {
	case err := <-drainDone:
		if err != nil {
			t.Fatalf("Drain returned unexpected error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Drain did not return after cancelDrain")
	}

	// 验证审批审计记录为 aborted、沙箱工作区已清场关闭、platform_runs 全部终态落账。
	env.store.mu.Lock()
	appLogs := append([]storage.ApprovalLog(nil), env.store.approvalLogs...)
	stuckRec := env.store.runs[stuckStream.RunID]
	env.store.mu.Unlock()
	if len(appLogs) != 1 || appLogs[0].Decision != storage.ApprovalDecisionAborted {
		t.Fatalf("expected 1 aborted approval log, got %+v", appLogs)
	}
	if stuckRec.Status != storage.RunStatusAborted || stuckRec.SettledAt == nil {
		t.Fatalf("stuck run not settled in DB: %+v", stuckRec)
	}
	env.workspace.mu.Lock()
	closedWS := append([]string(nil), env.workspace.closes...)
	env.workspace.mu.Unlock()
	if len(closedWS) != 1 || closedWS[0] != stuckStream.SessionID {
		t.Fatalf("expected sandbox workspace cleaned up for %s, got %v", stuckStream.SessionID, closedWS)
	}
}
