package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

func TestDrainDuringApprovalAbortsRunWithoutExtraTurn(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t, func(e *testEnv) {
		e.cfg.Limits.ApprovalTimeout = 5 * time.Second
	})

	refundTool := &funcTool{
		decl: ai.Tool{Name: "refund", Description: "退款", Parameters: json.RawMessage(`{"type":"object"}`)},
		exec: func(context.Context, json.RawMessage) (agent.ToolResult, error) {
			return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "should_not_run"}}}, nil
		},
	}

	turn0Started := make(chan struct{})
	turn0Release := make(chan struct{})
	var turn1Called atomic.Bool

	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		// Turn 0 在 Drain 开始后再产出需要审批的高风险工具调用。
		func(sctx context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			close(turn0Started)
			select {
			case <-turn0Release:
			case <-sctx.Done():
				return
			}
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.ToolCall{ID: "call_late_app", Name: "refund", Arguments: json.RawMessage(`{}`)}},
				StopReason: ai.StopReasonToolUse,
				Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
			})
		},
		// 若 PromptHandler 仅返回错误而不中止 Run，SDK 会把拦截结果喂给 Turn 1 继续空转。
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			turn1Called.Store(true)
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "unexpected extra turn"}},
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
			Tools:    []string{"refund"},
			Approval: &runtime.ApprovalPolicy{Default: runtime.ApprovalAsk},
		},
	}, refundTool)

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "after-sales",
		Input:   UserInput{Text: "停机窗口内触发审批"},
	})
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}
	<-turn0Started

	drainDone := make(chan error, 1)
	go func() {
		// 宽限窗口足够长（2s），确保不是靠阶段 3 超时强停，而是靠审批主动 Abort。
		dctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		drainDone <- env.svc.Drain(dctx)
	}()

	waitUntil(t, 2*time.Second, func() bool {
		return errors.Is(env.svc.Ready(ctx), ErrServiceDraining)
	})
	close(turn0Release)

	settled := decodeSettled(t, collectStream(t, stream, 5*time.Second))
	if err := <-drainDone; err != nil {
		t.Fatalf("Drain failed: %v", err)
	}
	if turn1Called.Load() {
		t.Fatal("Run must be aborted immediately when hitting approval during Drain, must not run Turn 1")
	}
	if settled.Status != "aborted" {
		t.Fatalf("settled status = %q, want aborted", settled.Status)
	}
	env.store.mu.Lock()
	logs := append([]storage.ApprovalLog(nil), env.store.approvalLogs...)
	env.store.mu.Unlock()
	if len(logs) != 1 || logs[0].Decision != storage.ApprovalDecisionAborted {
		t.Fatalf("expected 1 aborted approval log, got %+v", logs)
	}
}

func TestEphemeralOffloadCleanupOnSettle(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	bigTool := &funcTool{
		decl: ai.Tool{Name: "dump_big", Description: "大输出", Parameters: json.RawMessage(`{"type":"object"}`)},
		exec: func(context.Context, json.RawMessage) (agent.ToolResult, error) {
			return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: strings.Repeat("X", 35000)}}}, nil
		},
	}

	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.ToolCall{ID: "call_big", Name: "dump_big", Arguments: json.RawMessage(`{}`)}},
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
		{Name: "assistant", Provider: "openai", Model: "m1", Tools: []string{"dump_big"}},
	}, bigTool)

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID:   "assistant",
		Ephemeral: true,
		Input:     UserInput{Text: "无痕大输出"},
	})
	if err != nil {
		t.Fatalf("ephemeral StartRun failed: %v", err)
	}
	settled := decodeSettled(t, collectStream(t, stream, 5*time.Second))
	if settled.Status != "settled" {
		t.Fatalf("settled = %+v", settled)
	}

	env.offload.mu.Lock()
	remaining := len(env.offload.objects)
	deleted := append([]string(nil), env.offload.deleted...)
	env.offload.mu.Unlock()
	if remaining != 0 || len(deleted) != 1 || deleted[0] != "app1/"+stream.SessionID {
		t.Fatalf("ephemeral run must clean up OSS offload on settle: remaining=%d deleted=%v", remaining, deleted)
	}
}

func TestFailedLaunchAfterCreateRunMarksRunError(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	drainDone := make(chan error, 1)
	var createdRunID string
	env.store.onCreateRun = func(run storage.RunRecord) {
		createdRunID = run.RunID
		// CreateRun 落库后、sess.Prompt 之前触发 Drain，模拟启动后半段失败分支（runRecordCreated == true）。
		go func() {
			dctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			drainDone <- env.svc.Drain(dctx)
		}()
		waitUntil(t, 2*time.Second, func() bool {
			return errors.Is(env.svc.Ready(ctx), ErrServiceDraining)
		})
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1"},
	})

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID:   "assistant",
		Ephemeral: true,
		Input:     UserInput{Text: "CreateRun 后启动失败"},
	})
	if stream != nil {
		stream.Close()
	}
	if !errors.Is(err, ErrServiceDraining) {
		t.Fatalf("StartRun err=%v, want ErrServiceDraining", err)
	}
	if err := <-drainDone; err != nil {
		t.Fatalf("Drain failed: %v", err)
	}

	env.store.mu.Lock()
	rec, ok := env.store.runs[createdRunID]
	env.store.mu.Unlock()
	if !ok {
		t.Fatalf("expected run record %q to exist", createdRunID)
	}
	if rec.Status != storage.RunStatusError || rec.SettledAt == nil {
		t.Fatalf("failed launch after CreateRun must converge platform_runs to error, got %+v", rec)
	}
}
