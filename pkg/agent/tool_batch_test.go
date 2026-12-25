package agent

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type sequentialStubTool struct {
	*stubTool
	seq bool
}

func (s *sequentialStubTool) Sequential() bool { return s.seq }

func TestToolBatch_EmptyCalls(t *testing.T) {
	t.Parallel()

	var events []AgentEvent
	exec := newToolExecutor(toolExecutorConfig{
		Emit: func(ev AgentEvent) error {
			events = append(events, ev)
			return nil
		},
	})

	got, err := exec.executeBatch(context.Background(), nil)
	if err != nil {
		t.Fatalf("executeBatch(nil) err = %v", err)
	}
	if len(got.Items) != 0 || got.AllTerminated {
		t.Fatalf("got = %+v, want empty and AllTerminated=false", got)
	}
	if len(events) != 0 {
		t.Fatalf("events = %d, want 0", len(events))
	}
}

func TestToolBatch_ParallelExecutesConcurrentlyAndPreservesOrder(t *testing.T) {
	t.Parallel()

	// toolA 等待 toolB 已经进入 Execute 后才返回，确保两路真正并发，且 toolB 明显先于 toolA 完成。
	bStarted := make(chan struct{})
	bFinished := make(chan struct{})

	toolA := &stubTool{
		decl: ai.Tool{Name: "slow_a"},
		exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			select {
			case <-bStarted:
			case <-time.After(2 * time.Second):
				return ToolResult{}, errors.New("timed out waiting for parallel sibling toolB to start")
			}
			select {
			case <-bFinished:
			case <-time.After(2 * time.Second):
				return ToolResult{}, errors.New("timed out waiting for toolB to finish")
			}
			onUpdate(PartialResult{Content: []ai.Content{ai.TextContent{Text: "a-progress"}}})
			return ToolResult{
				Content:           []ai.Content{ai.TextContent{Text: "result-a"}},
				StructuredContent: "mem-a",
			}, nil
		},
	}

	toolB := &stubTool{
		decl: ai.Tool{Name: "fast_b"},
		exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			close(bStarted)
			onUpdate(PartialResult{Content: []ai.Content{ai.TextContent{Text: "b-progress"}}})
			defer close(bFinished)
			return ToolResult{
				Content:           []ai.Content{ai.TextContent{Text: "result-b"}},
				StructuredContent: "mem-b",
			}, nil
		},
	}

	var events []AgentEvent
	var afterOrder []string
	exec := newToolExecutor(toolExecutorConfig{
		Tools: []Tool{toolA, toolB},
		Mode:  ExecParallel,
		AfterToolCall: func(ctx context.Context, call ToolCall, result ToolResult) (ToolResult, error) {
			afterOrder = append(afterOrder, call.ID)
			return result, nil
		},
		Emit: func(ev AgentEvent) error {
			events = append(events, ev)
			return nil
		},
	})

	calls := []ai.ToolCall{
		{ID: "call-a", Name: "slow_a", Arguments: json.RawMessage(`{}`)},
		{ID: "call-b", Name: "fast_b", Arguments: json.RawMessage(`{}`)},
	}

	got, err := exec.executeBatch(context.Background(), calls)
	if err != nil {
		t.Fatalf("executeBatch err = %v", err)
	}
	if got.AllTerminated {
		t.Fatalf("AllTerminated = true, want false")
	}
	if len(got.Items) != 2 {
		t.Fatalf("len(Items) = %d, want 2", len(got.Items))
	}
	if got.Items[0].Message.ToolCallID != "call-a" || got.Items[1].Message.ToolCallID != "call-b" {
		t.Fatalf("items order = [%s, %s], want [call-a, call-b]",
			got.Items[0].Message.ToolCallID, got.Items[1].Message.ToolCallID)
	}
	if len(afterOrder) != 2 || afterOrder[0] != "call-a" || afterOrder[1] != "call-b" {
		t.Fatalf("AfterToolCall order = %v, want [call-a call-b]", afterOrder)
	}

	// 验证事件顺序：两个工具都在各自的 End 之前发出 Start，且 End 严格按原序收尾。
	if len(events) < 4 {
		t.Fatalf("expected at least 4 events, got %d", len(events))
	}
	startIdx := make(map[string]int, 2)
	endIdx := make(map[string]int, 2)
	for idx, ev := range events {
		switch e := ev.(type) {
		case ToolExecutionStart:
			startIdx[e.ToolCallID] = idx
		case ToolExecutionEnd:
			endIdx[e.ToolCallID] = idx
		}
	}
	for _, id := range []string{"call-a", "call-b"} {
		si, okS := startIdx[id]
		ei, okE := endIdx[id]
		if !okS || !okE || si >= ei {
			t.Fatalf("expected Start before End for %s, startIdx=%v endIdx=%v events=%+v", id, startIdx, endIdx, events)
		}
	}
	e0, ok2 := events[len(events)-2].(ToolExecutionEnd)
	e1, ok3 := events[len(events)-1].(ToolExecutionEnd)
	if !ok2 || !ok3 || e0.ToolCallID != "call-a" || e1.ToolCallID != "call-b" {
		t.Fatalf("last two events = (%T:%+v, %T:%+v), want End(call-a), End(call-b)",
			events[len(events)-2], events[len(events)-2], events[len(events)-1], events[len(events)-1])
	}
}

func TestToolBatch_MaxParallelLimit(t *testing.T) {
	t.Parallel()

	var current atomic.Int32
	var maxObserved atomic.Int32

	worker := &stubTool{
		decl: ai.Tool{Name: "work"},
		exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			active := current.Add(1)
			for {
				prev := maxObserved.Load()
				if active <= prev || maxObserved.CompareAndSwap(prev, active) {
					break
				}
			}
			time.Sleep(20 * time.Millisecond)
			current.Add(-1)
			return ToolResult{Content: []ai.Content{ai.TextContent{Text: call.ID}}}, nil
		},
	}

	exec := newToolExecutor(toolExecutorConfig{
		Tools:       []Tool{worker},
		Mode:        ExecParallel,
		MaxParallel: 2,
	})

	calls := []ai.ToolCall{
		{ID: "c1", Name: "work", Arguments: json.RawMessage(`{}`)},
		{ID: "c2", Name: "work", Arguments: json.RawMessage(`{}`)},
		{ID: "c3", Name: "work", Arguments: json.RawMessage(`{}`)},
		{ID: "c4", Name: "work", Arguments: json.RawMessage(`{}`)},
		{ID: "c5", Name: "work", Arguments: json.RawMessage(`{}`)},
	}

	got, err := exec.executeBatch(context.Background(), calls)
	if err != nil {
		t.Fatalf("executeBatch err = %v", err)
	}
	if len(got.Items) != len(calls) {
		t.Fatalf("len(Items) = %d, want %d", len(got.Items), len(calls))
	}
	if maxObserved.Load() > 2 {
		t.Fatalf("max concurrent executions = %d, want <= 2", maxObserved.Load())
	}
	for i, c := range calls {
		if got.Items[i].Message.ToolCallID != c.ID {
			t.Fatalf("Items[%d].ToolCallID = %q, want %q", i, got.Items[i].Message.ToolCallID, c.ID)
		}
	}
}

func TestToolBatch_SequentialMode(t *testing.T) {
	t.Parallel()

	var current atomic.Int32
	var overlap atomic.Bool

	tool := &stubTool{
		decl: ai.Tool{Name: "step"},
		exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			if current.Add(1) > 1 {
				overlap.Store(true)
			}
			time.Sleep(15 * time.Millisecond)
			current.Add(-1)
			return ToolResult{Content: []ai.Content{ai.TextContent{Text: call.ID}}}, nil
		},
	}

	var eventTags []string
	exec := newToolExecutor(toolExecutorConfig{
		Tools: []Tool{tool},
		Mode:  ExecSequential,
		Emit: func(ev AgentEvent) error {
			switch e := ev.(type) {
			case ToolExecutionStart:
				eventTags = append(eventTags, "start:"+e.ToolCallID)
			case ToolExecutionEnd:
				eventTags = append(eventTags, "end:"+e.ToolCallID)
			}
			return nil
		},
	})

	calls := []ai.ToolCall{
		{ID: "c1", Name: "step", Arguments: json.RawMessage(`{}`)},
		{ID: "c2", Name: "step", Arguments: json.RawMessage(`{}`)},
	}

	got, err := exec.executeBatch(context.Background(), calls)
	if err != nil {
		t.Fatalf("executeBatch err = %v", err)
	}
	if overlap.Load() {
		t.Fatalf("ExecSequential overlapped executions")
	}
	if len(got.Items) != 2 {
		t.Fatalf("len(Items) = %d, want 2", len(got.Items))
	}
	wantTags := []string{"start:c1", "end:c1", "start:c2", "end:c2"}
	if len(eventTags) != len(wantTags) {
		t.Fatalf("eventTags = %v, want %v", eventTags, wantTags)
	}
	for i := range wantTags {
		if eventTags[i] != wantTags[i] {
			t.Fatalf("eventTags = %v, want %v", eventTags, wantTags)
		}
	}
}

func TestToolBatch_SequentialToolDegradesWholeBatch(t *testing.T) {
	t.Parallel()

	t.Run("Sequential() == true degrades ExecParallel batch to sequential", func(t *testing.T) {
		t.Parallel()

		var current atomic.Int32
		var overlap atomic.Bool

		normal := &stubTool{
			decl: ai.Tool{Name: "normal"},
			exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
				if current.Add(1) > 1 {
					overlap.Store(true)
				}
				time.Sleep(15 * time.Millisecond)
				current.Add(-1)
				return ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
			},
		}
		seqTool := &sequentialStubTool{
			seq: true,
			stubTool: &stubTool{
				decl: ai.Tool{Name: "mutator"},
				exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
					if current.Add(1) > 1 {
						overlap.Store(true)
					}
					time.Sleep(15 * time.Millisecond)
					current.Add(-1)
					return ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
				},
			},
		}

		var eventTags []string
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{normal, seqTool},
			Mode:  ExecParallel,
			Emit: func(ev AgentEvent) error {
				switch e := ev.(type) {
				case ToolExecutionStart:
					eventTags = append(eventTags, "start:"+e.ToolCallID)
				case ToolExecutionEnd:
					eventTags = append(eventTags, "end:"+e.ToolCallID)
				}
				return nil
			},
		})

		calls := []ai.ToolCall{
			{ID: "c1", Name: "normal", Arguments: json.RawMessage(`{}`)},
			{ID: "c2", Name: "mutator", Arguments: json.RawMessage(`{}`)},
		}
		if _, err := exec.executeBatch(context.Background(), calls); err != nil {
			t.Fatalf("executeBatch err = %v", err)
		}
		if overlap.Load() {
			t.Fatalf("SequentialTool did not degrade batch to sequential")
		}
		wantTags := []string{"start:c1", "end:c1", "start:c2", "end:c2"}
		if len(eventTags) != len(wantTags) {
			t.Fatalf("eventTags = %v, want %v", eventTags, wantTags)
		}
		for i := range wantTags {
			if eventTags[i] != wantTags[i] {
				t.Fatalf("eventTags = %v, want %v", eventTags, wantTags)
			}
		}
	})

	t.Run("Sequential() == false stays parallel", func(t *testing.T) {
		t.Parallel()

		bStarted := make(chan struct{})
		toolA := &sequentialStubTool{
			seq: false,
			stubTool: &stubTool{
				decl: ai.Tool{Name: "opt_a"},
				exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
					select {
					case <-bStarted:
						return ToolResult{Content: []ai.Content{ai.TextContent{Text: "a"}}}, nil
					case <-time.After(2 * time.Second):
						return ToolResult{}, errors.New("expected parallel execution when Sequential() == false")
					}
				},
			},
		}
		toolB := &stubTool{
			decl: ai.Tool{Name: "opt_b"},
			exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
				close(bStarted)
				return ToolResult{Content: []ai.Content{ai.TextContent{Text: "b"}}}, nil
			},
		}

		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{toolA, toolB},
			Mode:  ExecParallel,
		})
		calls := []ai.ToolCall{
			{ID: "c1", Name: "opt_a", Arguments: json.RawMessage(`{}`)},
			{ID: "c2", Name: "opt_b", Arguments: json.RawMessage(`{}`)},
		}
		got, err := exec.executeBatch(context.Background(), calls)
		if err != nil {
			t.Fatalf("executeBatch err = %v", err)
		}
		if got.Items[0].Result.IsError || got.Items[1].Result.IsError {
			t.Fatalf("unexpected error results: %+v", got.Items)
		}
	})
}

func TestToolBatch_AllTerminatedSemantics(t *testing.T) {
	t.Parallel()

	termTool := &stubTool{
		decl: ai.Tool{Name: "term"},
		exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			return ToolResult{Content: []ai.Content{ai.TextContent{Text: "done"}}, Terminate: true}, nil
		},
	}
	contTool := &stubTool{
		decl: ai.Tool{Name: "cont"},
		exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			return ToolResult{Content: []ai.Content{ai.TextContent{Text: "more"}}, Terminate: false}, nil
		},
	}

	for _, mode := range []ToolExecutionMode{ExecParallel, ExecSequential} {
		mode := mode
		t.Run(string(mode)+"/all_true", func(t *testing.T) {
			t.Parallel()
			exec := newToolExecutor(toolExecutorConfig{Tools: []Tool{termTool, contTool}, Mode: mode})
			got, err := exec.executeBatch(context.Background(), []ai.ToolCall{
				{ID: "c1", Name: "term", Arguments: json.RawMessage(`{}`)},
				{ID: "c2", Name: "term", Arguments: json.RawMessage(`{}`)},
			})
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if !got.AllTerminated {
				t.Fatalf("AllTerminated = false, want true")
			}
		})

		t.Run(string(mode)+"/mixed", func(t *testing.T) {
			t.Parallel()
			exec := newToolExecutor(toolExecutorConfig{Tools: []Tool{termTool, contTool}, Mode: mode})
			got, err := exec.executeBatch(context.Background(), []ai.ToolCall{
				{ID: "c1", Name: "term", Arguments: json.RawMessage(`{}`)},
				{ID: "c2", Name: "cont", Arguments: json.RawMessage(`{}`)},
			})
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if got.AllTerminated {
				t.Fatalf("AllTerminated = true, want false")
			}
		})
	}
}

func TestToolBatch_ParallelEmitErrorCancelsSiblings(t *testing.T) {
	t.Parallel()

	emitErr := errors.New("listener closed")
	siblingCanceled := make(chan struct{})
	var cancelOnce sync.Once

	emitFailTool := &stubTool{
		decl: ai.Tool{Name: "emitter"},
		exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			onUpdate(PartialResult{Content: []ai.Content{ai.TextContent{Text: "trigger"}}})
			<-ctx.Done()
			return ToolResult{}, ctx.Err()
		},
	}
	siblingTool := &stubTool{
		decl: ai.Tool{Name: "sibling"},
		exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			<-ctx.Done()
			cancelOnce.Do(func() { close(siblingCanceled) })
			return ToolResult{}, ctx.Err()
		},
	}

	exec := newToolExecutor(toolExecutorConfig{
		Tools: []Tool{emitFailTool, siblingTool},
		Mode:  ExecParallel,
		Emit: func(ev AgentEvent) error {
			if _, ok := ev.(ToolExecutionUpdate); ok {
				return emitErr
			}
			return nil
		},
	})

	_, err := exec.executeBatch(context.Background(), []ai.ToolCall{
		{ID: "c1", Name: "emitter", Arguments: json.RawMessage(`{}`)},
		{ID: "c2", Name: "sibling", Arguments: json.RawMessage(`{}`)},
	})
	if !errors.Is(err, emitErr) {
		t.Fatalf("err = %v, want %v", err, emitErr)
	}
	select {
	case <-siblingCanceled:
	default:
		t.Fatalf("expected sibling tool context to be canceled before executeBatch returned")
	}
}

func TestToolBatch_MixedPreparedFailureAndValidTools(t *testing.T) {
	t.Parallel()

	okTool := &stubTool{
		decl: ai.Tool{Name: "ok"},
		exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			return ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok-output"}}}, nil
		},
	}

	var endIDs []string
	exec := newToolExecutor(toolExecutorConfig{
		Tools: []Tool{okTool},
		Mode:  ExecParallel,
		Emit: func(ev AgentEvent) error {
			if end, ok := ev.(ToolExecutionEnd); ok {
				endIDs = append(endIDs, end.ToolCallID)
			}
			return nil
		},
	})

	calls := []ai.ToolCall{
		{ID: "c-missing", Name: "nonexistent", Arguments: json.RawMessage(`{}`)},
		{ID: "c-ok", Name: "ok", Arguments: json.RawMessage(`{}`)},
	}

	got, err := exec.executeBatch(context.Background(), calls)
	if err != nil {
		t.Fatalf("executeBatch err = %v", err)
	}
	if len(got.Items) != 2 {
		t.Fatalf("len(Items) = %d, want 2", len(got.Items))
	}
	if !got.Items[0].Result.IsError || !got.Items[0].Message.IsError {
		t.Fatalf("Items[0] should be error result: %+v", got.Items[0])
	}
	if got.Items[1].Result.IsError || got.Items[1].Message.IsError {
		t.Fatalf("Items[1] should succeed: %+v", got.Items[1])
	}
	if len(endIDs) != 2 || endIDs[0] != "c-missing" || endIDs[1] != "c-ok" {
		t.Fatalf("endIDs = %v, want [c-missing c-ok]", endIDs)
	}
}
