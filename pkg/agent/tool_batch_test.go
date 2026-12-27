package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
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
	if len(got.Items) != 0 {
		t.Fatalf("got.Items = %+v, want empty", got.Items)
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

	calls := []ai.ToolCall{
		{ID: "c1", Name: "work", Arguments: json.RawMessage(`{}`)},
		{ID: "c2", Name: "work", Arguments: json.RawMessage(`{}`)},
		{ID: "c3", Name: "work", Arguments: json.RawMessage(`{}`)},
		{ID: "c4", Name: "work", Arguments: json.RawMessage(`{}`)},
		{ID: "c5", Name: "work", Arguments: json.RawMessage(`{}`)},
	}

	var current atomic.Int32
	var maxObserved atomic.Int32
	entered := make(chan string, len(calls))
	release := make(chan struct{})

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
			entered <- call.ID
			select {
			case <-release:
			case <-ctx.Done():
				current.Add(-1)
				return ToolResult{}, ctx.Err()
			}
			current.Add(-1)
			return ToolResult{Content: []ai.Content{ai.TextContent{Text: call.ID}}}, nil
		},
	}

	exec := newToolExecutor(toolExecutorConfig{
		Tools:       []Tool{worker},
		Mode:        ExecParallel,
		MaxParallel: 2,
	})

	ctx, cancel := context.WithCancel(context.Background())
	var (
		got      toolBatchResult
		batchErr error
	)
	batchDone := make(chan struct{})
	go func() {
		defer close(batchDone)
		got, batchErr = exec.executeBatch(ctx, calls)
	}()
	defer func() {
		cancel()
		<-batchDone
	}()

	waitEnter := func(step string) {
		t.Helper()
		select {
		case <-entered:
		case <-batchDone:
			t.Fatalf("executeBatch exited before worker entered (%s)", step)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for worker to enter (%s)", step)
		}
	}

	// 先等待前 2 个槽位同时进入，确认并发度真实达到 2 且第 3 个调用被信号量挡住。
	waitEnter("slot 1")
	waitEnter("slot 2")
	if cur := current.Load(); cur != 2 {
		t.Fatalf("active executions = %d, want 2", cur)
	}
	select {
	case extra := <-entered:
		t.Fatalf("call %q entered while 2 maxParallel slots were occupied", extra)
	default:
	}

	// 逐个放行，确保后续 3 个调用依次顶替槽位进入并维持并发度上限。
	for i := 2; i < len(calls); i++ {
		select {
		case release <- struct{}{}:
		case <-batchDone:
			t.Fatalf("executeBatch exited before releasing slot %d", i+1)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out releasing slot %d", i+1)
		}
		waitEnter(fmt.Sprintf("slot replacement %d", i+1))
	}
	// 放行最后 2 个驻留槽位。
	close(release)

	<-batchDone
	if batchErr != nil {
		t.Fatalf("executeBatch err = %v", batchErr)
	}
	if len(got.Items) != len(calls) {
		t.Fatalf("len(Items) = %d, want %d", len(got.Items), len(calls))
	}
	if maxObserved.Load() != 2 {
		t.Fatalf("max concurrent executions = %d, want 2", maxObserved.Load())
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

func TestToolBatch_ParallelEmitErrorCancelsSiblings(t *testing.T) {
	t.Parallel()

	emitErr := errors.New("listener closed")
	siblingStarted := make(chan struct{})
	siblingCanceled := make(chan struct{})
	var cancelOnce sync.Once

	emitFailTool := &stubTool{
		decl: ai.Tool{Name: "emitter"},
		exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			// 等待兄弟工具真正进入执行后再触发 emit 错误，避免 c1 过早失败导致 c2 尚未启动。
			select {
			case <-siblingStarted:
			case <-ctx.Done():
				return ToolResult{}, ctx.Err()
			}
			onUpdate(PartialResult{Content: []ai.Content{ai.TextContent{Text: "trigger"}}})
			<-ctx.Done()
			return ToolResult{}, ctx.Err()
		},
	}
	siblingTool := &stubTool{
		decl: ai.Tool{Name: "sibling"},
		exec: func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			close(siblingStarted)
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

func TestToolBatchContinuation(t *testing.T) {
	for _, mode := range []ToolExecutionMode{ExecSequential, ExecParallel} {
		for _, allTerminate := range []bool{true, false} {
			name := fmt.Sprintf("%s/allTerminate=%v", mode, allTerminate)
			t.Run(name, func(t *testing.T) {
				first := assistant(ai.StopReasonStop, calls()...)
				last := assistant(ai.StopReasonToolUse)
				req := requestFor(t, first, last)
				req.ToolExecution = mode
				req.Tools = []Tool{&testTool{name: "test", execute: func(_ context.Context, call ToolCall, update func(PartialResult)) (ToolResult, error) {
					update(PartialResult{Details: call.ID})
					return ToolResult{StructuredContent: call.ID, Details: call.ID, Terminate: allTerminate || call.ID == "B"}, nil
				}}}
				stream := req.StreamFn
				requests := 0
				follow := 0
				req.StreamFn = func(m *ai.Model, c ai.RequestContext, o ai.StreamOptions) *ai.AssistantMessageEventStream {
					if requests == 1 {
						equal(t, follow, 0)
						equal(t, len(c.Messages), 3)
						equal(t, c.Messages[0], ai.Message(first))
						for i, id := range []string{"B", "A"} {
							tr := c.Messages[i+1].(*ai.ToolResultMessage)
							equal(t, tr.ToolCallID, id)
							equal(t, string(tr.Details), fmt.Sprintf("%q", id))
						}
					}
					requests++
					return stream(m, c, o)
				}
				req.PollFollowUp = func() []AgentMessage { follow++; return nil }
				req.FinishTurn = func(_ context.Context, s TurnSnapshot) (TurnDecision, error) {
					if s.TurnIndex == 0 {
						equal(t, len(s.ToolResults), 2)
						equal(t, s.ToolResults[0].StructuredContent, "B")
						equal(t, s.ToolResults[1].StructuredContent, "A")
					}
					return TurnDecision{}, nil
				}
				r, events, err := recordedRun(t, t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
				if allTerminate {
					equal(t, requests, 1)
					equal(t, follow, 1)
					equal(t, r.FinalAssistant, first)
				} else {
					equal(t, requests, 2)
					equal(t, follow, 1)
					equal(t, r.FinalAssistant, last)
				}

				var order []string
				var endIDs, msgIDs []string
				for _, event := range events {
					switch e := event.(type) {
					case ToolExecutionStart:
						order = append(order, "start"+e.ToolCallID)
					case ToolExecutionUpdate:
						order = append(order, "update"+e.ToolCallID)
					case ToolExecutionEnd:
						order = append(order, "end"+e.ToolCallID)
						endIDs = append(endIDs, e.ToolCallID)
					case MessageStart:
						if m, ok := standardMessage(e.Message).(*ai.ToolResultMessage); ok {
							order = append(order, "msg"+m.ToolCallID)
							msgIDs = append(msgIDs, m.ToolCallID)
						}
					case TurnEnd:
						if e.TurnIndex == 0 {
							equal(t, len(e.ToolResults), 2)
							equal(t, e.ToolResults[0].ToolCallID, "B")
							equal(t, e.ToolResults[1].ToolCallID, "A")
						}
					}
				}
				if mode == ExecSequential {
					equal(t, order, []string{"startB", "updateB", "endB", "startA", "updateA", "endA", "msgB", "msgA"})
				} else {
					// 并发模式下不对 Start/Update 的跨工具交错序做脆弱断言，仅校验各工具内部顺序与原序收尾。
					equal(t, endIDs, []string{"B", "A"})
					equal(t, msgIDs, []string{"B", "A"})
					for _, id := range []string{"B", "A"} {
						sIdx := slices.Index(order, "start"+id)
						uIdx := slices.Index(order, "update"+id)
						eIdx := slices.Index(order, "end"+id)
						mIdx := slices.Index(order, "msg"+id)
						if sIdx < 0 || uIdx <= sIdx || eIdx <= uIdx || mIdx <= eIdx {
							t.Fatalf("unexpected event ordering for %s: %v", id, order)
						}
					}
					equal(t, order[len(order)-4:], []string{"endB", "endA", "msgB", "msgA"})
				}
			})
		}
	}
}

func TestLengthToolCalls(t *testing.T) {
	first := assistant(ai.StopReasonLength, calls()...)
	last := assistant(ai.StopReasonStop)
	req := requestFor(t, first, last)
	history := WrapMessage(ai.NewUserText("history"))
	req.Messages = []AgentMessage{history}
	req.Tools = []Tool{&testTool{name: "test", execute: func(context.Context, ToolCall, func(PartialResult)) (ToolResult, error) {
		t.Error("truncated tool executed")
		return ToolResult{}, nil
	}}}
	req.BeforeToolCall = func(context.Context, ToolCall) (ToolCallDecision, error) {
		t.Fatal("unexpected before")
		return ToolCallDecision{}, nil
	}
	req.AfterToolCall = func(context.Context, ToolCall, ToolResult) (ToolResult, error) {
		t.Fatal("unexpected after")
		return ToolResult{}, nil
	}
	stream := req.StreamFn
	req.StreamFn = func(m *ai.Model, c ai.RequestContext, o ai.StreamOptions) *ai.AssistantMessageEventStream {
		equal(t, c.Messages, []ai.Message{standardMessage(history)})
		return stream(m, c, o)
	}
	req.FinishTurn = func(_ context.Context, s TurnSnapshot) (TurnDecision, error) {
		if s.TurnIndex == 0 {
			equal(t, len(s.ToolResults), 2)
			for _, r := range s.ToolResults {
				equal(t, r.IsError, true)
			}
			return TurnDecision{Action: TurnActionContinue}, nil
		}
		return TurnDecision{}, nil
	}
	r, evs, err := recordedRun(t, t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, len(r.AddedMessages), 4)
	var labels []string
	rawArgs := map[string]json.RawMessage{}
	for _, c := range first.Content {
		call := c.(ai.ToolCall)
		rawArgs[call.ID] = call.Arguments
	}
	for _, event := range evs {
		switch e := event.(type) {
		case ToolExecutionStart:
			labels = append(labels, "start"+e.ToolCallID)
			equal(t, e.Arguments, rawArgs[e.ToolCallID])
		case ToolExecutionEnd:
			labels = append(labels, "end"+e.ToolCallID)
			msg := e.Result.Content[0].(ai.TextContent).Text
			if !e.Result.IsError || !strings.Contains(msg, "stopReason = length") || !strings.Contains(msg, "未执行") {
				t.Fatal(e)
			}
		case ToolExecutionUpdate:
			t.Fatal(e)
		case MessageEnd:
			if m, ok := standardMessage(e.Message).(*ai.ToolResultMessage); ok {
				equal(t, m.IsError, true)
				labels = append(labels, "msg"+m.ToolCallID)
			}
		case TurnEnd:
			if e.TurnIndex == 0 {
				equal(t, len(e.ToolResults), 2)
				equal(t, e.ToolResults[0], standardMessage(r.AddedMessages[1]))
				equal(t, e.ToolResults[1], standardMessage(r.AddedMessages[2]))
			}
		}
	}
	equal(t, labels, []string{"startB", "endB", "startA", "endA", "msgB", "msgA"})
}

func TestSequentialToolFailures(t *testing.T) {
	call := ai.ToolCall{ID: "1", Name: "test", Arguments: json.RawMessage(`{"n":1}`)}
	req := requestFor(t, assistant(ai.StopReasonStop, call))
	req.ToolExecution = ExecSequential
	req.Tools = []Tool{&testTool{
		name:   "test",
		params: json.RawMessage(`{"type":"object","required":["n"]}`),
		execute: func(context.Context, ToolCall, func(PartialResult)) (ToolResult, error) {
			return ToolResult{}, errors.New("tool execution failed")
		},
	}}
	req.FinishTurn = func(context.Context, TurnSnapshot) (TurnDecision, error) {
		return TurnDecision{Action: TurnActionEnd}, nil
	}
	r, _, err := recordedRun(t, t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	got := standardMessage(r.AddedMessages[1]).(*ai.ToolResultMessage)
	equal(t, got.ToolCallID, "1")
	equal(t, got.IsError, true)
	if !strings.Contains(extractText(got.Content), "tool execution failed") {
		t.Fatalf("unexpected tool failure message: %+v", got)
	}
}

func TestToolProgressDelivery(t *testing.T) {
	req := requestFor(t, assistant(ai.StopReasonStop, calls()...))
	req.ToolExecution = ExecParallel

	var (
		lateMu  sync.Mutex
		lateFns = make(map[string]func(PartialResult), 2)
	)
	bReady := make(chan struct{})
	aReady := make(chan struct{})

	req.Tools = []Tool{&testTool{name: "test", execute: func(ctx context.Context, call ToolCall, update func(PartialResult)) (ToolResult, error) {
		lateMu.Lock()
		lateFns[call.ID] = update
		lateMu.Unlock()

		// 让两路并发工具同时处于执行态并并发推送进度，以真实压测 OnEvent 防重入保护。
		if call.ID == "B" {
			close(bReady)
			select {
			case <-aReady:
			case <-ctx.Done():
				return ToolResult{}, ctx.Err()
			}
		} else {
			close(aReady)
			select {
			case <-bReady:
			case <-ctx.Done():
				return ToolResult{}, ctx.Err()
			}
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			update(PartialResult{Details: "during-" + call.ID})
		}()
		<-done
		return ToolResult{Terminate: true}, nil
	}}}

	var (
		activeOnEvent atomic.Int32
		reentrant     atomic.Bool
		updates       []string
	)
	req.OnEvent = func(_ context.Context, e AgentEvent) error {
		if activeOnEvent.Add(1) > 1 {
			reentrant.Store(true)
		}
		defer activeOnEvent.Add(-1)

		switch ev := e.(type) {
		case ToolExecutionUpdate:
			updates = append(updates, ev.Partial.Details.(string))
		case ToolExecutionEnd:
			lateMu.Lock()
			late := lateFns[ev.ToolCallID]
			lateMu.Unlock()
			late(PartialResult{Details: "after-" + ev.ToolCallID})
		}
		return nil
	}

	_, _, err := recordedRun(t, t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	if reentrant.Load() {
		t.Fatal("OnEvent was called concurrently")
	}
	slices.Sort(updates)
	equal(t, updates, []string{"during-A", "during-B"})
}

func TestParallelBatchApprovalNoBarrier(t *testing.T) {
	callA := ai.ToolCall{ID: "A", Name: "test", Arguments: json.RawMessage(`{}`)}
	callB := ai.ToolCall{ID: "B", Name: "test", Arguments: json.RawMessage(`{}`)}
	first := assistant(ai.StopReasonStop, callA, callB)
	req := requestFor(t, first)
	req.ToolExecution = ExecParallel
	req.MaxParallel = 1

	var mu sync.Mutex
	var timeline []string
	record := func(item string) {
		mu.Lock()
		defer mu.Unlock()
		timeline = append(timeline, item)
	}

	bExecuted := make(chan struct{})
	releaseA := make(chan struct{})
	aStarted := make(chan struct{})

	req.Tools = []Tool{&testTool{name: "test", execute: func(_ context.Context, call ToolCall, _ func(PartialResult)) (ToolResult, error) {
		if call.ID == "B" {
			close(bExecuted)
		}
		return ToolResult{StructuredContent: call.ID, Terminate: true}, nil
	}}}

	req.BeforeToolCall = func(ctx context.Context, call ToolCall) (ToolCallDecision, error) {
		if call.ID == "A" {
			record("approval_required:" + call.ID)
			close(aStarted)
			select {
			case <-releaseA:
			case <-ctx.Done():
				return ToolCallDecision{}, ctx.Err()
			}
		}
		return ToolCallDecision{}, nil
	}

	req.OnEvent = func(_ context.Context, e AgentEvent) error {
		switch ev := e.(type) {
		case ToolExecutionStart:
			record("tool_start:" + ev.ToolCallID)
		case ToolExecutionEnd:
			record("tool_end:" + ev.ToolCallID)
		}
		return nil
	}

	done := make(chan error, 1)
	var res RunResult
	go func() {
		var err error
		res, _, err = recordedRun(t, t.Context(), req)
		done <- err
	}()

	<-aStarted
	<-bExecuted

	mu.Lock()
	snapshot := slices.Clone(timeline)
	mu.Unlock()
	if slices.Contains(snapshot, "tool_start:A") {
		t.Fatalf("tool_start:A emitted before approval released: %v", snapshot)
	}

	close(releaseA)
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	idxApprovalA := slices.Index(timeline, "approval_required:A")
	idxStartA := slices.Index(timeline, "tool_start:A")
	if idxApprovalA < 0 || idxStartA < 0 || idxApprovalA >= idxStartA {
		t.Fatalf("expected approval_required:A before tool_start:A, got %v", timeline)
	}

	msgA := standardMessage(res.AddedMessages[1]).(*ai.ToolResultMessage)
	msgB := standardMessage(res.AddedMessages[2]).(*ai.ToolResultMessage)
	equal(t, msgA.ToolCallID, "A")
	equal(t, msgB.ToolCallID, "B")
}

func TestParallelBatchApprovalRejectedNoStartEvent(t *testing.T) {
	for _, mode := range []ToolExecutionMode{ExecParallel, ExecSequential} {
		t.Run(string(mode), func(t *testing.T) {
			callA := ai.ToolCall{ID: "A", Name: "test", Arguments: json.RawMessage(`{}`)}
			callB := ai.ToolCall{ID: "B", Name: "test", Arguments: json.RawMessage(`{}`)}
			first := assistant(ai.StopReasonStop, callA, callB)
			req := requestFor(t, first)
			req.ToolExecution = mode

			req.Tools = []Tool{&testTool{name: "test", execute: func(_ context.Context, call ToolCall, _ func(PartialResult)) (ToolResult, error) {
				if call.ID == "A" {
					t.Fatal("blocked tool A must not execute")
				}
				return ToolResult{StructuredContent: call.ID, Terminate: true}, nil
			}}}

			req.BeforeToolCall = func(_ context.Context, call ToolCall) (ToolCallDecision, error) {
				if call.ID == "A" {
					return ToolCallDecision{Block: true, Reason: "rejected by user", Terminate: true}, nil
				}
				return ToolCallDecision{}, nil
			}

			var startIDs, endIDs []string
			req.OnEvent = func(_ context.Context, e AgentEvent) error {
				switch ev := e.(type) {
				case ToolExecutionStart:
					startIDs = append(startIDs, ev.ToolCallID)
				case ToolExecutionEnd:
					endIDs = append(endIDs, ev.ToolCallID)
				}
				return nil
			}

			res, _, err := recordedRun(t, t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			equal(t, startIDs, []string{"B"})
			equal(t, endIDs, []string{"B"})
			msgA := standardMessage(res.AddedMessages[1]).(*ai.ToolResultMessage)
			equal(t, msgA.ToolCallID, "A")
			equal(t, msgA.IsError, true)
		})
	}
}
