package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestToolBatchContinuation(t *testing.T) {
	for _, allTerminate := range []bool{true, false} {
		t.Run(fmt.Sprint(allTerminate), func(t *testing.T) {
			first := assistant(ai.StopReasonStop, calls()...)
			last := assistant(ai.StopReasonToolUse)
			req := requestFor(t, first, last)
			req.Tools = []Tool{&testTool{name: "test", execute: func(_ context.Context, call ToolCall, update func(PartialResult)) (ToolResult, error) {
				update(PartialResult{Details: call.ID})
				return ToolResult{StructuredContent: call.ID, Details: call.ID, Terminate: allTerminate || call.ID == "B"}, nil
			}}}
			// 这个接缝同时约束 #23 收到的批次配置和 loop 对返回值的解释。
			req.ToolExecution = ExecParallel
			req.batchRunner = func(ctx context.Context, ts []Tool, cs []ai.ToolCall, mode ToolExecutionMode, before func(context.Context, ToolCall) (ToolCallDecision, error), after func(context.Context, ToolCall, ToolResult) (ToolResult, error), emit func(AgentEvent) error) ([]toolOutcome, error) {
				equal(t, mode, ExecParallel)
				return runToolBatch(ctx, ts, cs, ExecSequential, before, after, emit)
			}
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
			for _, event := range events {
				switch e := event.(type) {
				case ToolExecutionStart:
					order = append(order, "start"+e.ToolCallID)
				case ToolExecutionUpdate:
					order = append(order, "update"+e.ToolCallID)
				case ToolExecutionEnd:
					order = append(order, "end"+e.ToolCallID)
				case MessageStart:
					if m, ok := standardMessage(e.Message).(*ai.ToolResultMessage); ok {
						order = append(order, "msg"+m.ToolCallID)
					}
				case TurnEnd:
					if e.TurnIndex == 0 {
						equal(t, len(e.ToolResults), 2)
						equal(t, e.ToolResults[0].ToolCallID, "B")
						equal(t, e.ToolResults[1].ToolCallID, "A")
					}
				}
			}
			equal(t, order, []string{"startB", "updateB", "endB", "startA", "updateA", "endA", "msgB", "msgA"})
		})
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

type preparedTool struct {
	*testTool
	prepare func(json.RawMessage) (json.RawMessage, error)
}

func (t preparedTool) PrepareArguments(raw json.RawMessage) (json.RawMessage, error) {
	return t.prepare(raw)
}

func TestSequentialToolFailures(t *testing.T) {
	for _, mode := range []string{"missing", "argumentsError", "prepare", "schema", "block", "before error", "before panic", "execute error", "execute panic", "after error", "after panic", "success"} {
		t.Run(mode, func(t *testing.T) {
			call := ai.ToolCall{ID: "1", Name: "test", Arguments: json.RawMessage(`{}`)}
			if mode == "argumentsError" {
				call.ArgumentsError = "argumentsError"
			}
			req := requestFor(t, assistant(ai.StopReasonStop, call))
			var steps []string
			tool := preparedTool{testTool: &testTool{name: "test", params: json.RawMessage(`{"type":"object","required":["n"]}`)}}
			tool.prepare = func(raw json.RawMessage) (json.RawMessage, error) {
				steps = append(steps, "prepare")
				if mode == "prepare" {
					return nil, errors.New(mode)
				}
				if mode == "schema" {
					return raw, nil
				}
				return json.RawMessage(`{"n":1}`), nil
			}
			if mode != "missing" {
				req.Tools = []Tool{tool}
			}
			req.BeforeToolCall = func(_ context.Context, c ToolCall) (ToolCallDecision, error) {
				steps = append(steps, "before")
				equal(t, string(c.Arguments), `{"n":1}`)
				if mode == "block" {
					return ToolCallDecision{Block: true, Reason: "block"}, nil
				}
				if mode == "before error" {
					return ToolCallDecision{}, errors.New(mode)
				}
				if mode == "before panic" {
					panic(mode)
				}
				return ToolCallDecision{}, nil
			}
			tool.execute = func(context.Context, ToolCall, func(PartialResult)) (ToolResult, error) {
				steps = append(steps, "execute")
				if mode == "execute error" {
					return ToolResult{}, errors.New(mode)
				}
				if mode == "execute panic" {
					panic(mode)
				}
				return ToolResult{}, nil
			}
			req.AfterToolCall = func(_ context.Context, _ ToolCall, r ToolResult) (ToolResult, error) {
				steps = append(steps, "after")
				if mode == "after error" {
					return ToolResult{}, errors.New(mode)
				}
				if mode == "after panic" {
					panic(mode)
				}
				return r, nil
			}
			req.FinishTurn = func(context.Context, TurnSnapshot) (TurnDecision, error) {
				return TurnDecision{Action: TurnActionEnd}, nil
			}
			r, _, err := recordedRun(t, t.Context(), req)
			if err != nil {
				t.Fatal(err)
			}
			got := standardMessage(r.AddedMessages[1]).(*ai.ToolResultMessage)
			equal(t, got.IsError, mode != "success")
			want := []string{"prepare", "before", "execute", "after"}
			switch mode {
			case "missing", "argumentsError":
				want = nil
			case "prepare", "schema":
				want = want[:1]
			case "block", "before error", "before panic":
				want = want[:2]
			}
			equal(t, steps, want)
			if mode != "success" && mode != "schema" && mode != "missing" && !strings.Contains(got.Content[0].(ai.TextContent).Text, mode) {
				t.Fatal(got)
			}
		})
	}
}

func TestToolProgressDelivery(t *testing.T) {
	req := requestFor(t, assistant(ai.StopReasonStop, calls()[0]))
	var late func(PartialResult)
	req.Tools = []Tool{&testTool{name: "test", execute: func(_ context.Context, _ ToolCall, update func(PartialResult)) (ToolResult, error) {
		late = update
		done := make(chan struct{})
		go func() { defer close(done); update(PartialResult{Details: "during"}) }()
		<-done
		return ToolResult{Terminate: true}, nil
	}}}
	var updates []string
	req.OnEvent = func(_ context.Context, e AgentEvent) error {
		switch ev := e.(type) {
		case ToolExecutionUpdate:
			updates = append(updates, ev.Partial.Details.(string))
			var stack [32]uintptr
			n := runtime.Callers(1, stack[:])
			frames := runtime.CallersFrames(stack[:n])
			for {
				frame, more := frames.Next()
				if strings.HasSuffix(frame.Function, "/pkg/agent.Run") {
					break
				}
				if !more {
					t.Error("tool progress listener called outside Run goroutine")
					break
				}
			}
		case ToolExecutionEnd:
			late(PartialResult{Details: "after"})
		}
		return nil
	}
	_, _, err := recordedRun(t, t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, updates, []string{"during"})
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
