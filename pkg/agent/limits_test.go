package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestRunLimitMaxTurns(t *testing.T) {
	tool := &testTool{name: "noop", params: json.RawMessage(`{"type":"object"}`), execute: func(context.Context, ToolCall, func(PartialResult)) (ToolResult, error) {
		return ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
	}}
	callMsg := assistant(ai.StopReasonToolUse, ai.ToolCall{ID: "c1", Name: "noop", Arguments: json.RawMessage(`{}`)})
	req := requestFor(t, callMsg, assistant(ai.StopReasonStop, ai.TextContent{Text: "done"}))
	req.Tools = []Tool{tool}
	req.MaxTurns = 1
	result, events, err := recordedRun(t, context.Background(), req)
	requireKind(t, err, RunErrorLimit)
	if result.FinalAssistant == nil || len(events) == 0 {
		t.Fatal("缺少事件或消息")
	}
}

func TestRunLimitMaxToolCalls(t *testing.T) {
	var executed atomic.Int32
	tool := &testTool{name: "noop", params: json.RawMessage(`{"type":"object"}`), execute: func(context.Context, ToolCall, func(PartialResult)) (ToolResult, error) {
		executed.Add(1)
		return ToolResult{}, nil
	}}
	callMsg := assistant(ai.StopReasonToolUse,
		ai.ToolCall{ID: "c1", Name: "noop", Arguments: json.RawMessage(`{}`)},
		ai.ToolCall{ID: "c2", Name: "noop", Arguments: json.RawMessage(`{}`)},
	)
	req := requestFor(t, callMsg)
	req.Tools = []Tool{tool}
	req.MaxToolCalls = 1
	_, _, err := recordedRun(t, context.Background(), req)
	requireKind(t, err, RunErrorLimit)
	if executed.Load() != 0 {
		t.Fatalf("超限批次不应执行工具，实际执行 %d 次", executed.Load())
	}
}

func TestRunLimitRepeatedToolCalls(t *testing.T) {
	var executed atomic.Int32
	tool := &testTool{name: "noop", params: json.RawMessage(`{"type":"object"}`), execute: func(context.Context, ToolCall, func(PartialResult)) (ToolResult, error) {
		executed.Add(1)
		return ToolResult{}, nil
	}}
	args := []json.RawMessage{
		json.RawMessage(`{"a":1,"b":2}`),
		json.RawMessage(`{"b":2,"a":1}`),
		json.RawMessage(`{"a":1,"b":2}`),
	}
	var replies []*ai.AssistantMessage
	for _, a := range args {
		replies = append(replies, assistant(ai.StopReasonToolUse, ai.ToolCall{ID: "c", Name: "noop", Arguments: a}))
	}
	req := requestFor(t, replies...)
	req.Tools = []Tool{tool}
	req.MaxRepeatedToolCalls = 3
	_, _, err := recordedRun(t, context.Background(), req)
	requireKind(t, err, RunErrorLimit)
	if executed.Load() != 2 {
		t.Fatalf("第 3 次连续相同调用应被拦截，实际执行 %d 次", executed.Load())
	}
}

func TestRunToolTimeout(t *testing.T) {
	tool := &testTool{name: "slow", params: json.RawMessage(`{"type":"object"}`), execute: func(ctx context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
		<-ctx.Done()
		return ToolResult{}, ctx.Err()
	}}
	callMsg := assistant(ai.StopReasonToolUse, ai.ToolCall{ID: "c1", Name: "slow", Arguments: json.RawMessage(`{}`)})
	req := requestFor(t, callMsg, assistant(ai.StopReasonStop, ai.TextContent{Text: "recovered"}))
	req.Tools = []Tool{tool}
	req.ToolTimeout = 20 * time.Millisecond
	result, _, err := recordedRun(t, context.Background(), req)
	if err != nil {
		t.Fatalf("超时应转为工具错误结果而非 run 失败: %v", err)
	}
	if result.FinalAssistant == nil || result.FinalAssistant.StopReason != ai.StopReasonStop {
		t.Fatalf("模型应能在超时后继续恢复正常结束: %+v", result.FinalAssistant)
	}
	var timedOut bool
	var sawErrToolResult bool
	for _, msg := range result.AddedMessages {
		if tr, ok := standardMessage(msg).(*ai.ToolResultMessage); ok && tr.ToolCallID == "c1" {
			sawErrToolResult = tr.IsError
			var text string
			for _, c := range tr.Content {
				if tc, ok := c.(ai.TextContent); ok {
					text += tc.Text
				}
			}
			timedOut = timedOut || (len(text) > 0 && strings.Contains(text, "timed out"))
		}
	}
	if !sawErrToolResult || !timedOut {
		t.Fatalf("期望超时错误 ToolResult，得到 %+v", result.AddedMessages)
	}
}

func TestRunRejectsRepeatLimitOne(t *testing.T) {
	req := requestFor(t, assistant(ai.StopReasonStop, ai.TextContent{Text: "ok"}))
	req.MaxRepeatedToolCalls = 1
	if _, err := Run(context.Background(), req); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("MaxRepeatedToolCalls=1 应返回 ErrInvalidRequest，实际 %v", err)
	}
}
