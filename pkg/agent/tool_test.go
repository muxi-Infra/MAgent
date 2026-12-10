package agent_test

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type testTool struct {
	name       string
	schema     json.RawMessage
	sequential bool
	prepare    func(json.RawMessage) (json.RawMessage, error)
	exec       func(context.Context, agent.ToolCall, func(agent.PartialResult)) (agent.ToolResult, error)
}

func (t *testTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:       t.name,
		Parameters: t.schema,
	}
}

func (t *testTool) Execute(ctx context.Context, call agent.ToolCall, onUpdate func(agent.PartialResult)) (agent.ToolResult, error) {
	return t.exec(ctx, call, onUpdate)
}

type testPrepTool struct {
	*testTool
}

func (t *testPrepTool) PrepareArguments(raw json.RawMessage) (json.RawMessage, error) {
	return t.prepare(raw)
}

type testSeqTool struct {
	*testTool
}

func (t *testSeqTool) Sequential() bool {
	return t.sequential
}

func TestToolFiveStepPipeline_PrepareValidateHooksAndLateUpdate(t *testing.T) {
	var lateUpdateCalled atomic.Bool
	var afterSawDetails any

	tool := &testPrepTool{
		testTool: &testTool{
			name:   "echo",
			schema: json.RawMessage(`{"type":"object","properties":{"text":{"type":"string"}},"required":["text"]}`),
			prepare: func(raw json.RawMessage) (json.RawMessage, error) {
				// 模拟修复模型传来的错误字段名 msg -> text
				var m map[string]any
				_ = json.Unmarshal(raw, &m)
				if v, ok := m["msg"]; ok {
					delete(m, "msg")
					m["text"] = v
				}
				return json.Marshal(m)
			},
			exec: func(ctx context.Context, call agent.ToolCall, onUpdate func(agent.PartialResult)) (agent.ToolResult, error) {
				onUpdate(agent.PartialResult{Content: []ai.Content{ai.TextContent{Text: "working"}}})
				go func() {
					time.Sleep(20 * time.Millisecond)
					onUpdate(agent.PartialResult{Content: []ai.Content{ai.TextContent{Text: "late"}}})
					lateUpdateCalled.Store(true)
				}()
				var args struct {
					Text string `json:"text"`
				}
				_ = json.Unmarshal(call.Arguments, &args)
				return agent.ToolResult{
					Content:           []ai.Content{ai.TextContent{Text: "ok:" + args.Text}},
					Details:           map[string]string{"raw": args.Text},
					StructuredContent: map[string]int{"len": len(args.Text)},
				}, nil
			},
		},
	}

	var round int
	var gotUpdate []string
	var gotToolResult *ai.ToolResultMessage

	ag := agent.New(agent.AgentConfig{
		Model: &ai.Model{BaseModel: ai.BaseModel{ID: "m", Provider: "p", API: "openai"}},
		Tools: []agent.Tool{tool},
		BeforeToolCall: func(ctx context.Context, call agent.ToolCall) (agent.ToolCallDecision, error) {
			var args map[string]string
			if err := json.Unmarshal(call.Arguments, &args); err != nil || args["text"] != "hello" {
				t.Fatalf("BeforeToolCall 应收到 PrepareArguments 后的合法参数，实际为 %s", call.Arguments)
			}
			return agent.ToolCallDecision{}, nil
		},
		AfterToolCall: func(ctx context.Context, call agent.ToolCall, res agent.ToolResult) (agent.ToolResult, error) {
			afterSawDetails = res.Details
			res.Content = []ai.Content{ai.TextContent{Text: "after:" + res.Content[0].(ai.TextContent).Text}}
			return res, nil
		},
		StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			s, sink := ai.NewAssistantMessageEventStream()
			go func() {
				defer sink.Close()
				round++
				if round == 1 {
					sink.Done(&ai.AssistantMessage{
						StopReason: ai.StopReasonToolUse,
						Content: []ai.Content{
							ai.ToolCall{ID: "tc1", Name: "echo", Arguments: json.RawMessage(`{"msg":"hello"}`)},
						},
					})
					return
				}
				for _, m := range reqCtx.Messages {
					if tr, ok := m.(*ai.ToolResultMessage); ok {
						gotToolResult = tr
					}
				}
				sink.Done(&ai.AssistantMessage{
					StopReason: ai.StopReasonStop,
					Content:    []ai.Content{ai.TextContent{Text: "done"}},
				})
			}()
			return s
		},
	})

	unsub := ag.Subscribe(func(ctx context.Context, ev agent.AgentEvent) error {
		if u, ok := ev.(agent.ToolExecutionUpdate); ok {
			gotUpdate = append(gotUpdate, u.Partial.Content[0].(ai.TextContent).Text)
		}
		return nil
	})
	defer unsub()

	if err := ag.Prompt(agent.UserText("hi")); err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if err := ag.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("WaitForIdle failed: %v", err)
	}
	time.Sleep(40 * time.Millisecond)

	if !lateUpdateCalled.Load() {
		t.Fatalf("expected late goroutine to run")
	}
	if len(gotUpdate) != 1 || gotUpdate[0] != "working" {
		t.Fatalf("预期仅收到一次 working 进度且丢弃晚到更新，实际 %v", gotUpdate)
	}
	if afterSawDetails == nil {
		t.Fatalf("AfterToolCall 应看到原始 Details")
	}
	if gotToolResult == nil || gotToolResult.Content[0].(ai.TextContent).Text != "after:ok:hello" {
		t.Fatalf("模型收到的工具结果不符合预期: %+v", gotToolResult)
	}
}

func TestToolSchemaValidationAndPanicRecovery(t *testing.T) {
	panicTool := &testTool{
		name:   "boom",
		schema: json.RawMessage(`{"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}`),
		exec: func(ctx context.Context, call agent.ToolCall, onUpdate func(agent.PartialResult)) (agent.ToolResult, error) {
			panic("tool exploded")
		},
	}

	var round int
	var toolResults []*ai.ToolResultMessage

	ag := agent.New(agent.AgentConfig{
		Model: &ai.Model{BaseModel: ai.BaseModel{ID: "m"}},
		Tools: []agent.Tool{panicTool},
		StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			s, sink := ai.NewAssistantMessageEventStream()
			go func() {
				defer sink.Close()
				round++
				if round == 1 {
					// 一次非法参数，一次合法参数触发 panic
					sink.Done(&ai.AssistantMessage{
						StopReason: ai.StopReasonToolUse,
						Content: []ai.Content{
							ai.ToolCall{ID: "bad", Name: "boom", Arguments: json.RawMessage(`{"n":"not-int"}`)},
							ai.ToolCall{ID: "good", Name: "boom", Arguments: json.RawMessage(`{"n":1}`)},
						},
					})
					return
				}
				for _, m := range reqCtx.Messages {
					if tr, ok := m.(*ai.ToolResultMessage); ok {
						toolResults = append(toolResults, tr)
					}
				}
				sink.Done(&ai.AssistantMessage{StopReason: ai.StopReasonStop, Content: []ai.Content{ai.TextContent{Text: "recovered"}}})
			}()
			return s
		},
	})

	if err := ag.Prompt(agent.UserText("run")); err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if err := ag.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("WaitForIdle failed: %v", err)
	}
	if len(toolResults) != 2 {
		t.Fatalf("期望两条错误工具结果进入下一轮，实际 %d", len(toolResults))
	}
	if !toolResults[0].IsError || !toolResults[1].IsError {
		t.Fatalf("期望校验失败与 panic 均转为 IsError 结果: %+v", toolResults)
	}
}

func TestSequentialToolDegradesBatchToSerial(t *testing.T) {
	var running atomic.Int32
	var maxConcurrent atomic.Int32

	makeTool := func(name string, seq bool) agent.Tool {
		return &testSeqTool{
			testTool: &testTool{
				name:       name,
				sequential: seq,
				exec: func(ctx context.Context, call agent.ToolCall, onUpdate func(agent.PartialResult)) (agent.ToolResult, error) {
					cur := running.Add(1)
					for {
						prev := maxConcurrent.Load()
						if cur <= prev || maxConcurrent.CompareAndSwap(prev, cur) {
							break
						}
					}
					time.Sleep(15 * time.Millisecond)
					running.Add(-1)
					return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: name}}}, nil
				},
			},
		}
	}

	var round int
	ag := agent.New(agent.AgentConfig{
		Model: &ai.Model{BaseModel: ai.BaseModel{ID: "m"}},
		Tools: []agent.Tool{makeTool("fast", false), makeTool("write", true)},
		StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			s, sink := ai.NewAssistantMessageEventStream()
			go func() {
				defer sink.Close()
				round++
				if round == 1 {
					sink.Done(&ai.AssistantMessage{
						StopReason: ai.StopReasonToolUse,
						Content: []ai.Content{
							ai.ToolCall{ID: "1", Name: "fast", Arguments: json.RawMessage(`{}`)},
							ai.ToolCall{ID: "2", Name: "write", Arguments: json.RawMessage(`{}`)},
						},
					})
					return
				}
				sink.Done(&ai.AssistantMessage{StopReason: ai.StopReasonStop, Content: []ai.Content{ai.TextContent{Text: "ok"}}})
			}()
			return s
		},
	})

	if err := ag.Prompt(agent.UserText("go")); err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if err := ag.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("WaitForIdle failed: %v", err)
	}
	if maxConcurrent.Load() != 1 {
		t.Fatalf("批内包含 SequentialTool 时最大并发应为 1，实际为 %d", maxConcurrent.Load())
	}
}
