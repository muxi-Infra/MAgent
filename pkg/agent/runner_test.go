package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type fakeProvider struct {
	mu       sync.Mutex
	requests []ai.Request
	stream   func(ctx context.Context, call int, req ai.Request) iter.Seq2[ai.StreamEvent, error]
}

func (p *fakeProvider) Stream(ctx context.Context, req ai.Request) iter.Seq2[ai.StreamEvent, error] {
	p.mu.Lock()
	call := len(p.requests)
	p.requests = append(p.requests, req)
	p.mu.Unlock()
	return p.stream(ctx, call, req)
}

func (p *fakeProvider) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.requests)
}

func (p *fakeProvider) request(i int) ai.Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.requests[i]
}

func scriptedProvider(msgs ...*ai.AssistantMessage) *fakeProvider {
	return &fakeProvider{stream: func(_ context.Context, call int, _ ai.Request) iter.Seq2[ai.StreamEvent, error] {
		if call >= len(msgs) {
			return func(yield func(ai.StreamEvent, error) bool) {
				yield(nil, errors.New("provider: 没有预设响应"))
			}
		}
		return doneStream(msgs[call])
	}}
}

func doneStream(msg *ai.AssistantMessage) iter.Seq2[ai.StreamEvent, error] {
	return func(yield func(ai.StreamEvent, error) bool) {
		if !yield(ai.TextDeltaEvent{Index: 0, Delta: "delta"}, nil) {
			return
		}
		yield(ai.StreamDoneEvent{Message: msg}, nil)
	}
}

func textReply(text string) *ai.AssistantMessage {
	return &ai.AssistantMessage{
		Content:    []ai.Block{ai.TextBlock{Text: text}},
		StopReason: ai.StopNormal,
	}
}

func toolCallReply(reason ai.StopReason, calls ...ai.ToolCallBlock) *ai.AssistantMessage {
	blocks := make([]ai.Block, 0, len(calls))
	for _, c := range calls {
		blocks = append(blocks, c)
	}
	return &ai.AssistantMessage{Content: blocks, StopReason: reason}
}

func toolCall(id, name, args string) ai.ToolCallBlock {
	return ai.ToolCallBlock{ID: id, Name: name, Arguments: json.RawMessage(args)}
}

type fakeTool struct {
	name   string
	mode   agent.ExecutionMode
	params json.RawMessage
	exec   func(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error)
	runs   atomic.Int32
}

func (f *fakeTool) Decl() ai.ToolDecl {
	params := f.params
	if params == nil {
		params = json.RawMessage(`{"type":"object"}`)
	}
	return ai.ToolDecl{Name: f.name, Parameters: params}
}

func (f *fakeTool) ExecutionMode() agent.ExecutionMode { return f.mode }

func (f *fakeTool) Annotations() agent.ToolAnnotations { return agent.ToolAnnotations{} }

func (f *fakeTool) Execute(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
	f.runs.Add(1)
	if f.exec != nil {
		return f.exec(ctx, call)
	}
	return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: f.name + " done"}}}, nil
}

type fakeQueue struct {
	mu        sync.Mutex
	steering  [][]ai.Message
	followUps [][]ai.Message
	steerErr  error
	followErr error
}

func (q *fakeQueue) DrainSteering(context.Context) ([]ai.Message, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.steerErr != nil {
		return nil, q.steerErr
	}
	if len(q.steering) == 0 {
		return nil, nil
	}
	batch := q.steering[0]
	q.steering = q.steering[1:]
	return batch, nil
}

func (q *fakeQueue) DrainFollowUp(context.Context) ([]ai.Message, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.followErr != nil {
		return nil, q.followErr
	}
	if len(q.followUps) == 0 {
		return nil, nil
	}
	batch := q.followUps[0]
	q.followUps = q.followUps[1:]
	return batch, nil
}

type concurrency struct {
	cur  atomic.Int32
	peak atomic.Int32
}

func (c *concurrency) enter() {
	n := c.cur.Add(1)
	for {
		p := c.peak.Load()
		if n <= p || c.peak.CompareAndSwap(p, n) {
			return
		}
	}
}

func (c *concurrency) exit() { c.cur.Add(-1) }

func slowTool(name string, tracker *concurrency) *fakeTool {
	return &fakeTool{name: name, exec: func(context.Context, agent.ToolCallRequest) (agent.ToolResult, error) {
		tracker.enter()
		defer tracker.exit()
		time.Sleep(20 * time.Millisecond)
		return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: name}}}, nil
	}}
}

func collect(seq iter.Seq2[agent.Event, error]) ([]agent.Event, error) {
	var events []agent.Event
	for ev, err := range seq {
		if err != nil {
			return events, err
		}
		events = append(events, ev)
	}
	return events, nil
}

func countEvents[T agent.Event](events []agent.Event) int {
	n := 0
	for _, ev := range events {
		if _, ok := ev.(T); ok {
			n++
		}
	}
	return n
}

func toolResultsOf(req ai.Request) []*ai.ToolResultMessage {
	var out []*ai.ToolResultMessage
	for _, m := range req.Messages {
		if tr, ok := m.(*ai.ToolResultMessage); ok {
			out = append(out, tr)
		}
	}
	return out
}

func resultText(tr *ai.ToolResultMessage) string {
	if len(tr.Content) == 0 {
		return ""
	}
	tb, ok := tr.Content[0].(ai.TextBlock)
	if !ok {
		return ""
	}
	return tb.Text
}

func lookupOf(tools ...agent.Tool) agent.ToolLookup {
	return func(name string) (agent.Tool, bool) {
		for _, t := range tools {
			if t.Decl().Name == name {
				return t, true
			}
		}
		return nil, false
	}
}

func userTexts(req ai.Request) []string {
	var out []string
	for _, m := range req.Messages {
		u, ok := m.(*ai.UserMessage)
		if !ok {
			continue
		}
		for _, b := range u.Content {
			if tb, ok := b.(ai.TextBlock); ok {
				out = append(out, tb.Text)
			}
		}
	}
	return out
}

func TestRunnerHappyPath(t *testing.T) {
	provider := scriptedProvider(
		toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`), toolCall("call_b", "tool_b", `{}`)),
		textReply("done"),
	)
	runner := agent.NewRunner(provider, nil, nil)

	events, err := collect(runner.Run(context.Background(), agent.RunRequest{
		Model:       ai.ModelSpec{ID: "m"},
		Tools:       []agent.Tool{&fakeTool{name: "tool_a"}, &fakeTool{name: "tool_b"}},
		NewMessages: []ai.Message{ai.NewUserText("hi")},
	}))
	if err != nil {
		t.Fatalf("期望无错误，实际: %v", err)
	}
	if provider.callCount() != 2 {
		t.Fatalf("模型请求次数 = %d，期望 2", provider.callCount())
	}

	msgs := provider.request(1).Messages
	if len(msgs) != 4 {
		t.Fatalf("第二次请求消息数 = %d，期望 4", len(msgs))
	}
	if _, ok := msgs[0].(*ai.UserMessage); !ok {
		t.Fatalf("首条消息应为用户消息，实际: %T", msgs[0])
	}
	if _, ok := msgs[1].(*ai.AssistantMessage); !ok {
		t.Fatalf("第二条消息应为助手消息，实际: %T", msgs[1])
	}
	results := toolResultsOf(provider.request(1))
	if len(results) != 2 || results[0].ToolCallID != "call_a" || results[1].ToolCallID != "call_b" {
		t.Fatalf("工具结果顺序不符合 tool call 声明顺序: %+v", results)
	}

	if _, ok := events[0].(agent.StartEvent); !ok {
		t.Fatalf("首个事件应为 StartEvent，实际: %T", events[0])
	}
	end, ok := events[len(events)-1].(agent.EndEvent)
	if !ok {
		t.Fatalf("末个事件应为 EndEvent，实际: %T", events[len(events)-1])
	}
	if len(end.NewMessages) != 5 {
		t.Fatalf("NewMessages 数量 = %d，期望 5（用户 + 助手 + 两条工具结果 + 助手）", len(end.NewMessages))
	}
	if got := countEvents[agent.TurnStartEvent](events); got != 2 {
		t.Fatalf("TurnStartEvent 数量 = %d，期望 2", got)
	}
	if got := countEvents[agent.TurnEndEvent](events); got != 2 {
		t.Fatalf("TurnEndEvent 数量 = %d，期望 2", got)
	}
	if got := countEvents[agent.ToolExecEndEvent](events); got != 2 {
		t.Fatalf("ToolExecEndEvent 数量 = %d，期望 2", got)
	}
	if got := countEvents[agent.MessageUpdateEvent](events); got != 2 {
		t.Fatalf("MessageUpdateEvent 数量 = %d，期望 2", got)
	}
}

func TestRunnerTruncationProtection(t *testing.T) {
	tool := &fakeTool{name: "tool_a"}
	provider := scriptedProvider(toolCallReply(ai.StopLength, toolCall("call_a", "tool_a", `{}`)))
	runner := agent.NewRunner(provider, nil, nil)

	events, err := collect(runner.Run(context.Background(), agent.RunRequest{
		Model:    ai.ModelSpec{ID: "m"},
		Tools:    []agent.Tool{tool},
		MaxTurns: 1,
	}))
	if !errors.Is(err, agent.ErrMaxTurnsExceeded) {
		t.Fatalf("错误 = %v，期望 ErrMaxTurnsExceeded", err)
	}
	if tool.runs.Load() != 0 {
		t.Fatalf("截断保护下工具不应执行，实际执行 %d 次", tool.runs.Load())
	}
	if got := countEvents[agent.ToolExecStartEvent](events); got != 1 {
		t.Fatalf("未执行的调用也应产出配对的开始事件，实际 %d 个", got)
	}
	if got := countEvents[agent.ToolExecEndEvent](events); got != 1 {
		t.Fatalf("未执行的调用也应产出配对的结束事件，实际 %d 个", got)
	}

	found := false
	for _, ev := range events {
		te, ok := ev.(agent.TurnEndEvent)
		if !ok || len(te.ToolResults) != 1 {
			continue
		}
		tr := te.ToolResults[0]
		if tr.ToolCallID == "call_a" && tr.IsError {
			found = true
		}
	}
	if !found {
		t.Fatal("未找到截断保护的合成错误结果")
	}
}

func TestRunnerMaxTurns(t *testing.T) {
	provider := &fakeProvider{stream: func(context.Context, int, ai.Request) iter.Seq2[ai.StreamEvent, error] {
		return doneStream(toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`)))
	}}
	runner := agent.NewRunner(provider, nil, nil)

	events, err := collect(runner.Run(context.Background(), agent.RunRequest{
		Model:    ai.ModelSpec{ID: "m"},
		Tools:    []agent.Tool{&fakeTool{name: "tool_a"}},
		MaxTurns: 2,
	}))
	if !errors.Is(err, agent.ErrMaxTurnsExceeded) {
		t.Fatalf("错误 = %v，期望 ErrMaxTurnsExceeded", err)
	}
	if provider.callCount() != 2 {
		t.Fatalf("模型请求次数 = %d，期望 2", provider.callCount())
	}
	if got := countEvents[agent.EndEvent](events); got != 0 {
		t.Fatalf("异常路径不应产出 EndEvent，实际 %d 个", got)
	}
}

func TestRunnerBatchTerminate(t *testing.T) {
	terminating := func(name string, terminate bool) *fakeTool {
		return &fakeTool{name: name, exec: func(context.Context, agent.ToolCallRequest) (agent.ToolResult, error) {
			return agent.ToolResult{
				Content:   []ai.Block{ai.TextBlock{Text: name}},
				Terminate: terminate,
			}, nil
		}}
	}

	t.Run("仅部分 Terminate 时循环继续", func(t *testing.T) {
		provider := scriptedProvider(
			toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`), toolCall("call_b", "tool_b", `{}`)),
			textReply("done"),
		)
		runner := agent.NewRunner(provider, nil, nil)

		if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
			Model: ai.ModelSpec{ID: "m"},
			Tools: []agent.Tool{terminating("tool_a", true), terminating("tool_b", false)},
		})); err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if provider.callCount() != 2 {
			t.Fatalf("模型请求次数 = %d，期望 2", provider.callCount())
		}
	})

	t.Run("全部 Terminate 时提前结束", func(t *testing.T) {
		provider := scriptedProvider(
			toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`), toolCall("call_b", "tool_b", `{}`)),
			textReply("done"),
		)
		runner := agent.NewRunner(provider, nil, nil)

		events, err := collect(runner.Run(context.Background(), agent.RunRequest{
			Model: ai.ModelSpec{ID: "m"},
			Tools: []agent.Tool{terminating("tool_a", true), terminating("tool_b", true)},
		}))
		if err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if provider.callCount() != 1 {
			t.Fatalf("模型请求次数 = %d，期望 1", provider.callCount())
		}
		if got := countEvents[agent.EndEvent](events); got != 1 {
			t.Fatalf("EndEvent 数量 = %d，期望 1", got)
		}
	})
}

func TestRunnerSequentialAndParallel(t *testing.T) {
	run := func(t *testing.T, req agent.RunRequest, tracker *concurrency) {
		t.Helper()
		provider := scriptedProvider(
			toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`), toolCall("call_b", "tool_b", `{}`)),
			textReply("done"),
		)
		runner := agent.NewRunner(provider, nil, nil)
		req.Model = ai.ModelSpec{ID: "m"}
		req.Tools = []agent.Tool{slowTool("tool_a", tracker), slowTool("tool_b", tracker)}

		if _, err := collect(runner.Run(context.Background(), req)); err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		results := toolResultsOf(provider.request(1))
		if len(results) != 2 || results[0].ToolCallID != "call_a" || results[1].ToolCallID != "call_b" {
			t.Fatalf("工具结果顺序不稳定: %+v", results)
		}
	}

	t.Run("默认并行", func(t *testing.T) {
		var tracker concurrency
		run(t, agent.RunRequest{}, &tracker)
		if tracker.peak.Load() != 2 {
			t.Fatalf("峰值并发 = %d，期望 2", tracker.peak.Load())
		}
	})

	t.Run("请求指定串行", func(t *testing.T) {
		var tracker concurrency
		run(t, agent.RunRequest{ToolExecution: agent.ExecSequential}, &tracker)
		if tracker.peak.Load() != 1 {
			t.Fatalf("峰值并发 = %d，期望 1", tracker.peak.Load())
		}
	})

	t.Run("工具声明串行时整批串行", func(t *testing.T) {
		var tracker concurrency
		provider := scriptedProvider(
			toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`), toolCall("call_b", "tool_b", `{}`)),
			textReply("done"),
		)
		sequentialTool := slowTool("tool_a", &tracker)
		sequentialTool.mode = agent.ExecSequential
		runner := agent.NewRunner(provider, nil, nil)

		if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
			Model: ai.ModelSpec{ID: "m"},
			Tools: []agent.Tool{sequentialTool, slowTool("tool_b", &tracker)},
		})); err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if tracker.peak.Load() != 1 {
			t.Fatalf("峰值并发 = %d，期望 1", tracker.peak.Load())
		}
	})

	t.Run("并发上限为 1 时不重叠", func(t *testing.T) {
		var tracker concurrency
		run(t, agent.RunRequest{MaxToolCallsPerTurn: 1}, &tracker)
		if tracker.peak.Load() != 1 {
			t.Fatalf("峰值并发 = %d，期望 1", tracker.peak.Load())
		}
	})
}

func TestRunnerErrorResults(t *testing.T) {
	newProvider := func() *fakeProvider {
		return scriptedProvider(
			toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`)),
			textReply("done"),
		)
	}

	t.Run("未知工具产出 IsError 结果且运行继续", func(t *testing.T) {
		provider := newProvider()
		runner := agent.NewRunner(provider, nil, nil)

		if _, err := collect(runner.Run(context.Background(), agent.RunRequest{Model: ai.ModelSpec{ID: "m"}})); err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		results := toolResultsOf(provider.request(1))
		if len(results) != 1 || !results[0].IsError || !strings.Contains(resultText(results[0]), "tool_a") {
			t.Fatalf("未知工具结果 = %+v，期望包含工具名的 IsError", results)
		}
		if provider.callCount() != 2 {
			t.Fatalf("模型请求次数 = %d，期望 2", provider.callCount())
		}
	})

	t.Run("工具返回错误时归一化为 IsError 结果", func(t *testing.T) {
		provider := newProvider()
		tool := &fakeTool{name: "tool_a", exec: func(context.Context, agent.ToolCallRequest) (agent.ToolResult, error) {
			return agent.ToolResult{}, errors.New("tool exploded")
		}}
		runner := agent.NewRunner(provider, nil, nil)

		if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
			Model: ai.ModelSpec{ID: "m"},
			Tools: []agent.Tool{tool},
		})); err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		results := toolResultsOf(provider.request(1))
		if len(results) != 1 || !results[0].IsError || resultText(results[0]) != "tool exploded" {
			t.Fatalf("工具错误结果 = %+v，期望 IsError 且包含错误文本", results)
		}
	})

	t.Run("中间件返回错误时不执行工具", func(t *testing.T) {
		provider := newProvider()
		tool := &fakeTool{name: "tool_a"}
		failing := func(agent.ToolExecutor) agent.ToolExecutor {
			return func(context.Context, agent.ToolCallRequest) (agent.ToolResult, error) {
				return agent.ToolResult{}, errors.New("schema invalid")
			}
		}
		runner := agent.NewRunner(provider, []agent.ToolMiddleware{failing}, nil)

		if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
			Model: ai.ModelSpec{ID: "m"},
			Tools: []agent.Tool{tool},
		})); err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if tool.runs.Load() != 0 {
			t.Fatalf("中间件拦截后工具不应执行，实际执行 %d 次", tool.runs.Load())
		}
		results := toolResultsOf(provider.request(1))
		if len(results) != 1 || !results[0].IsError || resultText(results[0]) != "schema invalid" {
			t.Fatalf("中间件错误结果 = %+v，期望 IsError 且包含错误文本", results)
		}
	})

	t.Run("参数非法时不执行工具", func(t *testing.T) {
		provider := scriptedProvider(
			&ai.AssistantMessage{
				Content: []ai.Block{ai.ToolCallBlock{
					ID:             "call_a",
					Name:           "tool_a",
					Arguments:      json.RawMessage(`{}`),
					ArgumentsError: "unexpected end of JSON",
				}},
				StopReason: ai.StopToolUse,
			},
			textReply("done"),
		)
		tool := &fakeTool{name: "tool_a"}
		runner := agent.NewRunner(provider, nil, nil)

		if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
			Model: ai.ModelSpec{ID: "m"},
			Tools: []agent.Tool{tool},
		})); err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if tool.runs.Load() != 0 {
			t.Fatalf("参数非法时工具不应执行，实际执行 %d 次", tool.runs.Load())
		}
		results := toolResultsOf(provider.request(1))
		if len(results) != 1 || !results[0].IsError {
			t.Fatalf("参数非法结果 = %+v，期望 IsError", results)
		}
	})
}

func TestRunnerSteeringAndFollowUp(t *testing.T) {
	provider := scriptedProvider(
		toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`)),
		textReply("after steer"),
		textReply("after follow"),
	)
	queue := &fakeQueue{
		steering:  [][]ai.Message{{ai.NewUserText("steer")}},
		followUps: [][]ai.Message{{ai.NewUserText("follow")}},
	}
	runner := agent.NewRunner(provider, nil, nil)

	events, err := collect(runner.Run(context.Background(), agent.RunRequest{
		Model: ai.ModelSpec{ID: "m"},
		Tools: []agent.Tool{&fakeTool{name: "tool_a"}},
		Queue: queue,
	}))
	if err != nil {
		t.Fatalf("期望无错误，实际: %v", err)
	}
	if provider.callCount() != 3 {
		t.Fatalf("模型请求次数 = %d，期望 3", provider.callCount())
	}
	if texts := userTexts(provider.request(1)); len(texts) != 1 || texts[0] != "steer" {
		t.Fatalf("第二轮用户消息 = %v，期望 [steer]", texts)
	}
	if texts := userTexts(provider.request(2)); len(texts) != 2 || texts[1] != "follow" {
		t.Fatalf("第三轮用户消息 = %v，期望包含 follow", texts)
	}

	end, ok := events[len(events)-1].(agent.EndEvent)
	if !ok {
		t.Fatalf("末个事件应为 EndEvent，实际: %T", events[len(events)-1])
	}
	var added []string
	for _, m := range end.NewMessages {
		if u, ok := m.(*ai.UserMessage); ok {
			for _, b := range u.Content {
				if tb, ok := b.(ai.TextBlock); ok {
					added = append(added, tb.Text)
				}
			}
		}
	}
	if len(added) != 2 || added[0] != "steer" || added[1] != "follow" {
		t.Fatalf("NewMessages 中的用户消息 = %v，期望 [steer follow]", added)
	}
}

func TestRunnerStreamErrors(t *testing.T) {
	t.Run("流报错时先补出半成品消息再报错", func(t *testing.T) {
		wantErr := errors.New("upstream boom")
		partial := &ai.AssistantMessage{Content: []ai.Block{ai.TextBlock{Text: "half"}}, StopReason: ai.StopError}
		provider := &fakeProvider{stream: func(context.Context, int, ai.Request) iter.Seq2[ai.StreamEvent, error] {
			return func(yield func(ai.StreamEvent, error) bool) {
				if !yield(ai.TextDeltaEvent{Index: 0, Delta: "half"}, nil) {
					return
				}
				yield(ai.StreamErrorEvent{Partial: partial}, wantErr)
			}
		}}
		runner := agent.NewRunner(provider, nil, nil)

		events, err := collect(runner.Run(context.Background(), agent.RunRequest{Model: ai.ModelSpec{ID: "m"}}))
		if !errors.Is(err, wantErr) {
			t.Fatalf("错误 = %v，期望 %v", err, wantErr)
		}
		if len(events) < 2 {
			t.Fatalf("事件数量 = %d，期望至少包含 MessageEnd 与 TurnEnd", len(events))
		}
		msgEnd, ok := events[len(events)-2].(agent.MessageEndEvent)
		if !ok || msgEnd.Message != ai.Message(partial) {
			t.Fatalf("倒数第二个事件应为携带半成品的 MessageEndEvent，实际: %T", events[len(events)-2])
		}
		turnEnd, ok := events[len(events)-1].(agent.TurnEndEvent)
		if !ok || turnEnd.Assistant != partial {
			t.Fatalf("末个事件应为携带半成品的 TurnEndEvent，实际: %T", events[len(events)-1])
		}
		if got := countEvents[agent.EndEvent](events); got != 0 {
			t.Fatalf("异常路径不应产出 EndEvent，实际 %d 个", got)
		}
	})

	t.Run("流缺少终态时返回 ErrIncompleteStream", func(t *testing.T) {
		provider := &fakeProvider{stream: func(context.Context, int, ai.Request) iter.Seq2[ai.StreamEvent, error] {
			return func(yield func(ai.StreamEvent, error) bool) {
				yield(ai.TextDeltaEvent{Index: 0, Delta: "partial"}, nil)
			}
		}}
		runner := agent.NewRunner(provider, nil, nil)

		events, err := collect(runner.Run(context.Background(), agent.RunRequest{Model: ai.ModelSpec{ID: "m"}}))
		if !errors.Is(err, ai.ErrIncompleteStream) {
			t.Fatalf("错误 = %v，期望 ai.ErrIncompleteStream", err)
		}
		if starts, ends := countEvents[agent.MessageStartEvent](events), countEvents[agent.MessageEndEvent](events); starts != ends {
			t.Fatalf("MessageStart 与 MessageEnd 不配对，start=%d end=%d", starts, ends)
		}
	})
}

func TestRunnerTurnPatch(t *testing.T) {
	provider := scriptedProvider(
		toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`)),
		textReply("done"),
	)
	patch := &agent.TurnPatch{
		Tools:    []agent.Tool{&fakeTool{name: "tool_b"}},
		Messages: []ai.Message{ai.NewUserText("replaced")},
		Model:    &ai.ModelSpec{ID: "patched"},
	}
	ic := funcInterceptor{beforeTurn: func(_ context.Context, snap agent.TurnSnapshot) (*agent.TurnPatch, error) {
		if snap.TurnIndex == 1 {
			return patch, nil
		}
		return nil, nil
	}}
	runner := agent.NewRunner(provider, nil, []agent.Interceptor{ic})

	events, err := collect(runner.Run(context.Background(), agent.RunRequest{
		Model: ai.ModelSpec{ID: "m"},
		Tools: []agent.Tool{&fakeTool{name: "tool_a"}},
	}))
	if err != nil {
		t.Fatalf("期望无错误，实际: %v", err)
	}

	first := provider.request(0)
	if len(first.Tools) != 1 || first.Tools[0].Name != "tool_a" {
		t.Fatalf("首轮工具声明 = %+v，期望 [tool_a]", first.Tools)
	}
	second := provider.request(1)
	if second.Model.ID != "patched" {
		t.Fatalf("第二轮模型 = %q，期望 patched", second.Model.ID)
	}
	if len(second.Tools) != 1 || second.Tools[0].Name != "tool_b" {
		t.Fatalf("第二轮工具声明 = %+v，期望 [tool_b]", second.Tools)
	}
	if len(second.Messages) != 1 {
		t.Fatalf("第二轮消息数 = %d，期望整体替换为 1 条", len(second.Messages))
	}

	end := events[len(events)-1].(agent.EndEvent)
	for _, m := range end.NewMessages {
		u, ok := m.(*ai.UserMessage)
		if !ok {
			continue
		}
		for _, b := range u.Content {
			if tb, ok := b.(ai.TextBlock); ok && tb.Text == "replaced" {
				t.Fatal("被替换的上下文不应进入 NewMessages")
			}
		}
	}
}

func TestRunnerRunToolCall(t *testing.T) {
	t.Run("复用同一条拦截链且不产生事件", func(t *testing.T) {
		var trace []string
		ic := funcInterceptor{
			beforeToolCall: func(_ context.Context, call *agent.ToolCallRequest) (agent.Decision, error) {
				trace = append(trace, "before:"+call.ToolName+":"+call.ParentID)
				return agent.Decision{}, nil
			},
			afterToolCall: func(_ context.Context, _ *agent.ToolCallRequest, res agent.ToolResult) (agent.ToolResult, error) {
				trace = append(trace, "after")
				res.Terminate = true
				return res, nil
			},
		}
		tool := &fakeTool{name: "tool_a"}
		runner := agent.NewRunner(nil, nil, []agent.Interceptor{ic})

		res, err := runner.RunToolCall(context.Background(), []agent.Tool{tool}, &agent.ToolCallRequest{
			ToolCallID: "call_a",
			ToolName:   "tool_a",
			ParentID:   "parent",
			Arguments:  json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if !res.Terminate {
			t.Fatalf("结果 = %+v，期望 AfterToolCall 改写生效", res)
		}
		if want := []string{"before:tool_a:parent", "after"}; len(trace) != 2 || trace[0] != want[0] || trace[1] != want[1] {
			t.Fatalf("拦截轨迹 = %v，期望 %v", trace, want)
		}
		if tool.runs.Load() != 1 {
			t.Fatalf("工具执行次数 = %d，期望 1", tool.runs.Load())
		}
	})

	t.Run("未知工具返回 ErrToolNotFound", func(t *testing.T) {
		runner := agent.NewRunner(nil, nil, nil)
		_, err := runner.RunToolCall(context.Background(), nil, &agent.ToolCallRequest{ToolName: "missing"})
		if !errors.Is(err, agent.ErrToolNotFound) {
			t.Fatalf("错误 = %v，期望 ErrToolNotFound", err)
		}
	})

	t.Run("call 为 nil 时返回 ErrNilToolCall", func(t *testing.T) {
		runner := agent.NewRunner(nil, nil, nil)
		res, err := runner.RunToolCall(context.Background(), []agent.Tool{&fakeTool{name: "tool_a"}}, nil)
		if !errors.Is(err, agent.ErrNilToolCall) {
			t.Fatalf("错误 = %v，期望 ErrNilToolCall", err)
		}
		if res.IsError || len(res.Content) != 0 {
			t.Fatalf("结果 = %+v，期望零值结果", res)
		}
	})

	t.Run("被拦截时返回 IsError 结果且不执行工具", func(t *testing.T) {
		tool := &fakeTool{name: "tool_a"}
		ic := funcInterceptor{beforeToolCall: func(context.Context, *agent.ToolCallRequest) (agent.Decision, error) {
			return agent.Decision{Block: true, Reason: "denied"}, nil
		}}
		runner := agent.NewRunner(nil, nil, []agent.Interceptor{ic})

		res, err := runner.RunToolCall(context.Background(), []agent.Tool{tool}, &agent.ToolCallRequest{
			ToolName:  "tool_a",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if !res.IsError || tool.runs.Load() != 0 {
			t.Fatalf("结果 = %+v，工具执行次数 = %d，期望 IsError 且未执行", res, tool.runs.Load())
		}
	})
}

func TestRunnerToolProgressUpdates(t *testing.T) {
	var lateUpdate func(agent.ToolResult)
	tool := &fakeTool{name: "tool_a", exec: func(_ context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
		if call.OnUpdate == nil {
			return agent.ToolResult{}, errors.New("工具调用缺少 OnUpdate")
		}
		lateUpdate = call.OnUpdate

		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			call.OnUpdate(agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: "progress"}}})
		}()
		wg.Wait()

		return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: "done"}}}, nil
	}}

	provider := scriptedProvider(
		toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`)),
		textReply("done"),
	)
	runner := agent.NewRunner(provider, nil, nil)

	events, err := collect(runner.Run(context.Background(), agent.RunRequest{
		Model: ai.ModelSpec{ID: "m"},
		Tools: []agent.Tool{tool},
	}))
	if err != nil {
		t.Fatalf("期望无错误，实际: %v", err)
	}

	updateIdx, endIdx := -1, -1
	for i, ev := range events {
		switch ev.(type) {
		case agent.ToolExecUpdateEvent:
			updateIdx = i
		case agent.ToolExecEndEvent:
			endIdx = i
		}
	}
	if updateIdx < 0 || endIdx < 0 || updateIdx > endIdx {
		t.Fatalf("进度事件应先于结束事件，实际 update=%d end=%d", updateIdx, endIdx)
	}
	if got := countEvents[agent.ToolExecUpdateEvent](events); got != 1 {
		t.Fatalf("ToolExecUpdateEvent 数量 = %d，期望 1", got)
	}

	// 调用结束后迟到的进度汇报必须被丢弃，不得 panic。
	lateUpdate(agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: "late"}}})
}

func TestRunnerConsumerBreak(t *testing.T) {
	canceled := make(chan struct{})
	var inflight atomic.Int32

	tool := &fakeTool{name: "slow", exec: func(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
		inflight.Add(1)
		defer inflight.Add(-1)
		call.OnUpdate(agent.ToolResult{})
		<-ctx.Done()
		close(canceled)
		return agent.ToolResult{}, ctx.Err()
	}}
	provider := scriptedProvider(toolCallReply(ai.StopToolUse, toolCall("call_a", "slow", `{}`)))
	runner := agent.NewRunner(provider, nil, nil)

	seq := runner.Run(context.Background(), agent.RunRequest{
		Model: ai.ModelSpec{ID: "m"},
		Tools: []agent.Tool{tool},
	})

	stopped := false
	for ev, err := range seq {
		if err != nil {
			t.Fatalf("提前退出前不应出错: %v", err)
		}
		if _, ok := ev.(agent.ToolExecUpdateEvent); ok {
			stopped = true
			break
		}
	}
	if !stopped {
		t.Fatal("未观察到正在执行的工具汇报进度")
	}

	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("工具未观察到 context 取消")
	}

	deadline := time.Now().Add(2 * time.Second)
	for inflight.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("工具 goroutine 未退出，inflight=%d", inflight.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRunnerSchemaValidation(t *testing.T) {
	strictParams := json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}`)

	t.Run("参数不满足 Schema 时不执行工具", func(t *testing.T) {
		tool := &fakeTool{name: "tool_a", params: strictParams}
		provider := scriptedProvider(
			toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`)),
			textReply("done"),
		)
		runner := agent.NewRunner(provider, []agent.ToolMiddleware{agent.NewSchemaValidator(lookupOf(tool))}, nil)

		if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
			Model: ai.ModelSpec{ID: "m"},
			Tools: []agent.Tool{tool},
		})); err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if tool.runs.Load() != 0 {
			t.Fatalf("参数非法时工具不应执行，实际执行 %d 次", tool.runs.Load())
		}
		results := toolResultsOf(provider.request(1))
		if len(results) != 1 || !results[0].IsError || resultText(results[0]) == "" {
			t.Fatalf("校验失败结果 = %+v，期望带错误正文的 IsError", results)
		}
	})

	t.Run("校验通过后拦截器可读取 Validated", func(t *testing.T) {
		var validated json.RawMessage
		ic := funcInterceptor{beforeToolCall: func(_ context.Context, call *agent.ToolCallRequest) (agent.Decision, error) {
			validated = call.Validated
			return agent.Decision{}, nil
		}}
		tool := &fakeTool{name: "tool_a", params: strictParams}
		runner := agent.NewRunner(nil, []agent.ToolMiddleware{agent.NewSchemaValidator(lookupOf(tool))}, []agent.Interceptor{ic})

		if _, err := runner.RunToolCall(context.Background(), []agent.Tool{tool}, &agent.ToolCallRequest{
			ToolName:  "tool_a",
			Arguments: json.RawMessage(`{"path":"/tmp"}`),
		}); err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if string(validated) != `{"path":"/tmp"}` {
			t.Fatalf("Validated = %q，期望通过校验的参数", string(validated))
		}
	})

	t.Run("工具未声明 Schema 时跳过校验", func(t *testing.T) {
		tool := &schemaLessTool{name: "tool_a"}
		runner := agent.NewRunner(nil, []agent.ToolMiddleware{agent.NewSchemaValidator(lookupOf(tool))}, nil)

		res, err := runner.RunToolCall(context.Background(), []agent.Tool{tool}, &agent.ToolCallRequest{
			ToolName:  "tool_a",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if res.IsError || tool.runs.Load() != 1 {
			t.Fatalf("结果 = %+v，执行次数 = %d，期望正常执行一次", res, tool.runs.Load())
		}
	})
}

func TestRunnerMiddlewareSeesExecutionError(t *testing.T) {
	wantErr := errors.New("tool exploded")
	var seenErr error
	observer := func(next agent.ToolExecutor) agent.ToolExecutor {
		return func(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
			res, err := next(ctx, call)
			seenErr = err
			return res, err
		}
	}
	tool := &fakeTool{name: "tool_a", exec: func(context.Context, agent.ToolCallRequest) (agent.ToolResult, error) {
		return agent.ToolResult{}, wantErr
	}}
	runner := agent.NewRunner(nil, []agent.ToolMiddleware{observer}, nil)

	res, err := runner.RunToolCall(context.Background(), []agent.Tool{tool}, &agent.ToolCallRequest{
		ToolName:  "tool_a",
		Arguments: json.RawMessage(`{}`),
	})
	if err != nil {
		t.Fatalf("工具失败应由 Runner 折叠为结果，实际返回错误: %v", err)
	}
	if !errors.Is(seenErr, wantErr) {
		t.Fatalf("外层中间件看到的错误 = %v，期望 %v", seenErr, wantErr)
	}
	if !res.IsError {
		t.Fatalf("结果 = %+v，期望 IsError", res)
	}
}

func TestRunnerEarlyStreamFailurePlaceholder(t *testing.T) {
	wantErr := errors.New("upstream boom")
	provider := &fakeProvider{stream: func(context.Context, int, ai.Request) iter.Seq2[ai.StreamEvent, error] {
		return func(yield func(ai.StreamEvent, error) bool) {
			yield(nil, wantErr)
		}
	}}
	runner := agent.NewRunner(provider, nil, nil)

	events, err := collect(runner.Run(context.Background(), agent.RunRequest{Model: ai.ModelSpec{ID: "m"}}))
	if !errors.Is(err, wantErr) {
		t.Fatalf("错误 = %v，期望 %v", err, wantErr)
	}

	msgEnd, ok := events[len(events)-2].(agent.MessageEndEvent)
	if !ok {
		t.Fatalf("倒数第二个事件应为 MessageEndEvent，实际: %T", events[len(events)-2])
	}
	assistant, ok := msgEnd.Message.(*ai.AssistantMessage)
	if !ok {
		t.Fatalf("MessageEndEvent 消息类型 = %T，期望 *ai.AssistantMessage", msgEnd.Message)
	}
	if assistant.StopReason != ai.StopError || assistant.ErrorMessage != wantErr.Error() || assistant.At.IsZero() {
		t.Fatalf("占位消息 = %+v，期望 StopError、ErrorMessage 与非零时间戳", assistant)
	}
}

func TestRunnerBeforeRequestRewrite(t *testing.T) {
	provider := scriptedProvider(textReply("done"))
	ic := funcInterceptor{beforeRequest: func(_ context.Context, req *ai.Request) (*ai.Request, error) {
		next := *req
		next.System = "rewritten"
		next.Temperature = nil
		return &next, nil
	}}
	runner := agent.NewRunner(provider, nil, []agent.Interceptor{ic})

	if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
		Model:  ai.ModelSpec{ID: "m"},
		System: "origin",
	})); err != nil {
		t.Fatalf("期望无错误，实际: %v", err)
	}
	if got := provider.request(0).System; got != "rewritten" {
		t.Fatalf("请求 System = %q，期望 rewritten", got)
	}
}

func TestRunnerFinishTurnEndsRun(t *testing.T) {
	provider := scriptedProvider(
		toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`)),
		textReply("done"),
	)
	ic := funcInterceptor{finishTurn: func(context.Context, agent.TurnSnapshot) (agent.TurnDecision, error) {
		return agent.TurnDecision{End: true}, nil
	}}
	runner := agent.NewRunner(provider, nil, []agent.Interceptor{ic})

	events, err := collect(runner.Run(context.Background(), agent.RunRequest{
		Model: ai.ModelSpec{ID: "m"},
		Tools: []agent.Tool{&fakeTool{name: "tool_a"}},
	}))
	if err != nil {
		t.Fatalf("期望无错误，实际: %v", err)
	}
	if provider.callCount() != 1 {
		t.Fatalf("模型请求次数 = %d，期望 1", provider.callCount())
	}
	if got := countEvents[agent.EndEvent](events); got != 1 {
		t.Fatalf("EndEvent 数量 = %d，期望 1", got)
	}
}

func TestRunnerInterceptorBatchDecisions(t *testing.T) {
	t.Run("Block 产出 IsError 结果且不执行工具", func(t *testing.T) {
		blocked := &fakeTool{name: "tool_b"}
		provider := scriptedProvider(
			toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`), toolCall("call_b", "tool_b", `{}`)),
			textReply("done"),
		)
		ic := funcInterceptor{beforeToolCall: func(_ context.Context, call *agent.ToolCallRequest) (agent.Decision, error) {
			if call.ToolName == "tool_b" {
				return agent.Decision{Block: true, Reason: "denied"}, nil
			}
			return agent.Decision{}, nil
		}}
		runner := agent.NewRunner(provider, nil, []agent.Interceptor{ic})

		if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
			Model: ai.ModelSpec{ID: "m"},
			Tools: []agent.Tool{&fakeTool{name: "tool_a"}, blocked},
		})); err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if blocked.runs.Load() != 0 {
			t.Fatalf("被拦截的工具不应执行，实际 %d 次", blocked.runs.Load())
		}
		results := toolResultsOf(provider.request(1))
		if len(results) != 2 || !results[1].IsError || resultText(results[1]) != "denied" {
			t.Fatalf("工具结果 = %+v，期望第二个为被拦截的 IsError", results)
		}
	})

	t.Run("Decision.Terminate 参与批次终止规则", func(t *testing.T) {
		provider := scriptedProvider(
			toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`), toolCall("call_b", "tool_b", `{}`)),
			textReply("done"),
		)
		ic := funcInterceptor{beforeToolCall: func(context.Context, *agent.ToolCallRequest) (agent.Decision, error) {
			return agent.Decision{Terminate: true}, nil
		}}
		runner := agent.NewRunner(provider, nil, []agent.Interceptor{ic})

		if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
			Model: ai.ModelSpec{ID: "m"},
			Tools: []agent.Tool{&fakeTool{name: "tool_a"}, &fakeTool{name: "tool_b"}},
		})); err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if provider.callCount() != 1 {
			t.Fatalf("模型请求次数 = %d，期望 1", provider.callCount())
		}
	})
}

func TestRunnerQueueDrainError(t *testing.T) {
	wantErr := errors.New("queue down")

	t.Run("steering drain 失败时结束运行", func(t *testing.T) {
		provider := scriptedProvider(textReply("done"))
		runner := agent.NewRunner(provider, nil, nil)

		events, err := collect(runner.Run(context.Background(), agent.RunRequest{
			Model: ai.ModelSpec{ID: "m"},
			Queue: &fakeQueue{steerErr: wantErr},
		}))
		if !errors.Is(err, wantErr) {
			t.Fatalf("错误 = %v，期望 %v", err, wantErr)
		}
		if got := countEvents[agent.EndEvent](events); got != 0 {
			t.Fatalf("失败路径不应产出 EndEvent，实际 %d 个", got)
		}
	})

	t.Run("follow-up drain 失败时结束运行", func(t *testing.T) {
		provider := scriptedProvider(textReply("done"))
		runner := agent.NewRunner(provider, nil, nil)

		if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
			Model: ai.ModelSpec{ID: "m"},
			Queue: &fakeQueue{followErr: wantErr},
		})); !errors.Is(err, wantErr) {
			t.Fatalf("错误 = %v，期望 %v", err, wantErr)
		}
	})
}

func TestRunnerAbortedOrErrorStopReasonSkipsTools(t *testing.T) {
	for _, reason := range []ai.StopReason{ai.StopAborted, ai.StopError} {
		t.Run(string(reason), func(t *testing.T) {
			tool := &fakeTool{name: "tool_a"}
			provider := scriptedProvider(
				toolCallReply(reason, toolCall("call_a", "tool_a", `{}`)),
				textReply("done"),
			)
			runner := agent.NewRunner(provider, nil, nil)

			events, err := collect(runner.Run(context.Background(), agent.RunRequest{
				Model: ai.ModelSpec{ID: "m"},
				Tools: []agent.Tool{tool},
			}))
			if err != nil {
				t.Fatalf("期望无错误，实际: %v", err)
			}
			if tool.runs.Load() != 0 {
				t.Fatalf("异常终止的回复不应执行工具，实际 %d 次", tool.runs.Load())
			}
			if got := countEvents[agent.ToolExecStartEvent](events); got != 1 {
				t.Fatalf("ToolExecStartEvent 数量 = %d，期望 1", got)
			}
			results := toolResultsOf(provider.request(1))
			if len(results) != 1 || !results[0].IsError {
				t.Fatalf("工具结果 = %+v，期望合成 IsError", results)
			}
		})
	}
}

func TestRunnerConsumerBreakParallel(t *testing.T) {
	var inflight atomic.Int32
	started := make(chan struct{})
	canceled := make(chan struct{}, 2)
	mk := func(name string) *fakeTool {
		return &fakeTool{name: name, exec: func(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
			if inflight.Add(1) == 2 {
				close(started)
			}
			defer inflight.Add(-1)
			select {
			case <-started:
				call.OnUpdate(agent.ToolResult{})
			case <-ctx.Done():
			}
			<-ctx.Done()
			canceled <- struct{}{}
			return agent.ToolResult{}, ctx.Err()
		}}
	}

	provider := scriptedProvider(toolCallReply(ai.StopToolUse, toolCall("a", "t1", `{}`), toolCall("b", "t2", `{}`)))
	runner := agent.NewRunner(provider, nil, nil)
	seq := runner.Run(context.Background(), agent.RunRequest{
		Model: ai.ModelSpec{ID: "m"},
		Tools: []agent.Tool{mk("t1"), mk("t2")},
	})

	stopped := false
	for ev, err := range seq {
		if err != nil {
			t.Fatalf("提前退出前不应出错: %v", err)
		}
		if _, ok := ev.(agent.ToolExecUpdateEvent); ok {
			stopped = true
			break
		}
	}
	if !stopped {
		t.Fatal("未观察到正在执行的工具汇报进度")
	}

	for range 2 {
		select {
		case <-canceled:
		case <-time.After(2 * time.Second):
			t.Fatal("工具未观察到 context 取消")
		}
	}
	deadline := time.Now().Add(2 * time.Second)
	for inflight.Load() != 0 {
		if time.Now().After(deadline) {
			t.Fatalf("工具 goroutine 未退出，inflight=%d", inflight.Load())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestRunnerContextCancelAtTurnBoundary(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tool := &fakeTool{name: "tool_a", exec: func(context.Context, agent.ToolCallRequest) (agent.ToolResult, error) {
		cancel()
		return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: "ok"}}}, nil
	}}
	provider := scriptedProvider(
		toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`)),
		textReply("done"),
	)
	runner := agent.NewRunner(provider, nil, nil)

	if _, err := collect(runner.Run(ctx, agent.RunRequest{
		Model: ai.ModelSpec{ID: "m"},
		Tools: []agent.Tool{tool},
	})); !errors.Is(err, context.Canceled) {
		t.Fatalf("错误 = %v，期望 context.Canceled", err)
	}
	if provider.callCount() != 1 {
		t.Fatalf("模型请求次数 = %d，期望 1", provider.callCount())
	}
}

func TestRunnerToolPanic(t *testing.T) {
	tool := &fakeTool{name: "tool_a", exec: func(context.Context, agent.ToolCallRequest) (agent.ToolResult, error) {
		panic("boom")
	}}
	provider := scriptedProvider(
		toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`)),
		textReply("done"),
	)
	runner := agent.NewRunner(provider, nil, nil)

	if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
		Model: ai.ModelSpec{ID: "m"},
		Tools: []agent.Tool{tool},
	})); err != nil {
		t.Fatalf("期望无错误，实际: %v", err)
	}
	results := toolResultsOf(provider.request(1))
	if len(results) != 1 || !results[0].IsError || !strings.Contains(resultText(results[0]), "panic") {
		t.Fatalf("panic 结果 = %+v，期望包含 panic 的 IsError", results)
	}
}

func TestRunnerResultCarriesStructuredContentAndUsage(t *testing.T) {
	tool := &fakeTool{name: "tool_a", exec: func(context.Context, agent.ToolCallRequest) (agent.ToolResult, error) {
		return agent.ToolResult{
			Content:           []ai.Block{ai.TextBlock{Text: "ok"}},
			StructuredContent: json.RawMessage(`{"rows":1}`),
			Usage:             &ai.Usage{TotalTokens: 7},
		}, nil
	}}
	provider := scriptedProvider(
		toolCallReply(ai.StopToolUse, toolCall("call_a", "tool_a", `{}`)),
		textReply("done"),
	)
	runner := agent.NewRunner(provider, nil, nil)

	if _, err := collect(runner.Run(context.Background(), agent.RunRequest{
		Model: ai.ModelSpec{ID: "m"},
		Tools: []agent.Tool{tool},
	})); err != nil {
		t.Fatalf("期望无错误，实际: %v", err)
	}
	results := toolResultsOf(provider.request(1))
	if len(results) != 1 {
		t.Fatalf("工具结果数量 = %d，期望 1", len(results))
	}
	if string(results[0].StructuredContent) != `{"rows":1}` {
		t.Fatalf("StructuredContent = %q，期望被保留", string(results[0].StructuredContent))
	}
	if results[0].Usage == nil || results[0].Usage.TotalTokens != 7 {
		t.Fatalf("Usage = %+v，期望被保留", results[0].Usage)
	}
}

type schemaLessTool struct {
	name string
	runs atomic.Int32
}

func (s *schemaLessTool) Decl() ai.ToolDecl { return ai.ToolDecl{Name: s.name} }

func (s *schemaLessTool) ExecutionMode() agent.ExecutionMode { return "" }

func (s *schemaLessTool) Annotations() agent.ToolAnnotations { return agent.ToolAnnotations{} }

func (s *schemaLessTool) Execute(context.Context, agent.ToolCallRequest) (agent.ToolResult, error) {
	s.runs.Add(1)
	return agent.ToolResult{}, nil
}

func TestRunnerValidatesMiddlewareArgumentsWithoutChangingTranscript(t *testing.T) {
	const original = `{"value":1}`
	const rewritten = `{"value":2}`
	const schema = `{"type":"object","properties":{"value":{"type":"integer"}},"required":["value"]}`
	middleware := func(next agent.ToolExecutor) agent.ToolExecutor {
		return func(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
			copy(call.Arguments, rewritten)
			return next(ctx, call)
		}
	}
	var authorized, executed agent.ToolCallRequest
	authorize := funcInterceptor{beforeToolCall: func(_ context.Context, call *agent.ToolCallRequest) (agent.Decision, error) {
		authorized = *call
		return agent.Decision{}, nil
	}}
	tool := &fakeTool{name: "a", params: json.RawMessage(schema), exec: func(_ context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
		executed = call
		return agent.ToolResult{Terminate: true}, nil
	}}
	provider := scriptedProvider(toolCallReply(ai.StopToolUse, toolCall("id", "a", original)))
	// 校验中间件放在改写中间件内层：改写后的参数会被重新校验。
	middlewares := []agent.ToolMiddleware{middleware, agent.NewSchemaValidator(lookupOf(tool))}
	runner := agent.NewRunner(provider, middlewares, []agent.Interceptor{authorize})
	events, err := collect(runner.Run(context.Background(), agent.RunRequest{Tools: []agent.Tool{tool}}))
	if err != nil {
		t.Fatal(err)
	}
	for _, call := range []agent.ToolCallRequest{authorized, executed} {
		if call.ToolName != "a" || string(call.Arguments) != rewritten || string(call.Validated) != rewritten {
			t.Fatalf("门控和工具应收到相同的已校验参数，实际：%+v", call)
		}
	}
	for _, ev := range events {
		if end, ok := ev.(agent.TurnEndEvent); ok {
			if args := string(end.Assistant.Content[0].(ai.ToolCallBlock).Arguments); args != original {
				t.Fatalf("转录中的原始参数被修改：%q", args)
			}
		}
	}
}

func TestRunnerBlocksInterceptorArgumentRewrite(t *testing.T) {
	for _, tt := range []struct {
		name        string
		mutate      func(*agent.ToolCallRequest)
		middlewares func(tool agent.Tool) []agent.ToolMiddleware
	}{
		{
			name:   "替换参数",
			mutate: func(call *agent.ToolCallRequest) { call.Arguments = json.RawMessage(`[]`) },
			middlewares: func(tool agent.Tool) []agent.ToolMiddleware {
				return []agent.ToolMiddleware{agent.NewSchemaValidator(lookupOf(tool))}
			},
		},
		{
			name:   "原地修改",
			mutate: func(call *agent.ToolCallRequest) { call.Validated[0] = '[' },
			middlewares: func(tool agent.Tool) []agent.ToolMiddleware {
				return []agent.ToolMiddleware{agent.NewSchemaValidator(lookupOf(tool))}
			},
		},
		{
			name:        "无校验中间件时替换参数",
			mutate:      func(call *agent.ToolCallRequest) { call.Arguments = json.RawMessage(`[]`) },
			middlewares: func(agent.Tool) []agent.ToolMiddleware { return nil },
		},
		{
			name:        "改写工具名",
			mutate:      func(call *agent.ToolCallRequest) { call.ToolName = "other" },
			middlewares: func(agent.Tool) []agent.ToolMiddleware { return nil },
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			mutate := funcInterceptor{beforeToolCall: func(_ context.Context, call *agent.ToolCallRequest) (agent.Decision, error) {
				tt.mutate(call)
				return agent.Decision{}, nil
			}}
			authorize := funcInterceptor{beforeToolCall: func(context.Context, *agent.ToolCallRequest) (agent.Decision, error) {
				t.Fatal("后续拦截器不应收到被改写的参数")
				return agent.Decision{}, nil
			}}
			tool := &fakeTool{name: "a"}
			runner := agent.NewRunner(nil, tt.middlewares(tool), []agent.Interceptor{mutate, authorize})
			call := &agent.ToolCallRequest{ToolName: "a", Arguments: json.RawMessage(`{}`)}
			res, err := runner.RunToolCall(context.Background(), []agent.Tool{tool}, call)
			if err != nil || !res.IsError || tool.runs.Load() != 0 || string(call.Arguments) != `{}` {
				t.Fatalf("改写的参数不应执行或改变原始调用: result=%+v err=%v args=%q", res, err, call.Arguments)
			}
		})
	}
}

func TestRunnerCancelBeforeDispatchKeepsPairedToolEvents(t *testing.T) {
	for _, mode := range []agent.ExecutionMode{agent.ExecSequential, agent.ExecParallel} {
		t.Run(string(mode), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			tool := &fakeTool{name: "a", exec: func(context.Context, agent.ToolCallRequest) (agent.ToolResult, error) {
				return agent.ToolResult{Terminate: true}, nil
			}}
			provider := scriptedProvider(toolCallReply(ai.StopToolUse, toolCall("first", "a", `{}`), toolCall("second", "a", `{}`)))
			runner := agent.NewRunner(provider, nil, nil)
			started, ended := map[string]int{}, map[string]int{}
			var gotErr error
			for ev, err := range runner.Run(ctx, agent.RunRequest{Tools: []agent.Tool{tool}, ToolExecution: mode}) {
				gotErr = err
				switch ev := ev.(type) {
				case agent.MessageEndEvent:
					if _, ok := ev.Message.(*ai.AssistantMessage); ok {
						cancel()
					}
				case agent.ToolExecStartEvent:
					started[ev.ToolCallID]++
				case agent.ToolExecEndEvent:
					if started[ev.ToolCallID] != 1 || !ev.Result.IsError {
						t.Fatalf("取消的调用缺少开始事件或错误结果: %+v", ev)
					}
					ended[ev.ToolCallID]++
				case agent.EndEvent:
					t.Fatal("取消不得报告成功结束")
				}
			}
			if !errors.Is(gotErr, context.Canceled) || tool.runs.Load() != 0 || ended["first"] != 1 || ended["second"] != 1 {
				t.Fatalf("err=%v 工具执行=%d 结束事件=%v", gotErr, tool.runs.Load(), ended)
			}
		})
	}
}

func TestRunnerRunToolCallCanceledByInterceptor(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	tool := &fakeTool{name: "a"}
	hook := funcInterceptor{beforeToolCall: func(context.Context, *agent.ToolCallRequest) (agent.Decision, error) {
		cancel()
		return agent.Decision{}, nil
	}}
	runner := agent.NewRunner(nil, nil, []agent.Interceptor{hook})
	res, err := runner.RunToolCall(ctx, []agent.Tool{tool}, &agent.ToolCallRequest{ToolName: "a", Arguments: json.RawMessage(`{}`)})
	if err != nil || !res.IsError || tool.runs.Load() != 0 {
		t.Fatalf("result=%+v err=%v 工具执行=%d", res, err, tool.runs.Load())
	}
}

func TestRunnerLeavesQueueIntactWhenBudgetIsExhausted(t *testing.T) {
	for _, hasTools := range []bool{false, true} {
		name, reply := "normal", textReply("done")
		if hasTools {
			name, reply = "tool continuation", toolCallReply(ai.StopToolUse, toolCall("id", "a", `{}`))
		}
		t.Run(name, func(t *testing.T) {
			q := &fakeQueue{
				steering:  [][]ai.Message{{ai.NewUserText("steer")}},
				followUps: [][]ai.Message{{ai.NewUserText("follow up")}},
			}
			runner := agent.NewRunner(scriptedProvider(reply), nil, nil)
			events, err := collect(runner.Run(context.Background(), agent.RunRequest{
				MaxTurns: 1, Queue: q, Tools: []agent.Tool{&fakeTool{name: "a"}},
			}))
			if len(q.steering) != 1 || len(q.followUps) != 1 {
				t.Fatalf("预算耗尽后不应取出消息: steering=%d followUp=%d", len(q.steering), len(q.followUps))
			}
			if hasTools {
				if !errors.Is(err, agent.ErrMaxTurnsExceeded) || countEvents[agent.EndEvent](events) != 0 {
					t.Fatalf("模型仍需继续时应报告预算耗尽: %v", err)
				}
			} else if err != nil || countEvents[agent.EndEvent](events) != 1 {
				t.Fatalf("自然结束时不应报告预算耗尽: %v", err)
			}
		})
	}
}

func TestRunnerDropsLateProgressAfterPanic(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	callbacks := make(chan func(agent.ToolResult), 1)
	release := make(chan struct{})
	a := &fakeTool{name: "a", exec: func(_ context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
		callbacks <- call.OnUpdate
		panic("boom")
	}}
	b := &fakeTool{name: "b", exec: func(ctx context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
		select {
		case <-release:
			return agent.ToolResult{}, nil
		case <-ctx.Done():
			return agent.ToolResult{}, ctx.Err()
		}
	}}
	provider := scriptedProvider(toolCallReply(ai.StopToolUse, toolCall("a", "a", `{}`), toolCall("b", "b", `{}`)), textReply("done"))
	runner := agent.NewRunner(provider, nil, nil)
	var ended, lateUpdate bool
	for ev, err := range runner.Run(ctx, agent.RunRequest{Tools: []agent.Tool{a, b}}) {
		if err != nil {
			t.Fatal(err)
		}
		switch ev := ev.(type) {
		case agent.ToolExecEndEvent:
			if ev.ToolCallID == "a" {
				ended = true
				update := <-callbacks
				go func() {
					defer close(release)
					update(agent.ToolResult{})
				}()
			}
		case agent.ToolExecUpdateEvent:
			lateUpdate = lateUpdate || (ev.ToolCallID == "a" && ended)
		}
	}
	if !ended || lateUpdate {
		t.Fatalf("ended=%v lateUpdate=%v", ended, lateUpdate)
	}
}

func TestRunnerRunToolCallNormalizesPanic(t *testing.T) {
	tool := &fakeTool{name: "a", exec: func(context.Context, agent.ToolCallRequest) (agent.ToolResult, error) {
		panic("boom")
	}}
	runner := agent.NewRunner(nil, nil, nil)
	res, err := runner.RunToolCall(context.Background(), []agent.Tool{tool}, &agent.ToolCallRequest{ToolName: "a", Arguments: json.RawMessage(`{}`)})
	if err != nil || !res.IsError || len(res.Content) != 1 || !strings.Contains(res.Content[0].(ai.TextBlock).Text, "boom") {
		t.Fatalf("result=%+v err=%v", res, err)
	}
}
