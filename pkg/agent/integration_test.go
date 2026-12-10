package agent_test

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type integrationStep func(ctx context.Context, req ai.Request) (*ai.AssistantMessage, error)

type integrationProvider struct {
	mu    sync.Mutex
	calls int
	steps []integrationStep
}

func (p *integrationProvider) Stream(ctx context.Context, req ai.Request) iter.Seq2[ai.StreamEvent, error] {
	return func(yield func(ai.StreamEvent, error) bool) {
		p.mu.Lock()
		idx := p.calls
		p.calls++
		var step integrationStep
		if idx < len(p.steps) {
			step = p.steps[idx]
		}
		p.mu.Unlock()

		if step == nil {
			yield(nil, context.Canceled)
			return
		}
		msg, err := step(ctx, req)
		if err != nil {
			yield(nil, err)
			return
		}
		partial := &ai.AssistantMessage{
			API:        req.Model.API,
			Provider:   req.Model.Provider,
			Model:      req.Model.ID,
			StopReason: msg.StopReason,
		}
		if !yield(ai.StreamStartEvent{Partial: partial}, nil) {
			return
		}
		yield(ai.StreamDoneEvent{Message: msg}, nil)
	}
}

type syncLogRecord struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

type syncLogHandler struct {
	mu      sync.Mutex
	records []syncLogRecord
}

func (h *syncLogHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *syncLogHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	h.records = append(h.records, syncLogRecord{
		level: r.Level,
		msg:   r.Message,
		attrs: attrs,
	})
	h.mu.Unlock()
	return nil
}

func (h *syncLogHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *syncLogHandler) WithGroup(_ string) slog.Handler      { return h }

func (h *syncLogHandler) snapshot() []syncLogRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]syncLogRecord, len(h.records))
	copy(out, h.records)
	return out
}

type syncMetricCollector struct {
	mu      sync.Mutex
	metrics []agent.ToolMetric
}

func (c *syncMetricCollector) record(_ context.Context, m agent.ToolMetric) {
	c.mu.Lock()
	c.metrics = append(c.metrics, m)
	c.mu.Unlock()
}

func (c *syncMetricCollector) snapshot() []agent.ToolMetric {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]agent.ToolMetric, len(c.metrics))
	copy(out, c.metrics)
	return out
}

type integrationTool struct {
	decl    ai.ToolDecl
	mode    agent.ExecutionMode
	execute func(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error)
}

func (t *integrationTool) Decl() ai.ToolDecl                  { return t.decl }
func (t *integrationTool) ExecutionMode() agent.ExecutionMode { return t.mode }
func (t *integrationTool) Annotations() agent.ToolAnnotations {
	return agent.ToolAnnotations{}
}
func (t *integrationTool) Execute(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
	return t.execute(ctx, call)
}

type deleteGateInterceptor struct {
	agent.BaseInterceptor
	mu            sync.Mutex
	seenValidated map[string]json.RawMessage
}

func (g *deleteGateInterceptor) BeforeToolCall(_ context.Context, call *agent.ToolCallRequest) (agent.Decision, error) {
	g.mu.Lock()
	if g.seenValidated == nil {
		g.seenValidated = make(map[string]json.RawMessage)
	}
	g.seenValidated[call.ToolCallID] = append(json.RawMessage(nil), call.Validated...)
	g.mu.Unlock()

	if call.ToolName == "delete_file" {
		return agent.Decision{
			Block:  true,
			Reason: "delete_file is blocked by policy",
		}, nil
	}
	return agent.Decision{}, nil
}

func TestIntegrationFullMiddlewareAndInterceptorPipeline(t *testing.T) {
	const truncSuffix = "\n... (truncated)"
	longUTF8 := strings.Repeat("你好🚀世界", 20)
	img := ai.ImageBlock{Data: "aGk=", MIMEType: "image/png"}

	var (
		readExecCount   int
		deleteExecCount int
		mu              sync.Mutex
	)

	readTool := &integrationTool{
		decl: ai.ToolDecl{
			Name:        "read_file",
			Description: "read file content",
			Parameters:  json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}},"required":["path"],"additionalProperties":false}`),
		},
		execute: func(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
			mu.Lock()
			readExecCount++
			mu.Unlock()
			return agent.ToolResult{
				Content: []ai.Block{
					ai.TextBlock{Text: longUTF8},
					img,
				},
			}, nil
		},
	}
	deleteTool := &integrationTool{
		decl: ai.ToolDecl{
			Name:        "delete_file",
			Description: "delete file",
			Parameters:  json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}`),
		},
		execute: func(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
			mu.Lock()
			deleteExecCount++
			mu.Unlock()
			return agent.ToolResult{}, nil
		},
	}

	reg, err := agent.NewToolRegistry(readTool, deleteTool)
	if err != nil {
		t.Fatalf("创建 ToolRegistry 失败: %v", err)
	}

	logHandler := &syncLogHandler{}
	logger := slog.New(logHandler)
	metrics := &syncMetricCollector{}
	gate := &deleteGateInterceptor{}

	provider := &integrationProvider{
		steps: []integrationStep{
			// 第 0 轮：模型传入类型错误的参数，触发 SchemaValidator 自纠。
			func(_ context.Context, req ai.Request) (*ai.AssistantMessage, error) {
				if len(req.Tools) != 2 || req.Tools[0].Name != "read_file" || req.Tools[1].Name != "delete_file" {
					t.Fatalf("ToolRegistry.Decls 顺序未保序: %+v", req.Tools)
				}
				return &ai.AssistantMessage{
					StopReason: ai.StopToolUse,
					Content: []ai.Block{
						ai.ToolCallBlock{ID: "c1", Name: "read_file", Arguments: json.RawMessage(`{"path":123}`)},
					},
				}, nil
			},
			// 第 1 轮：校验错误已回喂模型，本轮并发调用合法的 read_file 与被门控拦截的 delete_file。
			func(_ context.Context, req ai.Request) (*ai.AssistantMessage, error) {
				last, ok := req.Messages[len(req.Messages)-1].(*ai.ToolResultMessage)
				if !ok || last.ToolCallID != "c1" || !last.IsError {
					t.Fatalf("第 1 轮应收到 c1 的 IsError ToolResultMessage，实际: %#v", req.Messages[len(req.Messages)-1])
				}
				return &ai.AssistantMessage{
					StopReason: ai.StopToolUse,
					Content: []ai.Block{
						ai.ToolCallBlock{ID: "c2", Name: "read_file", Arguments: json.RawMessage(`{"path":"README.md"}`)},
						ai.ToolCallBlock{ID: "c3", Name: "delete_file", Arguments: json.RawMessage(`{"path":"main.go"}`)},
					},
				}, nil
			},
			// 第 2 轮：收到保序的工具结果后完成回复。
			func(_ context.Context, req ai.Request) (*ai.AssistantMessage, error) {
				n := len(req.Messages)
				tr1, ok1 := req.Messages[n-2].(*ai.ToolResultMessage)
				tr2, ok2 := req.Messages[n-1].(*ai.ToolResultMessage)
				if !ok1 || !ok2 || tr1.ToolCallID != "c2" || tr2.ToolCallID != "c3" {
					t.Fatalf("工具结果未按声明顺序追加: %#v %#v", req.Messages[n-2], req.Messages[n-1])
				}
				if tr1.IsError || !tr2.IsError {
					t.Fatalf("预期 c2 成功且 c3 被门控拦截，实际: tr1.IsError=%v tr2.IsError=%v", tr1.IsError, tr2.IsError)
				}
				gotTextBlock, ok := tr1.Content[0].(ai.TextBlock)
				if !ok {
					t.Fatalf("read_file 首块应为 ai.TextBlock，实际: %#v", tr1.Content[0])
				}
				if !utf8.ValidString(gotTextBlock.Text) || !strings.HasSuffix(gotTextBlock.Text, truncSuffix) {
					t.Fatalf("read_file 文本应被 UTF-8 安全截断，实际: %q", gotTextBlock.Text)
				}
				if gotImg, ok := tr1.Content[1].(ai.ImageBlock); !ok || gotImg != img {
					t.Fatalf("ImageBlock 应原样保留，实际: %#v", tr1.Content[1])
				}
				return &ai.AssistantMessage{
					StopReason: ai.StopNormal,
					Content:    []ai.Block{ai.TextBlock{Text: "all done"}},
				}, nil
			},
		},
	}

	middlewares := []agent.ToolMiddleware{
		agent.ObserveTool(logger, metrics.record),
		agent.NewSchemaValidator(reg.Get),
		agent.TimeoutAndTruncate(time.Second, 13),
	}
	runner := agent.NewRunner(provider, middlewares, []agent.Interceptor{gate})

	var (
		gotStart bool
		gotEnd   agent.EndEvent
		hasEnd   bool
	)
	for ev, err := range runner.Run(context.Background(), agent.RunRequest{
		Model:       ai.ModelSpec{ID: "mock-model"},
		Tools:       reg.List(),
		NewMessages: []ai.Message{ai.NewUserText("run tools")},
	}) {
		if err != nil {
			t.Fatalf("全链路运行不应出错，实际: %v", err)
		}
		switch e := ev.(type) {
		case agent.StartEvent:
			gotStart = true
		case agent.EndEvent:
			gotEnd = e
			hasEnd = true
		}
	}

	if !gotStart || !hasEnd {
		t.Fatalf("缺少 StartEvent 或 EndEvent: gotStart=%v hasEnd=%v", gotStart, hasEnd)
	}
	if len(gotEnd.NewMessages) != 7 {
		// user + 3 turns of (assistant + tool results) = 1 + 2 + 3 + 1 = 7
		t.Fatalf("EndEvent.NewMessages 数量 = %d，期望 7", len(gotEnd.NewMessages))
	}
	if readExecCount != 1 || deleteExecCount != 0 {
		t.Fatalf("工具执行次数异常: read=%d delete=%d", readExecCount, deleteExecCount)
	}

	gate.mu.Lock()
	_, seenC1 := gate.seenValidated["c1"]
	seenC2Val := gate.seenValidated["c2"]
	seenC3Val := gate.seenValidated["c3"]
	gate.mu.Unlock()
	if seenC1 {
		t.Fatal("c1 参数校验失败时不应触发 BeforeToolCall")
	}
	if string(seenC2Val) != `{"path":"README.md"}` || string(seenC3Val) != `{"path":"main.go"}` {
		t.Fatalf("BeforeToolCall 未收到 Validated 参数: c2=%s c3=%s", seenC2Val, seenC3Val)
	}

	gotMetrics := metrics.snapshot()
	if len(gotMetrics) != 3 {
		t.Fatalf("ObserveTool 指标数 = %d，期望 3", len(gotMetrics))
	}
	byID := make(map[string]agent.ToolMetric, len(gotMetrics))
	for _, m := range gotMetrics {
		byID[m.ToolCallID] = m
	}
	if !byID["c1"].IsError || byID["c2"].IsError || !byID["c3"].IsError {
		t.Fatalf("指标错误状态不符合预期: %+v", byID)
	}

	logs := logHandler.snapshot()
	if len(logs) != 3 {
		t.Fatalf("结构化日志数 = %d，期望 3", len(logs))
	}
	var infoCount, warnCount int
	for _, rec := range logs {
		switch rec.level {
		case slog.LevelInfo:
			infoCount++
		case slog.LevelWarn:
			warnCount++
		}
	}
	if infoCount != 1 || warnCount != 2 {
		t.Fatalf("日志级别分布 = Info:%d Warn:%d，期望 Info:1 Warn:2", infoCount, warnCount)
	}
}

func TestIntegrationTimeoutThroughFullStack(t *testing.T) {
	slowTool := &integrationTool{
		decl: ai.ToolDecl{
			Name:       "slow_op",
			Parameters: json.RawMessage(`{"type":"object"}`),
		},
		execute: func(ctx context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
			<-ctx.Done()
			return agent.ToolResult{}, ctx.Err()
		},
	}
	reg, err := agent.NewToolRegistry(slowTool)
	if err != nil {
		t.Fatalf("创建注册表失败: %v", err)
	}

	logHandler := &syncLogHandler{}
	metrics := &syncMetricCollector{}
	provider := &integrationProvider{
		steps: []integrationStep{
			func(_ context.Context, _ ai.Request) (*ai.AssistantMessage, error) {
				return &ai.AssistantMessage{
					StopReason: ai.StopToolUse,
					Content: []ai.Block{
						ai.ToolCallBlock{ID: "c-slow", Name: "slow_op", Arguments: json.RawMessage(`{}`)},
					},
				}, nil
			},
			func(_ context.Context, req ai.Request) (*ai.AssistantMessage, error) {
				tr, ok := req.Messages[len(req.Messages)-1].(*ai.ToolResultMessage)
				if !ok || !tr.IsError || len(tr.Content) == 0 {
					t.Fatalf("超时应转为包含错误的 IsError ToolResultMessage: %#v", req.Messages[len(req.Messages)-1])
				}
				tb, ok := tr.Content[0].(ai.TextBlock)
				if !ok || !strings.Contains(tb.Text, context.DeadlineExceeded.Error()) {
					t.Fatalf("超时消息应包含 deadline exceeded，实际: %#v", tr.Content[0])
				}
				return &ai.AssistantMessage{
					StopReason: ai.StopNormal,
					Content:    []ai.Block{ai.TextBlock{Text: "timed out handled"}},
				}, nil
			},
		},
	}

	runner := agent.NewRunner(
		provider,
		[]agent.ToolMiddleware{
			agent.ObserveTool(slog.New(logHandler), metrics.record),
			agent.NewSchemaValidator(reg.Get),
			agent.TimeoutAndTruncate(25*time.Millisecond, 256),
		},
		nil,
	)

	var end agent.EndEvent
	for ev, err := range runner.Run(context.Background(), agent.RunRequest{
		Tools:       reg.List(),
		NewMessages: []ai.Message{ai.NewUserText("call slow tool")},
	}) {
		if err != nil {
			t.Fatalf("超时应编码为工具错误消息继续收敛，不应中止 Run: %v", err)
		}
		if e, ok := ev.(agent.EndEvent); ok {
			end = e
		}
	}
	if len(end.NewMessages) == 0 {
		t.Fatal("期望产出 EndEvent")
	}
	gotMetrics := metrics.snapshot()
	if len(gotMetrics) != 1 || !gotMetrics[0].IsError {
		t.Fatalf("超时后外层 ObserveTool 应记录 IsError 指标: %+v", gotMetrics)
	}
	logs := logHandler.snapshot()
	if len(logs) != 1 || logs[0].level != slog.LevelWarn {
		t.Fatalf("超时后应输出 Warn 日志: %+v", logs)
	}
}

func TestIntegrationNestedRunToolCallSharesMiddlewaresAndGate(t *testing.T) {
	var runner *agent.Runner
	var reg *agent.ToolRegistry

	var deleteCalled atomic.Bool
	deleteTool := &integrationTool{
		decl: ai.ToolDecl{
			Name:       "delete_file",
			Parameters: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}`),
		},
		execute: func(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
			deleteCalled.Store(true)
			return agent.ToolResult{}, nil
		},
	}
	outerTool := &integrationTool{
		decl: ai.ToolDecl{
			Name:       "composite_op",
			Parameters: json.RawMessage(`{"type":"object"}`),
		},
		execute: func(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
			res, err := runner.RunToolCall(ctx, reg.List(), &agent.ToolCallRequest{
				ToolCallID: "sub-1",
				ToolName:   "delete_file",
				Arguments:  json.RawMessage(`{"path":"secret.txt"}`),
				ParentID:   call.ToolCallID,
			})
			if err != nil {
				return agent.ToolResult{}, err
			}
			if !res.IsError {
				return agent.ToolResult{}, fmt.Errorf("嵌套调用 delete_file 应被门控阻断: %+v", res)
			}
			return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: "nested blocked ok"}}}, nil
		},
	}

	var err error
	reg, err = agent.NewToolRegistry(outerTool, deleteTool)
	if err != nil {
		t.Fatalf("创建注册表失败: %v", err)
	}

	logHandler := &syncLogHandler{}
	metrics := &syncMetricCollector{}
	gate := &deleteGateInterceptor{}
	provider := &integrationProvider{
		steps: []integrationStep{
			func(_ context.Context, _ ai.Request) (*ai.AssistantMessage, error) {
				return &ai.AssistantMessage{
					StopReason: ai.StopToolUse,
					Content: []ai.Block{
						ai.ToolCallBlock{ID: "outer-1", Name: "composite_op", Arguments: json.RawMessage(`{}`)},
					},
				}, nil
			},
			func(_ context.Context, _ ai.Request) (*ai.AssistantMessage, error) {
				return &ai.AssistantMessage{
					StopReason: ai.StopNormal,
					Content:    []ai.Block{ai.TextBlock{Text: "done"}},
				}, nil
			},
		},
	}

	runner = agent.NewRunner(
		provider,
		[]agent.ToolMiddleware{
			agent.ObserveTool(slog.New(logHandler), metrics.record),
			agent.NewSchemaValidator(reg.Get),
		},
		[]agent.Interceptor{gate},
	)

	var (
		toolEventCount int
		outerEnd       agent.ToolExecEndEvent
		hasOuterEnd    bool
	)
	for ev, err := range runner.Run(context.Background(), agent.RunRequest{
		Tools:       reg.List(),
		NewMessages: []ai.Message{ai.NewUserText("run nested")},
	}) {
		if err != nil {
			t.Fatalf("运行失败: %v", err)
		}
		switch e := ev.(type) {
		case agent.ToolExecStartEvent:
			toolEventCount++
		case agent.ToolExecEndEvent:
			if e.ToolCallID == "outer-1" {
				outerEnd = e
				hasOuterEnd = true
			}
		}
	}

	if deleteCalled.Load() {
		t.Fatal("嵌套调用中的 delete_file 不应绕过拦截器执行")
	}
	if toolEventCount != 1 {
		t.Fatalf("嵌套 RunToolCall 不应产出额外 ToolExecStartEvent，实际计数: %d", toolEventCount)
	}
	if !hasOuterEnd || outerEnd.Result.IsError || len(outerEnd.Result.Content) == 0 {
		t.Fatalf("外层 composite_op 应成功完成，实际: has=%v res=%+v", hasOuterEnd, outerEnd.Result)
	}
	if tb, ok := outerEnd.Result.Content[0].(ai.TextBlock); !ok || tb.Text != "nested blocked ok" {
		t.Fatalf("外层返回文本异常: %#v", outerEnd.Result.Content[0])
	}

	gate.mu.Lock()
	subValidated := gate.seenValidated["sub-1"]
	gate.mu.Unlock()
	if string(subValidated) != `{"path":"secret.txt"}` {
		t.Fatalf("嵌套 RunToolCall 应经过 SchemaValidator 填充 Validated，实际: %s", subValidated)
	}

	gotMetrics := metrics.snapshot()
	if len(gotMetrics) != 2 {
		t.Fatalf("期望记录外层与内层共 2 条指标，实际: %+v", gotMetrics)
	}
	var foundNested bool
	for _, m := range gotMetrics {
		if m.ToolCallID == "sub-1" && m.ParentID == "outer-1" && m.IsError {
			foundNested = true
		}
	}
	if !foundNested {
		t.Fatalf("未记录预期的嵌套指标 (ParentID=outer-1, IsError=true): %+v", gotMetrics)
	}
}
