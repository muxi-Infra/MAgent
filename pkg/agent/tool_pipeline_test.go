package agent

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// stubTool 用于测试的最小工具桩，支持按需注入执行逻辑。
type stubTool struct {
	decl ai.Tool
	exec func(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error)
}

func (s *stubTool) Declaration() ai.Tool { return s.decl }

func (s *stubTool) Execute(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
	if s.exec != nil {
		return s.exec(ctx, call, onUpdate)
	}
	return ToolResult{}, nil
}

// preparerTool 在 stubTool 基础上实现 ArgumentPreparer，用于测试参数预处理。
type preparerTool struct {
	stubTool
	prepare func(raw json.RawMessage) (json.RawMessage, error)
}

func (p *preparerTool) PrepareArguments(raw json.RawMessage) (json.RawMessage, error) {
	if p.prepare != nil {
		return p.prepare(raw)
	}
	return raw, nil
}

// panicMarshaler 模拟自定义 MarshalJSON 触发 panic 的 Details 类型。
type panicMarshaler struct{}

func (panicMarshaler) MarshalJSON() ([]byte, error) {
	panic("custom details marshal panic")
}

func extractText(contents []ai.Content) string {
	var parts []string
	for _, c := range contents {
		if tc, ok := c.(ai.TextContent); ok {
			parts = append(parts, tc.Text)
		}
	}
	return strings.Join(parts, "\n")
}

func TestToolPipeline_HappyPathAndDetails(t *testing.T) {
	t.Parallel()

	schemaJSON := json.RawMessage(`{
		"type": "object",
		"properties": {
			"items": {"type": "array", "items": {"type": "string"}}
		},
		"required": ["items"],
		"additionalProperties": false
	}`)

	var trace []string
	tool := &preparerTool{
		stubTool: stubTool{
			decl: ai.Tool{
				Name:        "batch_read",
				Description: "read items",
				Parameters:  schemaJSON,
			},
			exec: func(_ context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
				trace = append(trace, "execute")
				if onUpdate == nil {
					t.Error("onUpdate 回调必须保证非 nil")
				}
				onUpdate(PartialResult{
					Content: []ai.Content{ai.TextContent{Text: "50%"}},
					Details: map[string]int{"progress": 50},
				})
				return ToolResult{
					Content:           []ai.Content{ai.TextContent{Text: "raw-output"}},
					Details:           map[string]any{"count": 2},
					StructuredContent: map[string]any{"secret_ui_only": true},
					Usage:             &ai.Usage{Input: 10, Output: 5},
				}, nil
			},
		},
		prepare: func(raw json.RawMessage) (json.RawMessage, error) {
			trace = append(trace, "prepare")
			// 模拟修复模型把数组序列化成字符串的怪癖
			var quirk struct {
				Items string `json:"items"`
			}
			if err := json.Unmarshal(raw, &quirk); err != nil {
				return nil, err
			}
			return json.RawMessage(`{"items":` + quirk.Items + `}`), nil
		},
	}

	var events []AgentEvent
	rawArgs := json.RawMessage(`{"items":"[\"a.go\",\"b.go\"]"}`)
	exec := newToolExecutor(toolExecutorConfig{
		Tools: []Tool{tool},
		BeforeToolCall: func(_ context.Context, call ToolCall) (ToolCallDecision, error) {
			trace = append(trace, "before")
			// BeforeToolCall 应收到预处理且校验后的参数
			if string(call.Arguments) != `{"items":["a.go","b.go"]}` {
				t.Errorf("BeforeToolCall 收到意外参数: %s", string(call.Arguments))
			}
			return ToolCallDecision{}, nil
		},
		AfterToolCall: func(_ context.Context, call ToolCall, result ToolResult) (ToolResult, error) {
			trace = append(trace, "after")
			result.Content = []ai.Content{ai.TextContent{Text: "replaced-output"}}
			return result, nil
		},
		Emit: func(ev AgentEvent) error {
			events = append(events, ev)
			return nil
		},
	})

	res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
		ID:        "tc_1",
		Name:      "batch_read",
		Arguments: rawArgs,
	})
	if err != nil {
		t.Fatalf("executeSingle 返回意外错误: %v", err)
	}

	wantTrace := "prepare,before,execute,after"
	if got := strings.Join(trace, ","); got != wantTrace {
		t.Fatalf("管道执行顺序不符: got %q, want %q", got, wantTrace)
	}

	if res.IsError {
		t.Fatalf("期望成功结果，实际 IsError=true: %s", extractText(res.Content))
	}
	if got := extractText(res.Content); got != "replaced-output" {
		t.Fatalf("AfterToolCall 整体替换未生效: got %q, want %q", got, "replaced-output")
	}
	if res.StructuredContent == nil {
		t.Fatal("内存态 ToolResult 应保留 StructuredContent")
	}

	if msg == nil {
		t.Fatal("期望返回非 nil *ai.ToolResultMessage")
	}
	if msg.ToolCallID != "tc_1" || msg.ToolName != "batch_read" || msg.IsError {
		t.Fatalf("ToolResultMessage 基础字段不符: %+v", msg)
	}
	if got := extractText(msg.Content); got != "replaced-output" {
		t.Fatalf("ToolResultMessage.Content 不符: got %q", got)
	}
	if msg.Usage == nil || msg.Usage.Input != 10 || msg.Usage.Output != 5 {
		t.Fatalf("ToolResultMessage.Usage 未透传: %+v", msg.Usage)
	}
	if string(msg.Details) != `{"count":2}` {
		t.Fatalf("ToolResultMessage.Details JSON 编码不符: got %s", string(msg.Details))
	}
	// 验证 ToolResultMessage JSON 中不携带 StructuredContent
	encodedMsg, err := json.Marshal(msg)
	if err != nil {
		t.Fatalf("序列化 ToolResultMessage 失败: %v", err)
	}
	if strings.Contains(string(encodedMsg), "secret_ui_only") {
		t.Fatalf("StructuredContent 不应进入 ToolResultMessage: %s", string(encodedMsg))
	}

	// 验证事件序列：Start -> Update -> End
	if len(events) != 3 {
		t.Fatalf("期望 3 个事件，实际 %d 个: %#v", len(events), events)
	}
	startEv, ok := events[0].(ToolExecutionStart)
	if !ok || startEv.ToolCallID != "tc_1" || string(startEv.Arguments) != string(rawArgs) {
		t.Fatalf("第 1 个事件应为携带原始参数的 ToolExecutionStart，实际: %#v", events[0])
	}
	updEv, ok := events[1].(ToolExecutionUpdate)
	if !ok || updEv.ToolCallID != "tc_1" || extractText(updEv.Partial.Content) != "50%" {
		t.Fatalf("第 2 个事件应为 ToolExecutionUpdate，实际: %#v", events[1])
	}
	endEv, ok := events[2].(ToolExecutionEnd)
	if !ok || endEv.ToolCallID != "tc_1" || endEv.Result.StructuredContent == nil {
		t.Fatalf("第 3 个事件应为保留 StructuredContent 的 ToolExecutionEnd，实际: %#v", events[2])
	}
}

func TestToolPipeline_NotFoundAndArgumentsError(t *testing.T) {
	t.Parallel()

	t.Run("tool_not_found", func(t *testing.T) {
		exec := newToolExecutor(toolExecutorConfig{})
		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_nf",
			Name:      "missing_tool",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("工具未找到应编码为 isError，不应返回 Go error: %v", err)
		}
		if !res.IsError || msg == nil || !msg.IsError {
			t.Fatalf("期望 IsError=true，实际 res=%+v msg=%+v", res, msg)
		}
		if !strings.Contains(extractText(res.Content), "missing_tool") {
			t.Fatalf("错误信息应包含工具名，实际: %q", extractText(res.Content))
		}
	})

	t.Run("arguments_error_short_circuit", func(t *testing.T) {
		preparedCalled := false
		beforeCalled := false
		execCalled := false
		tool := &preparerTool{
			stubTool: stubTool{
				decl: ai.Tool{
					Name:       "read",
					Parameters: json.RawMessage(`{"type":"object"}`),
				},
				exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
					execCalled = true
					return ToolResult{}, nil
				},
			},
			prepare: func(raw json.RawMessage) (json.RawMessage, error) {
				preparedCalled = true
				return raw, nil
			},
		}
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			BeforeToolCall: func(_ context.Context, _ ToolCall) (ToolCallDecision, error) {
				beforeCalled = true
				return ToolCallDecision{}, nil
			},
		})

		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:             "tc_argerr",
			Name:           "read",
			Arguments:      json.RawMessage(`{"path":`),
			ArgumentsError: "unexpected EOF in tool arguments",
		})
		if err != nil {
			t.Fatalf("ArgumentsError 不应返回 Go error: %v", err)
		}
		if !res.IsError || msg == nil || !msg.IsError {
			t.Fatalf("期望 IsError=true，实际 res=%+v msg=%+v", res, msg)
		}
		if !strings.Contains(extractText(res.Content), "unexpected EOF in tool arguments") {
			t.Fatalf("应原样透传 ArgumentsError 文本，实际: %q", extractText(res.Content))
		}
		if preparedCalled || beforeCalled || execCalled {
			t.Fatalf("ArgumentsError 非空时不应继续执行后续步骤: prepare=%v before=%v exec=%v", preparedCalled, beforeCalled, execCalled)
		}
	})
}

func TestToolPipeline_PrepareAndSchemaValidation(t *testing.T) {
	t.Parallel()

	t.Run("prepare_arguments_error", func(t *testing.T) {
		execCalled := false
		tool := &preparerTool{
			stubTool: stubTool{
				decl: ai.Tool{Name: "edit", Parameters: json.RawMessage(`{"type":"object"}`)},
				exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
					execCalled = true
					return ToolResult{}, nil
				},
			},
			prepare: func(_ json.RawMessage) (json.RawMessage, error) {
				return nil, errors.New("cannot repair edits payload")
			},
		}
		exec := newToolExecutor(toolExecutorConfig{Tools: []Tool{tool}})
		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_prep_err",
			Name:      "edit",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("PrepareArguments 失败不应返回 Go error: %v", err)
		}
		if !res.IsError || !msg.IsError || execCalled {
			t.Fatalf("期望失败且不执行工具: res=%+v execCalled=%v", res, execCalled)
		}
		if !strings.Contains(extractText(res.Content), "cannot repair edits payload") {
			t.Fatalf("错误信息应包含 PrepareArguments 错误: %q", extractText(res.Content))
		}
	})

	t.Run("prepare_arguments_panic", func(t *testing.T) {
		beforeCalled := false
		execCalled := false
		tool := &preparerTool{
			stubTool: stubTool{
				decl: ai.Tool{Name: "edit", Parameters: json.RawMessage(`{"type":"object"}`)},
				exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
					execCalled = true
					return ToolResult{}, nil
				},
			},
			prepare: func(_ json.RawMessage) (json.RawMessage, error) {
				panic("prepare arguments panic")
			},
		}
		var events []AgentEvent
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			BeforeToolCall: func(_ context.Context, _ ToolCall) (ToolCallDecision, error) {
				beforeCalled = true
				return ToolCallDecision{}, nil
			},
			Emit: func(ev AgentEvent) error {
				events = append(events, ev)
				return nil
			},
		})
		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_prep_panic",
			Name:      "edit",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("PrepareArguments panic 应按工具失败编码，不应返回 Go error: %v", err)
		}
		if !res.IsError || msg == nil || !msg.IsError || beforeCalled || execCalled {
			t.Fatalf("期望失败且跳过后续阶段: res=%+v msg=%+v before=%v exec=%v", res, msg, beforeCalled, execCalled)
		}
		if !strings.Contains(extractText(res.Content), "prepare arguments panic") {
			t.Fatalf("错误信息应包含 PrepareArguments panic 原因: %q", extractText(res.Content))
		}
		if len(events) != 2 {
			t.Fatalf("期望成对 Start/End 事件，实际 %d 个: %#v", len(events), events)
		}
		startEv, okStart := events[0].(ToolExecutionStart)
		endEv, okEnd := events[1].(ToolExecutionEnd)
		if !okStart || !okEnd || startEv.ToolCallID != "tc_prep_panic" || endEv.ToolCallID != "tc_prep_panic" || !endEv.Result.IsError {
			t.Fatalf("事件配对不符: %#v", events)
		}
	})

	t.Run("schema_validation_failed", func(t *testing.T) {
		beforeCalled := false
		execCalled := false
		tool := &stubTool{
			decl: ai.Tool{
				Name: "read",
				Parameters: json.RawMessage(`{
					"type": "object",
					"properties": {"path": {"type": "string"}},
					"required": ["path"]
				}`),
			},
			exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
				execCalled = true
				return ToolResult{}, nil
			},
		}
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			BeforeToolCall: func(_ context.Context, _ ToolCall) (ToolCallDecision, error) {
				beforeCalled = true
				return ToolCallDecision{}, nil
			},
		})

		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_schema_err",
			Name:      "read",
			Arguments: json.RawMessage(`{"path": 12345}`),
		})
		if err != nil {
			t.Fatalf("Schema 校验失败不应返回 Go error: %v", err)
		}
		if !res.IsError || !msg.IsError {
			t.Fatalf("期望 IsError=true，实际 res=%+v msg=%+v", res, msg)
		}
		if beforeCalled || execCalled {
			t.Fatalf("Schema 校验失败后不应调用 BeforeToolCall 或 Execute: before=%v exec=%v", beforeCalled, execCalled)
		}
	})
}

func TestToolPipeline_BeforeToolCallBlockAndError(t *testing.T) {
	t.Parallel()

	t.Run("block_with_reason_and_terminate", func(t *testing.T) {
		execCalled := false
		afterCalled := false
		tool := &stubTool{
			decl: ai.Tool{Name: "rm_rf", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
				execCalled = true
				return ToolResult{}, nil
			},
		}
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			BeforeToolCall: func(_ context.Context, _ ToolCall) (ToolCallDecision, error) {
				return ToolCallDecision{
					Block:     true,
					Reason:    "permission denied by policy",
					Terminate: true,
				}, nil
			},
			AfterToolCall: func(_ context.Context, _ ToolCall, r ToolResult) (ToolResult, error) {
				afterCalled = true
				return r, nil
			},
		})

		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_blk",
			Name:      "rm_rf",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("BeforeToolCall 阻断不应返回 Go error: %v", err)
		}
		if !res.IsError || !msg.IsError || !res.Terminate {
			t.Fatalf("期望 IsError=true 且 Terminate=true，实际 res=%+v", res)
		}
		if extractText(res.Content) != "permission denied by policy" {
			t.Fatalf("阻断 Reason 未透传: got %q", extractText(res.Content))
		}
		if execCalled || afterCalled {
			t.Fatalf("阻断后不应调用 Execute 或 AfterToolCall: exec=%v after=%v", execCalled, afterCalled)
		}
	})

	t.Run("before_hook_error", func(t *testing.T) {
		execCalled := false
		tool := &stubTool{
			decl: ai.Tool{Name: "bash", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
				execCalled = true
				return ToolResult{}, nil
			},
		}
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			BeforeToolCall: func(_ context.Context, _ ToolCall) (ToolCallDecision, error) {
				return ToolCallDecision{Terminate: true}, errors.New("approver timeout")
			},
		})

		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_berr",
			Name:      "bash",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("BeforeToolCall error 应按工具失败编码，不应返回 Go error: %v", err)
		}
		if !res.IsError || !msg.IsError || !res.Terminate || execCalled {
			t.Fatalf("状态不符: res=%+v execCalled=%v", res, execCalled)
		}
		if !strings.Contains(extractText(res.Content), "approver timeout") {
			t.Fatalf("应透传 BeforeToolCall 错误文本，实际: %q", extractText(res.Content))
		}
	})

	t.Run("before_hook_panic", func(t *testing.T) {
		execCalled := false
		afterCalled := false
		tool := &stubTool{
			decl: ai.Tool{Name: "bash", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
				execCalled = true
				return ToolResult{}, nil
			},
		}
		var events []AgentEvent
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			BeforeToolCall: func(_ context.Context, _ ToolCall) (ToolCallDecision, error) {
				panic("before hook panic")
			},
			AfterToolCall: func(_ context.Context, _ ToolCall, r ToolResult) (ToolResult, error) {
				afterCalled = true
				return r, nil
			},
			Emit: func(ev AgentEvent) error {
				events = append(events, ev)
				return nil
			},
		})

		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_bpanic",
			Name:      "bash",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("BeforeToolCall panic 应按工具失败编码，不应返回 Go error: %v", err)
		}
		if !res.IsError || msg == nil || !msg.IsError || execCalled || afterCalled {
			t.Fatalf("状态不符: res=%+v msg=%+v exec=%v after=%v", res, msg, execCalled, afterCalled)
		}
		if !strings.Contains(extractText(res.Content), "before hook panic") {
			t.Fatalf("应透传 BeforeToolCall panic 原因，实际: %q", extractText(res.Content))
		}
		if len(events) != 0 {
			t.Fatalf("BeforeToolCall 拦截/panic 时不应发出工具生命周期事件，实际: %#v", events)
		}
	})
}

func TestToolPipeline_ExecuteErrorAndPanicRecover(t *testing.T) {
	t.Parallel()

	t.Run("execute_returns_error", func(t *testing.T) {
		afterCalled := false
		tool := &stubTool{
			decl: ai.Tool{Name: "read", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
				return ToolResult{}, errors.New("Offset 200 is beyond end of file (100 lines total)")
			},
		}
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			AfterToolCall: func(_ context.Context, _ ToolCall, r ToolResult) (ToolResult, error) {
				afterCalled = true
				return r, nil
			},
		})

		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_eerr",
			Name:      "read",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("Execute error 不应返回 Go error: %v", err)
		}
		if !res.IsError || !msg.IsError || !afterCalled {
			t.Fatalf("期望 IsError=true 且经过 AfterToolCall: res=%+v after=%v", res, afterCalled)
		}
		if got := extractText(res.Content); got != "Offset 200 is beyond end of file (100 lines total)" {
			t.Fatalf("应原样透传工具错误文本，实际: %q", got)
		}
	})

	t.Run("execute_panics_recovered", func(t *testing.T) {
		afterCalled := false
		tool := &stubTool{
			decl: ai.Tool{Name: "buggy", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
				panic("nil pointer dereference in plugin")
			},
		}
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			AfterToolCall: func(_ context.Context, _ ToolCall, r ToolResult) (ToolResult, error) {
				afterCalled = true
				return r, nil
			},
		})

		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_panic",
			Name:      "buggy",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("工具内 panic 应在边界转为 isError，不应返回 Go error: %v", err)
		}
		if !res.IsError || !msg.IsError || !afterCalled {
			t.Fatalf("期望 IsError=true 且经过 AfterToolCall: res=%+v after=%v", res, afterCalled)
		}
		if !strings.Contains(extractText(res.Content), "nil pointer dereference in plugin") {
			t.Fatalf("panic 错误信息应包含 panic 原因，实际: %q", extractText(res.Content))
		}
	})
}

func TestToolPipeline_LateOnUpdateDropped(t *testing.T) {
	t.Parallel()

	returned := make(chan struct{})
	lateSent := make(chan struct{})
	var (
		mu      sync.Mutex
		updates []string
	)

	tool := &stubTool{
		decl: ai.Tool{Name: "stream_tool", Parameters: json.RawMessage(`{"type":"object"}`)},
		exec: func(_ context.Context, _ ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
			onUpdate(PartialResult{Content: []ai.Content{ai.TextContent{Text: "in-flight"}}})
			go func() {
				<-returned
				onUpdate(PartialResult{Content: []ai.Content{ai.TextContent{Text: "late-after-return"}}})
				close(lateSent)
			}()
			return ToolResult{Content: []ai.Content{ai.TextContent{Text: "done"}}}, nil
		},
	}

	exec := newToolExecutor(toolExecutorConfig{
		Tools: []Tool{tool},
		Emit: func(ev AgentEvent) error {
			if u, ok := ev.(ToolExecutionUpdate); ok {
				mu.Lock()
				updates = append(updates, extractText(u.Partial.Content))
				mu.Unlock()
			}
			return nil
		},
	})

	res, _, err := exec.executeSingle(context.Background(), ai.ToolCall{
		ID:        "tc_upd",
		Name:      "stream_tool",
		Arguments: json.RawMessage(`{}`),
	})
	close(returned)
	select {
	case <-lateSent:
	case <-time.After(2 * time.Second):
		t.Fatal("等待延迟 onUpdate goroutine 超时")
	}

	if err != nil || res.IsError {
		t.Fatalf("执行失败: res=%+v err=%v", res, err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(updates) != 1 || updates[0] != "in-flight" {
		t.Fatalf("Execute 返回后的延迟 onUpdate 必须被丢弃: got %v, want [in-flight]", updates)
	}
}

func TestToolPipeline_DetailsMarshalErrorAndPanic(t *testing.T) {
	t.Parallel()

	t.Run("unmarshalable_details", func(t *testing.T) {
		tool := &stubTool{
			decl: ai.Tool{Name: "bad_details", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
				return ToolResult{
					Content: []ai.Content{ai.TextContent{Text: "ok"}},
					Details: make(chan int),
				}, nil
			},
		}
		exec := newToolExecutor(toolExecutorConfig{Tools: []Tool{tool}})
		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_det_err",
			Name:      "bad_details",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("Details 序列化失败应转为 isError，不应返回 Go error: %v", err)
		}
		if !res.IsError || !msg.IsError || msg.Details != nil {
			t.Fatalf("期望 IsError=true 且 msg.Details=nil，实际 res=%+v msg=%+v", res, msg)
		}
	})

	t.Run("marshal_json_panic", func(t *testing.T) {
		tool := &stubTool{
			decl: ai.Tool{Name: "panic_details", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
				return ToolResult{
					Content: []ai.Content{ai.TextContent{Text: "ok"}},
					Details: panicMarshaler{},
				}, nil
			},
		}
		exec := newToolExecutor(toolExecutorConfig{Tools: []Tool{tool}})
		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_det_panic",
			Name:      "panic_details",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("Details MarshalJSON panic 应转为 isError，不应返回 Go error: %v", err)
		}
		if !res.IsError || !msg.IsError || msg.Details != nil {
			t.Fatalf("期望 IsError=true 且 msg.Details=nil，实际 res=%+v msg=%+v", res, msg)
		}
		if !strings.Contains(extractText(res.Content), "custom details marshal panic") {
			t.Fatalf("错误信息应包含 panic 原因，实际: %q", extractText(res.Content))
		}
	})
}

func TestToolPipeline_AfterToolCallError(t *testing.T) {
	t.Parallel()

	t.Run("after_hook_error", func(t *testing.T) {
		tool := &stubTool{
			decl: ai.Tool{Name: "ok_tool", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
				return ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
			},
		}
		var events []AgentEvent
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			AfterToolCall: func(_ context.Context, _ ToolCall, _ ToolResult) (ToolResult, error) {
				return ToolResult{}, errors.New("post-process rejected output")
			},
			Emit: func(ev AgentEvent) error {
				events = append(events, ev)
				return nil
			},
		})

		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_aerr",
			Name:      "ok_tool",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("AfterToolCall error 应按工具失败编码，不应返回 Go error: %v", err)
		}
		if !res.IsError || msg == nil || !msg.IsError {
			t.Fatalf("期望 IsError=true，实际 res=%+v msg=%+v", res, msg)
		}
		if !strings.Contains(extractText(res.Content), "post-process rejected output") {
			t.Fatalf("应透传 AfterToolCall 错误文本，实际: %q", extractText(res.Content))
		}
		if len(events) != 2 {
			t.Fatalf("期望成对 Start/End 事件，实际 %d 个: %#v", len(events), events)
		}
		startEv, okStart := events[0].(ToolExecutionStart)
		endEv, okEnd := events[1].(ToolExecutionEnd)
		if !okStart || !okEnd || startEv.ToolCallID != "tc_aerr" || endEv.ToolCallID != "tc_aerr" || !endEv.Result.IsError {
			t.Fatalf("事件配对不符: %#v", events)
		}
	})

	t.Run("after_hook_panic", func(t *testing.T) {
		tool := &stubTool{
			decl: ai.Tool{Name: "ok_tool", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
				return ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
			},
		}
		var events []AgentEvent
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			AfterToolCall: func(_ context.Context, _ ToolCall, _ ToolResult) (ToolResult, error) {
				panic("after hook panic")
			},
			Emit: func(ev AgentEvent) error {
				events = append(events, ev)
				return nil
			},
		})

		res, msg, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_apanic",
			Name:      "ok_tool",
			Arguments: json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("AfterToolCall panic 应按工具失败编码，不应返回 Go error: %v", err)
		}
		if !res.IsError || msg == nil || !msg.IsError {
			t.Fatalf("期望 IsError=true，实际 res=%+v msg=%+v", res, msg)
		}
		if !strings.Contains(extractText(res.Content), "after hook panic") {
			t.Fatalf("应透传 AfterToolCall panic 原因，实际: %q", extractText(res.Content))
		}
		if len(events) != 2 {
			t.Fatalf("期望成对 Start/End 事件，实际 %d 个: %#v", len(events), events)
		}
		startEv, okStart := events[0].(ToolExecutionStart)
		endEv, okEnd := events[1].(ToolExecutionEnd)
		if !okStart || !okEnd || startEv.ToolCallID != "tc_apanic" || endEv.ToolCallID != "tc_apanic" || !endEv.Result.IsError {
			t.Fatalf("事件配对不符: %#v", events)
		}
	})
}

func TestToolPipeline_EmitError(t *testing.T) {
	t.Parallel()

	t.Run("start_event_error", func(t *testing.T) {
		boom := &RunError{Kind: RunErrorListener, Cause: errors.New("sink broken")}
		tool := &stubTool{
			decl: ai.Tool{Name: "noop", Parameters: json.RawMessage(`{"type":"object"}`)},
		}
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			Emit: func(_ AgentEvent) error {
				return boom
			},
		})

		_, _, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_ev_err",
			Name:      "noop",
			Arguments: json.RawMessage(`{}`),
		})
		if !errors.Is(err, boom) {
			t.Fatalf("Emit 失败应原样透传错误，实际: %v", err)
		}
	})

	t.Run("update_event_error_cancels_tool", func(t *testing.T) {
		boom := &RunError{Kind: RunErrorListener, Cause: errors.New("update sink broken")}
		ctxCanceled := false
		tool := &stubTool{
			decl: ai.Tool{Name: "long_tool", Parameters: json.RawMessage(`{"type":"object"}`)},
			exec: func(ctx context.Context, _ ToolCall, onUpdate func(PartialResult)) (ToolResult, error) {
				onUpdate(PartialResult{Content: []ai.Content{ai.TextContent{Text: "tick"}}})
				<-ctx.Done()
				ctxCanceled = true
				return ToolResult{}, ctx.Err()
			},
		}
		exec := newToolExecutor(toolExecutorConfig{
			Tools: []Tool{tool},
			Emit: func(ev AgentEvent) error {
				if _, ok := ev.(ToolExecutionUpdate); ok {
					return boom
				}
				return nil
			},
		})

		_, _, err := exec.executeSingle(context.Background(), ai.ToolCall{
			ID:        "tc_upd_err",
			Name:      "long_tool",
			Arguments: json.RawMessage(`{}`),
		})
		if !errors.Is(err, boom) {
			t.Fatalf("ToolExecutionUpdate 监听报错应中止并返回该错误，实际: %v", err)
		}
		if !ctxCanceled {
			t.Fatal("ToolExecutionUpdate 监听报错时应取消工具 ctx 并等待其退出")
		}
	})
}

func TestToolPipeline_MCPAnyOfAndDefsSchemaValidation(t *testing.T) {
	t.Parallel()

	mcpSchema := json.RawMessage(`{
		"type": "object",
		"properties": {
			"target": { "anyOf": [{"type": "string", "minLength": 1}, {"type": "integer", "minimum": 1}] },
			"filter": { "$ref": "#/$defs/Filter" }
		},
		"required": ["target"],
		"$defs": {
			"Filter": {
				"type": "object",
				"properties": { "cursor": { "anyOf": [{"type": "string"}, {"type": "null"}] } }
			}
		}
	}`)

	var execCount int
	tool := &stubTool{
		decl: ai.Tool{Name: "srv__query", Parameters: mcpSchema},
		exec: func(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
			execCount++
			return ToolResult{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
		},
	}
	exec := newToolExecutor(toolExecutorConfig{Tools: []Tool{tool}})

	res, _, err := exec.executeSingle(context.Background(), ai.ToolCall{
		ID:        "tc_ok",
		Name:      "srv__query",
		Arguments: json.RawMessage(`{"target": 12, "filter": {"cursor": null}}`),
	})
	if err != nil || res.IsError || execCount != 1 {
		t.Fatalf("合法 MCP 参数应执行成功: res=%+v err=%v execCount=%d", res, err, execCount)
	}

	badRes, _, err := exec.executeSingle(context.Background(), ai.ToolCall{
		ID:        "tc_bad",
		Name:      "srv__query",
		Arguments: json.RawMessage(`{"target": 0}`),
	})
	if err != nil || !badRes.IsError || execCount != 1 {
		t.Fatalf("非法 anyOf 参数应被 Schema 校验拦截: res=%+v err=%v execCount=%d", badRes, err, execCount)
	}
}
