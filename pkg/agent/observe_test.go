package agent_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type recordedLog struct {
	level slog.Level
	msg   string
	attrs map[string]any
}

type memoryLogHandler struct {
	records []recordedLog
}

func (h *memoryLogHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }

func (h *memoryLogHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	r.Attrs(func(a slog.Attr) bool {
		attrs[a.Key] = a.Value.Any()
		return true
	})
	h.records = append(h.records, recordedLog{
		level: r.Level,
		msg:   r.Message,
		attrs: attrs,
	})
	return nil
}

func (h *memoryLogHandler) WithAttrs(_ []slog.Attr) slog.Handler { return h }
func (h *memoryLogHandler) WithGroup(_ string) slog.Handler      { return h }

func TestObserveToolSuccessMetricAndInfoLog(t *testing.T) {
	handler := &memoryLogHandler{}
	logger := slog.New(handler)

	var gotMetrics []agent.ToolMetric
	onMetric := func(_ context.Context, m agent.ToolMetric) {
		gotMetrics = append(gotMetrics, m)
	}

	wantRes := agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: "done"}}}
	base := func(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
		time.Sleep(5 * time.Millisecond)
		return wantRes, nil
	}

	exec := agent.ApplyToolMiddleware(base, agent.ObserveTool(logger, onMetric))
	res, err := exec(context.Background(), agent.ToolCallRequest{
		ToolCallID: "call-1",
		ToolName:   "read_file",
		ParentID:   "parent-0",
	})
	if err != nil {
		t.Fatalf("成功调用不应返回错误，实际: %v", err)
	}
	if res.IsError || len(res.Content) != 1 || res.Content[0].(ai.TextBlock).Text != "done" {
		t.Fatalf("应原样透传 ToolResult，实际: %+v", res)
	}

	if len(gotMetrics) != 1 {
		t.Fatalf("期望记录 1 条指标，实际: %d", len(gotMetrics))
	}
	m := gotMetrics[0]
	if m.ToolCallID != "call-1" || m.ToolName != "read_file" || m.ParentID != "parent-0" {
		t.Fatalf("指标标识字段不匹配: %+v", m)
	}
	if m.Duration <= 0 || m.IsError || m.Err != nil {
		t.Fatalf("成功调用指标状态异常: %+v", m)
	}

	if len(handler.records) != 1 {
		t.Fatalf("期望记录 1 条日志，实际: %d", len(handler.records))
	}
	rec := handler.records[0]
	if rec.level != slog.LevelInfo {
		t.Fatalf("成功调用应记 Info 日志，实际级别: %v", rec.level)
	}
	if rec.attrs["tool_name"] != "read_file" || rec.attrs["tool_call_id"] != "call-1" || rec.attrs["parent_id"] != "parent-0" {
		t.Fatalf("日志缺少预期标识属性: %+v", rec.attrs)
	}
	if _, ok := rec.attrs["duration_ms"]; !ok {
		t.Fatalf("日志缺少 duration_ms 属性: %+v", rec.attrs)
	}
}

func TestObserveToolErrorsRecordMetricAndWarnLog(t *testing.T) {
	t.Run("结果标记 IsError 时记录 Warn 日志与指标", func(t *testing.T) {
		handler := &memoryLogHandler{}
		logger := slog.New(handler)
		var got agent.ToolMetric

		base := func(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
			return agent.ToolResult{
				Content: []ai.Block{ai.TextBlock{Text: "invalid args"}},
				IsError: true,
			}, nil
		}

		exec := agent.ApplyToolMiddleware(base, agent.ObserveTool(logger, func(_ context.Context, m agent.ToolMetric) {
			got = m
		}))
		res, err := exec(context.Background(), agent.ToolCallRequest{
			ToolCallID: "call-iserr",
			ToolName:   "write_file",
		})
		if err != nil {
			t.Fatalf("期望透传 nil error，实际: %v", err)
		}
		if !res.IsError {
			t.Fatalf("期望透传 IsError=true，实际: %+v", res)
		}
		if !got.IsError || got.Err != nil {
			t.Fatalf("指标应反映 IsError=true 且 Err=nil，实际: %+v", got)
		}
		if len(handler.records) != 1 || handler.records[0].level != slog.LevelWarn {
			t.Fatalf("IsError 结果应记录 Warn 日志，实际: %+v", handler.records)
		}
		if handler.records[0].attrs["is_error"] != true {
			t.Fatalf("日志 is_error 应为 true，实际: %+v", handler.records[0].attrs)
		}
	})

	t.Run("下游返回 Go error 时记录 Warn 日志与 Err 指标", func(t *testing.T) {
		handler := &memoryLogHandler{}
		logger := slog.New(handler)
		var got agent.ToolMetric
		wantErr := errors.New("boom")

		base := func(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
			return agent.ToolResult{}, wantErr
		}

		exec := agent.ApplyToolMiddleware(base, agent.ObserveTool(logger, func(_ context.Context, m agent.ToolMetric) {
			got = m
		}))
		_, err := exec(context.Background(), agent.ToolCallRequest{
			ToolCallID: "call-err",
			ToolName:   "bash",
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("期望原样透传错误 %v，实际: %v", wantErr, err)
		}
		if !errors.Is(got.Err, wantErr) || got.IsError {
			t.Fatalf("指标应记录 Err=boom 且 IsError=false，实际: %+v", got)
		}
		if len(handler.records) != 1 || handler.records[0].level != slog.LevelWarn {
			t.Fatalf("返回 error 应记录 Warn 日志，实际: %+v", handler.records)
		}
		if _, ok := handler.records[0].attrs["err"]; !ok {
			t.Fatalf("返回 error 的日志应包含 err 属性: %+v", handler.records[0].attrs)
		}
	})
}

func TestObserveToolNilDependenciesSafe(t *testing.T) {
	base := func(_ context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
		return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: call.ToolName}}}, nil
	}

	cases := []struct {
		name     string
		logger   *slog.Logger
		onMetric func(context.Context, agent.ToolMetric)
	}{
		{name: "logger 与 onMetric 均为 nil"},
		{name: "仅 logger 非 nil", logger: slog.New(&memoryLogHandler{})},
		{name: "仅 onMetric 非 nil", onMetric: func(_ context.Context, _ agent.ToolMetric) {}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			exec := agent.ApplyToolMiddleware(base, agent.ObserveTool(tc.logger, tc.onMetric))
			res, err := exec(context.Background(), agent.ToolCallRequest{ToolName: "ping"})
			if err != nil {
				t.Fatalf("不应返回错误: %v", err)
			}
			if got := res.Content[0].(ai.TextBlock).Text; got != "ping" {
				t.Fatalf("结果不匹配: got=%q want=ping", got)
			}
		})
	}
}
