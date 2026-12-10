package agent

import (
	"context"
	"log/slog"
	"time"
)

// ToolMetric 记录单次工具执行的可观测性指标。
type ToolMetric struct {
	ToolCallID string
	ToolName   string
	ParentID   string
	Duration   time.Duration
	IsError    bool
	Err        error
}

// ObserveTool 返回记录工具执行结构化日志与耗时指标的观测中间件。
// 当 logger 或 onMetric 为 nil 时对应输出安全跳过；始终原样透传下游执行结果与错误。
func ObserveTool(logger *slog.Logger, onMetric func(context.Context, ToolMetric)) ToolMiddleware {
	return func(next ToolExecutor) ToolExecutor {
		return func(ctx context.Context, call ToolCallRequest) (ToolResult, error) {
			start := time.Now()
			res, err := next(ctx, call)
			duration := time.Since(start)
			metric := ToolMetric{
				ToolCallID: call.ToolCallID,
				ToolName:   call.ToolName,
				ParentID:   call.ParentID,
				Duration:   duration,
				IsError:    res.IsError,
				Err:        err,
			}
			if logger != nil {
				attrs := []slog.Attr{
					slog.String("tool_call_id", call.ToolCallID),
					slog.String("tool_name", call.ToolName),
					slog.String("parent_id", call.ParentID),
					slog.Int64("duration_ms", duration.Milliseconds()),
					slog.Bool("is_error", res.IsError),
				}
				if err != nil {
					attrs = append(attrs, slog.Any("err", err))
				}
				level := slog.LevelInfo
				if err != nil || res.IsError {
					level = slog.LevelWarn
				}
				logger.LogAttrs(ctx, level, "agent: tool execution finished", attrs...)
			}
			if onMetric != nil {
				onMetric(ctx, metric)
			}
			return res, err
		}
	}
}
