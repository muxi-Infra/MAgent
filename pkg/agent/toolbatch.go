package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type toolOutcome struct {
	Result  ToolResult
	Message *ai.ToolResultMessage
}

func toolFailure(text string) ToolResult {
	return ToolResult{IsError: true, Content: []ai.Content{ai.TextContent{Text: text}}}
}

// #23 会整体替换这个顺序占位实现，主循环只依赖批次契约。
type toolBatchFunc func(ctx context.Context, tools []Tool, calls []ai.ToolCall, mode ToolExecutionMode,
	before func(context.Context, ToolCall) (ToolCallDecision, error),
	after func(context.Context, ToolCall, ToolResult) (ToolResult, error),
	emit func(AgentEvent) error) ([]toolOutcome, error)

func sequentialToolBatch(ctx context.Context, tools []Tool, calls []ai.ToolCall, _ ToolExecutionMode,
	before func(context.Context, ToolCall) (ToolCallDecision, error),
	after func(context.Context, ToolCall, ToolResult) (ToolResult, error),
	emit func(AgentEvent) error) ([]toolOutcome, error) {
	validator := newSchemaValidator()
	return collectToolBatch(calls, emit, func(raw ai.ToolCall) (ToolResult, json.RawMessage, error) {
		return runTool(ctx, tools, validator, raw, before, after, emit)
	})
}

func truncatedToolBatch(calls []ai.ToolCall, emit func(AgentEvent) error) ([]toolOutcome, error) {
	return collectToolBatch(calls, emit, func(ai.ToolCall) (ToolResult, json.RawMessage, error) {
		return toolFailure("响应被截断（stopReason = length），该工具调用未执行。"), nil, nil
	})
}

func collectToolBatch(calls []ai.ToolCall, emit func(AgentEvent) error, run func(ai.ToolCall) (ToolResult, json.RawMessage, error)) ([]toolOutcome, error) {
	outcomes := make([]toolOutcome, 0, len(calls))
	for _, call := range calls {
		started := time.Now()
		if err := emit(ToolExecutionStart{ToolCallID: call.ID, ToolName: call.Name, Arguments: call.Arguments}); err != nil {
			return nil, err
		}
		r, details, err := run(call)
		if err != nil {
			return nil, err
		}
		m := &ai.ToolResultMessage{ToolCallID: call.ID, ToolName: call.Name, Content: r.Content, Details: details,
			Usage: r.Usage, IsError: r.IsError, Timestamp: started, Duration: time.Since(started)}
		if err := emit(ToolExecutionEnd{ToolCallID: call.ID, ToolName: call.Name, Result: r}); err != nil {
			return nil, err
		}
		outcomes = append(outcomes, toolOutcome{Result: r, Message: m})
	}
	for _, outcome := range outcomes {
		m := WrapMessage(outcome.Message)
		if err := emit(MessageStart{Message: m}); err != nil {
			return nil, err
		}
		if err := emit(MessageEnd{Message: m}); err != nil {
			return nil, err
		}
	}
	return outcomes, nil
}

func runTool(ctx context.Context, tools []Tool, validator *schemaValidator, raw ai.ToolCall,
	before func(context.Context, ToolCall) (ToolCallDecision, error),
	after func(context.Context, ToolCall, ToolResult) (ToolResult, error), emit func(AgentEvent) error) (result ToolResult, details json.RawMessage, err error) {
	defer func() {
		if p := recover(); p != nil {
			result, details, err = toolFailure(panicCause(p).Error()), nil, nil
		}
	}()
	var tool Tool
	for _, t := range tools {
		if t.Declaration().Name == raw.Name {
			tool = t
			break
		}
	}
	if tool == nil {
		return toolFailure(fmt.Sprintf("unknown tool %q", raw.Name)), nil, nil
	}
	if raw.ArgumentsError != "" {
		return toolFailure(raw.ArgumentsError), nil, nil
	}
	call := ToolCall{ID: raw.ID, Name: raw.Name, Arguments: slices.Clone(raw.Arguments)}
	if prepare, ok := tool.(ArgumentPreparer); ok {
		call.Arguments, err = prepare.PrepareArguments(call.Arguments)
		if err != nil {
			return toolFailure(err.Error()), nil, nil
		}
	}
	if err := validator.validate(tool, call.Arguments); err != nil {
		return toolFailure(err.Error()), nil, nil
	}
	if before != nil {
		d, err := before(ctx, call)
		if err != nil {
			return toolFailure(err.Error()), nil, nil
		}
		if d.Block {
			result = toolFailure(d.Reason)
			result.Terminate = d.Terminate
			return result, nil, nil
		}
	}
	result, err = executeTool(ctx, tool, call, emit)
	if err != nil {
		return ToolResult{}, nil, err
	}
	if after != nil {
		result, err = after(ctx, call, result)
		if err != nil {
			return toolFailure(err.Error()), nil, nil
		}
	}
	if result.Details != nil {
		// 工具可以自定义 MarshalJSON，其 panic 由本函数的 recover 兜住，同样算工具调用失败。
		details, err = json.Marshal(result.Details)
		if err != nil {
			return toolFailure(err.Error()), nil, nil
		}
	}
	return result, details, nil
}

// Execute 可以从任意协程报告进度；只有等待本次调用的 run 协程能通知监听器。
func executeTool(ctx context.Context, tool Tool, call ToolCall, emit func(AgentEvent) error) (ToolResult, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	updates := make(chan PartialResult)
	finished := make(chan struct{})
	var result ToolResult
	go func() {
		defer close(finished)
		defer func() {
			if p := recover(); p != nil {
				result = toolFailure(panicCause(p).Error())
			}
		}()
		var err error
		result, err = tool.Execute(ctx, call, func(p PartialResult) {
			select {
			case <-finished:
				return
			default:
			}
			select {
			case updates <- p:
			case <-finished:
			case <-ctx.Done():
			}
		})
		if err != nil {
			result = toolFailure(err.Error())
		}
	}()
	for {
		select {
		case <-finished:
			return result, nil
		case p := <-updates:
			if err := emit(ToolExecutionUpdate{ToolCallID: call.ID, Partial: p}); err != nil {
				cancel()
				<-finished
				return ToolResult{}, err
			}
		}
	}
}
