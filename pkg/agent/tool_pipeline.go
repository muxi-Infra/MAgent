package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// toolExecutorConfig 封装构造包内工具执行器所需的依赖，字段与主循环 RunRequest / toolBatchRunner 契约对齐。
type toolExecutorConfig struct {
	Tools          []Tool
	Mode           ToolExecutionMode
	MaxParallel    int           // 单批工具并发度上限，<=0 表示不限
	ToolTimeout    time.Duration // 单次 Tool.Execute 超时，<=0 表示不限
	TraceConfig    TraceConfig
	BeforeToolCall func(ctx context.Context, call ToolCall) (ToolCallDecision, error)
	AfterToolCall  func(ctx context.Context, call ToolCall, result ToolResult) (ToolResult, error)
	Emit           func(AgentEvent) error
}

// toolExecutor 封装单次 run 内的工具查找、Schema 校验缓存、钩子调用与事件派发。
// 仅作为包内执行组件供无状态 Run 主循环调用，避免将内部调度细节泄露到公开契约。
type toolExecutor struct {
	tools          map[string]Tool
	validator      *schemaValidator
	mode           ToolExecutionMode
	maxParallel    int
	toolTimeout    time.Duration
	traceConfig    TraceConfig
	beforeToolCall func(ctx context.Context, call ToolCall) (ToolCallDecision, error)
	afterToolCall  func(ctx context.Context, call ToolCall, result ToolResult) (ToolResult, error)
	emitFn         func(AgentEvent) error

	// emitMu 串行化并发场景下的事件派发，避免下游监听器遭遇并发重入。
	emitMu  sync.Mutex
	emitErr error
}

// preparedToolCall 保存单次工具调用在准备阶段（步骤 1-3）的结果。
// 当 errResult 非 nil 时，说明准备阶段已失败或被拦截，后续执行阶段应跳过 Tool.Execute。
// blocked 为 true 表示由 BeforeToolCall 拒绝/异常拦截，不发射 ToolExecutionStart / ToolExecutionEnd。
type preparedToolCall struct {
	rawCall   ai.ToolCall
	tool      Tool
	call      ToolCall
	errResult *ToolResult
	blocked   bool
}

// newToolExecutor 根据单次 run 的配置构建工具执行器；未指定执行模式时默认使用 ExecParallel。
func newToolExecutor(cfg toolExecutorConfig) *toolExecutor {
	toolMap := make(map[string]Tool, len(cfg.Tools))
	for _, t := range cfg.Tools {
		if t == nil {
			continue
		}
		name := t.Declaration().Name
		if name == "" {
			continue
		}
		toolMap[name] = t
	}

	mode := cfg.Mode
	if mode == "" {
		mode = ExecParallel
	}

	return &toolExecutor{
		tools:          toolMap,
		validator:      newSchemaValidator(),
		mode:           mode,
		maxParallel:    cfg.MaxParallel,
		toolTimeout:    cfg.ToolTimeout,
		traceConfig:    cfg.TraceConfig,
		beforeToolCall: cfg.BeforeToolCall,
		afterToolCall:  cfg.AfterToolCall,
		emitFn:         cfg.Emit,
	}
}

// emit 串行派发单个生命周期事件；若上层未注入 emitFn 则直接放行，监听器首次失败后短路后续派发。
func (e *toolExecutor) emit(ev AgentEvent) error {
	if e.emitFn == nil {
		return nil
	}
	e.emitMu.Lock()
	defer e.emitMu.Unlock()
	if e.emitErr != nil {
		return e.emitErr
	}
	if err := e.emitFn(ev); err != nil {
		e.emitErr = err
		return err
	}
	return nil
}

// toolFailure 构造一个标准错误工具结果。
func toolFailure(text string) ToolResult {
	return ToolResult{IsError: true, Content: []ai.Content{ai.TextContent{Text: text}}}
}

// callWithRecover 在工具边界内执行回调，将意外 panic 统一转为普通 error。
func callWithRecover[T any](fn func() (T, error)) (val T, err error) {
	defer func() {
		if r := recover(); r != nil {
			var zero T
			val = zero
			err = panicCause(r)
		}
	}()
	return fn()
}

// prepareToolCall 执行五步管道的准备阶段（工具查找、参数预处理、Schema 校验与 BeforeToolCall 拦截）。
func (e *toolExecutor) prepareToolCall(ctx context.Context, raw ai.ToolCall) preparedToolCall {
	toolFailure := func(text string, isTerminate bool) *ToolResult {
		return &ToolResult{Content: []ai.Content{ai.TextContent{Text: text}}, IsError: true, Terminate: isTerminate}
	}
	tool, ok := e.tools[raw.Name]
	if !ok || tool == nil {
		return preparedToolCall{rawCall: raw, errResult: toolFailure(fmt.Sprintf("unknown tool %q", raw.Name), false)}
	}
	if raw.ArgumentsError != "" {
		return preparedToolCall{rawCall: raw, errResult: toolFailure(raw.ArgumentsError, false)}
	}
	args := slices.Clone(raw.Arguments)
	if argumentPreparer, ok := tool.(ArgumentPreparer); ok {
		nextargs, err := callWithRecover(func() (json.RawMessage, error) {
			return argumentPreparer.PrepareArguments(args)
		})
		if err != nil {
			return preparedToolCall{rawCall: raw, errResult: toolFailure(err.Error(), false)}
		}
		args = nextargs
	}
	if err := e.validator.validate(tool, args); err != nil {
		return preparedToolCall{rawCall: raw, errResult: toolFailure(err.Error(), false)}
	}
	toolCall := ToolCall{ID: raw.ID, Name: raw.Name, Arguments: args}
	if e.beforeToolCall != nil {
		d, err := callWithRecover(func() (ToolCallDecision, error) {
			return e.beforeToolCall(ctx, toolCall)
		})
		if err != nil || d.Block {
			if d.Reason != "" {
				return preparedToolCall{rawCall: raw, errResult: toolFailure(d.Reason, d.Terminate), blocked: true}
			}
			if err != nil {
				return preparedToolCall{rawCall: raw, errResult: toolFailure(err.Error(), d.Terminate), blocked: true}
			}
			return preparedToolCall{rawCall: raw, errResult: toolFailure("tool call blocked", d.Terminate), blocked: true}
		}
	}
	return preparedToolCall{rawCall: raw, tool: tool, call: toolCall}
}

// executePrepared 执行五步管道的 Tool.Execute 阶段，并守住超时、onUpdate 关门、调用协程派发与 panic recover 边界。
func (e *toolExecutor) executePrepared(ctx context.Context, p preparedToolCall) (finalRes ToolResult, finalDur time.Duration, finalErr error) {
	if p.errResult != nil {
		return *p.errResult, 0, nil
	}
	capture, maxBytes := e.traceConfig.ShouldCaptureContent()
	toolAttrs := []attribute.KeyValue{
		attribute.String("cozeloop.span_type", toolSpanType(p.rawCall.Name)),
		attribute.String("gen_ai.operation.name", "execute_tool"),
		attribute.String("gen_ai.tool.name", p.rawCall.Name),
		attribute.String("gen_ai.tool.call.id", p.rawCall.ID),
		attribute.Int("magent.tool.args_bytes", len(p.call.Arguments)),
	}
	if capture && len(p.call.Arguments) > 0 {
		clippedArgs := ClipTraceText(string(p.call.Arguments), maxBytes)
		toolAttrs = append(toolAttrs,
			attribute.String("cozeloop.input", clippedArgs),
			attribute.String("gen_ai.tool.call.arguments", clippedArgs),
		)
	}
	spanCtx, toolSpan := agentTracer().Start(ctx, "execute_tool "+p.rawCall.Name,
		trace.WithSpanKind(trace.SpanKindInternal),
		trace.WithAttributes(toolAttrs...),
	)
	defer func() {
		resText := extractContentText(finalRes.Content)
		endAttrs := []attribute.KeyValue{
			attribute.Bool("magent.tool.is_error", finalRes.IsError),
			attribute.Int("magent.tool.result_bytes", len(resText)),
		}
		if ref := extractOffloadRef(resText); ref != "" {
			endAttrs = append(endAttrs,
				attribute.Bool("magent.offload.triggered", true),
				attribute.String("magent.offload.ref", ref),
			)
		}
		if capture && resText != "" {
			clippedOut := ClipTraceText(resText, maxBytes)
			endAttrs = append(endAttrs,
				attribute.String("cozeloop.output", clippedOut),
				attribute.String("gen_ai.tool.call.result", clippedOut),
			)
		}
		toolSpan.SetAttributes(endAttrs...)
		if finalErr != nil {
			toolSpan.RecordError(finalErr)
			toolSpan.SetStatus(codes.Error, finalErr.Error())
		} else if finalRes.IsError {
			toolSpan.SetStatus(codes.Error, ClipTraceText(resText, 256))
		} else {
			toolSpan.SetStatus(codes.Ok, "")
		}
		toolSpan.End()
	}()

	start := time.Now()
	execCtx, cancel := context.WithCancel(spanCtx)
	defer cancel()
	updates := make(chan PartialResult)
	finished := make(chan struct{})
	done := make(chan ToolResult, 1)
	go func() {
		defer close(finished)
		res := ToolResult{}
		defer func() {
			if r := recover(); r != nil {
				res = ToolResult{IsError: true, Content: []ai.Content{ai.TextContent{Text: panicCause(r).Error()}}}
			}
			done <- res
		}()
		var err error
		res, err = p.tool.Execute(execCtx, p.call, func(pr PartialResult) {
			select {
			case <-finished:
				return
			case <-execCtx.Done():
				return
			default:
			}
			select {
			case updates <- pr:
			case <-finished:
				return
			case <-execCtx.Done():
				return
			}
		})
		if err != nil {
			res.IsError = true
			if len(res.Content) == 0 {
				res.Content = []ai.Content{ai.TextContent{Text: err.Error()}}
			}
		}
	}()

	var timer <-chan time.Time
	if e.toolTimeout > 0 {
		t := time.NewTimer(e.toolTimeout)
		defer t.Stop()
		timer = t.C
	}

	for {
		select {
		case partial := <-updates:
			err := e.emit(ToolExecutionUpdate{ToolCallID: p.rawCall.ID, Partial: partial})
			if err != nil {
				cancel()
				<-finished
				return ToolResult{}, time.Since(start), err
			}
		case r := <-done:
			return r, time.Since(start), nil
		case <-timer:
			cancel()
			return ToolResult{
				IsError: true,
				Content: []ai.Content{ai.TextContent{Text: fmt.Sprintf("tool %q timed out after %s", p.rawCall.Name, e.toolTimeout)}},
			}, time.Since(start), nil
		case <-finished:
			select {
			case r := <-done:
				return r, time.Since(start), nil
			default:
				return ToolResult{IsError: true, Content: []ai.Content{ai.TextContent{Text: fmt.Sprintf("tool %q finished without result", p.rawCall.Name)}}}, time.Since(start), nil
			}
		}
	}
}

// finalizeToolCall 执行五步管道的 AfterToolCall 整体替换并组装模型层 *ai.ToolResultMessage。
func (e *toolExecutor) finalizeToolCall(ctx context.Context, p preparedToolCall, res ToolResult, duration time.Duration) (ToolResult, *ai.ToolResultMessage) {
	current := res
	if p.errResult == nil && e.afterToolCall != nil {
		next, err := callWithRecover(func() (ToolResult, error) {
			return e.afterToolCall(ctx, p.call, current)
		})
		if err != nil {
			current.IsError = true
			current.Content = []ai.Content{ai.TextContent{Text: err.Error()}}
		} else {
			current = next
		}
	}
	return buildToolResultMessage(p.rawCall, current, duration)
}

// buildToolResultMessage 将内存态 ToolResult 转换为模型层 *ai.ToolResultMessage，并兜住 Details 序列化错误或 panic。
func buildToolResultMessage(raw ai.ToolCall, res ToolResult, duration time.Duration) (ToolResult, *ai.ToolResultMessage) {
	current := res
	var details json.RawMessage
	if res.Details != nil {
		bytes, err := callWithRecover(func() ([]byte, error) {
			return json.Marshal(res.Details)
		})
		if err != nil {
			current.IsError = true
			current.Content = []ai.Content{ai.TextContent{Text: err.Error()}}
			current.Details = nil
		} else {
			details = json.RawMessage(bytes)
		}
	}
	message := &ai.ToolResultMessage{
		ToolCallID: raw.ID,
		ToolName:   raw.Name,
		Content:    current.Content,
		Details:    details,
		Usage:      current.Usage,
		IsError:    current.IsError,
		Timestamp:  time.Now(),
		Duration:   duration,
	}
	return current, message
}

// executeSingle 按顺序运行单个 ai.ToolCall 的完整五步管道并派发 Start / Update* / End 生命周期事件。
func (e *toolExecutor) executeSingle(ctx context.Context, raw ai.ToolCall) (ToolResult, *ai.ToolResultMessage, error) {
	p := e.prepareToolCall(ctx, raw)
	if !p.blocked {
		start := ToolExecutionStart{ToolCallID: raw.ID, ToolName: raw.Name, Arguments: raw.Arguments}
		if err := e.emit(start); err != nil {
			return ToolResult{IsError: true, Content: []ai.Content{ai.TextContent{Text: err.Error()}}}, nil, err
		}
	}
	res, duration, err := e.executePrepared(ctx, p)
	if err != nil {
		return res, nil, err
	}
	res, msg := e.finalizeToolCall(ctx, p, res, duration)
	if !p.blocked {
		if err := e.emit(ToolExecutionEnd{ToolCallID: raw.ID, ToolName: raw.Name, Result: res}); err != nil {
			res.IsError = true
			res.Content = []ai.Content{ai.TextContent{Text: err.Error()}}
			return res, nil, err
		}
	}
	return res, msg, nil
}
