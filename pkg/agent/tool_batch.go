package agent

import (
	"context"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// toolOutcome 保存批内单次工具调用的内存态 ToolResult 与模型层 *ai.ToolResultMessage。
type toolOutcome struct {
	Result  ToolResult
	Message *ai.ToolResultMessage
}

// toolBatchFunc 定义无状态 Run 主循环依赖的批执行契约。
type toolBatchFunc func(ctx context.Context, tools []Tool, calls []ai.ToolCall, mode ToolExecutionMode,
	before func(context.Context, ToolCall) (ToolCallDecision, error),
	after func(context.Context, ToolCall, ToolResult) (ToolResult, error),
	emit func(AgentEvent) error) ([]toolOutcome, error)

// toolBatchResult 保存整批工具调度的有序结果及是否全批终止（AllTerminated）的判定。
type toolBatchResult struct {
	Items         []toolOutcome
	AllTerminated bool
}

// batchConfig 封装批执行所需的全部配置，供主循环透传并发度与工具超时。
type batchConfig struct {
	Tools          []Tool
	Mode           ToolExecutionMode
	MaxParallel    int
	ToolTimeout    time.Duration
	BeforeToolCall func(context.Context, ToolCall) (ToolCallDecision, error)
	AfterToolCall  func(context.Context, ToolCall, ToolResult) (ToolResult, error)
	Emit           func(AgentEvent) error
}

// runToolBatch 保留原有签名，兼容包内测试与旧调用。
func runToolBatch(ctx context.Context, tools []Tool, calls []ai.ToolCall, mode ToolExecutionMode,
	before func(context.Context, ToolCall) (ToolCallDecision, error),
	after func(context.Context, ToolCall, ToolResult) (ToolResult, error),
	emit func(AgentEvent) error) ([]toolOutcome, error) {
	return runToolBatchConfig(ctx, calls, batchConfig{
		Tools: tools, Mode: mode, BeforeToolCall: before, AfterToolCall: after, Emit: emit,
	})
}

// runToolBatchConfig 按执行模式调度批内工具调用，并在收尾阶段按原序派发 ToolResultMessage 生命周期事件。
func runToolBatchConfig(ctx context.Context, calls []ai.ToolCall, cfg batchConfig) ([]toolOutcome, error) {
	exec := newToolExecutor(toolExecutorConfig{
		Tools:          cfg.Tools,
		Mode:           cfg.Mode,
		MaxParallel:    cfg.MaxParallel,
		ToolTimeout:    cfg.ToolTimeout,
		BeforeToolCall: cfg.BeforeToolCall,
		AfterToolCall:  cfg.AfterToolCall,
		Emit:           cfg.Emit,
	})
	batch, err := exec.executeBatch(ctx, calls)
	if err != nil {
		return nil, err
	}
	if err := emitToolMessages(batch.Items, cfg.Emit); err != nil {
		return nil, err
	}
	return batch.Items, nil
}

// truncatedToolBatch 为被长度截断而未执行的工具调用生成错误占位结果并派发对应事件。
func truncatedToolBatch(calls []ai.ToolCall, emit func(AgentEvent) error) ([]toolOutcome, error) {
	outcomes := make([]toolOutcome, 0, len(calls))
	for _, call := range calls {
		started := time.Now()
		if err := emit(ToolExecutionStart{ToolCallID: call.ID, ToolName: call.Name, Arguments: call.Arguments}); err != nil {
			return nil, err
		}
		r := ToolResult{
			IsError: true,
			Content: []ai.Content{ai.TextContent{Text: "响应被截断（stopReason = length），该工具调用未执行。"}},
		}
		m := &ai.ToolResultMessage{
			ToolCallID: call.ID,
			ToolName:   call.Name,
			Content:    r.Content,
			IsError:    true,
			Timestamp:  started,
			Duration:   time.Since(started),
		}
		if err := emit(ToolExecutionEnd{ToolCallID: call.ID, ToolName: call.Name, Result: r}); err != nil {
			return nil, err
		}
		outcomes = append(outcomes, toolOutcome{Result: r, Message: m})
	}
	if err := emitToolMessages(outcomes, emit); err != nil {
		return nil, err
	}
	return outcomes, nil
}

func emitToolMessages(outcomes []toolOutcome, emit func(AgentEvent) error) error {
	if emit == nil {
		return nil
	}
	for _, outcome := range outcomes {
		m := WrapMessage(outcome.Message)
		if err := emit(MessageStart{Message: m}); err != nil {
			return err
		}
		if err := emit(MessageEnd{Message: m}); err != nil {
			return err
		}
	}
	return nil
}

// shouldRunSequential 判断当前批次是否必须按串行模式执行。
func (e *toolExecutor) shouldRunSequential(calls []ai.ToolCall) bool {
	if e.mode == ExecSequential || len(calls) <= 1 {
		return true
	}
	for _, raw := range calls {
		if tool, ok := e.tools[raw.Name]; ok {
			if seq, ok := tool.(SequentialTool); ok && seq.Sequential() {
				return true
			}
		}
	}
	return false
}

// executeBatch 按执行模式与 SequentialTool 退化规则调度整批工具调用，保证输出与事件严格按原序产出。
func (e *toolExecutor) executeBatch(ctx context.Context, calls []ai.ToolCall) (toolBatchResult, error) {
	if len(calls) == 0 {
		return toolBatchResult{}, nil
	}
	if e.shouldRunSequential(calls) {
		return e.executeBatchSequential(ctx, calls)
	}
	return e.executeBatchParallel(ctx, calls)
}

// executeBatchSequential 按原始顺序逐个执行批内工具调用。
func (e *toolExecutor) executeBatchSequential(ctx context.Context, calls []ai.ToolCall) (toolBatchResult, error) {
	items := make([]toolOutcome, 0, len(calls))
	allTerminate := len(calls) > 0
	for _, raw := range calls {
		res, msg, err := e.executeSingle(ctx, raw)
		if err != nil {
			return toolBatchResult{}, err
		}
		items = append(items, toolOutcome{Result: res, Message: msg})
		allTerminate = allTerminate && res.Terminate
	}
	return toolBatchResult{Items: items, AllTerminated: allTerminate}, nil
}

// executeBatchParallel 通过三阶段并发调度执行批内工具，同时守住并发度上限、兄弟取消与严格原序收尾。
func (e *toolExecutor) executeBatchParallel(ctx context.Context, calls []ai.ToolCall) (toolBatchResult, error) {
	prepared := make([]preparedToolCall, len(calls))
	for i, raw := range calls {
		err := e.emit(ToolExecutionStart{ToolCallID: raw.ID, ToolName: raw.Name, Arguments: raw.Arguments})
		if err != nil {
			return toolBatchResult{}, err
		}
		prepared[i] = e.prepareToolCall(ctx, raw)
	}
	batchCtx, cancelBatch := context.WithCancel(ctx)
	defer cancelBatch()
	execResults := make([]ToolResult, len(calls))
	execDurations := make([]time.Duration, len(calls))
	var sem chan struct{}
	if e.maxParallel > 0 {
		sem = make(chan struct{}, e.maxParallel)
	}
	wg := sync.WaitGroup{}
	wg.Add(len(prepared))
	once := sync.Once{}
	var emitErr error
	for i := range prepared {
		go func(i int) {
			defer wg.Done()
			if sem != nil {
				sem <- struct{}{}
				defer func() {
					<-sem
				}()
			}
			res, duration, err := e.executePrepared(batchCtx, prepared[i])
			if err != nil {
				once.Do(func() {
					emitErr = err
					cancelBatch()
				})
			} else {
				execResults[i] = res
				execDurations[i] = duration
			}
		}(i)
	}
	wg.Wait()
	if emitErr != nil {
		return toolBatchResult{}, emitErr
	}
	items := make([]toolOutcome, len(calls))
	allTerminate := len(calls) > 0
	for i := range calls {
		res, msg := e.finalizeToolCall(ctx, prepared[i], execResults[i], execDurations[i])
		err := e.emit(ToolExecutionEnd{ToolCallID: calls[i].ID, ToolName: calls[i].Name, Result: res})
		if err != nil {
			return toolBatchResult{}, err
		}
		items[i] = toolOutcome{Result: res, Message: msg}
		allTerminate = allTerminate && res.Terminate
	}
	return toolBatchResult{Items: items, AllTerminated: allTerminate}, nil
}
