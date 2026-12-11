package agent

import (
	"context"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// toolBatchItem 保存批内单次工具调用的内存态 ToolResult 与模型层 *ai.ToolResultMessage。
type toolBatchItem struct {
	Result  ToolResult
	Message *ai.ToolResultMessage
}

// toolBatchResult 保存整批工具调度的有序结果及是否全批终止（AllTerminated）的判定。
type toolBatchResult struct {
	Items         []toolBatchItem
	AllTerminated bool
}

// shouldRunSequential 判断当前批次是否必须按串行模式执行。
func (e *toolExecutor) shouldRunSequential(calls []ai.ToolCall) bool {
	if e.mode == ExecSequential || len(calls) <= 1 {
		return true
	}
	for _, raw := range calls {
		if tool, ok := e.tools[raw.Name]; ok {
			if _, ok := tool.(SequentialTool); ok {
				if tool.(SequentialTool).Sequential() {
					return true
				}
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
	items := make([]toolBatchItem, 0, len(calls))
	allTerminate := len(calls) > 0
	for _, raw := range calls {
		res, msg, err := e.executeSingle(ctx, raw)
		if err != nil {
			return toolBatchResult{}, err
		}
		items = append(items, toolBatchItem{Result: res, Message: msg})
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
	items := make([]toolBatchItem, len(calls))
	allTerminate := len(calls) > 0
	for i := range calls {
		res, msg := e.finalizeToolCall(ctx, prepared[i], execResults[i], execDurations[i])
		err := e.emit(ToolExecutionEnd{ToolCallID: calls[i].ID, ToolName: calls[i].Name, Result: res})
		if err != nil {
			return toolBatchResult{}, err
		}
		items[i] = toolBatchItem{Result: res, Message: msg}
		allTerminate = allTerminate && res.Terminate
	}
	return toolBatchResult{Items: items, AllTerminated: allTerminate}, nil
}
