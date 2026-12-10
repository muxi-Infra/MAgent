package agent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type runInit struct {
	system        ai.SystemState
	baseMsgs      []AgentMessage
	initialMsgs   []AgentMessage
	tools         []Tool
	model         *ai.Model
	thinkingLevel ai.ThinkingLevel
}

type runTracker struct {
	added []AgentMessage
}

func (a *Agent) executeRun(ctx context.Context, run *agentRun, init runInit) {
	tracker := &runTracker{}

	var runErr error
	defer func() {
		if p := recover(); p != nil {
			slog.ErrorContext(ctx, "agent: run loop panicked", "panic", p, "stack", string(debug.Stack()))
			panicErr := fmt.Errorf("agent: panic: %v", p)
			runErr = &RunError{Kind: RunErrorHook, Message: "unexpected panic during run", Cause: panicErr}

			a.mu.Lock()
			modelSnap := cloneModelPtr(a.state.Model)
			a.mu.Unlock()

			// Schema 规定：发生 panic 时合成一条 stopReason: error 的 assistant 消息并补发收尾事件。
			assistant := &ai.AssistantMessage{
				StopReason:   ai.StopReasonError,
				ErrorMessage: panicErr.Error(),
				Timestamp:    time.Now(),
			}
			if modelSnap != nil {
				assistant.API = modelSnap.API
				assistant.Provider = modelSnap.Provider
				assistant.Model = modelSnap.ID
			}
			msg := StandardMessage{Message: assistant}
			_ = a.emitAndAppendMessage(ctx, tracker, msg)
			_ = a.emit(ctx, TurnEnd{TurnIndex: 0, Message: assistant})
		}

		// 确保 agent_end 发出且全部监听器完成后，才将 IsStreaming 置为 false。
		if endErr := a.emit(ctx, AgentEnd{Messages: slices.Clone(tracker.added)}); endErr != nil && runErr == nil {
			runErr = endErr
		}

		a.mu.Lock()
		a.state.IsStreaming = false
		a.state.StreamingMessage = nil
		a.state.PendingToolCalls = nil
		a.active = nil
		a.lastErr = runErr
		run.err = runErr
		a.mu.Unlock()

		run.cancel()
		close(run.done)
	}()

	if err := a.emit(ctx, AgentStart{}); err != nil {
		runErr = err
		return
	}

	for _, m := range init.initialMsgs {
		if err := a.emitAndAppendMessage(ctx, tracker, m); err != nil {
			runErr = err
			return
		}
	}

	runErr = a.runLoop(ctx, tracker)
}

func (a *Agent) emitAndAppendMessage(ctx context.Context, tracker *runTracker, m AgentMessage) error {
	if err := a.emit(ctx, MessageStart{Message: m}); err != nil {
		return err
	}
	tracker.added = append(tracker.added, m)
	return a.emit(ctx, MessageEnd{Message: m})
}

func (a *Agent) finishTurnAndEmit(
	ctx context.Context,
	turn int,
	assistant *ai.AssistantMessage,
	toolResults []*ai.ToolResultMessage,
	resultsForHook []ToolResult,
) (TurnDecision, error) {
	var decision TurnDecision
	if a.cfg.FinishTurn != nil {
		var hookErr error
		decision, hookErr = a.cfg.FinishTurn(ctx, TurnSnapshot{
			TurnIndex:   turn,
			Message:     assistant,
			ToolResults: resultsForHook,
		})
		if hookErr != nil {
			return TurnDecision{}, &RunError{Kind: RunErrorHook, Message: "finishTurn hook failed", Cause: hookErr}
		}
	}

	if err := a.emit(ctx, TurnEnd{
		TurnIndex:   turn,
		Message:     assistant,
		ToolResults: toolResults,
	}); err != nil {
		return TurnDecision{}, err
	}
	return decision, nil
}

func (a *Agent) runLoop(ctx context.Context, tracker *runTracker) error {
	for turn := 0; ; turn++ {
		if err := ctx.Err(); err != nil {
			return &RunError{Kind: RunErrorAborted, Message: "run aborted", Cause: err}
		}
		if err := a.emit(ctx, TurnStart{TurnIndex: turn}); err != nil {
			return err
		}

		reqModel, reqCtx, reqOpts, toolsSnap, err := a.prepareModelRequest(ctx)
		if err != nil {
			return err
		}

		assistant, streamErr := a.streamTurn(ctx, reqModel, reqCtx, reqOpts)
		if streamErr != nil {
			if assistant != nil {
				msg := StandardMessage{Message: assistant}
				tracker.added = append(tracker.added, msg)
				if endErr := a.emit(ctx, MessageEnd{Message: msg}); endErr != nil {
					return endErr
				}
			}
			// Schema 规定：error / aborted 路径硬退出，不执行工具，FinishTurn 与 TurnEnd 的 toolResults 为空。
			if _, endErr := a.finishTurnAndEmit(ctx, turn, assistant, nil, nil); endErr != nil {
				return endErr
			}
			return streamErr
		}

		msg := StandardMessage{Message: assistant}
		tracker.added = append(tracker.added, msg)
		if err := a.emit(ctx, MessageEnd{Message: msg}); err != nil {
			return err
		}

		// 若流未返回 error 但消息 StopReason 为 error / aborted，同样按规范硬退出且不执行工具。
		if assistant.StopReason == ai.StopReasonError || assistant.StopReason == ai.StopReasonAborted {
			if _, endErr := a.finishTurnAndEmit(ctx, turn, assistant, nil, nil); endErr != nil {
				return endErr
			}
			kind := RunErrorModel
			if assistant.StopReason == ai.StopReasonAborted {
				kind = RunErrorAborted
			}
			errMsg := assistant.ErrorMessage
			if errMsg == "" {
				errMsg = fmt.Sprintf("model stopped with reason %q", assistant.StopReason)
			}
			return &RunError{Kind: kind, Message: errMsg}
		}

		calls := toolCallsOf(assistant)
		var (
			toolResults    []*ai.ToolResultMessage
			resultsForHook []ToolResult
			moreToolCalls  bool
		)
		if len(calls) > 0 {
			var outcomes []toolOutcome
			var batchErr error
			outcomes, moreToolCalls, batchErr = a.resolveBatch(ctx, toolsSnap, assistant, calls)
			if batchErr != nil {
				return batchErr
			}
			toolResults = make([]*ai.ToolResultMessage, 0, len(calls))
			resultsForHook = make([]ToolResult, 0, len(calls))
			for i, call := range calls {
				resMsg := toolResultMessage(ctx, call, outcomes[i].result)
				toolResults = append(toolResults, resMsg)
				resultsForHook = append(resultsForHook, outcomes[i].result)
			}
		}

		// stopReason == length 时不将错误工具结果作为正常工具消息继续上下文，仅保留在 TurnEnd 供观测。
		if assistant.StopReason != ai.StopReasonLength {
			for _, resMsg := range toolResults {
				if err := a.emitAndAppendMessage(ctx, tracker, StandardMessage{Message: resMsg}); err != nil {
					return err
				}
			}
		}

		decision, err := a.finishTurnAndEmit(ctx, turn, assistant, toolResults, resultsForHook)
		if err != nil {
			return err
		}

		if decision.Action == TurnActionEnd {
			return nil
		}
		if !moreToolCalls && decision.Action != TurnActionContinue {
			return nil
		}

		if a.cfg.PrepareNextTurn != nil {
			nextSnap, hookErr := a.cfg.PrepareNextTurn(ctx, TurnSnapshot{
				TurnIndex:   turn,
				Message:     assistant,
				ToolResults: resultsForHook,
			})
			if hookErr != nil {
				return &RunError{Kind: RunErrorHook, Message: "prepareNextTurn hook failed", Cause: hookErr}
			}
			if err := a.applyNextTurn(ctx, tracker, nextSnap); err != nil {
				return err
			}
		}
	}
}

func (a *Agent) applyNextTurn(ctx context.Context, tracker *runTracker, next NextTurnSnapshot) error {
	if next.Context != nil || next.Model != nil || next.ThinkingLevel != nil {
		a.mu.Lock()
		if next.Context != nil {
			a.state.System = cloneSystemState(next.Context.System)
			a.state.Tools = slices.Clone(next.Context.Tools)
			a.state.Messages = slices.Clone(next.Context.Messages)
		}
		if next.Model != nil {
			a.state.Model = cloneModelPtr(next.Model)
		}
		if next.ThinkingLevel != nil {
			a.state.ThinkingLevel = *next.ThinkingLevel
		}
		a.mu.Unlock()
	}

	for _, m := range next.Messages {
		if m == nil {
			continue
		}
		if err := a.emitAndAppendMessage(ctx, tracker, m); err != nil {
			return err
		}
	}
	return nil
}

func (a *Agent) prepareModelRequest(ctx context.Context) (*ai.Model, ai.RequestContext, ai.StreamOptions, []Tool, error) {
	a.mu.Lock()
	agentMsgs := slices.Clone(a.state.Messages)
	sys := cloneSystemState(a.state.System)
	toolsSnap := slices.Clone(a.state.Tools)
	modelSnap := cloneModelPtr(a.state.Model)
	thinking := a.state.ThinkingLevel
	a.mu.Unlock()

	if a.cfg.TransformContext != nil {
		var err error
		agentMsgs, err = a.cfg.TransformContext(ctx, agentMsgs)
		if err != nil {
			return nil, ai.RequestContext{}, ai.StreamOptions{}, nil, &RunError{
				Kind:    RunErrorTransform,
				Message: "transformContext failed",
				Cause:   err,
			}
		}
	}

	var llmMsgs []ai.Message
	if a.cfg.ConvertToLlm != nil {
		llmMsgs = a.cfg.ConvertToLlm(agentMsgs)
	} else {
		llmMsgs = defaultConvertToLlm(agentMsgs)
	}

	decls := make([]ai.Tool, 0, len(toolsSnap))
	for _, t := range toolsSnap {
		if t != nil {
			decls = append(decls, t.Declaration())
		}
	}
	sys.Tools = decls
	reqCtx := ai.NormalizeContext(sys, llmMsgs)

	defaults := a.cfg.StreamDefaults
	snap := RequestSnapshot{
		Model:          modelSnap,
		ThinkingLevel:  thinking,
		Temperature:    defaults.Temperature,
		MaxTokens:      defaults.MaxTokens,
		CacheRetention: defaults.CacheRetention,
		SamplingParams: maps.Clone(defaults.SamplingParams),
	}
	if a.cfg.PrepareRequest != nil {
		var err error
		snap, err = a.cfg.PrepareRequest(ctx, snap)
		if err != nil {
			return nil, ai.RequestContext{}, ai.StreamOptions{}, nil, &RunError{
				Kind:    RunErrorHook,
				Message: "prepareRequest hook failed",
				Cause:   err,
			}
		}
	}
	if snap.Model == nil {
		return nil, ai.RequestContext{}, ai.StreamOptions{}, nil, &RunError{
			Kind:    RunErrorModel,
			Message: "model is nil after prepareRequest",
		}
	}

	apiKey := defaults.APIKey
	if a.cfg.GetAPIKey != nil {
		resolved, err := a.cfg.GetAPIKey(ctx, snap.Model.Provider)
		if err != nil {
			return nil, ai.RequestContext{}, ai.StreamOptions{}, nil, &RunError{
				Kind:    RunErrorHook,
				Message: "getAPIKey failed",
				Cause:   err,
			}
		}
		if resolved != "" {
			apiKey = resolved
		}
	}

	opts := ai.StreamOptions{
		Ctx:                   ctx,
		APIKey:                apiKey,
		SessionID:             defaults.SessionID,
		ThinkingLevel:         snap.ThinkingLevel,
		ThinkingBudgets:       maps.Clone(defaults.ThinkingBudgets),
		Temperature:           snap.Temperature,
		MaxTokens:             snap.MaxTokens,
		Transport:             defaults.Transport,
		CacheRetention:        snap.CacheRetention,
		SamplingParams:        maps.Clone(snap.SamplingParams),
		MaxRetryDelayMs:       defaults.MaxRetryDelayMs,
		MaxTransportRetries:   defaults.MaxTransportRetries,
		Identity:              defaults.Identity,
		OnPayload:             defaults.OnPayload,
		OnResponse:            defaults.OnResponse,
		OnProviderStreamEvent: defaults.OnProviderStreamEvent,
	}
	return snap.Model, reqCtx, opts, toolsSnap, nil
}

// defaultConvertToLlm 将标准消息解包为 ai.Message，并按契约过滤 error / aborted / length 助手消息及其配对工具结果。
func defaultConvertToLlm(msgs []AgentMessage) []ai.Message {
	droppedCallIDs := make(map[string]struct{})
	out := make([]ai.Message, 0, len(msgs))
	for _, m := range msgs {
		std, ok := m.(StandardMessage)
		if !ok || std.Message == nil {
			continue
		}
		switch msg := std.Message.(type) {
		case *ai.AssistantMessage:
			if msg.StopReason == ai.StopReasonError || msg.StopReason == ai.StopReasonAborted || msg.StopReason == ai.StopReasonLength {
				for _, tc := range toolCallsOf(msg) {
					droppedCallIDs[tc.ID] = struct{}{}
				}
				continue
			}
			out = append(out, msg)
		case *ai.ToolResultMessage:
			if _, dropped := droppedCallIDs[msg.ToolCallID]; dropped {
				continue
			}
			out = append(out, msg)
		default:
			out = append(out, msg)
		}
	}
	return out
}

func (a *Agent) streamTurn(
	ctx context.Context,
	model *ai.Model,
	reqCtx ai.RequestContext,
	opts ai.StreamOptions,
) (*ai.AssistantMessage, error) {
	placeholder := &ai.AssistantMessage{
		API:      model.API,
		Provider: model.Provider,
		Model:    model.ID,
	}
	if err := a.emit(ctx, MessageStart{Message: StandardMessage{Message: placeholder}}); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return failAssistant(placeholder, err), &RunError{Kind: RunErrorAborted, Message: "run aborted", Cause: err}
	}

	stream := a.cfg.StreamFn(model, reqCtx, opts)
	if stream == nil {
		err := errors.New("agent: streamFn returned nil stream")
		return failAssistant(placeholder, err), &RunError{Kind: RunErrorModel, Message: err.Error(), Cause: err}
	}
	defer stream.Close()

	acc := newPartialAssistantAccumulator(model)
	var final, partial *ai.AssistantMessage

	for {
		ev, ok := stream.Next()
		if !ok {
			break
		}
		switch e := ev.(type) {
		case ai.StreamDoneEvent:
			final = e.Message
		case ai.StreamErrorEvent:
			partial = e.Partial
		default:
			if updated := acc.apply(ev); updated != nil {
				if err := a.emit(ctx, MessageUpdate{Partial: updated}); err != nil {
					return nil, err
				}
			}
		}
	}

	resMsg, streamErr := stream.Result()
	if streamErr != nil {
		if resMsg != nil {
			partial = resMsg
		} else if partial == nil {
			partial = acc.snapshot()
		}
		msg := failAssistant(partial, streamErr)
		kind := RunErrorModel
		if errors.Is(streamErr, context.Canceled) || errors.Is(streamErr, context.DeadlineExceeded) {
			kind = RunErrorAborted
		}
		return msg, &RunError{Kind: kind, Message: streamErr.Error(), Cause: streamErr}
	}

	if final == nil {
		final = resMsg
	}
	if final == nil {
		err := ctx.Err()
		kind := RunErrorAborted
		if err == nil {
			err = ai.ErrIncompleteStream
			kind = RunErrorModel
		}
		return failAssistant(acc.snapshot(), err), &RunError{Kind: kind, Message: err.Error(), Cause: err}
	}
	return final, nil
}

func failAssistant(base *ai.AssistantMessage, err error) *ai.AssistantMessage {
	msg := cloneAssistantPtr(base)
	if msg == nil {
		msg = &ai.AssistantMessage{}
	}
	msg.StopReason = ai.StopReasonError
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		msg.StopReason = ai.StopReasonAborted
	}
	if err != nil {
		msg.ErrorMessage = err.Error()
	}
	if msg.Timestamp.IsZero() {
		msg.Timestamp = time.Now()
	}
	return msg
}

// partialAssistantAccumulator 将模型层碎片事件实时累积为完整的 AssistantMessage 快照。
type partialAssistantAccumulator struct {
	msg        ai.AssistantMessage
	textIdx    map[int]int
	thinkIdx   map[int]int
	toolIdx    map[int]int
	toolRawBuf map[int]*strings.Builder
}

func newPartialAssistantAccumulator(model *ai.Model) *partialAssistantAccumulator {
	var msg ai.AssistantMessage
	if model != nil {
		msg.API = model.API
		msg.Provider = model.Provider
		msg.Model = model.ID
	}
	return &partialAssistantAccumulator{
		msg:        msg,
		textIdx:    make(map[int]int),
		thinkIdx:   make(map[int]int),
		toolIdx:    make(map[int]int),
		toolRawBuf: make(map[int]*strings.Builder),
	}
}

func (p *partialAssistantAccumulator) apply(ev ai.AssistantMessageEvent) *ai.AssistantMessage {
	switch e := ev.(type) {
	case ai.StreamStartEvent:
		return p.snapshot()
	case ai.TextStartEvent:
		p.textIdx[e.Index] = len(p.msg.Content)
		p.msg.Content = append(p.msg.Content, ai.TextContent{})
	case ai.TextDeltaEvent:
		pos := p.ensureTextSlot(e.Index)
		tc := p.msg.Content[pos].(ai.TextContent)
		tc.Text += e.Delta
		p.msg.Content[pos] = tc
	case ai.TextEndEvent:
		if pos, ok := p.textIdx[e.Index]; ok && e.Content != "" {
			tc := p.msg.Content[pos].(ai.TextContent)
			tc.Text = e.Content
			p.msg.Content[pos] = tc
		}
	case ai.ThinkingStartEvent:
		p.thinkIdx[e.Index] = len(p.msg.Content)
		p.msg.Content = append(p.msg.Content, ai.ThinkingContent{})
	case ai.ThinkingDeltaEvent:
		pos := p.ensureThinkingSlot(e.Index)
		tc := p.msg.Content[pos].(ai.ThinkingContent)
		tc.Thinking += e.Delta
		p.msg.Content[pos] = tc
	case ai.ThinkingEndEvent:
		if pos, ok := p.thinkIdx[e.Index]; ok && e.Content != "" {
			tc := p.msg.Content[pos].(ai.ThinkingContent)
			tc.Thinking = e.Content
			p.msg.Content[pos] = tc
		}
	case ai.ToolCallStartEvent:
		p.toolIdx[e.Index] = len(p.msg.Content)
		p.msg.Content = append(p.msg.Content, ai.ToolCall{ID: e.ID, Name: e.Name})
		p.toolRawBuf[e.Index] = &strings.Builder{}
	case ai.ToolCallDeltaEvent:
		pos := p.ensureToolSlot(e.Index)
		buf := p.toolRawBuf[e.Index]
		buf.WriteString(e.Delta)
		tc := p.msg.Content[pos].(ai.ToolCall)
		tc.Arguments = json.RawMessage(buf.String())
		p.msg.Content[pos] = tc
	case ai.ToolCallEndEvent:
		if pos, ok := p.toolIdx[e.Index]; ok {
			p.msg.Content[pos] = e.ToolCall
		}
	default:
		return nil
	}
	return p.snapshot()
}

func (p *partialAssistantAccumulator) ensureTextSlot(idx int) int {
	if pos, ok := p.textIdx[idx]; ok {
		return pos
	}
	pos := len(p.msg.Content)
	p.msg.Content = append(p.msg.Content, ai.TextContent{})
	p.textIdx[idx] = pos
	return pos
}

func (p *partialAssistantAccumulator) ensureThinkingSlot(idx int) int {
	if pos, ok := p.thinkIdx[idx]; ok {
		return pos
	}
	pos := len(p.msg.Content)
	p.msg.Content = append(p.msg.Content, ai.ThinkingContent{})
	p.thinkIdx[idx] = pos
	return pos
}

func (p *partialAssistantAccumulator) ensureToolSlot(idx int) int {
	if pos, ok := p.toolIdx[idx]; ok {
		return pos
	}
	pos := len(p.msg.Content)
	p.msg.Content = append(p.msg.Content, ai.ToolCall{})
	p.toolIdx[idx] = pos
	p.toolRawBuf[idx] = &strings.Builder{}
	return pos
}

func (p *partialAssistantAccumulator) snapshot() *ai.AssistantMessage {
	return cloneAssistantPtr(&p.msg)
}

type toolOutcome struct {
	result    ToolResult
	terminate bool
}

type toolPlan struct {
	tool    Tool
	rawCall ai.ToolCall
	call    ToolCall
	err     error
}

func (a *Agent) resolveBatch(
	ctx context.Context,
	tools []Tool,
	assistant *ai.AssistantMessage,
	calls []ai.ToolCall,
) ([]toolOutcome, bool, error) {
	if assistant.StopReason == ai.StopReasonLength {
		outcomes, err := a.emitSyntheticToolErrors(ctx, calls, "agent: model output was truncated by the length limit; tool call not executed")
		return outcomes, false, err
	}

	outcomes, err := a.runBatch(ctx, tools, calls)
	if err != nil {
		return nil, false, err
	}

	allTerminate := len(outcomes) > 0
	for _, o := range outcomes {
		if !o.terminate {
			allTerminate = false
			break
		}
	}
	return outcomes, !allTerminate, nil
}

func (a *Agent) emitSyntheticToolErrors(ctx context.Context, calls []ai.ToolCall, reason string) ([]toolOutcome, error) {
	outcomes := make([]toolOutcome, len(calls))
	for i, call := range calls {
		res := ToolResult{
			Content: []ai.Content{ai.TextContent{Text: reason}},
			IsError: true,
		}
		outcomes[i] = toolOutcome{result: res}
		if err := a.emit(ctx, ToolExecutionStart{
			ToolCallID: call.ID,
			ToolName:   call.Name,
			Arguments:  call.Arguments,
		}); err != nil {
			return nil, err
		}
		if err := a.emit(ctx, ToolExecutionEnd{
			ToolCallID: call.ID,
			ToolName:   call.Name,
			Result:     res,
		}); err != nil {
			return nil, err
		}
	}
	return outcomes, nil
}

func (a *Agent) runBatch(ctx context.Context, tools []Tool, calls []ai.ToolCall) ([]toolOutcome, error) {
	sequential := a.cfg.ToolExecution == ExecSequential
	plans := make([]toolPlan, 0, len(calls))
	for _, raw := range calls {
		plan := planToolCall(tools, raw)
		if seqTool, ok := plan.tool.(SequentialTool); ok && seqTool.Sequential() {
			sequential = true
		}
		plans = append(plans, plan)
	}

	// 并行三阶段与串行统一：先按声明顺序串行完成准备（Start 事件、PrepareArguments、Schema 校验、BeforeToolCall）。
	outcomes := make([]toolOutcome, len(plans))
	ready := make([]bool, len(plans))

	for i := range plans {
		p := &plans[i]
		if err := a.emit(ctx, ToolExecutionStart{
			ToolCallID: p.rawCall.ID,
			ToolName:   p.rawCall.Name,
			Arguments:  p.rawCall.Arguments,
		}); err != nil {
			return nil, err
		}

		if p.err != nil {
			outcomes[i] = toolOutcome{result: errorToolResult(p.err)}
			continue
		}

		// 第 1 步：PrepareArguments
		args := p.rawCall.Arguments
		if prep, ok := p.tool.(ArgumentPreparer); ok {
			prepared, prepErr := prep.PrepareArguments(args)
			if prepErr != nil {
				outcomes[i] = toolOutcome{result: errorToolResult(prepErr)}
				continue
			}
			args = prepared
		}

		// 第 2 步：Schema 校验
		if valErr := a.validator.validate(p.tool, args); valErr != nil {
			outcomes[i] = toolOutcome{result: errorToolResult(valErr)}
			continue
		}

		p.call = ToolCall{
			ID:        p.rawCall.ID,
			Name:      p.rawCall.Name,
			Arguments: args,
		}

		// 第 3 步：BeforeToolCall 钩子
		if a.cfg.BeforeToolCall != nil {
			dec, hookErr := a.cfg.BeforeToolCall(ctx, p.call)
			if hookErr != nil {
				outcomes[i] = toolOutcome{result: errorToolResult(hookErr), terminate: dec.Terminate}
				continue
			}
			if dec.Block {
				reason := dec.Reason
				if reason == "" {
					reason = "agent: tool call blocked"
				}
				outcomes[i] = toolOutcome{
					result: ToolResult{
						Content:   []ai.Content{ai.TextContent{Text: reason}},
						IsError:   true,
						Terminate: dec.Terminate,
					},
					terminate: dec.Terminate,
				}
				continue
			}
		}

		ready[i] = true
	}

	// 第 4 步：Execute（串行或 worker 池并发）
	workers := len(plans)
	if sequential {
		workers = 1
	}

	execCtx, cancel := context.WithCancel(ctx)
	deliveryDone := make(chan struct{})
	var closeOnce sync.Once
	stopWorkers := func() {
		cancel()
		closeOnce.Do(func() {
			close(deliveryDone)
		})
	}
	defer stopWorkers()

	updates := make(chan AgentEvent)
	sink := func(ev AgentEvent) {
		select {
		case updates <- ev:
		case <-deliveryDone:
		}
	}

	var next atomic.Int64
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for {
				select {
				case <-deliveryDone:
					return
				default:
				}
				i := int(next.Add(1) - 1)
				if i >= len(plans) {
					return
				}
				if !ready[i] {
					sink(ToolExecutionEnd{
						ToolCallID: plans[i].rawCall.ID,
						ToolName:   plans[i].rawCall.Name,
						Result:     outcomes[i].result,
					})
					continue
				}
				res := a.executeSingleTool(execCtx, plans[i], sink)
				// 第 5 步：AfterToolCall 钩子
				if a.cfg.AfterToolCall != nil {
					updatedRes, hookErr := a.cfg.AfterToolCall(execCtx, plans[i].call, res)
					if hookErr != nil {
						res = errorToolResult(hookErr)
					} else {
						res = updatedRes
					}
				}
				outcomes[i] = toolOutcome{result: res, terminate: res.Terminate}
				sink(ToolExecutionEnd{
					ToolCallID: plans[i].rawCall.ID,
					ToolName:   plans[i].rawCall.Name,
					Result:     res,
				})
			}
		})
	}

	go func() {
		wg.Wait()
		close(updates)
	}()

	for ev := range updates {
		if err := a.emit(ctx, ev); err != nil {
			// 确保所有后台工具 worker 彻底退出后再返回错误，避免 WaitForIdle 提前返回。
			stopWorkers()
			for range updates {
			}
			return nil, err
		}
	}
	return outcomes, nil
}

func (a *Agent) executeSingleTool(ctx context.Context, plan toolPlan, sink func(AgentEvent)) (res ToolResult) {
	var progressMu sync.Mutex
	finished := false
	defer func() {
		progressMu.Lock()
		finished = true
		progressMu.Unlock()
	}()

	onUpdate := func(partial PartialResult) {
		progressMu.Lock()
		defer progressMu.Unlock()
		if !finished {
			sink(ToolExecutionUpdate{
				ToolCallID: plan.call.ID,
				Partial:    partial,
			})
		}
	}

	defer func() {
		if p := recover(); p != nil {
			slog.ErrorContext(ctx, "agent: tool call panicked", "tool", plan.call.Name, "panic", p, "stack", string(debug.Stack()))
			res = errorToolResult(fmt.Errorf("agent: tool %q panicked: %v", plan.call.Name, p))
		}
	}()

	if err := ctx.Err(); err != nil {
		return errorToolResult(err)
	}
	out, err := plan.tool.Execute(ctx, plan.call, onUpdate)
	if err != nil {
		return errorToolResult(err)
	}
	return out
}

func planToolCall(tools []Tool, raw ai.ToolCall) toolPlan {
	if raw.ArgumentsError != "" {
		return toolPlan{rawCall: raw, err: errors.New(raw.ArgumentsError)}
	}
	for _, t := range tools {
		if t != nil && t.Declaration().Name == raw.Name {
			return toolPlan{tool: t, rawCall: raw}
		}
	}
	return toolPlan{rawCall: raw, err: fmt.Errorf("agent: tool %q not found", raw.Name)}
}

func toolCallsOf(msg *ai.AssistantMessage) []ai.ToolCall {
	if msg == nil {
		return nil
	}
	var calls []ai.ToolCall
	for _, b := range msg.Content {
		if tc, ok := b.(ai.ToolCall); ok {
			calls = append(calls, tc)
		}
	}
	return calls
}

func toolResultMessage(ctx context.Context, call ai.ToolCall, res ToolResult) *ai.ToolResultMessage {
	var details json.RawMessage
	if res.Details != nil {
		switch d := res.Details.(type) {
		case json.RawMessage:
			details = d
		case []byte:
			details = json.RawMessage(d)
		default:
			encoded, err := json.Marshal(d)
			if err != nil {
				slog.WarnContext(ctx, "agent: failed to marshal tool result details", "tool", call.Name, "tool_call_id", call.ID, "err", err)
				details, _ = json.Marshal(map[string]string{"marshalError": err.Error()})
			} else {
				details = encoded
			}
		}
	}
	return &ai.ToolResultMessage{
		ToolCallID: call.ID,
		ToolName:   call.Name,
		Content:    slices.Clone(res.Content),
		Details:    details,
		Usage:      res.Usage,
		IsError:    res.IsError,
		Timestamp:  time.Now(),
	}
}

func errorToolResult(err error) ToolResult {
	return ToolResult{
		Content: []ai.Content{ai.TextContent{Text: err.Error()}},
		IsError: true,
	}
}

func (a *Agent) emit(ctx context.Context, ev AgentEvent) error {
	a.mu.Lock()
	a.reduceEventLocked(ev)
	listeners := slices.Clone(a.listeners)
	a.mu.Unlock()

	for _, l := range listeners {
		if err := l.fn(ctx, ev); err != nil {
			return &RunError{Kind: RunErrorListener, Message: "event listener failed", Cause: err}
		}
	}
	return nil
}

func (a *Agent) reduceEventLocked(ev AgentEvent) {
	switch e := ev.(type) {
	case AgentStart:
		a.state.ErrorMessage = ""
		a.state.IsStreaming = true
	case MessageStart:
		if am := extractAssistantMessage(e.Message); am != nil {
			a.state.StreamingMessage = cloneAssistantPtr(am)
		}
	case MessageUpdate:
		a.state.StreamingMessage = cloneAssistantPtr(e.Partial)
	case MessageEnd:
		a.state.StreamingMessage = nil
		a.state.Messages = append(a.state.Messages, e.Message)
	case ToolExecutionStart:
		a.state.PendingToolCalls = append(a.state.PendingToolCalls, e.ToolCallID)
	case ToolExecutionEnd:
		a.state.PendingToolCalls = slices.DeleteFunc(a.state.PendingToolCalls, func(id string) bool {
			return id == e.ToolCallID
		})
	case TurnEnd:
		if e.Message != nil && e.Message.ErrorMessage != "" {
			a.state.ErrorMessage = e.Message.ErrorMessage
		}
	case AgentEnd:
		a.state.StreamingMessage = nil
	}
}

func extractAssistantMessage(m AgentMessage) *ai.AssistantMessage {
	if std, ok := m.(StandardMessage); ok {
		if am, ok := std.Message.(*ai.AssistantMessage); ok {
			return am
		}
	}
	return nil
}
