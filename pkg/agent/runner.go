package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"runtime/debug"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// defaultMaxTurns 是未显式配置 MaxTurns 时的轮次预算。
const defaultMaxTurns = 16

// ErrMaxTurnsExceeded 表示本次运行已达到轮次预算上限。
var ErrMaxTurnsExceeded = errors.New("agent: max turns exceeded")

// ErrNilToolCall 表示 RunToolCall 收到了空的调用请求。
var ErrNilToolCall = errors.New("agent: nil tool call")

// MessageQueue 供循环在安全点拉取中途插话或追加任务。
type MessageQueue interface {
	DrainSteering(ctx context.Context) ([]ai.Message, error)
	DrainFollowUp(ctx context.Context) ([]ai.Message, error)
}

// RunRequest 是一次运行的全部输入；拦截链与中间件由 Runner 在构造时固定。
type RunRequest struct {
	Model       ai.ModelSpec
	System      string
	Tools       []Tool
	Messages    []ai.Message // 已有历史
	NewMessages []ai.Message // 本次新触发的消息

	Thinking    ai.ThinkingLevel
	Temperature *float64
	MaxTokens   *int
	SessionID   string

	MaxTurns            int           // <=0 时取 defaultMaxTurns；耗尽时不再拉取队列
	MaxToolCallsPerTurn int           // 单批并发上限，<=0 表示不限
	ToolExecution       ExecutionMode // 空串表示 ExecParallel
	Queue               MessageQueue  // 可选
}

// Runner 是无状态的多轮推理与工具执行引擎。
type Runner struct {
	provider        ai.Provider
	toolMiddlewares []ToolMiddleware
	chain           Interceptor
}

// NewRunner 创建 Runner；拦截器按注册顺序折叠，中间件按声明顺序从外到内包裹工具执行。
// 入参 Schema 校验由调用方通过 NewSchemaValidator 装入 toolMiddlewares，Runner 只做 JSON 合法性预检。
func NewRunner(provider ai.Provider, toolMiddlewares []ToolMiddleware, interceptors []Interceptor) *Runner {
	return &Runner{
		provider:        provider,
		toolMiddlewares: slices.Clone(toolMiddlewares),
		chain:           Chain(interceptors...),
	}
}

// Run 驱动完整的多轮推理与工具调用，按顺序产出生命周期事件。
//
// 异常路径以 (nil, err) 作为最后一项结束且不产出 EndEvent，
// 其中模型流错误会先补出携带半成品消息的 MessageEndEvent 与 TurnEndEvent。
// 消费方提前 break 时，循环立即取消派生 context 并停止产出事件。
func (r *Runner) Run(ctx context.Context, req RunRequest) iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()

		em := &emitter{yield: yield}
		if err := r.run(ctx, em, req); err != nil {
			em.fail(err)
		}
	}
}

type turnOutcome struct {
	hasMore bool
	end     bool
}

func (r *Runner) run(ctx context.Context, em *emitter, req RunRequest) error {
	state := newRunState(req)
	maxTurns := req.MaxTurns
	if maxTurns <= 0 {
		maxTurns = defaultMaxTurns
	}

	if !em.emit(StartEvent{}) || !state.addAll(em, req.NewMessages) {
		return nil
	}

	var pending []ai.Message
	for turn := 0; ; turn++ {
		outcome, err := r.runTurn(ctx, em, state, req, turn, pending)
		if err != nil || em.stopped {
			return err
		}
		if outcome.end {
			break
		}
		if turn+1 >= maxTurns {
			// 没有可用的下一轮；把尚未取出的消息留给后续运行。
			if outcome.hasMore {
				return ErrMaxTurnsExceeded
			}
			break
		}

		pending, err = nextPending(ctx, req.Queue, outcome.hasMore)
		if err != nil {
			return err
		}
		if !outcome.hasMore && len(pending) == 0 {
			break
		}
	}

	if err := ctx.Err(); err != nil {
		return err
	}
	em.emit(EndEvent{NewMessages: slices.Clone(state.added)})
	return nil
}

// runTurn 执行单个推理与工具调用轮次。
func (r *Runner) runTurn(ctx context.Context, em *emitter, state *runState, req RunRequest, turn int, pending []ai.Message) (turnOutcome, error) {
	if err := ctx.Err(); err != nil {
		// 已取出的消息归本次运行所有，即使不再发起模型请求也要交给消费者。
		state.addAll(em, pending)
		return turnOutcome{}, err
	}
	// 先执行 BeforeTurn（例如轮间压缩旧历史），再将本轮新取出的 pending 消息纳入上下文。
	// r.chain 已对 BeforeTurn / BeforeRequest / FinishTurn 做 fail-open，此处忽略 err。
	if patch, err := r.chain.BeforeTurn(ctx, state.snapshot(turn)); err == nil && patch != nil {
		state.applyPatch(patch)
	}
	if !state.addAll(em, pending) {
		return turnOutcome{}, nil
	}
	if err := ctx.Err(); err != nil {
		return turnOutcome{}, err
	}

	if !em.emit(TurnStartEvent{TurnIndex: turn}) {
		return turnOutcome{}, nil
	}

	modelReq := state.modelRequest(req)
	if next, err := r.chain.BeforeRequest(ctx, &modelReq); err == nil && next != nil {
		modelReq = *next
	}

	assistant, err := r.streamTurn(ctx, em, modelReq)
	if em.stopped {
		return turnOutcome{}, nil
	}
	if err != nil {
		em.emit(TurnEndEvent{TurnIndex: turn, Assistant: assistant})
		return turnOutcome{}, err
	}

	state.append(assistant)

	results, hasMore := r.runTurnTools(ctx, em, state, assistant, req)
	if em.stopped {
		return turnOutcome{}, nil
	}
	if !em.emit(TurnEndEvent{TurnIndex: turn, Assistant: assistant, ToolResults: results}) {
		return turnOutcome{}, nil
	}
	if err := ctx.Err(); err != nil {
		return turnOutcome{}, err
	}

	if d, err := r.chain.FinishTurn(ctx, state.snapshot(turn)); err == nil && d.End {
		return turnOutcome{end: true}, nil
	}
	if err := ctx.Err(); err != nil {
		return turnOutcome{}, err
	}
	return turnOutcome{hasMore: hasMore}, nil
}

// runTurnTools 执行本轮助手消息中的工具调用，并按声明顺序写回结果。
// 只要存在任一未标记 Terminate 的工具调用，hasMore 即为 true。
func (r *Runner) runTurnTools(ctx context.Context, em *emitter, state *runState, assistant *ai.AssistantMessage, req RunRequest) ([]*ai.ToolResultMessage, bool) {
	calls := toolCallsOf(assistant)
	if len(calls) == 0 {
		return nil, false
	}
	outcomes, ok := r.resolveBatch(ctx, em, state.tools, assistant, calls, req)
	if !ok {
		return nil, false
	}

	results := make([]*ai.ToolResultMessage, 0, len(calls))
	hasMore := false
	for i, call := range calls {
		msg := toolResultMessage(call, outcomes[i])
		results = append(results, msg)
		if !outcomes[i].result.Terminate {
			hasMore = true
		}
		if !state.add(em, msg) {
			return nil, false
		}
	}
	return results, hasMore
}

// RunToolCall 用与模型发起的调用相同的中间件与拦截链执行一次工具调用，不产生事件。
// call 为 nil 返回 ErrNilToolCall；未知工具返回 ErrToolNotFound，被拦截或工具失败返回 IsError 结果。
func (r *Runner) RunToolCall(ctx context.Context, tools []Tool, call *ToolCallRequest) (ToolResult, error) {
	if call == nil {
		return ToolResult{}, ErrNilToolCall
	}
	tool := findTool(tools, call.ToolName)
	if tool == nil {
		return ToolResult{}, fmt.Errorf("%w: %s", ErrToolNotFound, call.ToolName)
	}
	return r.executeTool(ctx, tool, *call), nil
}

// streamTurn 消费一次模型流，产出配对的 MessageStartEvent / MessageEndEvent 与流式更新事件。
// 出错时返回半成品消息（没有半成品时为占位消息）；消费方提前退出时 em.stopped 会被置为 true。
func (r *Runner) streamTurn(ctx context.Context, em *emitter, modelReq ai.Request) (*ai.AssistantMessage, error) {
	placeholder := &ai.AssistantMessage{
		API:      modelReq.Model.API,
		Provider: modelReq.Model.Provider,
		Model:    modelReq.Model.ID,
	}
	if !em.emit(MessageStartEvent{Message: placeholder}) {
		return nil, nil
	}
	if err := ctx.Err(); err != nil {
		return endAssistant(em, nil, placeholder, err)
	}

	var final, partial *ai.AssistantMessage
	for ev, streamErr := range r.provider.Stream(ctx, modelReq) {
		if streamErr != nil {
			if ee, ok := ev.(ai.StreamErrorEvent); ok && ee.Partial != nil {
				partial = ee.Partial
			}
			return endAssistant(em, partial, placeholder, streamErr)
		}
		switch e := ev.(type) {
		case ai.StreamDoneEvent:
			final = e.Message
		case ai.StreamErrorEvent:
			partial = e.Partial
		default:
			if !em.emit(MessageUpdateEvent{StreamEvent: ev}) {
				return nil, nil
			}
		}
	}

	if final == nil {
		err := ctx.Err()
		if err == nil {
			err = ai.ErrIncompleteStream
		}
		return endAssistant(em, partial, placeholder, err)
	}
	if !em.emit(MessageEndEvent{Message: final}) {
		return nil, nil
	}
	return final, nil
}

// endAssistant 产出与 MessageStartEvent 配对的 MessageEndEvent；没有半成品时用占位消息兜底，
// 并按错误类型补齐终止原因，避免上层把空消息当成正常回复落盘。
func endAssistant(em *emitter, partial, placeholder *ai.AssistantMessage, err error) (*ai.AssistantMessage, error) {
	msg := partial
	if msg == nil {
		msg = placeholder
		msg.StopReason = ai.StopError
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			msg.StopReason = ai.StopAborted
		}
		msg.ErrorMessage = err.Error()
		msg.At = time.Now()
	}
	if !em.emit(MessageEndEvent{Message: msg}) {
		return nil, nil
	}
	return msg, err
}

// resolveBatch 决定一批工具调用是真实执行还是合成错误结果，并保证每个调用都有配对的执行事件。
func (r *Runner) resolveBatch(ctx context.Context, em *emitter, tools []Tool, assistant *ai.AssistantMessage, calls []ai.ToolCallBlock, req RunRequest) ([]toolOutcome, bool) {
	var reason string
	switch assistant.StopReason {
	case ai.StopLength:
		reason = "agent: model output was truncated by the length limit; tool call not executed"
	case ai.StopAborted, ai.StopError:
		reason = "agent: model reply was aborted or failed; tool call not executed"
	}
	if reason == "" {
		return r.runBatch(ctx, em, tools, calls, req)
	}

	outcomes := syntheticOutcomes(calls, reason)
	for i, call := range calls {
		if !em.emit(ToolExecStartEvent{ToolCallID: call.ID, ToolName: call.Name, Args: call.Arguments}) {
			return nil, false
		}
		if !em.emit(ToolExecEndEvent{ToolCallID: call.ID, ToolName: call.Name, Result: outcomes[i].result}) {
			return nil, false
		}
	}
	return outcomes, true
}

// runBatch 执行一批工具调用；返回 false 表示消费方已提前退出。
func (r *Runner) runBatch(ctx context.Context, em *emitter, tools []Tool, calls []ai.ToolCallBlock, req RunRequest) ([]toolOutcome, bool) {
	sequential := req.ToolExecution == ExecSequential
	plans := make([]toolPlan, 0, len(calls))
	for _, call := range calls {
		plan := planToolCall(tools, call)
		if plan.tool != nil && plan.tool.ExecutionMode() == ExecSequential {
			sequential = true
		}
		plans = append(plans, plan)
	}

	limit := req.MaxToolCallsPerTurn
	if sequential {
		limit = 1
	}
	return r.runTools(ctx, em, plans, limit)
}

// runTools 用有界 worker 池执行工具，结果按声明下标回写；单 worker 时按声明顺序执行。
func (r *Runner) runTools(ctx context.Context, em *emitter, plans []toolPlan, limit int) ([]toolOutcome, bool) {
	ctx, cancel := context.WithCancel(ctx)
	// 父 context 取消后仍向正在消费的调用方交付结束事件。
	// 只有消费方退出，才停止发送并释放等待发送的 goroutine。
	deliveryDone := make(chan struct{})
	defer func() {
		// 先取消工具，避免释放等待 Start 交付的任务时继续执行工具。
		cancel()
		close(deliveryDone)
	}()
	events := make(chan Event)
	sink := func(ev Event) {
		select {
		case events <- ev:
		case <-deliveryDone:
		}
	}

	outcomes := make([]toolOutcome, len(plans))
	workers := len(plans)
	if limit > 0 {
		workers = min(workers, limit)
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
				outcomes[i] = r.executeCall(ctx, plans[i], sink)
			}
		})
	}
	go func() {
		wg.Wait()
		close(events)
	}()

	for ev := range events {
		if !em.emit(ev) {
			return nil, false
		}
	}
	return outcomes, true
}

// executeCall 串行化同一调用的进度和结束事件；结束后丢弃工具异步汇报的进度。
func (r *Runner) executeCall(ctx context.Context, plan toolPlan, sink func(Event)) (outcome toolOutcome) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	started := time.Now()
	sink(ToolExecStartEvent{
		ToolCallID: plan.call.ToolCallID,
		ToolName:   plan.call.ToolName,
		Args:       plan.call.Arguments,
	})

	var progressMu sync.Mutex
	finished := false
	defer func() {
		progressMu.Lock()
		finished = true
		progressMu.Unlock()

		outcome.duration = time.Since(started)
		sink(ToolExecEndEvent{
			ToolCallID: plan.call.ToolCallID,
			ToolName:   plan.call.ToolName,
			Result:     outcome.result,
			Duration:   outcome.duration,
		})
	}()

	if err := ctx.Err(); err != nil {
		return toolOutcome{result: errorResult(err)}
	}
	if plan.err != nil {
		return toolOutcome{result: errorResult(plan.err)}
	}

	call := plan.call
	call.OnUpdate = func(partial ToolResult) {
		progressMu.Lock()
		defer progressMu.Unlock()
		if !finished {
			sink(ToolExecUpdateEvent{ToolCallID: plan.call.ToolCallID, ToolName: plan.call.ToolName, Partial: partial})
		}
	}
	return toolOutcome{result: r.executeTool(ctx, plan.tool, call)}
}

// executeTool 是两个执行入口共用的失败边界：错误与执行链中的 panic 都转为 IsError。
func (r *Runner) executeTool(ctx context.Context, tool Tool, call ToolCallRequest) (res ToolResult) {
	defer func() {
		if p := recover(); p != nil {
			slog.ErrorContext(ctx, "agent: tool call panicked", "tool", call.ToolName, "panic", p, "stack", string(debug.Stack()))
			res = errorResult(fmt.Errorf("agent: tool %q panicked: %v", call.ToolName, p))
		}
	}()
	if err := ctx.Err(); err != nil {
		return errorResult(err)
	}

	exec := ApplyToolMiddleware(func(ctx context.Context, c ToolCallRequest) (ToolResult, error) {
		return r.invokeTool(ctx, tool, c)
	}, r.toolMiddlewares...)

	// 中间件可在校验前改写参数，但不得改动转录中的原始参数或调用方的缓冲区。
	call.Arguments = bytes.Clone(call.Arguments)
	res, err := exec(ctx, call)
	if err != nil {
		return withError(res, err)
	}
	return res
}

// invokeTool 位于中间件链最内层，拦截链包住真正的 Execute。
func (r *Runner) invokeTool(ctx context.Context, tool Tool, call ToolCallRequest) (ToolResult, error) {
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}
	d, err := r.chain.BeforeToolCall(ctx, &call)
	if err != nil || d.Block {
		return blockedResult(d), nil
	}
	if err := ctx.Err(); err != nil {
		return ToolResult{}, err
	}

	res, execErr := tool.Execute(ctx, call)
	if execErr != nil {
		res = withError(res, execErr)
	}

	next, err := r.chain.AfterToolCall(ctx, &call, res)
	if err != nil {
		next = res
	}
	// AfterToolCall 整体替换结果时不应抹掉 BeforeToolCall 的终止决策。
	next.Terminate = next.Terminate || d.Terminate
	// 执行错误继续向外层中间件暴露，由 executeTool 统一折叠成 IsError 结果。
	return next, execErr
}

type toolPlan struct {
	call ToolCallRequest
	tool Tool
	err  error
}

type toolOutcome struct {
	result   ToolResult
	duration time.Duration
}

type emitter struct {
	yield   func(Event, error) bool
	stopped bool
}

func (e *emitter) emit(ev Event) bool {
	if e.stopped {
		return false
	}
	if !e.yield(ev, nil) {
		e.stopped = true
		return false
	}
	return true
}

func (e *emitter) fail(err error) {
	if e.stopped {
		return
	}
	e.stopped = true
	e.yield(nil, err)
}

type runState struct {
	model    ai.ModelSpec
	system   string
	tools    []Tool
	messages []ai.Message
	added    []ai.Message
}

func newRunState(req RunRequest) *runState {
	return &runState{
		model:    req.Model,
		system:   req.System,
		tools:    slices.Clone(req.Tools),
		messages: slices.Clone(req.Messages),
	}
}

func (s *runState) append(m ai.Message) {
	s.messages = append(s.messages, m)
	s.added = append(s.added, m)
}

// add 追加一条消息并产出它的起止事件。
func (s *runState) add(em *emitter, m ai.Message) bool {
	s.append(m)
	return em.emit(MessageStartEvent{Message: m}) && em.emit(MessageEndEvent{Message: m})
}

func (s *runState) addAll(em *emitter, messages []ai.Message) bool {
	for _, m := range messages {
		if !s.add(em, m) {
			return false
		}
	}
	return true
}

func (s *runState) snapshot(turn int) TurnSnapshot {
	return TurnSnapshot{
		TurnIndex: turn,
		System:    s.system,
		Tools:     slices.Clone(s.tools),
		Messages:  slices.Clone(s.messages),
		Model:     s.model,
	}
}

func (s *runState) applyPatch(p *TurnPatch) {
	if p.Tools != nil {
		s.tools = slices.Clone(p.Tools)
	}
	if p.Messages != nil {
		s.messages = slices.Clone(p.Messages)
	}
	if p.Model != nil {
		s.model = *p.Model
	}
}

func (s *runState) modelRequest(req RunRequest) ai.Request {
	decls := make([]ai.ToolDecl, 0, len(s.tools))
	for _, t := range s.tools {
		if t != nil {
			decls = append(decls, t.Decl())
		}
	}
	return ai.Request{
		Model:       s.model,
		System:      s.system,
		Tools:       decls,
		Messages:    slices.Clone(s.messages),
		Temperature: req.Temperature,
		MaxTokens:   req.MaxTokens,
		Thinking:    req.Thinking,
		SessionID:   req.SessionID,
	}
}

// planToolCall 在进入中间件与拦截链之前完成存在性与参数合法性预检。
func planToolCall(tools []Tool, call ai.ToolCallBlock) toolPlan {
	plan := toolPlan{call: ToolCallRequest{
		ToolCallID: call.ID,
		ToolName:   call.Name,
		Arguments:  call.Arguments,
	}}
	switch {
	case call.ArgumentsError != "":
		plan.err = fmt.Errorf("agent: tool %q has invalid arguments: %s", call.Name, call.ArgumentsError)
	case len(call.Arguments) > 0 && !json.Valid(call.Arguments):
		plan.err = fmt.Errorf("agent: tool %q arguments are not valid JSON", call.Name)
	default:
		plan.tool = findTool(tools, call.Name)
		if plan.tool == nil {
			plan.err = fmt.Errorf("%w: %s", ErrToolNotFound, call.Name)
		}
	}
	return plan
}

func findTool(tools []Tool, name string) Tool {
	for _, t := range tools {
		if t != nil && t.Decl().Name == name {
			return t
		}
	}
	return nil
}

func toolCallsOf(msg *ai.AssistantMessage) []ai.ToolCallBlock {
	var calls []ai.ToolCallBlock
	for _, b := range msg.Content {
		if tc, ok := b.(ai.ToolCallBlock); ok {
			calls = append(calls, tc)
		}
	}
	return calls
}

// syntheticOutcomes 为不应执行工具的调用生成合成错误结果。
func syntheticOutcomes(calls []ai.ToolCallBlock, reason string) []toolOutcome {
	outcomes := make([]toolOutcome, len(calls))
	for i := range calls {
		outcomes[i] = toolOutcome{result: ToolResult{
			Content: []ai.Block{ai.TextBlock{Text: reason}},
			IsError: true,
		}}
	}
	return outcomes
}

func toolResultMessage(call ai.ToolCallBlock, o toolOutcome) *ai.ToolResultMessage {
	return &ai.ToolResultMessage{
		ToolCallID:        call.ID,
		ToolName:          call.Name,
		Content:           o.result.Content,
		Details:           o.result.Details,
		StructuredContent: o.result.StructuredContent,
		Usage:             o.result.Usage,
		IsError:           o.result.IsError,
		Duration:          ai.Millis(o.duration),
		At:                time.Now(),
	}
}

func withError(res ToolResult, err error) ToolResult {
	res.IsError = true
	if len(res.Content) == 0 {
		res.Content = []ai.Block{ai.TextBlock{Text: err.Error()}}
	}
	return res
}

func errorResult(err error) ToolResult {
	return withError(ToolResult{}, err)
}

func blockedResult(d Decision) ToolResult {
	reason := d.Reason
	if reason == "" {
		reason = "agent: tool call blocked"
	}
	return ToolResult{
		Content:   []ai.Block{ai.TextBlock{Text: reason}},
		IsError:   true,
		Terminate: d.Terminate,
	}
}

// nextPending 在轮次结束后按优先级拉取待注入消息：
// 优先拉取 Steering；仅当本轮无需继续且无 Steering 时，再拉取 FollowUp。
func nextPending(ctx context.Context, q MessageQueue, hasMore bool) ([]ai.Message, error) {
	if q == nil {
		return nil, nil
	}
	steering, err := q.DrainSteering(ctx)
	if err != nil {
		return nil, fmt.Errorf("agent: drain steering: %w", err)
	}
	if hasMore || len(steering) > 0 {
		return steering, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	followUp, err := q.DrainFollowUp(ctx)
	if err != nil {
		return nil, fmt.Errorf("agent: drain follow-up: %w", err)
	}
	return followUp, nil
}
