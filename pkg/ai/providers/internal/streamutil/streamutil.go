// Package streamutil 提供跨 Provider 复用的流式事件状态机与消息辅助函数。
package streamutil

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type blockKind uint8

const (
	kindNone blockKind = iota
	kindText
	kindThinking
)

// Emitter 维护单次流式响应的内容块状态机，保证 Start/Delta/End 事件严格配对，
// 并在结束或失败时统一计算耗时与成本明细。
type Emitter struct {
	sink    *ai.AssistantMessageEventSink
	model   *ai.Model
	started time.Time
	partial *ai.AssistantMessage

	emittedStart bool
	stopped      bool

	activeKind blockKind
	activeIdx  int
	textBuf    strings.Builder
	thinkBuf   strings.Builder
	thinkSig   string
	redacted   bool

	toolOrder []int
	tools     map[int]*toolCallBuffer

	statusTracker StatusTracker
}

type toolCallBuffer struct {
	blockIdx int
	id       string
	name     string
	args     strings.Builder
	sig      string
	closed   bool
}

// NewEmitter 创建绑定单次调用模型与事件写入端的状态机。
func NewEmitter(model *ai.Model, sink *ai.AssistantMessageEventSink) *Emitter {
	now := time.Now()
	var api ai.API
	var provider ai.ProviderID
	var modelID ai.ModelID
	if model != nil {
		api = model.API
		provider = model.Provider
		modelID = model.ID
	}
	return &Emitter{
		sink:    sink,
		model:   model,
		started: now,
		partial: &ai.AssistantMessage{
			API:        api,
			Provider:   provider,
			Model:      modelID,
			StopReason: ai.StopReasonPending,
			Timestamp:  now,
		},
		tools: make(map[int]*toolCallBuffer),
	}
}

func (e *Emitter) emit(ev ai.AssistantMessageEvent) bool {
	if e.stopped {
		return false
	}
	if !e.sink.Send(ev) {
		e.stopped = true
		return false
	}
	return true
}

// EnsureStarted 确保 StreamStartEvent 至多发出一次。
func (e *Emitter) EnsureStarted() bool {
	if e.emittedStart {
		return !e.stopped
	}
	e.emittedStart = true
	return e.emit(ai.StreamStartEvent{Partial: e.partial})
}

// SetMeta 记录响应 ID 与实际模型版本。
func (e *Emitter) SetMeta(responseID, responseModel string) {
	if responseID != "" && e.partial.ResponseID == "" {
		e.partial.ResponseID = responseID
	}
	if responseModel != "" && e.partial.ResponseModel == "" {
		e.partial.ResponseModel = responseModel
	}
}

func (e *Emitter) closeActiveTextOrThinking() bool {
	switch e.activeKind {
	case kindText:
		content := e.textBuf.String()
		e.partial.Content = append(e.partial.Content, ai.TextContent{Text: content})
		e.activeKind = kindNone
		e.textBuf.Reset()
		return e.emit(ai.TextEndEvent{Index: e.activeIdx, Content: content})
	case kindThinking:
		content := e.thinkBuf.String()
		e.partial.Content = append(e.partial.Content, ai.ThinkingContent{
			Thinking:  content,
			Signature: e.thinkSig,
			Redacted:  e.redacted,
		})
		e.activeKind = kindNone
		e.thinkBuf.Reset()
		e.thinkSig = ""
		e.redacted = false
		return e.emit(ai.ThinkingEndEvent{Index: e.activeIdx, Content: content})
	}
	return true
}

// AppendText 追加正文增量，并在需要时自动切换块状态。
func (e *Emitter) AppendText(delta string) bool {
	if delta == "" || !e.EnsureStarted() {
		return !e.stopped
	}
	if e.activeKind != kindText {
		if !e.closeActiveTextOrThinking() {
			return false
		}
		e.activeKind = kindText
		e.activeIdx = len(e.partial.Content)
		if !e.emit(ai.TextStartEvent{Index: e.activeIdx}) {
			return false
		}
	}
	e.textBuf.WriteString(delta)
	return e.emit(ai.TextDeltaEvent{Index: e.activeIdx, Delta: delta})
}

// AppendThinking 追加思考增量或签名，并在需要时自动切换块状态。
func (e *Emitter) AppendThinking(delta, signature string, redacted bool) bool {
	if (delta == "" && signature == "" && !redacted) || !e.EnsureStarted() {
		return !e.stopped
	}
	if e.activeKind != kindThinking || (redacted != e.redacted && e.thinkBuf.Len() > 0) {
		if !e.closeActiveTextOrThinking() {
			return false
		}
		e.activeKind = kindThinking
		e.activeIdx = len(e.partial.Content)
		e.redacted = redacted
		if !e.emit(ai.ThinkingStartEvent{Index: e.activeIdx}) {
			return false
		}
	}
	if signature != "" {
		e.thinkSig += signature
	}
	if delta == "" {
		return true
	}
	e.thinkBuf.WriteString(delta)
	return e.emit(ai.ThinkingDeltaEvent{Index: e.activeIdx, Delta: delta})
}

// AppendToolCall 按索引追加工具调用增量。
func (e *Emitter) AppendToolCall(idx int, id, name, argsDelta, thoughtSig string) bool {
	if !e.EnsureStarted() || !e.closeActiveTextOrThinking() {
		return false
	}
	tb, ok := e.tools[idx]
	if !ok {
		blockIdx := len(e.partial.Content)
		// 后续文本可能先于工具参数结束，需在首次出现时保留工具块的位置。
		e.partial.Content = append(e.partial.Content, ai.ToolCall{})
		tb = &toolCallBuffer{
			blockIdx: blockIdx,
			id:       id,
			name:     name,
			sig:      thoughtSig,
		}
		e.tools[idx] = tb
		e.toolOrder = append(e.toolOrder, idx)
		if !e.emit(ai.ToolCallStartEvent{Index: blockIdx, ID: id, Name: name}) {
			return false
		}
	} else {
		if tb.id == "" && id != "" {
			tb.id = id
		}
		if tb.name == "" && name != "" {
			tb.name = name
		}
		if tb.sig == "" && thoughtSig != "" {
			tb.sig = thoughtSig
		}
	}
	if argsDelta != "" {
		tb.args.WriteString(argsDelta)
		return e.emit(ai.ToolCallDeltaEvent{Index: tb.blockIdx, Delta: argsDelta})
	}
	return true
}

// AddToolCall 一次性发出完整的工具调用块（适用于非增量返回的工具调用）。
func (e *Emitter) AddToolCall(id, name string, args json.RawMessage, thoughtSig string) bool {
	if !e.EnsureStarted() || !e.closeActiveTextOrThinking() {
		return false
	}
	rawArgs := strings.TrimSpace(string(args))
	if rawArgs == "" || rawArgs == "null" {
		rawArgs = "{}"
	}
	blockIdx := len(e.partial.Content)
	if !e.emit(ai.ToolCallStartEvent{Index: blockIdx, ID: id, Name: name}) {
		return false
	}
	if !e.emit(ai.ToolCallDeltaEvent{Index: blockIdx, Delta: rawArgs}) {
		return false
	}
	blk := buildToolCall(id, name, rawArgs, thoughtSig)
	e.partial.Content = append(e.partial.Content, blk)
	return e.emit(ai.ToolCallEndEvent{Index: blockIdx, ToolCall: blk})
}

func (e *Emitter) closeToolCalls() bool {
	for _, idx := range e.toolOrder {
		tb := e.tools[idx]
		if tb.closed {
			continue
		}
		tb.closed = true
		blk := buildToolCall(tb.id, tb.name, tb.args.String(), tb.sig)
		e.partial.Content[tb.blockIdx] = blk
		if !e.emit(ai.ToolCallEndEvent{Index: tb.blockIdx, ToolCall: blk}) {
			return false
		}
	}
	return true
}

func buildToolCall(id, name, rawArgs, thoughtSig string) ai.ToolCall {
	trimmed := strings.TrimSpace(rawArgs)
	if trimmed == "" {
		trimmed = "{}"
	}
	blk := ai.ToolCall{
		ID:               id,
		Name:             name,
		Arguments:        json.RawMessage(trimmed),
		ThoughtSignature: thoughtSig,
	}
	if !json.Valid([]byte(trimmed)) {
		blk.ArgumentsError = "invalid json arguments from model"
		blk.Arguments = nil
	}
	return blk
}

// HasToolCalls 返回当前消息是否包含任何工具调用。
func (e *Emitter) HasToolCalls() bool {
	if len(e.toolOrder) > 0 {
		return true
	}
	for _, c := range e.partial.Content {
		if _, ok := c.(ai.ToolCall); ok {
			return true
		}
	}
	return false
}

// Done 关闭剩余块并发送 StreamDoneEvent。
func (e *Emitter) Done(reason ai.StopReason, rawReason string, usage ai.Usage) {
	if e.stopped {
		return
	}
	if !e.EnsureStarted() || !e.closeActiveTextOrThinking() || !e.closeToolCalls() {
		return
	}
	e.partial.StopReason = reason
	e.partial.RawStopReason = rawReason
	if e.model != nil {
		e.partial.Usage = usage.WithCost(e.model.Cost)
	} else {
		e.partial.Usage = usage
	}
	e.partial.Duration = time.Since(e.started)
	e.sink.Done(e.partial)
	e.stopped = true
}

// StatusTracker 返回绑定本次流调用的 HTTP 状态码追踪器。
func (e *Emitter) StatusTracker() *StatusTracker {
	return &e.statusTracker
}

// AddDiagnostic 记录单次调用过程中产生的非致命诊断信息（如缓存策略降级），
// 并在流正常结束（Done）或异常失败（Fail）时一并输出到 AssistantMessage.Diagnostics。
func (e *Emitter) AddDiagnostic(d ai.Diagnostic) {
	if e.stopped {
		return
	}
	e.partial.Diagnostics = append(e.partial.Diagnostics, d)
}

// Fail 关闭已产出块并按契约发送 StreamErrorEvent，同时将错误归一化为 *ai.ModelsError。
func (e *Emitter) Fail(ctx context.Context, err error, usage ai.Usage) {
	e.FailWithDetail(ctx, err, ErrorDetail{}, usage)
}

// FailWithDetail 关闭已产出块并结合 Provider 结构化错误元数据发送 StreamErrorEvent，
// 统一写入单条 Diagnostic（溢出时设置 Overflow=true）。
func (e *Emitter) FailWithDetail(ctx context.Context, err error, detail ErrorDetail, usage ai.Usage) {
	if e.stopped {
		return
	}
	_ = e.closeActiveTextOrThinking()
	_ = e.closeToolCalls()
	if ctx != nil && ctx.Err() != nil {
		e.partial.StopReason = ai.StopReasonAborted
	} else {
		e.partial.StopReason = ai.StopReasonError
	}
	if detail.StatusCode == 0 {
		detail.StatusCode = e.statusTracker.Code()
	}
	wrapped := WrapErrorWithDetail(ctx, err, detail)
	if wrapped != nil {
		e.partial.ErrorMessage = wrapped.Error()
		e.partial.Diagnostics = append(e.partial.Diagnostics, ai.Diagnostic{
			Code:     string(wrapped.Code),
			Message:  wrapped.Error(),
			Overflow: wrapped.Code == ai.ModelsErrorContextOverflow,
		})
	}
	if e.model != nil {
		e.partial.Usage = usage.WithCost(e.model.Cost)
	} else {
		e.partial.Usage = usage
	}
	e.partial.Duration = time.Since(e.started)
	e.sink.Fail(e.partial, wrapped)
	e.stopped = true
}

// JoinTextContents 拼接内容块列表中的所有文本块。
func JoinTextContents(contents []ai.Content) string {
	var b strings.Builder
	for _, c := range contents {
		if tc, ok := c.(ai.TextContent); ok {
			b.WriteString(tc.Text)
		}
	}
	return b.String()
}
