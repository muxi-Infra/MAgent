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

// Emitter 维护单次流式响应的块状态机，保证 Start/Delta/End 事件严格配对，
// 并在结束或失败时统一计算耗时与成本明细。
type Emitter struct {
	yield   func(ai.StreamEvent, error) bool
	req     ai.Request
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
}

type toolCallBuffer struct {
	blockIdx int
	id       string
	name     string
	args     strings.Builder
	sig      string
	closed   bool
}

// NewEmitter 创建绑定单次请求与 yield 回调的状态机。
func NewEmitter(req ai.Request, yield func(ai.StreamEvent, error) bool) *Emitter {
	now := time.Now()
	return &Emitter{
		yield:   yield,
		req:     req,
		started: now,
		partial: &ai.AssistantMessage{
			API:           req.Model.API,
			Provider:      req.Model.Provider,
			Model:         req.Model.ID,
			ThinkingLevel: req.Thinking,
			At:            now,
		},
		tools: make(map[int]*toolCallBuffer),
	}
}

func (e *Emitter) emit(ev ai.StreamEvent) bool {
	if e.stopped {
		return false
	}
	if !e.yield(ev, nil) {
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
		e.partial.Content = append(e.partial.Content, ai.TextBlock{Text: content})
		e.activeKind = kindNone
		e.textBuf.Reset()
		return e.emit(ai.TextEndEvent{Index: e.activeIdx, Content: content})
	case kindThinking:
		content := e.thinkBuf.String()
		e.partial.Content = append(e.partial.Content, ai.ThinkingBlock{
			Thinking:          content,
			ThinkingSignature: e.thinkSig,
			Redacted:          e.redacted,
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
		blockIdx := len(e.partial.Content) + len(e.toolOrder)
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
	blockIdx := len(e.partial.Content) + len(e.toolOrder)
	if !e.emit(ai.ToolCallStartEvent{Index: blockIdx, ID: id, Name: name}) {
		return false
	}
	if !e.emit(ai.ToolCallDeltaEvent{Index: blockIdx, Delta: rawArgs}) {
		return false
	}
	blk := buildToolCallBlock(id, name, rawArgs, thoughtSig)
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
		blk := buildToolCallBlock(tb.id, tb.name, tb.args.String(), tb.sig)
		e.partial.Content = append(e.partial.Content, blk)
		if !e.emit(ai.ToolCallEndEvent{Index: tb.blockIdx, ToolCall: blk}) {
			return false
		}
	}
	return true
}

func buildToolCallBlock(id, name, rawArgs, thoughtSig string) ai.ToolCallBlock {
	trimmed := strings.TrimSpace(rawArgs)
	if trimmed == "" {
		trimmed = "{}"
	}
	blk := ai.ToolCallBlock{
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
	for _, b := range e.partial.Content {
		if _, ok := b.(ai.ToolCallBlock); ok {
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
	e.partial.Usage = usage.WithCost(e.req.Model.Pricing)
	e.partial.Duration = ai.Millis(time.Since(e.started))
	e.emit(ai.StreamDoneEvent{Message: e.partial})
}

// Fail 关闭已产出块并按契约发送 StreamErrorEvent 后返回错误。
func (e *Emitter) Fail(ctx context.Context, err error, usage ai.Usage) {
	if e.stopped {
		return
	}
	_ = e.closeActiveTextOrThinking()
	_ = e.closeToolCalls()
	if ctx.Err() != nil {
		e.partial.StopReason = ai.StopAborted
	} else {
		e.partial.StopReason = ai.StopError
	}
	e.partial.ErrorMessage = err.Error()
	e.partial.Usage = usage.WithCost(e.req.Model.Pricing)
	e.partial.Duration = ai.Millis(time.Since(e.started))
	if e.yield(ai.StreamErrorEvent{Partial: e.partial}, nil) {
		e.yield(nil, err)
	}
	e.stopped = true
}

// JoinTextBlocks 拼接内容块列表中的所有文本块。
func JoinTextBlocks(blocks []ai.Block) string {
	var b strings.Builder
	for _, blk := range blocks {
		if tb, ok := blk.(ai.TextBlock); ok {
			b.WriteString(tb.Text)
		}
	}
	return b.String()
}
