package agent

import (
	"context"
	"errors"
	"maps"
	"slices"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

type accumulator struct {
	meta   ai.AssistantMessage
	blocks map[int]ai.Content
}

// snapshot 给出截至当前的完整消息；工具参数不能与后续增量共享底层数组。
func (a *accumulator) snapshot() *ai.AssistantMessage {
	m := a.meta
	m.Content = make([]ai.Content, 0, len(a.blocks))
	for _, idx := range slices.Sorted(maps.Keys(a.blocks)) {
		block := a.blocks[idx]
		if c, ok := block.(ai.ToolCall); ok {
			c.Arguments = slices.Clone(c.Arguments)
			block = c
		}
		m.Content = append(m.Content, block)
	}
	return &m
}

// update 返回该事件是否需要发出 MessageUpdate。
func (a *accumulator) update(event ai.AssistantMessageEvent) bool {
	switch e := event.(type) {
	case ai.StreamStartEvent:
		if p := e.Partial; p != nil {
			// 生产端仍在填充 Content 与 Usage，此处只取开始事件的元信息。
			a.meta.API, a.meta.Provider, a.meta.Model = p.API, p.Provider, p.Model
			a.meta.ResponseModel, a.meta.ResponseID, a.meta.Timestamp = p.ResponseModel, p.ResponseID, p.Timestamp
		}
	case ai.TextStartEvent:
		a.blocks[e.Index] = ai.TextContent{}
	case ai.TextDeltaEvent:
		b, _ := a.blocks[e.Index].(ai.TextContent)
		b.Text += e.Delta
		a.blocks[e.Index] = b
		return true
	case ai.TextEndEvent:
		a.blocks[e.Index] = ai.TextContent{Text: e.Content}
		return true
	case ai.ThinkingStartEvent:
		a.blocks[e.Index] = ai.ThinkingContent{}
	case ai.ThinkingDeltaEvent:
		b, _ := a.blocks[e.Index].(ai.ThinkingContent)
		b.Thinking += e.Delta
		a.blocks[e.Index] = b
		return true
	case ai.ThinkingEndEvent:
		a.blocks[e.Index] = ai.ThinkingContent{Thinking: e.Content}
		return true
	case ai.ToolCallStartEvent:
		a.blocks[e.Index] = ai.ToolCall{ID: e.ID, Name: e.Name}
	case ai.ToolCallDeltaEvent:
		b, _ := a.blocks[e.Index].(ai.ToolCall)
		b.Arguments = append(b.Arguments, e.Delta...)
		a.blocks[e.Index] = b
		return true
	case ai.ToolCallEndEvent:
		a.blocks[e.Index] = e.ToolCall
		return true
	}
	return false
}

func (s *runState) streamTurn(request modelRequest) (finalMsg *ai.AssistantMessage, finalErr error) {
	startedAt := time.Now()
	capture, fullHistory, maxBytes := s.req.TraceConfig.capturePolicy()
	chatAttrs := []attribute.KeyValue{
		attribute.String("cozeloop.span_type", "model"),
		attribute.String("gen_ai.operation.name", "chat"),
		attribute.String("gen_ai.system", string(request.model.Provider)),
		attribute.String("gen_ai.provider.name", string(request.model.Provider)),
		attribute.String("gen_ai.request.model", string(request.model.ID)),
		attribute.Int("magent.turn_index", s.index),
	}
	if toolNames := extractToolNames(request.context.System.Tools); len(toolNames) > 0 {
		chatAttrs = append(chatAttrs, attribute.StringSlice("magent.llm.tools", toolNames))
	}
	if capture {
		if sysText := ClipTraceText(request.context.System.FullText(), max(maxBytes/2, 4096)); sysText != "" {
			chatAttrs = append(chatAttrs, attribute.String("gen_ai.system_instructions", sysText))
		}
		if in := summarizeChatInput(request.context, maxBytes, fullHistory); in != "" {
			chatAttrs = append(chatAttrs,
				attribute.String("cozeloop.input", in),
				attribute.String("gen_ai.prompt", in),
			)
		}
	}
	spanCtx, chatSpan := agentTracer().Start(s.ctx, "chat "+string(request.model.Provider)+"/"+string(request.model.ID),
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(chatAttrs...),
	)
	_ = spanCtx
	var (
		hasTTFT bool
		ttftMS  int64
	)
	defer func() {
		finishChatSpan(chatSpan, finalMsg, finalErr, ttftMS, hasTTFT, capture, maxBytes)
	}()

	a := accumulator{blocks: make(map[int]ai.Content), meta: ai.AssistantMessage{
		Model: request.model.ID, API: request.model.API, Provider: request.model.Provider,
		Timestamp: startedAt, StopReason: ai.StopReasonPending,
	}}
	s.partial = a.snapshot()
	if err := s.emit(MessageStart{Message: WrapMessage(s.partial)}); err != nil {
		return nil, err
	}
	if err := s.canceled(); err != nil {
		return failedAssistant(a.snapshot(), ai.StopReasonAborted, err)
	}
	stream, err := invoke(RunErrorModel, func() (*ai.AssistantMessageEventStream, error) {
		return s.req.StreamFn(request.model, request.context, request.options), nil
	})
	if err != nil {
		return failedAssistant(a.snapshot(), ai.StopReasonError, err)
	}
	if stream == nil {
		if canceled := s.canceled(); canceled != nil {
			return failedAssistant(a.snapshot(), ai.StopReasonAborted, canceled)
		}
		return failedAssistant(a.snapshot(), ai.StopReasonError, &RunError{Kind: RunErrorModel, Cause: ai.ErrIncompleteStream})
	}
	stop := context.AfterFunc(s.ctx, stream.Close)
	defer stream.Close()
	defer stop()
	for {
		event, ok := stream.Next()
		if err := s.canceled(); err != nil {
			return failedAssistant(a.snapshot(), ai.StopReasonAborted, err)
		}
		if !ok {
			return failedAssistant(a.snapshot(), ai.StopReasonError, &RunError{Kind: RunErrorModel, Cause: ai.ErrIncompleteStream})
		}
		switch e := event.(type) {
		case ai.StreamDoneEvent:
			if e.Message == nil || e.Message.StopReason == ai.StopReasonPending {
				return failedAssistant(a.snapshot(), ai.StopReasonError, &RunError{Kind: RunErrorModel, Cause: ai.ErrIncompleteStream})
			}
			switch e.Message.StopReason {
			case ai.StopReasonError:
				return e.Message, &RunError{Kind: RunErrorModel, Message: e.Message.ErrorMessage}
			case ai.StopReasonAborted:
				return e.Message, &RunError{Kind: RunErrorAborted, Message: e.Message.ErrorMessage, Cause: ErrAborted}
			}
			return e.Message, nil
		case ai.StreamErrorEvent:
			cause := e.Err
			if cause == nil {
				cause = ai.ErrIncompleteStream
			}
			m := e.Partial
			if m == nil {
				m = a.snapshot()
			}
			return failedAssistant(m, ai.StopReasonError, &RunError{Kind: RunErrorModel, Cause: cause})
		default:
			if a.update(event) {
				if !hasTTFT {
					hasTTFT = true
					ttftMS = time.Since(startedAt).Milliseconds()
				}
				if err := s.emit(MessageUpdate{Partial: a.snapshot()}); err != nil {
					return nil, err
				}
			}
		}
	}
}

func failedAssistant(partial *ai.AssistantMessage, reason ai.StopReason, err error) (*ai.AssistantMessage, error) {
	err = primary(err)
	msg := *partial
	msg.StopReason = reason
	msg.ErrorMessage = err.Error()
	if cause := errors.Unwrap(err); cause != nil {
		msg.ErrorMessage = cause.Error()
	}
	return &msg, err
}
