package stream

import (
	"context"
	"errors"
	"iter"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// Event 是模型调用流中的事件。
type Event interface{ isStreamEvent() }

type (
	// StartEvent 表示流开始，携带半成品消息。
	StartEvent struct{ Partial *ai.AssistantMessage }
	// TextStartEvent 表示正文块开始。
	TextStartEvent struct{ Index int }
	// TextDeltaEvent 表示正文增量。
	TextDeltaEvent struct {
		Index int
		Delta string
	}
	// TextEndEvent 表示正文块结束。
	TextEndEvent struct {
		Index   int
		Content string
	}
	// ThinkingStartEvent 表示思考块开始。
	ThinkingStartEvent struct{ Index int }
	// ThinkingDeltaEvent 表示思考增量。
	ThinkingDeltaEvent struct {
		Index int
		Delta string
	}
	// ThinkingEndEvent 表示思考块结束。
	ThinkingEndEvent struct {
		Index   int
		Content string
	}
	// ToolCallStartEvent 表示工具调用开始。
	ToolCallStartEvent struct {
		Index    int
		ID, Name string
	}
	// ToolCallDeltaEvent 表示工具参数增量。
	ToolCallDeltaEvent struct {
		Index int
		Delta string
	}
	// ToolCallEndEvent 表示工具调用结束。
	ToolCallEndEvent struct {
		Index    int
		ToolCall ai.ToolCallBlock
	}
	// DoneEvent 表示流正常结束。
	DoneEvent struct{ Message *ai.AssistantMessage }
	// ErrorEvent 表示流异常结束。
	ErrorEvent struct{ Partial *ai.AssistantMessage }
)

func (StartEvent) isStreamEvent()         {}
func (TextStartEvent) isStreamEvent()     {}
func (TextDeltaEvent) isStreamEvent()     {}
func (TextEndEvent) isStreamEvent()       {}
func (ThinkingStartEvent) isStreamEvent() {}
func (ThinkingDeltaEvent) isStreamEvent() {}
func (ThinkingEndEvent) isStreamEvent()   {}
func (ToolCallStartEvent) isStreamEvent() {}
func (ToolCallDeltaEvent) isStreamEvent() {}
func (ToolCallEndEvent) isStreamEvent()   {}
func (DoneEvent) isStreamEvent()          {}
func (ErrorEvent) isStreamEvent()         {}

// Provider 是模型调用流的提供者。
type Provider interface {
	Stream(ctx context.Context, req ai.Request) iter.Seq2[Event, error]
}

// ProviderMiddleware 是模型调用流提供者的中间件。
type ProviderMiddleware func(next Provider) Provider

// Complete 完成模型调用流，返回最终消息。
func Complete(ctx context.Context, p Provider, req ai.Request) (*ai.AssistantMessage, error) {
	var final, partial *ai.AssistantMessage
	for ev, err := range p.Stream(ctx, req) {
		if ee, ok := ev.(ErrorEvent); ok && ee.Partial != nil {
			partial = ee.Partial
		}
		if err != nil {
			return partial, err
		}
		if done, ok := ev.(DoneEvent); ok {
			final = done.Message
		}
	}
	if final == nil {
		// 避免流提前结束时返回 (nil, nil) 导致调用方空指针解引用
		return partial, errors.New("stream: ended without done message")
	}
	return final, nil
}
