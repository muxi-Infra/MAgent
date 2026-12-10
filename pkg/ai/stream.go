package ai

import (
	"context"
	"errors"
	"iter"
)

// ErrIncompleteStream 表示流正常结束但未产出 StreamDoneEvent。
var ErrIncompleteStream = errors.New("ai: stream ended without done message")

// StreamEvent 是模型调用流中的事件，统一使用值类型。
type StreamEvent interface{ isStreamEvent() }

type (
	// StreamStartEvent 表示流开始，携带半成品消息。
	StreamStartEvent struct{ Partial *AssistantMessage }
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
		ToolCall ToolCallBlock
	}
	// StreamDoneEvent 表示流正常结束，携带完整消息与用量。
	StreamDoneEvent struct{ Message *AssistantMessage }
	// StreamErrorEvent 表示流异常结束，携带已产出的半成品消息。
	StreamErrorEvent struct{ Partial *AssistantMessage }
)

func (StreamStartEvent) isStreamEvent()   {}
func (TextStartEvent) isStreamEvent()     {}
func (TextDeltaEvent) isStreamEvent()     {}
func (TextEndEvent) isStreamEvent()       {}
func (ThinkingStartEvent) isStreamEvent() {}
func (ThinkingDeltaEvent) isStreamEvent() {}
func (ThinkingEndEvent) isStreamEvent()   {}
func (ToolCallStartEvent) isStreamEvent() {}
func (ToolCallDeltaEvent) isStreamEvent() {}
func (ToolCallEndEvent) isStreamEvent()   {}
func (StreamDoneEvent) isStreamEvent()    {}
func (StreamErrorEvent) isStreamEvent()   {}

// Provider 是模型调用流的提供者。
type Provider interface {
	Stream(ctx context.Context, req Request) iter.Seq2[StreamEvent, error]
}

// ProviderFunc 把函数适配成 Provider，测试和中间件用。
type ProviderFunc func(ctx context.Context, req Request) iter.Seq2[StreamEvent, error]

// Stream 实现 Provider。
func (f ProviderFunc) Stream(ctx context.Context, req Request) iter.Seq2[StreamEvent, error] {
	return f(ctx, req)
}

// ProviderMiddleware 是模型调用流提供者的中间件，用于组合重试、观测等横切能力。
type ProviderMiddleware func(next Provider) Provider

// Complete 消费模型调用流并返回最终消息；出错时尽可能保留已产出的部分消息。
func Complete(ctx context.Context, p Provider, req Request) (*AssistantMessage, error) {
	var final, partial *AssistantMessage
	for ev, err := range p.Stream(ctx, req) {
		if ee, ok := ev.(StreamErrorEvent); ok && ee.Partial != nil {
			partial = ee.Partial
		}
		if err != nil {
			return partial, err
		}
		if done, ok := ev.(StreamDoneEvent); ok {
			final = done.Message
		}
	}
	if final == nil {
		// 保证流提前结束且缺失终态消息时显式返回哨兵错误，供调用方按契约判定
		return partial, ErrIncompleteStream
	}
	return final, nil
}
