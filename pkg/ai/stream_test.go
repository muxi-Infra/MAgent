package ai_test

import (
	"context"
	"errors"
	"iter"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type stubProvider func(ctx context.Context, req ai.Request) iter.Seq2[ai.StreamEvent, error]

func (f stubProvider) Stream(ctx context.Context, req ai.Request) iter.Seq2[ai.StreamEvent, error] {
	return f(ctx, req)
}

func TestCompleteReturnsDoneMessage(t *testing.T) {
	want := &ai.AssistantMessage{Model: "deepseek-chat"}
	p := stubProvider(func(context.Context, ai.Request) iter.Seq2[ai.StreamEvent, error] {
		return func(yield func(ai.StreamEvent, error) bool) {
			if !yield(ai.TextDeltaEvent{Index: 0, Delta: "hi"}, nil) {
				return
			}
			yield(ai.StreamDoneEvent{Message: want}, nil)
		}
	})

	got, err := ai.Complete(context.Background(), p, ai.Request{})
	if err != nil {
		t.Fatalf("期望无错误，实际: %v", err)
	}
	if got != want {
		t.Fatalf("返回消息 = %v，期望 %v", got, want)
	}
}

func TestCompleteErrorsWhenStreamEndsWithoutDoneMessage(t *testing.T) {
	p := stubProvider(func(context.Context, ai.Request) iter.Seq2[ai.StreamEvent, error] {
		return func(yield func(ai.StreamEvent, error) bool) {
			yield(ai.TextDeltaEvent{Index: 0, Delta: "half"}, nil)
		}
	})

	got, err := ai.Complete(context.Background(), p, ai.Request{})
	if !errors.Is(err, ai.ErrIncompleteStream) {
		t.Fatalf("缺少 StreamDoneEvent 时应返回 ErrIncompleteStream，实际: %v", err)
	}
	if got != nil {
		t.Errorf("未产生 Partial 时应返回 nil 消息，实际: %v", got)
	}
}

func TestCompletePreservesPartialOnError(t *testing.T) {
	wantPartial := &ai.AssistantMessage{Model: "deepseek-chat"}
	wantErr := errors.New("network reset")

	cases := []struct {
		name string
		seq  func(yield func(ai.StreamEvent, error) bool)
	}{
		{
			name: "StreamErrorEvent 与 err 同次产出",
			seq: func(yield func(ai.StreamEvent, error) bool) {
				yield(ai.StreamErrorEvent{Partial: wantPartial}, wantErr)
			},
		},
		{
			name: "StreamErrorEvent 先于 err 产出",
			seq: func(yield func(ai.StreamEvent, error) bool) {
				if !yield(ai.StreamErrorEvent{Partial: wantPartial}, nil) {
					return
				}
				yield(nil, wantErr)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := stubProvider(func(context.Context, ai.Request) iter.Seq2[ai.StreamEvent, error] {
				return tc.seq
			})
			got, err := ai.Complete(context.Background(), p, ai.Request{})
			if !errors.Is(err, wantErr) {
				t.Fatalf("err = %v，期望 %v", err, wantErr)
			}
			if got != wantPartial {
				t.Fatalf("partial = %v，期望 %v", got, wantPartial)
			}
		})
	}
}
