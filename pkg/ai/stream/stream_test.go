package stream_test

import (
	"context"
	"errors"
	"iter"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/stream"
)

type stubProvider func(ctx context.Context, req ai.Request) iter.Seq2[stream.Event, error]

func (f stubProvider) Stream(ctx context.Context, req ai.Request) iter.Seq2[stream.Event, error] {
	return f(ctx, req)
}

func TestCompleteReturnsDoneMessage(t *testing.T) {
	want := &ai.AssistantMessage{Model: "deepseek-chat"}
	p := stubProvider(func(context.Context, ai.Request) iter.Seq2[stream.Event, error] {
		return func(yield func(stream.Event, error) bool) {
			if !yield(stream.TextDeltaEvent{Index: 0, Delta: "hi"}, nil) {
				return
			}
			yield(stream.DoneEvent{Message: want}, nil)
		}
	})

	got, err := stream.Complete(context.Background(), p, ai.Request{})
	if err != nil {
		t.Fatalf("期望无错误，实际: %v", err)
	}
	if got != want {
		t.Fatalf("返回消息 = %v，期望 %v", got, want)
	}
}

func TestCompleteErrorsWhenStreamEndsWithoutDoneMessage(t *testing.T) {
	p := stubProvider(func(context.Context, ai.Request) iter.Seq2[stream.Event, error] {
		return func(yield func(stream.Event, error) bool) {
			yield(stream.TextDeltaEvent{Index: 0, Delta: "half"}, nil)
		}
	})

	got, err := stream.Complete(context.Background(), p, ai.Request{})
	if err == nil {
		t.Fatal("缺少 DoneEvent 时应当返回错误，避免 (nil, nil)")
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
		seq  func(yield func(stream.Event, error) bool)
	}{
		{
			name: "ErrorEvent 与 err 同次产出",
			seq: func(yield func(stream.Event, error) bool) {
				yield(stream.ErrorEvent{Partial: wantPartial}, wantErr)
			},
		},
		{
			name: "ErrorEvent 先于 err 产出",
			seq: func(yield func(stream.Event, error) bool) {
				if !yield(stream.ErrorEvent{Partial: wantPartial}, nil) {
					return
				}
				yield(nil, wantErr)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := stubProvider(func(context.Context, ai.Request) iter.Seq2[stream.Event, error] {
				return tc.seq
			})
			got, err := stream.Complete(context.Background(), p, ai.Request{})
			if !errors.Is(err, wantErr) {
				t.Fatalf("err = %v，期望 %v", err, wantErr)
			}
			if got != wantPartial {
				t.Fatalf("partial = %v，期望 %v", got, wantPartial)
			}
		})
	}
}
