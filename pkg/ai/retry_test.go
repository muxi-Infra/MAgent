package ai_test

import (
	"context"
	"errors"
	"iter"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestWithRetryRetriesBeforeFirstEvent(t *testing.T) {
	attempts := 0
	provider := ai.ProviderFunc(func(_ context.Context, _ ai.Request) iter.Seq2[ai.StreamEvent, error] {
		return func(yield func(ai.StreamEvent, error) bool) {
			attempts++
			if attempts < 3 {
				yield(ai.StreamErrorEvent{}, &ai.APIError{StatusCode: 500, Retryable: true})
				return
			}
			yield(ai.StreamDoneEvent{Message: &ai.AssistantMessage{StopReason: ai.StopNormal}}, nil)
		}
	})

	wrapped := ai.WithRetry(ai.RetryPolicy{MaxRetries: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond})(provider)

	var events int
	for _, err := range wrapped.Stream(context.Background(), ai.Request{}) {
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		events++
	}

	if attempts != 3 {
		t.Fatalf("attempts = %d, want 3", attempts)
	}
	if events != 1 {
		t.Fatalf("events = %d, want 1", events)
	}
}

func TestWithRetryDoesNotRetryAfterEvent(t *testing.T) {
	attempts := 0
	provider := ai.ProviderFunc(func(_ context.Context, _ ai.Request) iter.Seq2[ai.StreamEvent, error] {
		return func(yield func(ai.StreamEvent, error) bool) {
			attempts++
			if !yield(ai.StreamStartEvent{}, nil) {
				return
			}
			yield(ai.StreamErrorEvent{}, &ai.APIError{StatusCode: 500, Retryable: true})
		}
	})

	wrapped := ai.WithRetry(ai.RetryPolicy{MaxRetries: 3, BaseDelay: time.Millisecond, MaxDelay: time.Millisecond})(provider)

	var gotErr error
	for _, err := range wrapped.Stream(context.Background(), ai.Request{}) {
		if err != nil {
			gotErr = err
		}
	}

	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1", attempts)
	}
	var apiErr *ai.APIError
	if !errors.As(gotErr, &apiErr) {
		t.Fatalf("error = %v, want *ai.APIError", gotErr)
	}
}

func TestWithRetryStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	provider := ai.ProviderFunc(func(_ context.Context, _ ai.Request) iter.Seq2[ai.StreamEvent, error] {
		return func(yield func(ai.StreamEvent, error) bool) {
			cancel()
			yield(ai.StreamErrorEvent{}, &ai.APIError{StatusCode: 500, Retryable: true})
		}
	})

	wrapped := ai.WithRetry(ai.RetryPolicy{MaxRetries: 3, BaseDelay: time.Second, MaxDelay: time.Second})(provider)

	var gotErr error
	for _, err := range wrapped.Stream(ctx, ai.Request{}) {
		if err != nil {
			gotErr = err
		}
	}
	if !errors.Is(gotErr, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", gotErr)
	}
}
