package ai

import (
	"context"
	"errors"
	"iter"
	"time"
)

// RetryPolicy 控制传输级重试。
type RetryPolicy struct {
	MaxRetries int
	BaseDelay  time.Duration
	MaxDelay   time.Duration
}

// DefaultRetryPolicy 是默认策略：最多重试两次，退避从 500ms 起，上限 8s。
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		MaxRetries: 2,
		BaseDelay:  500 * time.Millisecond,
		MaxDelay:   8 * time.Second,
	}
}

// WithRetry 返回一个只重试“第一个事件之前”失败的中间件。
// 已经发出事件之后再失败，直接透传，避免同一个回答重复输出。
func WithRetry(policy RetryPolicy) ProviderMiddleware {
	if policy.MaxRetries < 0 {
		policy.MaxRetries = 0
	}
	if policy.BaseDelay <= 0 {
		policy.BaseDelay = 500 * time.Millisecond
	}
	if policy.MaxDelay <= 0 {
		policy.MaxDelay = 8 * time.Second
	}

	return func(next Provider) Provider {
		return ProviderFunc(func(ctx context.Context, req Request) iter.Seq2[StreamEvent, error] {
			return func(yield func(StreamEvent, error) bool) {
				for attempt := 0; ; attempt++ {
					emitted := false
					var lastEvent StreamEvent
					var runErr error

					for ev, err := range next.Stream(ctx, req) {
						if err != nil {
							lastEvent, runErr = ev, err
							break
						}
						emitted = true
						if !yield(ev, nil) {
							return
						}
					}

					if runErr == nil {
						return
					}
					if emitted || attempt >= policy.MaxRetries || !isRetryable(runErr) {
						yield(lastEvent, runErr)
						return
					}

					timer := time.NewTimer(retryDelay(policy, attempt, runErr))
					select {
					case <-ctx.Done():
						timer.Stop()
						yield(lastEvent, ctx.Err())
						return
					case <-timer.C:
					}
				}
			}
		})
	}
}

func isRetryable(err error) bool {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var apiErr *APIError
	if errors.As(err, &apiErr) {
		return apiErr.Retryable
	}
	return false
}

func retryDelay(policy RetryPolicy, attempt int, err error) time.Duration {
	var apiErr *APIError
	if errors.As(err, &apiErr) && apiErr.RetryAfter > 0 {
		delay := time.Duration(apiErr.RetryAfter) * time.Second
		if delay > policy.MaxDelay {
			delay = policy.MaxDelay
		}
		return delay
	}

	delay := policy.BaseDelay << attempt
	if delay <= 0 || delay > policy.MaxDelay {
		delay = policy.MaxDelay
	}
	return delay
}
