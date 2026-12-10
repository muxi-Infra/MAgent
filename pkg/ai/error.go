package ai

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
)

// APIError 是上游 HTTP 或 SDK 返回的错误。
type APIError struct {
	StatusCode int
	Code       string
	Message    string
	RetryAfter int
	Retryable  bool
}

// ErrAuthMissing 表示没有提供 API Key 或认证头。
var ErrAuthMissing = errors.New("ai: missing credentials")

// Error 实现 error 接口。
func (e *APIError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("ai: api error %d (%s): %s", e.StatusCode, e.Code, e.Message)
	}
	return fmt.Sprintf("ai: api error %d: %s", e.StatusCode, e.Message)
}

// OverflowError 表示上下文溢出，会话层看到它就触发压缩。
type OverflowError struct {
	Cause         error
	ContextWindow int
	InputTokens   int
}

// Error 实现 error 接口。
func (e *OverflowError) Error() string {
	return fmt.Sprintf("ai: context overflow (%d > %d tokens)", e.InputTokens, e.ContextWindow)
}

// Unwrap 返回底层错误。
func (e *OverflowError) Unwrap() error { return e.Cause }

var overflowPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)context length`),
	regexp.MustCompile(`(?i)maximum context`),
	regexp.MustCompile(`(?i)too many tokens`),
	regexp.MustCompile(`(?i)prompt is too long`),
	regexp.MustCompile(`(?i)reduce the length of the messages`),
}

// ClassifyOverflow 做三重检测：错误文案、token 对比、零输出截断。
// 429 限流不算溢出，401/403 和参数错误原样返回。
func ClassifyOverflow(err error, msg *AssistantMessage, contextWindow int) error {
	if err != nil {
		// 取消和超时不是溢出，原样返回。
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		var oe *OverflowError
		if errors.As(err, &oe) {
			return err
		}
		var apiErr *APIError
		if errors.As(err, &apiErr) {
			if apiErr.StatusCode != http.StatusTooManyRequests {
				for _, re := range overflowPatterns {
					if re.MatchString(apiErr.Message) {
						return &OverflowError{
							Cause:         err,
							ContextWindow: contextWindow,
							InputTokens:   inputTokens(msg),
						}
					}
				}
			}
			return err
		}
	}

	if msg == nil {
		return err
	}

	// 第二重：provider 没报错，但返回的用量已经超过窗口，属于静默溢出。
	if contextWindow > 0 && msg.Usage.Input+msg.Usage.CacheRead > contextWindow {
		return &OverflowError{
			Cause:         err,
			ContextWindow: contextWindow,
			InputTokens:   inputTokens(msg),
		}
	}

	// 第三重：被 length 截断且一个字都没输出，说明没有可用的输出空间。
	if msg.StopReason == StopLength && textLen(msg) == 0 {
		return &OverflowError{
			Cause:         err,
			ContextWindow: contextWindow,
			InputTokens:   inputTokens(msg),
		}
	}

	return err
}

func inputTokens(msg *AssistantMessage) int {
	if msg == nil {
		return 0
	}
	return msg.Usage.Input + msg.Usage.CacheRead
}

func textLen(msg *AssistantMessage) int {
	if msg == nil {
		return 0
	}
	n := 0
	for _, b := range msg.Content {
		if t, ok := b.(TextBlock); ok {
			n += len(t.Text)
		}
	}
	return n
}
