package streamutil

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// MaxErrorMessageRunes 是归一化错误与诊断消息的 UTF-8 字符截断上限，防止超长响应体污染持久化存储。
const MaxErrorMessageRunes = 1024

const truncatedSuffix = "...(truncated)"

// ErrorDetail 承载各 Provider 从底层 HTTP 响应或 SSE 流事件中提取的结构化错误元数据。
type ErrorDetail struct {
	StatusCode   int
	ProviderCode string
	ErrorType    string
	Message      string
}

func isRetryableStatus(code int) bool {
	switch code {
	case http.StatusTooManyRequests, http.StatusInternalServerError, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	default:
		return false
	}
}

type statusCoder interface {
	StatusCode() int
}

var nonOverflowErrorTokens = map[string]struct{}{
	"rate_limit_error":           {},
	"rate_limit_exceeded":        {},
	"overloaded_error":           {},
	"authentication_error":       {},
	"permission_error":           {},
	"server_error":               {},
	"insufficient_quota":         {},
	"billing_hard_limit_reached": {},
	"resource_exhausted":         {},
}

var overflowProviderCodes = map[string]struct{}{
	"context_length_exceeded":       {},
	"context_window_exceeded":       {},
	"prompt_too_long":               {},
	"request_too_large":             {},
	"input_too_long":                {},
	"model_context_window_exceeded": {},
}

var overflowMessagePhrases = []string{
	"prompt is too long",
	"prompt too long",
	"input length and max_tokens exceed context limit",
	"exceeds the context window",
	"exceeds context window",
	"context window exceeded",
	"maximum context length",
	"context_length_exceeded",
	"exceeds the maximum number of tokens",
	"token count exceeds",
	"input tokens exceed",
	"prompt tokens exceed",
	"total tokens exceed",
	"request tokens exceed",
	"tokens exceed context",
	"tokens exceed the context",
	"too many tokens",
	"request payload size exceeds",
	"request exceeds the maximum size",
	"input is too long",
	"input too long",
	"range of input length",
	"payload too large",
	"request entity too large",
	"request too large",
}

func isRateLimitMessage(msg string) bool {
	return strings.Contains(msg, "tokens per min") ||
		strings.Contains(msg, "tokens per day") ||
		strings.Contains(msg, "rate limit") ||
		strings.Contains(msg, "(tpm)") ||
		strings.Contains(msg, "(tpd)")
}

// IsContextOverflow 基于状态码、供应商错误码与消息特征判定该错误是否为上下文溢出。
// 明确排除认证（401/403）、限流（429/TPM/TPD）与服务端异常（5xx），避免误触发压缩重试。
func IsContextOverflow(detail ErrorDetail) bool {
	switch {
	case detail.StatusCode == http.StatusUnauthorized || detail.StatusCode == http.StatusForbidden:
		return false
	case detail.StatusCode == http.StatusTooManyRequests || detail.StatusCode >= 500:
		return false
	}

	code := strings.ToLower(strings.TrimSpace(detail.ProviderCode))
	errType := strings.ToLower(strings.TrimSpace(detail.ErrorType))
	if _, excluded := nonOverflowErrorTokens[code]; excluded {
		return false
	}
	if _, excluded := nonOverflowErrorTokens[errType]; excluded {
		return false
	}

	msg := strings.ToLower(strings.TrimSpace(detail.Message))
	// 部分兼容网关（如 Groq）在 TPM/TPD 超限时返回 HTTP 413 且文案含 "request too large"，须先排除限流报文。
	if isRateLimitMessage(msg) {
		return false
	}

	if detail.StatusCode == http.StatusRequestEntityTooLarge {
		return true
	}
	if _, ok := overflowProviderCodes[code]; ok {
		return true
	}
	if _, ok := overflowProviderCodes[errType]; ok {
		return true
	}

	// 允许 HTTP 4xx、HTTP 200（SSE 流内错误）以及未知状态码（0）继续按消息特征判定。
	if detail.StatusCode != 0 && detail.StatusCode != http.StatusOK && (detail.StatusCode < 400 || detail.StatusCode >= 500) {
		return false
	}

	if msg == "" {
		return false
	}
	for _, phrase := range overflowMessagePhrases {
		if strings.Contains(msg, phrase) {
			return true
		}
	}
	if strings.Contains(msg, "input token count") && strings.Contains(msg, "exceed") {
		return true
	}
	if strings.Contains(msg, "context length") &&
		(strings.Contains(msg, "exceed") || strings.Contains(msg, "limit") || strings.Contains(msg, "maximum") || strings.Contains(msg, "too long")) {
		return true
	}
	if strings.Contains(msg, "token limit") &&
		(strings.Contains(msg, "exceed") || strings.Contains(msg, "reach") || strings.Contains(msg, "maximum")) {
		return true
	}
	return false
}

// TruncateMessage 按 UTF-8 rune 上限安全截断过长错误文本，保证结果为合法 UTF-8 且总 rune 数不超过上限。
func TruncateMessage(msg string, maxRunes int) string {
	if !utf8.ValidString(msg) {
		msg = strings.ToValidUTF8(msg, "\uFFFD")
	}
	if maxRunes <= 0 {
		maxRunes = MaxErrorMessageRunes
	}
	if utf8.RuneCountInString(msg) <= maxRunes {
		return msg
	}
	suffixRunes := utf8.RuneCountInString(truncatedSuffix)
	if maxRunes <= suffixRunes {
		runes := []rune(msg)
		return string(runes[:maxRunes])
	}
	keep := maxRunes - suffixRunes
	count := 0
	for i := range msg {
		if count == keep {
			return msg[:i] + truncatedSuffix
		}
		count++
	}
	return msg
}

// WrapErrorWithDetail 结合 Provider 提取的结构化错误元数据，将底层错误归一为 *ai.ModelsError。
// 溢出判定基于未截断的完整消息执行，随后对 ModelsError.Message 执行 UTF-8 安全截断并保留原始 Cause。
func WrapErrorWithDetail(ctx context.Context, err error, detail ErrorDetail) *ai.ModelsError {
	if err == nil {
		return nil
	}
	var me *ai.ModelsError
	if errors.As(err, &me) {
		return me
	}
	rawMsg := err.Error()
	truncatedMsg := TruncateMessage(rawMsg, MaxErrorMessageRunes)

	if ctx != nil && ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return &ai.ModelsError{
			Code:      ai.ModelsErrorStream,
			Message:   truncatedMsg,
			Cause:     err,
			Retryable: false,
		}
	}

	statusCode := detail.StatusCode
	if statusCode == 0 {
		var sc statusCoder
		if errors.As(err, &sc) {
			statusCode = sc.StatusCode()
		}
	}
	detail.StatusCode = statusCode
	if detail.Message == "" {
		detail.Message = rawMsg
	}

	switch {
	case statusCode == http.StatusUnauthorized || statusCode == http.StatusForbidden:
		return &ai.ModelsError{Code: ai.ModelsErrorAuth, Message: truncatedMsg, Cause: err, Retryable: false}
	case isRetryableStatus(statusCode):
		return &ai.ModelsError{Code: ai.ModelsErrorProvider, Message: truncatedMsg, Cause: err, Retryable: true}
	case IsContextOverflow(detail):
		return &ai.ModelsError{Code: ai.ModelsErrorContextOverflow, Message: truncatedMsg, Cause: err, Retryable: false}
	case statusCode >= 400 && statusCode < 500:
		return &ai.ModelsError{Code: ai.ModelsErrorValidation, Message: truncatedMsg, Cause: err, Retryable: false}
	}

	var netErr net.Error
	if errors.As(err, &netErr) {
		return &ai.ModelsError{Code: ai.ModelsErrorStream, Message: truncatedMsg, Cause: err, Retryable: netErr.Timeout()}
	}

	return &ai.ModelsError{Code: ai.ModelsErrorProvider, Message: truncatedMsg, Cause: err, Retryable: false}
}
