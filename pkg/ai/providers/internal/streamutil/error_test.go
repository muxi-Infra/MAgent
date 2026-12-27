package streamutil_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/internal/streamutil"
)

func TestIsContextOverflow(t *testing.T) {
	cases := []struct {
		name   string
		detail streamutil.ErrorDetail
		want   bool
	}{
		// 正例：三家官方 + 流内 200 + 兼容厂商 + HTTP 413
		{
			name: "anthropic 400 prompt too long",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusBadRequest,
				ErrorType:  "invalid_request_error",
				Message:    "prompt is too long: 205000 tokens > 200000 maximum",
			},
			want: true,
		},
		{
			name: "anthropic 200 SSE prompt too long",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusOK,
				ErrorType:  "invalid_request_error",
				Message:    "input length and max_tokens exceed context limit: 198000 + 8192 > 200000",
			},
			want: true,
		},
		{
			name: "openai completions context_length_exceeded code",
			detail: streamutil.ErrorDetail{
				StatusCode:   http.StatusBadRequest,
				ProviderCode: "context_length_exceeded",
				ErrorType:    "invalid_request_error",
				Message:      "This model's maximum context length is 128000 tokens.",
			},
			want: true,
		},
		{
			name: "openai responses 200 SSE context_length_exceeded",
			detail: streamutil.ErrorDetail{
				StatusCode:   http.StatusOK,
				ProviderCode: "context_length_exceeded",
				Message:      "Your input exceeds the context window of this model.",
			},
			want: true,
		},
		{
			name: "deepseek compat message without code",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusBadRequest,
				ErrorType:  "invalid_request_error",
				Message:    "This model's maximum context length is 65536 tokens. However, you requested 70000 tokens.",
			},
			want: true,
		},
		{
			name: "qwen dashscope range of input length",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusBadRequest,
				Message:    "Range of input length should be [1, 129024]",
			},
			want: true,
		},
		{
			name: "google 400 INVALID_ARGUMENT token count exceeds",
			detail: streamutil.ErrorDetail{
				StatusCode:   http.StatusBadRequest,
				ProviderCode: "INVALID_ARGUMENT",
				Message:      "The input token count (1050000) exceeds the maximum number of tokens allowed (1048576).",
			},
			want: true,
		},
		{
			name: "http 413 plain html from reverse proxy",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusRequestEntityTooLarge,
				Message:    "<html><title>413 Request Entity Too Large</title></html>",
			},
			want: true,
		},
		{
			name: "http 422 unprocessable entity too many tokens",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusUnprocessableEntity,
				Message:    "Input validation error: inputs tokens + max_new_tokens must be <= 32768 (too many tokens)",
			},
			want: true,
		},

		// 负例：认证、限流（含 TPM）、服务端错误、普通参数错误绝不误判
		{
			name: "401 auth error",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusUnauthorized,
				Message:    "invalid auth token",
			},
			want: false,
		},
		{
			name: "403 forbidden",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusForbidden,
				Message:    "permission denied",
			},
			want: false,
		},
		{
			name: "429 TPM rate limit must not trigger overflow",
			detail: streamutil.ErrorDetail{
				StatusCode:   http.StatusTooManyRequests,
				ProviderCode: "rate_limit_exceeded",
				Message:      "Request too large for gpt-4o on tokens per min (TPM): Limit 30000, Requested 40000.",
			},
			want: false,
		},
		{
			name: "200 SSE rate_limit_error must not trigger overflow",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusOK,
				ErrorType:  "rate_limit_error",
				Message:    "Number of request tokens has exceeded your per-minute rate limit",
			},
			want: false,
		},
		{
			name: "200 SSE overloaded_error",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusOK,
				ErrorType:  "overloaded_error",
				Message:    "Overloaded",
			},
			want: false,
		},
		{
			name: "500 internal server error",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusInternalServerError,
				Message:    "prompt is too long",
			},
			want: false,
		},
		{
			name: "400 ordinary validation error",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusBadRequest,
				ErrorType:  "invalid_request_error",
				Message:    "temperature must be between 0 and 2",
			},
			want: false,
		},
		{
			name: "400 max_tokens output limit validation error",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusBadRequest,
				ErrorType:  "invalid_request_error",
				Message:    "max_tokens: 999999 > 8192, which is the maximum allowed number of output tokens for this model",
			},
			want: false,
		},
		{
			name: "400 max_tokens exceeds model limit must not overflow",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusBadRequest,
				ErrorType:  "invalid_request_error",
				Message:    "max_tokens exceeds model limit of 8192",
			},
			want: false,
		},
		{
			name: "400 max_completion_tokens exceeds limit must not overflow",
			detail: streamutil.ErrorDetail{
				StatusCode:   http.StatusBadRequest,
				ProviderCode: "max_tokens_exceeded",
				Message:      "max_completion_tokens exceeds 16384 output tokens",
			},
			want: false,
		},
		{
			name: "400 output tokens exceed limit must not overflow",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusBadRequest,
				Message:    "output tokens exceed maximum allowed value",
			},
			want: false,
		},
		{
			name: "413 TPM rate limit from gateway must not overflow",
			detail: streamutil.ErrorDetail{
				StatusCode: http.StatusRequestEntityTooLarge,
				ErrorType:  "tokens",
				Message:    "Request too large for model llama-3 on tokens per minute (TPM): Limit 6000, Requested 7500.",
			},
			want: false,
		},
		{
			name: "google 400 ordinary INVALID_ARGUMENT",
			detail: streamutil.ErrorDetail{
				StatusCode:   http.StatusBadRequest,
				ProviderCode: "INVALID_ARGUMENT",
				Message:      "Unable to submit request because it has an empty text parameter.",
			},
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := streamutil.IsContextOverflow(tc.detail); got != tc.want {
				t.Fatalf("IsContextOverflow(%+v) = %v, want %v", tc.detail, got, tc.want)
			}
		})
	}
}

func TestEmitterFailWithDetail_OverflowSingleDiagnosticAndTruncation(t *testing.T) {
	// 构造超过 1024 runes 的中文+英文长错误体，并将关键溢出短语放在末尾以验证先判定后截断。
	hugeBody := strings.Repeat("超长错误载荷AB", 200) + " prompt is too long: 205000 tokens > 200000 maximum"
	rawErr := errors.New(hugeBody)

	s, sink := ai.NewAssistantMessageEventStream()
	emitter := streamutil.NewEmitter(&ai.Model{BaseModel: ai.BaseModel{ID: "m", Provider: "anthropic", API: ai.APIAnthropicMessages}}, sink)
	emitter.StatusTracker().Set(http.StatusBadRequest)
	emitter.FailWithDetail(context.Background(), rawErr, streamutil.ErrorDetail{
		StatusCode: http.StatusBadRequest,
		ErrorType:  "invalid_request_error",
		Message:    hugeBody,
	}, ai.Usage{})

	msg, err := s.Result()
	if err == nil || msg == nil {
		t.Fatalf("expected error and partial message, got msg=%+v err=%v", msg, err)
	}
	var me *ai.ModelsError
	if !errors.As(err, &me) {
		t.Fatalf("expected *ai.ModelsError, got %T (%v)", err, err)
	}
	if me.Code != ai.ModelsErrorContextOverflow || me.Retryable {
		t.Fatalf("ModelsError = %+v, want Code=%q Retryable=false", me, ai.ModelsErrorContextOverflow)
	}
	if !errors.Is(err, rawErr) {
		t.Fatalf("expected ModelsError.Cause to preserve rawErr")
	}
	if !utf8.ValidString(me.Message) || utf8.RuneCountInString(me.Message) > streamutil.MaxErrorMessageRunes {
		t.Fatalf("ModelsError.Message not safely truncated: runes=%d valid=%v", utf8.RuneCountInString(me.Message), utf8.ValidString(me.Message))
	}
	if !strings.HasSuffix(me.Message, "...(truncated)") {
		t.Fatalf("expected truncated suffix on ModelsError.Message, got tail %q", me.Message[max(0, len(me.Message)-30):])
	}
	if len(msg.Diagnostics) != 1 {
		t.Fatalf("expected exactly 1 diagnostic, got %d: %+v", len(msg.Diagnostics), msg.Diagnostics)
	}
	diag := msg.Diagnostics[0]
	if !diag.Overflow || diag.Code != string(ai.ModelsErrorContextOverflow) || diag.Message != me.Message {
		t.Fatalf("unexpected diagnostic: %+v (want Overflow=true Code=%q Message=%q)", diag, ai.ModelsErrorContextOverflow, me.Message)
	}
	if msg.ErrorMessage != me.Message {
		t.Fatalf("ErrorMessage = %q, want %q", msg.ErrorMessage, me.Message)
	}
}

func TestTruncateMessage_InvalidUTF8BecomesValid(t *testing.T) {
	raw := string([]byte{0xff, 0xfe, 'a', 'b'}) + strings.Repeat("中", 20)
	got := streamutil.TruncateMessage(raw, 20)
	if !utf8.ValidString(got) {
		t.Fatalf("expected valid UTF-8 after truncation, got %x", []byte(got))
	}
	if utf8.RuneCountInString(got) > 20 || !strings.HasSuffix(got, "...(truncated)") {
		t.Fatalf("unexpected truncated result: %q (runes=%d)", got, utf8.RuneCountInString(got))
	}
}
