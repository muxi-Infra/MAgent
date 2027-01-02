package anthropic_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/anthropic"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func sseResponse(body string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestAnthropicStreamThinkingTextToolAndCost(t *testing.T) {
	var gotBody map[string]any
	var gotAPIKey string
	var gotDefaultHeader string
	var gotDroppedHeader string

	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotAPIKey = r.Header.Get("X-Api-Key")
			gotDefaultHeader = r.Header.Get("X-Default")
			gotDroppedHeader = r.Header.Get("X-Drop")
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotBody)

			events := []struct {
				name string
				data string
			}{
				{"message_start", `{"type":"message_start","message":{"id":"msg_1","type":"message","role":"assistant","model":"claude-sonnet-4-20250514","content":[],"stop_reason":null,"usage":{"input_tokens":1000,"cache_read_input_tokens":400,"cache_creation_input_tokens":100,"output_tokens":1}}}`},
				{"content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}`},
				{"content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"let me check"}}`},
				{"content_block_delta", `{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig_123"}}`},
				{"content_block_stop", `{"type":"content_block_stop","index":0}`},
				{"content_block_start", `{"type":"content_block_start","index":1,"content_block":{"type":"text","text":""}}`},
				{"content_block_delta", `{"type":"content_block_delta","index":1,"delta":{"type":"text_delta","text":"calling tool"}}`},
				{"content_block_stop", `{"type":"content_block_stop","index":1}`},
				{"content_block_start", `{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","id":"toolu_1","name":"ls","input":{}}}`},
				{"content_block_delta", `{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"{\"dir\":\"."}}`},
				{"content_block_delta", `{"type":"content_block_delta","index":2,"delta":{"type":"input_json_delta","partial_json":"\"}"}}`},
				{"content_block_stop", `{"type":"content_block_stop","index":2}`},
				{"message_delta", `{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":250}}`},
				{"message_stop", `{"type":"message_stop"}`},
			}
			var sb strings.Builder
			for _, ev := range events {
				fmt.Fprintf(&sb, "event: %s\ndata: %s\n\n", ev.name, ev.data)
			}
			return sseResponse(sb.String()), nil
		}),
	}

	p := anthropic.New(anthropic.WithHTTPClient(client))
	model := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "claude-sonnet-4-20250514",
			Provider: "anthropic",
			API:      ai.APIAnthropicMessages,
			BaseURL:  "https://api.anthropic.com",
			Headers:  map[string]string{"X-Default": "keep", "X-Drop": "remove-me"},
			Cost: ai.ModelCost{
				Input:      20,
				Output:     100,
				CacheRead:  2,
				CacheWrite: 25,
			},
		},
	}
	reqCtx := ai.RequestContext{
		System: ai.SystemState{
			Text: "you are helpful",
			Tools: []ai.Tool{{
				Name:        "ls",
				Description: "list dir",
				Parameters:  json.RawMessage(`{"type":"object","properties":{"dir":{"type":"string"}},"required":["dir"]}`),
			}},
		},
		Messages: []ai.Message{
			ai.NewUserText("list files"),
			&ai.AssistantMessage{
				Content: []ai.Content{
					ai.ToolCall{ID: "t1", Name: "ls", Arguments: json.RawMessage(`{"dir":"/"}`)},
					ai.ToolCall{ID: "t2", Name: "ls", Arguments: json.RawMessage(`{"dir":"/tmp"}`)},
				},
			},
			&ai.ToolResultMessage{ToolCallID: "t1", Content: []ai.Content{ai.TextContent{Text: "a"}}},
			&ai.ToolResultMessage{ToolCallID: "t2", Content: []ai.Content{ai.TextContent{Text: "b"}}},
		},
	}
	temp := 0.5
	opts := ai.StreamOptions{
		Ctx:    context.Background(),
		APIKey: "sk-ant-test",
		Generation: ai.GenerationOptions{
			ThinkingLevel: ai.ThinkingLow,
			Temperature:   &temp,
			MaxTokens:     8192,
		},
		Cache: ai.CacheOptions{
			Retention: ai.CacheRetentionShort,
		},
		Transport: ai.TransportOptions{
			Headers: map[string]*string{"X-Drop": nil},
		},
	}

	msg, err := p.Stream(model, reqCtx, opts).Result()
	if err != nil {
		t.Fatalf("Result error: %v", err)
	}
	if gotAPIKey != "sk-ant-test" || gotDefaultHeader != "keep" || gotDroppedHeader != "" {
		t.Fatalf("unexpected headers: key=%q default=%q dropped=%q", gotAPIKey, gotDefaultHeader, gotDroppedHeader)
	}
	if gotBody["temperature"] != 0.5 || gotBody["max_tokens"] != float64(8192) {
		t.Fatalf("unexpected temperature/max_tokens: temp=%v max_tokens=%v", gotBody["temperature"], gotBody["max_tokens"])
	}
	// 验证 system cache_control 与 thinking 请求体语义一致
	sysBlocks, _ := gotBody["system"].([]any)
	if len(sysBlocks) != 1 {
		t.Fatalf("expected 1 system block, got %v", gotBody["system"])
	}
	sysBlock, _ := sysBlocks[0].(map[string]any)
	if cc, ok := sysBlock["cache_control"].(map[string]any); !ok || cc["type"] != "ephemeral" {
		t.Fatalf("expected system cache_control=ephemeral, got %v", sysBlock["cache_control"])
	}
	if thinking, ok := gotBody["thinking"].(map[string]any); !ok || thinking["type"] != "enabled" {
		t.Fatalf("expected thinking.type=enabled, got %v", gotBody["thinking"])
	}
	// 两条连续的 ToolResultMessage 应合并成一条 user 消息
	msgs, _ := gotBody["messages"].([]any)
	if len(msgs) != 3 {
		t.Fatalf("expected 3 merged messages, got %d", len(msgs))
	}
	if msg.StopReason != ai.StopReasonToolUse || msg.ResponseID != "msg_1" {
		t.Fatalf("unexpected msg: %+v", msg)
	}
	if len(msg.Content) != 3 {
		t.Fatalf("expected 3 blocks, got %d", len(msg.Content))
	}
	tb, ok := msg.Content[0].(ai.ThinkingContent)
	if !ok || tb.Thinking != "let me check" || tb.Signature != "sig_123" {
		t.Fatalf("unexpected thinking block: %+v", msg.Content[0])
	}
	if msg.Usage.Input != 1000 || msg.Usage.Output != 250 || msg.Usage.CacheRead != 400 || msg.Usage.CacheWrite != 100 {
		t.Fatalf("unexpected usage: %+v", msg.Usage)
	}
	if msg.Usage.Cost.Total <= 0 {
		t.Fatalf("expected positive cost, got %+v", msg.Usage.Cost)
	}
}

func TestAnthropicMidStreamErrorPreservesPartialAndCost(t *testing.T) {
	client := &http.Client{
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			var sb strings.Builder
			sb.WriteString("event: message_start\ndata: " + `{"type":"message_start","message":{"id":"msg_err","type":"message","role":"assistant","model":"claude-sonnet-4-20250514","content":[],"stop_reason":null,"usage":{"input_tokens":1000,"output_tokens":0}}}` + "\n\n")
			sb.WriteString("event: content_block_start\ndata: " + `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}` + "\n\n")
			sb.WriteString("event: content_block_delta\ndata: " + `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"partial"}}` + "\n\n")
			sb.WriteString("event: error\ndata: " + `{"type":"error","error":{"type":"overloaded_error","message":"overloaded"}}` + "\n\n")
			return sseResponse(sb.String()), nil
		}),
	}

	p := anthropic.New(anthropic.WithHTTPClient(client))
	model := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:   "claude-sonnet-4-20250514",
			API:  ai.APIAnthropicMessages,
			Cost: ai.ModelCost{Input: 20},
		},
	}
	partial, err := p.Stream(
		model,
		ai.RequestContext{Messages: []ai.Message{ai.NewUserText("hi")}},
		ai.StreamOptions{Ctx: context.Background(), APIKey: "sk-ant-test"},
	).Result()
	if err == nil {
		t.Fatalf("expected stream error, got nil")
	}
	if partial == nil || partial.StopReason != ai.StopReasonError {
		t.Fatalf("expected partial with StopReasonError, got %+v", partial)
	}
	if partial.Usage.Cost.Input <= 0 {
		t.Fatalf("expected computed cost on mid-stream error, got cost=%+v usage=%+v err=%v", partial.Usage.Cost, partial.Usage, err)
	}
}

func TestAnthropicContextOverflowAndNonOverflowErrors(t *testing.T) {
	longPad := strings.Repeat("x", 1500)
	cases := []struct {
		name         string
		status       int
		contentType  string
		body         string
		wantCode     ai.ModelsErrorCode
		wantOverflow bool
		wantRetry    bool
		wantOnResp   bool
	}{
		{
			name:        "400 prompt is too long",
			status:      http.StatusBadRequest,
			contentType: "application/json",
			body:        `{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 205000 tokens > 200000 maximum"}}`,
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false, wantOnResp: true,
		},
		{
			name:        "413 request_too_large with huge json body",
			status:      http.StatusRequestEntityTooLarge,
			contentType: "application/json",
			body:        `{"type":"error","error":{"type":"request_too_large","message":"Request exceeds the maximum size: ` + longPad + `"}}`,
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false, wantOnResp: true,
		},
		{
			name:        "200 SSE event error prompt too long",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "event: error\ndata: " + `{"type":"error","error":{"type":"invalid_request_error","message":"input length and max_tokens exceed context limit: 198000 + 8192 > 200000"}}` + "\n\n",
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false, wantOnResp: false,
		},
		{
			name:        "200 SSE event error request_too_large with terse message",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "event: error\ndata: " + `{"type":"error","error":{"type":"request_too_large","message":"Request rejected"}}` + "\n\n",
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false, wantOnResp: false,
		},
		{
			name:        "200 SSE event error rate_limit_error with too many tokens message must not overflow",
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "event: error\ndata: " + `{"type":"error","error":{"type":"rate_limit_error","message":"Too many tokens in current minute window"}}` + "\n\n",
			wantCode:    ai.ModelsErrorProvider, wantOverflow: false, wantRetry: false, wantOnResp: false,
		},
		{
			name:        "400 ordinary invalid_request_error must not overflow",
			status:      http.StatusBadRequest,
			contentType: "application/json",
			body:        `{"type":"error","error":{"type":"invalid_request_error","message":"max_tokens: 999999 > 8192, which is the maximum allowed number of output tokens"}}`,
			wantCode:    ai.ModelsErrorValidation, wantOverflow: false, wantRetry: false, wantOnResp: true,
		},
		{
			name:        "401 auth error must not overflow",
			status:      http.StatusUnauthorized,
			contentType: "application/json",
			body:        `{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}`,
			wantCode:    ai.ModelsErrorAuth, wantOverflow: false, wantRetry: false, wantOnResp: true,
		},
		{
			name:        "429 rate limit must not overflow",
			status:      http.StatusTooManyRequests,
			contentType: "application/json",
			body:        `{"type":"error","error":{"type":"rate_limit_error","message":"Number of request tokens has exceeded your per-minute rate limit"}}`,
			wantCode:    ai.ModelsErrorProvider, wantOverflow: false, wantRetry: true, wantOnResp: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{
				Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: tc.status,
						Header:     http.Header{"Content-Type": []string{tc.contentType}},
						Body:       io.NopCloser(strings.NewReader(tc.body)),
						Request:    r,
					}, nil
				}),
			}
			p := anthropic.New(anthropic.WithHTTPClient(client))
			model := &ai.Model{BaseModel: ai.BaseModel{ID: "claude-sonnet-4-20250514", Provider: "anthropic", API: ai.APIAnthropicMessages}}
			zero := 0
			var mu sync.Mutex
			var gotResp json.RawMessage
			partial, err := p.Stream(
				model,
				ai.RequestContext{Messages: []ai.Message{ai.NewUserText("hi")}},
				ai.StreamOptions{
					Ctx:       context.Background(),
					APIKey:    "sk-ant-test",
					Transport: ai.TransportOptions{MaxTransportRetries: &zero},
					Hooks: ai.StreamHooks{
						OnResponse: func(raw json.RawMessage) {
							mu.Lock()
							gotResp = raw
							mu.Unlock()
						},
					},
				},
			).Result()

			var me *ai.ModelsError
			if !errors.As(err, &me) {
				t.Fatalf("expected *ai.ModelsError, got %T (%v)", err, err)
			}
			if me.Code != tc.wantCode || me.Retryable != tc.wantRetry {
				t.Fatalf("ModelsError = {Code:%q Retryable:%v}, want {Code:%q Retryable:%v}", me.Code, me.Retryable, tc.wantCode, tc.wantRetry)
			}
			if partial == nil || len(partial.Diagnostics) != 1 {
				t.Fatalf("expected 1 diagnostic, got partial=%+v", partial)
			}
			diag := partial.Diagnostics[0]
			if diag.Overflow != tc.wantOverflow || diag.Code != string(tc.wantCode) {
				t.Fatalf("Diagnostic = %+v, want Overflow=%v Code=%q", diag, tc.wantOverflow, tc.wantCode)
			}
			if utf8.RuneCountInString(diag.Message) > 1024 || utf8.RuneCountInString(partial.ErrorMessage) > 1024 {
				t.Fatalf("expected truncated messages <= 1024 runes, got diag=%d errMsg=%d", utf8.RuneCountInString(diag.Message), utf8.RuneCountInString(partial.ErrorMessage))
			}
			mu.Lock()
			respCopy := gotResp
			mu.Unlock()
			if tc.wantOnResp && len(respCopy) == 0 {
				t.Fatalf("expected OnResponse to capture full JSON response")
			}
			if strings.Contains(tc.name, "huge json body") && !strings.Contains(string(respCopy), longPad) {
				t.Fatalf("expected OnResponse to preserve untruncated body, got len=%d", len(respCopy))
			}
		})
	}
}

func minimalAnthropicSSE() string {
	return "event: message_start\ndata: " + `{"type":"message_start","message":{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-4-20250514","content":[],"stop_reason":null,"usage":{"input_tokens":10,"output_tokens":0}}}` + "\n\n" +
		"event: content_block_start\ndata: " + `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}` + "\n\n" +
		"event: content_block_delta\ndata: " + `{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ok"}}` + "\n\n" +
		"event: content_block_stop\ndata: " + `{"type":"content_block_stop","index":0}` + "\n\n" +
		"event: message_delta\ndata: " + `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}` + "\n\n" +
		"event: message_stop\ndata: " + `{"type":"message_stop"}` + "\n\n"
}

func TestAnthropicPromptCachingBreakpointsAndTTL(t *testing.T) {
	baseTools := []ai.Tool{
		{Name: "alpha", Description: "first tool", Parameters: json.RawMessage(`{"type":"object","properties":{"a":{"type":"string"}}}`)},
		{Name: "beta", Description: "second tool", Parameters: json.RawMessage(`{"type":"object","properties":{"b":{"type":"number"}}}`)},
	}
	baseMessages := []ai.Message{
		ai.NewUserText("first turn"),
		&ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: "reply"}}},
		ai.NewUserText("second turn"),
	}

	assertCC := func(t *testing.T, got any, wantTTL string, wantPresent bool) {
		t.Helper()
		if !wantPresent {
			if got != nil {
				t.Fatalf("expected no cache_control, got %v", got)
			}
			return
		}
		cc, ok := got.(map[string]any)
		if !ok || cc["type"] != "ephemeral" {
			t.Fatalf("cache_control = %v, want ephemeral object", got)
		}
		if wantTTL == "" {
			if _, hasTTL := cc["ttl"]; hasTTL {
				t.Fatalf("cache_control = %v, expected no ttl field for short", cc)
			}
		} else if cc["ttl"] != wantTTL {
			t.Fatalf("cache_control.ttl = %v, want %q", cc["ttl"], wantTTL)
		}
	}

	cases := []struct {
		name           string
		promptCache    ai.ModelPromptCache
		retention      ai.CacheRetention
		reqCtx         ai.RequestContext
		wantPresent    bool
		wantTTL        string
		wantToolCC     bool
		wantSysCC      bool
		wantMsgIdx     int // -1 表示不期望任何消息含 cache_control
		wantBlockIdx   int
		wantDowngraded bool
	}{
		{
			name:        "none sends no cache_control",
			retention:   ai.CacheRetentionNone,
			reqCtx:      ai.RequestContext{System: ai.SystemState{Text: "sys", Tools: baseTools}, Messages: baseMessages},
			wantPresent: false,
			wantMsgIdx:  -1,
		},
		{
			name:        "empty sends no cache_control",
			retention:   "",
			reqCtx:      ai.RequestContext{System: ai.SystemState{Text: "sys", Tools: baseTools}, Messages: baseMessages},
			wantPresent: false,
			wantMsgIdx:  -1,
		},
		{
			name:         "short sets ephemeral without ttl on tools, system, and last message",
			retention:    ai.CacheRetentionShort,
			reqCtx:       ai.RequestContext{System: ai.SystemState{Text: "sys", Tools: baseTools}, Messages: baseMessages},
			wantPresent:  true,
			wantTTL:      "",
			wantToolCC:   true,
			wantSysCC:    true,
			wantMsgIdx:   2,
			wantBlockIdx: 0,
		},
		{
			name:         "long sets ephemeral with 1h ttl on tools, system, and last message",
			retention:    ai.CacheRetentionLong,
			reqCtx:       ai.RequestContext{System: ai.SystemState{Text: "sys", Tools: baseTools}, Messages: baseMessages},
			wantPresent:  true,
			wantTTL:      "1h",
			wantToolCC:   true,
			wantSysCC:    true,
			wantMsgIdx:   2,
			wantBlockIdx: 0,
		},
		{
			name:           "short-only model downgrades long to short and emits diagnostic",
			promptCache:    ai.ModelPromptCache{Short: 5 * time.Minute},
			retention:      ai.CacheRetentionLong,
			reqCtx:         ai.RequestContext{System: ai.SystemState{Text: "sys", Tools: baseTools}, Messages: baseMessages},
			wantPresent:    true,
			wantTTL:        "",
			wantToolCC:     true,
			wantSysCC:      true,
			wantMsgIdx:     2,
			wantBlockIdx:   0,
			wantDowngraded: true,
		},
		{
			name:      "skips trailing thinking and redacted_thinking blocks to prior cacheable message block",
			retention: ai.CacheRetentionLong,
			reqCtx: ai.RequestContext{
				System: ai.SystemState{Text: "sys"},
				Messages: []ai.Message{
					ai.NewUserText("question"),
					&ai.AssistantMessage{
						Content: []ai.Content{
							ai.ThinkingContent{Thinking: "internal", Signature: "sig_1"},
							ai.ThinkingContent{Signature: "enc_2", Redacted: true},
						},
					},
				},
			},
			wantPresent:  true,
			wantTTL:      "1h",
			wantToolCC:   false,
			wantSysCC:    true,
			wantMsgIdx:   0,
			wantBlockIdx: 0,
		},
		{
			name:      "skips trailing thinking within same assistant message onto earlier text block",
			retention: ai.CacheRetentionShort,
			reqCtx: ai.RequestContext{
				System: ai.SystemState{Text: "sys"},
				Messages: []ai.Message{
					ai.NewUserText("question"),
					&ai.AssistantMessage{
						Content: []ai.Content{
							ai.TextContent{Text: "visible"},
							ai.ThinkingContent{Thinking: "after", Signature: "sig_3"},
						},
					},
				},
			},
			wantPresent:  true,
			wantTTL:      "",
			wantToolCC:   false,
			wantSysCC:    true,
			wantMsgIdx:   1,
			wantBlockIdx: 0,
		},
		{
			name:         "empty tools and empty system still mark messages breakpoint",
			retention:    ai.CacheRetentionShort,
			reqCtx:       ai.RequestContext{Messages: []ai.Message{ai.NewUserText("only user")}},
			wantPresent:  true,
			wantTTL:      "",
			wantToolCC:   false,
			wantSysCC:    false,
			wantMsgIdx:   0,
			wantBlockIdx: 0,
		},
		{
			name:      "messages with only thinking blocks skip message breakpoint safely",
			retention: ai.CacheRetentionShort,
			reqCtx: ai.RequestContext{
				System: ai.SystemState{Text: "sys"},
				Messages: []ai.Message{
					&ai.AssistantMessage{
						Content: []ai.Content{ai.ThinkingContent{Thinking: "only thought", Signature: "sig_only"}},
					},
				},
			},
			wantPresent: true,
			wantTTL:     "",
			wantToolCC:  false,
			wantSysCC:   true,
			wantMsgIdx:  -1,
		},
		{
			name:      "marks trailing merged tool_result block",
			retention: ai.CacheRetentionLong,
			reqCtx: ai.RequestContext{
				System: ai.SystemState{Text: "sys", Tools: baseTools},
				Messages: []ai.Message{
					ai.NewUserText("run tools"),
					&ai.AssistantMessage{
						Content: []ai.Content{
							ai.ToolCall{ID: "tc_1", Name: "alpha", Arguments: json.RawMessage(`{"a":"1"}`)},
							ai.ToolCall{ID: "tc_2", Name: "beta", Arguments: json.RawMessage(`{"b":2}`)},
						},
					},
					&ai.ToolResultMessage{ToolCallID: "tc_1", Content: []ai.Content{ai.TextContent{Text: "r1"}}},
					&ai.ToolResultMessage{ToolCallID: "tc_2", Content: []ai.Content{ai.TextContent{Text: "r2"}}},
				},
			},
			wantPresent:  true,
			wantTTL:      "1h",
			wantToolCC:   true,
			wantSysCC:    true,
			wantMsgIdx:   2,
			wantBlockIdx: 1,
		},
		{
			name:      "skips trailing thinking onto assistant tool_use block",
			retention: ai.CacheRetentionShort,
			reqCtx: ai.RequestContext{
				System: ai.SystemState{Text: "sys"},
				Messages: []ai.Message{
					ai.NewUserText("call alpha"),
					&ai.AssistantMessage{
						Content: []ai.Content{
							ai.ToolCall{ID: "tc_1", Name: "alpha", Arguments: json.RawMessage(`{"a":"x"}`)},
							ai.ThinkingContent{Thinking: "trailing thought", Signature: "sig_t"},
						},
					},
				},
			},
			wantPresent:  true,
			wantTTL:      "",
			wantToolCC:   false,
			wantSysCC:    true,
			wantMsgIdx:   1,
			wantBlockIdx: 0,
		},
		{
			name:      "marks trailing user image block",
			retention: ai.CacheRetentionLong,
			reqCtx: ai.RequestContext{
				System: ai.SystemState{Text: "sys"},
				Messages: []ai.Message{
					&ai.UserMessage{
						Content: []ai.Content{
							ai.TextContent{Text: "inspect image"},
							ai.ImageContent{Data: []byte{0x89, 0x50, 0x4e, 0x47}, MIMEType: "image/png"},
						},
					},
				},
			},
			wantPresent:  true,
			wantTTL:      "1h",
			wantToolCC:   false,
			wantSysCC:    true,
			wantMsgIdx:   0,
			wantBlockIdx: 1,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotBody map[string]any
			client := &http.Client{
				Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					raw, _ := io.ReadAll(r.Body)
					_ = json.Unmarshal(raw, &gotBody)
					return sseResponse(minimalAnthropicSSE()), nil
				}),
			}
			p := anthropic.New(anthropic.WithHTTPClient(client))
			mdl := &ai.Model{
				BaseModel: ai.BaseModel{
					ID:       "claude-sonnet-4-20250514",
					Provider: "anthropic",
					API:      ai.APIAnthropicMessages,
					BaseURL:  "https://api.anthropic.com",
				},
				PromptCache: tc.promptCache,
			}
			msg, err := p.Stream(mdl, tc.reqCtx, ai.StreamOptions{
				Ctx:    context.Background(),
				APIKey: "sk-ant-test",
				Cache:  ai.CacheOptions{Retention: tc.retention},
			}).Result()
			if err != nil {
				t.Fatalf("Result error: %v", err)
			}

			// 1. tools 断点仅落在最后一项（并强制验证字段存在）
			tools, _ := gotBody["tools"].([]any)
			if tc.wantPresent && tc.wantToolCC && len(tools) == 0 {
				t.Fatalf("expected non-empty tools in request body, got %v", gotBody["tools"])
			}
			for i, rawTool := range tools {
				tm := rawTool.(map[string]any)
				isLast := i == len(tools)-1
				assertCC(t, tm["cache_control"], tc.wantTTL, tc.wantPresent && tc.wantToolCC && isLast)
			}

			// 2. system 断点仅落在最后一块（并强制验证字段存在）
			sysBlocks, _ := gotBody["system"].([]any)
			if tc.wantPresent && tc.wantSysCC && len(sysBlocks) == 0 {
				t.Fatalf("expected non-empty system in request body, got %v", gotBody["system"])
			}
			for i, rawBlock := range sysBlocks {
				sb := rawBlock.(map[string]any)
				isLast := i == len(sysBlocks)-1
				assertCC(t, sb["cache_control"], tc.wantTTL, tc.wantPresent && tc.wantSysCC && isLast)
			}

			// 3. messages 断点精确落在目标消息块，且 thinking 块绝不含 cache_control
			msgs, _ := gotBody["messages"].([]any)
			msgHits := 0
			for mi, rawMsg := range msgs {
				mm := rawMsg.(map[string]any)
				blocks, _ := mm["content"].([]any)
				for bi, rawBlk := range blocks {
					bm := rawBlk.(map[string]any)
					if bm["type"] == "thinking" || bm["type"] == "redacted_thinking" {
						if bm["cache_control"] != nil {
							t.Fatalf("thinking block at msg[%d][%d] must not carry cache_control: %v", mi, bi, bm)
						}
						continue
					}
					wantHere := tc.wantPresent && mi == tc.wantMsgIdx && bi == tc.wantBlockIdx
					assertCC(t, bm["cache_control"], tc.wantTTL, wantHere)
					if wantHere {
						msgHits++
					}
				}
			}
			if tc.wantPresent && tc.wantMsgIdx >= 0 && msgHits != 1 {
				t.Fatalf("expected message breakpoint hit at msg[%d][%d], got %d hits (msgs=%d)", tc.wantMsgIdx, tc.wantBlockIdx, msgHits, len(msgs))
			}

			// 4. 校验降级诊断
			if tc.wantDowngraded {
				if len(msg.Diagnostics) != 1 || msg.Diagnostics[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded {
					t.Fatalf("Diagnostics = %+v, want 1 downgrade diagnostic", msg.Diagnostics)
				}
			} else if len(msg.Diagnostics) != 0 {
				t.Fatalf("unexpected Diagnostics: %+v", msg.Diagnostics)
			}
		})
	}
}

func TestAnthropicSystemAndToolsOrderStability(t *testing.T) {
	reqCtx := ai.RequestContext{
		System: ai.SystemState{
			Text: "base preamble",
			Sections: []ai.PromptSection{
				{Name: "rules", Text: "rule one"},
				{Name: "skills", Text: "skill index"},
			},
			Tools: []ai.Tool{
				{Name: "zebra", Description: "z", Parameters: json.RawMessage(`{"type":"object","properties":{"z":{"type":"string"},"a":{"type":"number"},"m":{"type":"boolean"}},"required":["z","a"]}`)},
				{Name: "alpha", Description: "a", Parameters: json.RawMessage(`{"type":"object","properties":{"k2":{"type":"string"},"k1":{"type":"string"}}}`)},
			},
		},
		Messages: []ai.Message{ai.NewUserText("ping")},
	}
	mdl := &ai.Model{
		BaseModel: ai.BaseModel{ID: "claude-sonnet-4-20250514", Provider: "anthropic", API: ai.APIAnthropicMessages, BaseURL: "https://api.anthropic.com"},
	}

	var firstSys, firstTools string
	for i := range 20 {
		var gotBody map[string]json.RawMessage
		client := &http.Client{
			Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				raw, _ := io.ReadAll(r.Body)
				_ = json.Unmarshal(raw, &gotBody)
				return sseResponse(minimalAnthropicSSE()), nil
			}),
		}
		p := anthropic.New(anthropic.WithHTTPClient(client))
		if _, err := p.Stream(mdl, reqCtx, ai.StreamOptions{
			Ctx:    context.Background(),
			APIKey: "sk-ant-test",
			Cache:  ai.CacheOptions{Retention: ai.CacheRetentionLong},
		}).Result(); err != nil {
			t.Fatalf("iter %d Result error: %v", i, err)
		}
		curSys := string(gotBody["system"])
		curTools := string(gotBody["tools"])
		if i == 0 {
			firstSys, firstTools = curSys, curTools
			continue
		}
		if curSys != firstSys {
			t.Fatalf("iter %d system drifted:\ngot:  %s\nwant: %s", i, curSys, firstSys)
		}
		if curTools != firstTools {
			t.Fatalf("iter %d tools drifted:\ngot:  %s\nwant: %s", i, curTools, firstTools)
		}
	}
}
