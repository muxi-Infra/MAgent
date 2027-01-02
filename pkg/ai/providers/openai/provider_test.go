package openai_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/openai"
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

func TestCompletionsStreamWithCompatAndCost(t *testing.T) {
	var gotBody map[string]any
	var gotAuth string
	var gotCustomHeader string
	var gotDefaultHeader string
	var gotDroppedHeader string

	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotAuth = r.Header.Get("Authorization")
			gotCustomHeader = r.Header.Get("X-Trace-ID")
			gotDefaultHeader = r.Header.Get("X-Default")
			gotDroppedHeader = r.Header.Get("X-Drop")
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotBody)

			chunks := []string{
				`{"id":"cmpl-1","object":"chat.completion.chunk","created":1,"model":"deepseek-reasoner","choices":[{"index":0,"delta":{"role":"assistant","reasoning_content":"step 1"},"finish_reason":null}]}`,
				`{"id":"cmpl-1","object":"chat.completion.chunk","created":1,"model":"deepseek-reasoner","choices":[{"index":0,"delta":{"content":"hello "},"finish_reason":null}]}`,
				`{"id":"cmpl-1","object":"chat.completion.chunk","created":1,"model":"deepseek-reasoner","choices":[{"index":0,"delta":{"content":"world"},"finish_reason":null}]}`,
				`{"id":"cmpl-1","object":"chat.completion.chunk","created":1,"model":"deepseek-reasoner","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"read_file","arguments":"{\"path\":"}}]},"finish_reason":null}]}`,
				`{"id":"cmpl-1","object":"chat.completion.chunk","created":1,"model":"deepseek-reasoner","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"a.go\"}"}}]},"finish_reason":"tool_calls"}]}`,
				`{"id":"cmpl-1","object":"chat.completion.chunk","created":1,"model":"deepseek-reasoner","choices":[],"usage":{"prompt_tokens":1000,"completion_tokens":500,"total_tokens":1500,"prompt_tokens_details":{"cached_tokens":200},"completion_tokens_details":{"reasoning_tokens":100}}}`,
			}
			var sb strings.Builder
			for _, c := range chunks {
				fmt.Fprintf(&sb, "data: %s\n\n", c)
			}
			sb.WriteString("data: [DONE]\n\n")
			return sseResponse(sb.String()), nil
		}),
	}

	p := openai.New(openai.WithHTTPClient(client))
	model := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "deepseek-reasoner",
			Provider: "deepseek",
			API:      ai.APIOpenAICompletions,
			BaseURL:  "https://api.deepseek.com/v1",
			Headers:  map[string]string{"X-Default": "keep", "X-Drop": "remove-me"},
			Cost: ai.ModelCost{
				Input:     2.0,
				Output:    8.0,
				CacheRead: 0.5,
			},
		},
	}
	reqCtx := ai.RequestContext{
		System: ai.SystemState{
			Text: "be concise",
			Tools: []ai.Tool{{
				Name:        "read_file",
				Description: "read a file",
				Parameters:  json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}}}`),
			}},
		},
		Messages: []ai.Message{
			ai.NewUserText("hi"),
			&ai.AssistantMessage{
				Content: []ai.Content{
					ai.ThinkingContent{Thinking: "prev think"},
					ai.TextContent{Text: "prev text"},
				},
			},
			ai.NewUserText("next"),
		},
	}
	traceVal := "trace-abc"
	temp := 0.4
	opts := ai.StreamOptions{
		Ctx:       context.Background(),
		APIKey:    "sk-test-123",
		SessionID: "sess-1",
		Generation: ai.GenerationOptions{
			ThinkingLevel:  ai.ThinkingHigh,
			Temperature:    &temp,
			MaxTokens:      512,
			SamplingParams: map[string]json.RawMessage{"top_p": json.RawMessage(`0.9`)},
		},
		Transport: ai.TransportOptions{
			Headers: map[string]*string{"X-Trace-ID": &traceVal, "X-Drop": nil},
		},
	}

	var sawThinkingStart, sawTextEnd, sawToolEnd bool
	var final *ai.AssistantMessage
	stream := p.Stream(model, reqCtx, opts)
	for {
		ev, ok := stream.Next()
		if !ok {
			break
		}
		switch e := ev.(type) {
		case ai.ThinkingStartEvent:
			sawThinkingStart = true
		case ai.TextEndEvent:
			sawTextEnd = true
			if e.Content != "hello world" {
				t.Fatalf("TextEndEvent.Content = %q, want %q", e.Content, "hello world")
			}
		case ai.ToolCallEndEvent:
			sawToolEnd = true
			if e.ToolCall.ID != "call_1" || e.ToolCall.Name != "read_file" {
				t.Fatalf("unexpected ToolCallEndEvent: %+v", e.ToolCall)
			}
		case ai.StreamDoneEvent:
			final = e.Message
		}
	}
	if _, err := stream.Result(); err != nil {
		t.Fatalf("unexpected stream error: %v", err)
	}

	if !sawThinkingStart || !sawTextEnd || !sawToolEnd || final == nil {
		t.Fatalf("missing expected events: thinking=%v text=%v tool=%v final=%v", sawThinkingStart, sawTextEnd, sawToolEnd, final != nil)
	}
	if gotAuth != "Bearer sk-test-123" || gotCustomHeader != "trace-abc" || gotDefaultHeader != "keep" || gotDroppedHeader != "" {
		t.Fatalf("unexpected headers: auth=%q trace=%q default=%q dropped=%q", gotAuth, gotCustomHeader, gotDefaultHeader, gotDroppedHeader)
	}
	if gotBody["temperature"] != 0.4 || gotBody["max_tokens"] != float64(512) {
		t.Fatalf("unexpected temperature/max_tokens: temp=%v max_tokens=%v", gotBody["temperature"], gotBody["max_tokens"])
	}
	if gotBody["top_p"] != 0.9 {
		t.Fatalf("SamplingParams top_p = %v, want 0.9", gotBody["top_p"])
	}
	if thinkingCfg, ok := gotBody["thinking"].(map[string]any); !ok || thinkingCfg["type"] != "enabled" {
		t.Fatalf("expected deepseek thinking.type=enabled, got %v", gotBody["thinking"])
	}
	// 验证历史 assistant 消息自动附带 reasoning_content（deepseek 推断开关）
	msgs, _ := gotBody["messages"].([]any)
	if len(msgs) < 3 {
		t.Fatalf("expected >= 3 messages, got %d", len(msgs))
	}
	asstMsg, _ := msgs[2].(map[string]any)
	if asstMsg["reasoning_content"] != "prev think" {
		t.Fatalf("expected reasoning_content on assistant message, got %v", asstMsg["reasoning_content"])
	}

	if final.StopReason != ai.StopReasonToolUse || final.ResponseID != "cmpl-1" || final.ResponseModel != "deepseek-reasoner" {
		t.Fatalf("unexpected final metadata: %+v", final)
	}
	if final.Usage.Input != 800 || final.Usage.CacheRead != 200 || final.Usage.Output != 500 || final.Usage.Reasoning == nil || *final.Usage.Reasoning != 100 {
		t.Fatalf("unexpected usage: %+v", final.Usage)
	}
	if final.Usage.Cost.Total <= 0 {
		t.Fatalf("expected positive computed cost, got %+v", final.Usage.Cost)
	}
}

func TestResponsesStreamAndToolCall(t *testing.T) {
	var gotBody map[string]any
	var gotDefaultHeader string
	var gotDroppedHeader string
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if !strings.HasSuffix(r.URL.Path, "/responses") {
				t.Fatalf("unexpected path: %s", r.URL.Path)
			}
			gotDefaultHeader = r.Header.Get("X-Default")
			gotDroppedHeader = r.Header.Get("X-Drop")
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotBody)

			events := []struct {
				name string
				data string
			}{
				{"response.created", `{"type":"response.created","response":{"id":"resp_1","model":"gpt-5","status":"in_progress"}}`},
				{"response.reasoning_summary_text.delta", `{"type":"response.reasoning_summary_text.delta","delta":"thinking..."}`},
				{"response.output_text.delta", `{"type":"response.output_text.delta","delta":"ok"}`},
				{"response.output_item.added", `{"type":"response.output_item.added","output_index":1,"item":{"id":"fc_1","type":"function_call","call_id":"call_9","name":"ping","arguments":""}}`},
				{"response.function_call_arguments.delta", `{"type":"response.function_call_arguments.delta","output_index":1,"delta":"{\"x\":1}"}`},
				{"response.completed", `{"type":"response.completed","response":{"id":"resp_1","model":"gpt-5","status":"completed","usage":{"input_tokens":500,"input_tokens_details":{"cached_tokens":100},"output_tokens":200,"output_tokens_details":{"reasoning_tokens":50},"total_tokens":700}}}`},
			}
			var sb strings.Builder
			for _, ev := range events {
				fmt.Fprintf(&sb, "event: %s\ndata: %s\n\n", ev.name, ev.data)
			}
			return sseResponse(sb.String()), nil
		}),
	}

	p := openai.New(openai.WithHTTPClient(client))
	model := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "gpt-5",
			Provider: "openai",
			API:      ai.APIOpenAIResponses,
			BaseURL:  "https://api.openai.com/v1",
			Headers:  map[string]string{"X-Default": "keep", "X-Drop": "remove-me"},
			Cost:     ai.ModelCost{Input: 10, Output: 30},
		},
	}
	reqCtx := ai.RequestContext{
		System:   ai.SystemState{Text: "sys"},
		Messages: []ai.Message{ai.NewUserText("ping")},
	}
	temp := 0.3
	opts := ai.StreamOptions{
		Ctx:    context.Background(),
		APIKey: "sk-test",
		Generation: ai.GenerationOptions{
			ThinkingLevel: ai.ThinkingMedium,
			Temperature:   &temp,
			MaxTokens:     300,
		},
		Transport: ai.TransportOptions{
			Headers: map[string]*string{"X-Drop": nil},
		},
	}

	msg, err := p.Stream(model, reqCtx, opts).Result()
	if err != nil {
		t.Fatalf("Result error: %v", err)
	}
	if msg.StopReason != ai.StopReasonToolUse || msg.ResponseID != "resp_1" {
		t.Fatalf("unexpected msg: %+v", msg)
	}
	if len(msg.Content) != 3 {
		t.Fatalf("expected 3 content blocks (thinking, text, toolCall), got %d", len(msg.Content))
	}
	if msg.Usage.Input != 400 || msg.Usage.CacheRead != 100 || msg.Usage.Output != 200 {
		t.Fatalf("unexpected usage: %+v", msg.Usage)
	}
	if gotDefaultHeader != "keep" || gotDroppedHeader != "" {
		t.Fatalf("unexpected headers: default=%q dropped=%q", gotDefaultHeader, gotDroppedHeader)
	}
	if gotBody["instructions"] != "sys" {
		t.Fatalf("expected instructions=sys, got %v", gotBody["instructions"])
	}
	if gotBody["temperature"] != 0.3 || gotBody["max_output_tokens"] != float64(300) {
		t.Fatalf("unexpected temperature/max_output_tokens: temp=%v max=%v", gotBody["temperature"], gotBody["max_output_tokens"])
	}
	if reasoning, ok := gotBody["reasoning"].(map[string]any); !ok || reasoning["effort"] != "medium" {
		t.Fatalf("expected reasoning.effort=medium, got %v", gotBody["reasoning"])
	}
}

func TestUnsupportedAPIEmitsStreamError(t *testing.T) {
	p := openai.New()
	model := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:  "claude-sonnet",
			API: ai.APIAnthropicMessages,
		},
	}

	stream := p.Stream(model, ai.RequestContext{}, ai.StreamOptions{Ctx: context.Background()})
	var sawErrEvent bool
	for {
		ev, ok := stream.Next()
		if !ok {
			break
		}
		if _, isErr := ev.(ai.StreamErrorEvent); isErr {
			sawErrEvent = true
		}
	}
	partial, err := stream.Result()
	if err == nil || !sawErrEvent || partial == nil || partial.StopReason != ai.StopReasonError {
		t.Fatalf("expected StreamErrorEvent with StopReasonError and err, got saw=%v partial=%+v err=%v", sawErrEvent, partial, err)
	}
}

func TestPromptCacheKeyAutoAndInvalidToolArgs(t *testing.T) {
	var bodies []map[string]any
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			bodies = append(bodies, body)

			sse := "data: " + `{"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"tc_1","type":"function","function":{"name":"fn","arguments":"{invalid"}}]},"finish_reason":"tool_calls"}]}` + "\n\n" + "data: [DONE]\n\n"
			return sseResponse(sse), nil
		}),
	}

	p := openai.New(openai.WithHTTPClient(client))
	// 1. auto + 第三方 BaseURL -> 不发送 prompt_cache_key，且校验非法工具 JSON
	msg, err := p.Stream(
		&ai.Model{
			BaseModel: ai.BaseModel{
				ID:      "deepseek-chat",
				API:     ai.APIOpenAICompletions,
				BaseURL: "https://api.deepseek.com/v1",
			},
		},
		ai.RequestContext{Messages: []ai.Message{ai.NewUserText("hi")}},
		ai.StreamOptions{Ctx: context.Background(), SessionID: "sess-1"},
	).Result()
	if err != nil {
		t.Fatalf("Result error: %v", err)
	}
	if _, exists := bodies[0]["prompt_cache_key"]; exists {
		t.Fatalf("auto mode should not send prompt_cache_key to third-party endpoint")
	}
	tc, ok := msg.Content[0].(ai.ToolCall)
	if !ok || tc.ArgumentsError == "" {
		t.Fatalf("expected ArgumentsError on invalid JSON tool call, got %+v", msg.Content[0])
	}

	// 2. auto + OpenAI 官方 BaseURL -> 发送 prompt_cache_key
	_, err = p.Stream(
		&ai.Model{
			BaseModel: ai.BaseModel{
				ID:      "gpt-5",
				API:     ai.APIOpenAICompletions,
				BaseURL: "https://api.openai.com/v1",
			},
		},
		ai.RequestContext{Messages: []ai.Message{ai.NewUserText("hi")}},
		ai.StreamOptions{Ctx: context.Background(), SessionID: "sess-2"},
	).Result()
	if err != nil {
		t.Fatalf("Result error: %v", err)
	}
	if bodies[1]["prompt_cache_key"] != "sess-2" {
		t.Fatalf("official OpenAI endpoint should send prompt_cache_key=sess-2, got %v", bodies[1]["prompt_cache_key"])
	}
}

func TestTransportRetryOnPayloadAndInvalidSamplingParams(t *testing.T) {
	var attempts int
	var gotPayload json.RawMessage
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			attempts++
			if attempts == 1 {
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"busy"}}`)),
				}, nil
			}
			sse := "data: " + `{"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}` + "\n\n" + "data: [DONE]\n\n"
			return sseResponse(sse), nil
		}),
	}

	tr := openai.NewCompletionsTranslator(openai.WithHTTPClient(client))
	mdl := &ai.Model{
		BaseModel: ai.BaseModel{ID: "gpt-5", API: ai.APIOpenAICompletions},
	}
	reqCtx := ai.RequestContext{
		System: ai.SystemState{
			Text:     "base",
			Sections: []ai.PromptSection{{Name: "extra", Text: "sec1"}},
		},
		Messages: []ai.Message{ai.NewUserText("hi")},
	}
	msg, err := tr.Stream(mdl, reqCtx, ai.StreamOptions{
		Ctx: context.Background(),
		Transport: ai.TransportOptions{
			MaxRetryDelayMs: 5,
		},
		Hooks: ai.StreamHooks{
			OnPayload: func(raw json.RawMessage) { gotPayload = raw },
		},
	}).Result()
	if err != nil {
		t.Fatalf("expected retry to succeed, got %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want 2", attempts)
	}
	if len(gotPayload) == 0 || !strings.Contains(string(gotPayload), "sec1") {
		t.Fatalf("expected OnPayload to contain SystemState.Sections text, got %s", gotPayload)
	}
	if msg.StopReason != ai.StopReasonStop {
		t.Fatalf("StopReason = %q, want stop", msg.StopReason)
	}

	// 非法 SamplingParams 应显式返回 ModelsErrorValidation，而非静默吞错
	_, err = tr.Stream(mdl, reqCtx, ai.StreamOptions{
		Ctx: context.Background(),
		Generation: ai.GenerationOptions{
			SamplingParams: map[string]json.RawMessage{"top_p": json.RawMessage(`{invalid`)},
		},
	}).Result()
	if err == nil {
		t.Fatal("expected error for invalid SamplingParams")
	}
	var me *ai.ModelsError
	if !errors.As(err, &me) || me.Code != ai.ModelsErrorValidation {
		t.Fatalf("expected ModelsErrorValidation, got %#v (%v)", me, err)
	}
}

func TestStreamObserversEnvTransportAndAuthError(t *testing.T) {
	var gotAuth string
	var gotHost string
	var streamEvents int
	var gotResp json.RawMessage
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotAuth = r.Header.Get("Authorization")
			gotHost = r.URL.Host
			if strings.Contains(r.Header.Get("X-Fail"), "401") {
				return &http.Response{
					StatusCode: http.StatusUnauthorized,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"error":{"message":"bad key"}}`)),
				}, nil
			}
			sse := "data: " + `{"id":"c1","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]}` + "\n\n" + "data: [DONE]\n\n"
			return sseResponse(sse), nil
		}),
	}

	p := openai.New(openai.WithHTTPClient(client))
	mdl := &ai.Model{BaseModel: ai.BaseModel{ID: "gpt-5", API: ai.APIOpenAICompletions}}
	reqCtx := ai.RequestContext{Messages: []ai.Message{ai.NewUserText("hi")}}

	_, err := p.Stream(mdl, reqCtx, ai.StreamOptions{
		Ctx: context.Background(),
		Transport: ai.TransportOptions{
			Env: map[string]string{"OPENAI_API_KEY": "sk-from-env", "OPENAI_BASE_URL": "https://env.example.com/v1"},
		},
		Hooks: ai.StreamHooks{
			OnProviderStreamEvent: func(json.RawMessage) { streamEvents++ },
			OnResponse:            func(raw json.RawMessage) { gotResp = raw },
		},
	}).Result()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if gotAuth != "Bearer sk-from-env" || gotHost != "env.example.com" {
		t.Fatalf("Env overrides not applied: auth=%q host=%q", gotAuth, gotHost)
	}
	if streamEvents != 1 || len(gotResp) == 0 {
		t.Fatalf("expected SSE callbacks: events=%d resp=%s", streamEvents, gotResp)
	}

	// 不支持的 Transport 应显式返回 ModelsErrorValidation
	_, err = p.Stream(mdl, reqCtx, ai.StreamOptions{
		Transport: ai.TransportOptions{Mode: ai.TransportWebSocket},
	}).Result()
	var me *ai.ModelsError
	if !errors.As(err, &me) || me.Code != ai.ModelsErrorValidation {
		t.Fatalf("expected ModelsErrorValidation for websocket, got %#v (%v)", me, err)
	}

	// 401 响应应被 StatusTracker 归类为 ModelsErrorAuth (Retryable=false)
	failVal := "401"
	_, err = p.Stream(mdl, reqCtx, ai.StreamOptions{
		Transport: ai.TransportOptions{
			Headers: map[string]*string{"X-Fail": &failVal},
		},
	}).Result()
	var authErr *ai.ModelsError
	if !errors.As(err, &authErr) || authErr.Code != ai.ModelsErrorAuth || authErr.Retryable {
		t.Fatalf("expected non-retryable ModelsErrorAuth, got %#v (%v)", authErr, err)
	}
}

func TestOpenAIContextOverflowAndNonOverflowErrors(t *testing.T) {
	cases := []struct {
		name         string
		api          ai.API
		status       int
		contentType  string
		body         string
		wantCode     ai.ModelsErrorCode
		wantOverflow bool
		wantRetry    bool
	}{
		{
			name:        "completions 400 context_length_exceeded",
			api:         ai.APIOpenAICompletions,
			status:      http.StatusBadRequest,
			contentType: "application/json",
			body:        `{"error":{"message":"This model's maximum context length is 128000 tokens. However, your messages resulted in 135000 tokens.","type":"invalid_request_error","param":"messages","code":"context_length_exceeded"}}`,
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false,
		},
		{
			name:        "completions deepseek compat without code",
			api:         ai.APIOpenAICompletions,
			status:      http.StatusBadRequest,
			contentType: "application/json",
			body:        `{"error":{"message":"This model's maximum context length is 65536 tokens. However, you requested 70000 tokens.","type":"invalid_request_error","param":null,"code":""}}`,
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false,
		},
		{
			name:        "completions qwen dashscope range of input length",
			api:         ai.APIOpenAICompletions,
			status:      http.StatusBadRequest,
			contentType: "application/json",
			body:        `{"error":{"message":"Range of input length should be [1, 129024]","type":"invalid_request_error","code":"invalid_parameter_error"}}`,
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false,
		},
		{
			name:        "completions 413 plain html from gateway",
			api:         ai.APIOpenAICompletions,
			status:      http.StatusRequestEntityTooLarge,
			contentType: "text/html",
			body:        `<html><body><h1>413 Request Entity Too Large</h1></body></html>`,
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false,
		},
		{
			name:        "completions 200 SSE inline error prompt_too_long with terse message",
			api:         ai.APIOpenAICompletions,
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "data: " + `{"error":{"code":"prompt_too_long","type":"invalid_request_error","message":"Request failed."}}` + "\n\n",
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false,
		},
		{
			name:        "completions 200 SSE inline error rate_limit_exceeded must not overflow",
			api:         ai.APIOpenAICompletions,
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "data: " + `{"error":{"code":"rate_limit_exceeded","type":"rate_limit_error","message":"Request too large for organization."}}` + "\n\n",
			wantCode:    ai.ModelsErrorProvider, wantOverflow: false, wantRetry: false,
		},
		{
			name:        "responses 400 context_length_exceeded",
			api:         ai.APIOpenAIResponses,
			status:      http.StatusBadRequest,
			contentType: "application/json",
			body:        `{"error":{"message":"Your input exceeds the context window of this model.","type":"invalid_request_error","code":"context_length_exceeded"}}`,
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false,
		},
		{
			name:        "responses 200 SSE response.failed context_length_exceeded with terse message",
			api:         ai.APIOpenAIResponses,
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "event: response.failed\ndata: " + `{"type":"response.failed","response":{"id":"resp_ovf","model":"gpt-5","status":"failed","error":{"code":"context_length_exceeded","message":"Request failed."}}}` + "\n\n",
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false,
		},
		{
			name:        "responses 200 SSE error event context_length_exceeded with terse message",
			api:         ai.APIOpenAIResponses,
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "event: error\ndata: " + `{"type":"error","code":"context_length_exceeded","message":"Request failed.","param":""}` + "\n\n",
			wantCode:    ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false,
		},
		{
			name:        "responses 200 SSE response.failed rate_limit_exceeded with terse too large message",
			api:         ai.APIOpenAIResponses,
			status:      http.StatusOK,
			contentType: "text/event-stream",
			body:        "event: response.failed\ndata: " + `{"type":"response.failed","response":{"id":"resp_rl","model":"gpt-5","status":"failed","error":{"code":"rate_limit_exceeded","message":"Request too large for organization."}}}` + "\n\n",
			wantCode:    ai.ModelsErrorProvider, wantOverflow: false, wantRetry: false,
		},
		{
			name:        "completions 400 ordinary validation error must not overflow",
			api:         ai.APIOpenAICompletions,
			status:      http.StatusBadRequest,
			contentType: "application/json",
			body:        `{"error":{"message":"Invalid value for 'temperature': must be <= 2","type":"invalid_request_error","code":"invalid_value"}}`,
			wantCode:    ai.ModelsErrorValidation, wantOverflow: false, wantRetry: false,
		},
		{
			name:        "completions 429 TPM rate limit must not overflow",
			api:         ai.APIOpenAICompletions,
			status:      http.StatusTooManyRequests,
			contentType: "application/json",
			body:        `{"error":{"message":"Request too large for gpt-4o on tokens per min (TPM): Limit 30000, Requested 40000.","type":"tokens","code":"rate_limit_exceeded"}}`,
			wantCode:    ai.ModelsErrorProvider, wantOverflow: false, wantRetry: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{
				Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: tc.status,
						Header:     http.Header{"Content-Type": []string{tc.contentType}},
						Body:       io.NopCloser(strings.NewReader(tc.body)),
					}, nil
				}),
			}
			p := openai.New(openai.WithHTTPClient(client))
			mdl := &ai.Model{BaseModel: ai.BaseModel{ID: "gpt-5", Provider: "openai", API: tc.api}}
			zero := 0
			partial, err := p.Stream(
				mdl,
				ai.RequestContext{Messages: []ai.Message{ai.NewUserText("hi")}},
				ai.StreamOptions{
					Ctx:       context.Background(),
					APIKey:    "sk-test",
					Transport: ai.TransportOptions{MaxTransportRetries: &zero},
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
		})
	}
}

func minimalOpenAISSE(api ai.API) string {
	if api == ai.APIOpenAIResponses {
		return "event: response.completed\ndata: " + `{"type":"response.completed","response":{"id":"resp_ok","model":"gpt-5","status":"completed","usage":{"input_tokens":10,"output_tokens":5,"total_tokens":15}}}` + "\n\n"
	}
	return "data: " + `{"id":"c_ok","object":"chat.completion.chunk","created":1,"model":"gpt-5","choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}` + "\n\n" + "data: [DONE]\n\n"
}

func TestOpenAIPromptCachingAcrossCompletionsAndResponses(t *testing.T) {
	apis := []ai.API{ai.APIOpenAICompletions, ai.APIOpenAIResponses}
	cases := []struct {
		name           string
		baseURL        string
		envBaseURL     string
		promptCache    ai.ModelPromptCache
		sessionID      string
		retention      ai.CacheRetention
		wantKey        string
		wantRetention  string
		wantDowngraded bool
	}{
		{
			name:          "none suppresses prompt_cache_key and prompt_cache_retention on official endpoint",
			baseURL:       "https://api.openai.com/v1",
			sessionID:     "sess-none",
			retention:     ai.CacheRetentionNone,
			wantKey:       "",
			wantRetention: "",
		},
		{
			name:          "empty retention keeps historical prompt_cache_key on official endpoint",
			baseURL:       "https://api.openai.com/v1",
			sessionID:     "sess-empty",
			retention:     "",
			wantKey:       "sess-empty",
			wantRetention: "",
		},
		{
			name:          "short sends prompt_cache_key without prompt_cache_retention on official endpoint",
			baseURL:       "https://api.openai.com/v1",
			sessionID:     "sess-short",
			retention:     ai.CacheRetentionShort,
			wantKey:       "sess-short",
			wantRetention: "",
		},
		{
			name:          "long sends prompt_cache_key and 24h retention on official endpoint",
			baseURL:       "https://api.openai.com/v1",
			sessionID:     "sess-long",
			retention:     ai.CacheRetentionLong,
			wantKey:       "sess-long",
			wantRetention: "24h",
		},
		{
			name:          "long without SessionID still sends 24h retention on official endpoint",
			baseURL:       "https://api.openai.com/v1",
			sessionID:     "",
			retention:     ai.CacheRetentionLong,
			wantKey:       "",
			wantRetention: "24h",
		},
		{
			name:          "empty retention does not send prompt_cache_key to third-party endpoint",
			baseURL:       "https://api.deepseek.com/v1",
			sessionID:     "sess-3p-empty",
			retention:     "",
			wantKey:       "",
			wantRetention: "",
		},
		{
			name:          "short does not send prompt_cache_key to third-party endpoint",
			baseURL:       "https://api.deepseek.com/v1",
			sessionID:     "sess-3p-short",
			retention:     ai.CacheRetentionShort,
			wantKey:       "",
			wantRetention: "",
		},
		{
			name:           "long on third-party endpoint omits retention and emits downgrade diagnostic",
			baseURL:        "https://llmproxy.muxixyz.com/v1",
			sessionID:      "sess-3p-long",
			retention:      ai.CacheRetentionLong,
			wantKey:        "",
			wantRetention:  "",
			wantDowngraded: true,
		},
		{
			name:           "long on third-party OPENAI_BASE_URL env omits retention and emits downgrade diagnostic",
			baseURL:        "",
			envBaseURL:     "https://gateway.internal.example/v1",
			sessionID:      "sess-env-long",
			retention:      ai.CacheRetentionLong,
			wantKey:        "",
			wantRetention:  "",
			wantDowngraded: true,
		},
		{
			name:           "short-only official model downgrades long to short with single diagnostic",
			baseURL:        "https://api.openai.com/v1",
			promptCache:    ai.ModelPromptCache{Short: 5 * time.Minute},
			sessionID:      "sess-model-downgrade",
			retention:      ai.CacheRetentionLong,
			wantKey:        "sess-model-downgrade",
			wantRetention:  "",
			wantDowngraded: true,
		},
		{
			name:           "short-only third-party model downgrades once without duplicate diagnostic",
			baseURL:        "https://llmproxy.muxixyz.com/v1",
			promptCache:    ai.ModelPromptCache{Short: 5 * time.Minute},
			sessionID:      "sess-3p-model-downgrade",
			retention:      ai.CacheRetentionLong,
			wantKey:        "",
			wantRetention:  "",
			wantDowngraded: true,
		},
	}

	for _, api := range apis {
		for _, tc := range cases {
			t.Run(string(api)+"/"+tc.name, func(t *testing.T) {
				var gotBody map[string]any
				client := &http.Client{
					Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
						raw, _ := io.ReadAll(r.Body)
						_ = json.Unmarshal(raw, &gotBody)
						return sseResponse(minimalOpenAISSE(api)), nil
					}),
				}
				p := openai.New(openai.WithHTTPClient(client))
				mdl := &ai.Model{
					BaseModel: ai.BaseModel{
						ID:       "gpt-5",
						Provider: "openai",
						API:      api,
						BaseURL:  tc.baseURL,
					},
					PromptCache: tc.promptCache,
				}
				var env map[string]string
				if tc.envBaseURL != "" {
					env = map[string]string{"OPENAI_BASE_URL": tc.envBaseURL}
				}
				msg, err := p.Stream(
					mdl,
					ai.RequestContext{Messages: []ai.Message{ai.NewUserText("hi")}},
					ai.StreamOptions{
						Ctx:       context.Background(),
						APIKey:    "sk-test",
						SessionID: tc.sessionID,
						Cache:     ai.CacheOptions{Retention: tc.retention},
						Transport: ai.TransportOptions{Env: env},
					},
				).Result()
				if err != nil {
					t.Fatalf("Result error: %v", err)
				}

				if tc.wantKey == "" {
					if _, exists := gotBody["prompt_cache_key"]; exists {
						t.Fatalf("unexpected prompt_cache_key=%v", gotBody["prompt_cache_key"])
					}
				} else if gotBody["prompt_cache_key"] != tc.wantKey {
					t.Fatalf("prompt_cache_key = %v, want %q", gotBody["prompt_cache_key"], tc.wantKey)
				}

				if tc.wantRetention == "" {
					if _, exists := gotBody["prompt_cache_retention"]; exists {
						t.Fatalf("unexpected prompt_cache_retention=%v", gotBody["prompt_cache_retention"])
					}
				} else if gotBody["prompt_cache_retention"] != tc.wantRetention {
					t.Fatalf("prompt_cache_retention = %v, want %q", gotBody["prompt_cache_retention"], tc.wantRetention)
				}

				if tc.wantDowngraded {
					if len(msg.Diagnostics) != 1 || msg.Diagnostics[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded {
						t.Fatalf("Diagnostics = %+v, want exactly 1 downgrade diagnostic", msg.Diagnostics)
					}
				} else if len(msg.Diagnostics) != 0 {
					t.Fatalf("unexpected Diagnostics: %+v", msg.Diagnostics)
				}
			})
		}
	}
}

func TestOpenAISystemAndToolsOrderStability(t *testing.T) {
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

	for _, api := range []ai.API{ai.APIOpenAICompletions, ai.APIOpenAIResponses} {
		t.Run(string(api), func(t *testing.T) {
			mdl := &ai.Model{
				BaseModel: ai.BaseModel{ID: "gpt-5", Provider: "openai", API: api, BaseURL: "https://api.openai.com/v1"},
			}
			var firstSys, firstTools string
			for i := range 20 {
				var gotBody map[string]json.RawMessage
				client := &http.Client{
					Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
						raw, _ := io.ReadAll(r.Body)
						_ = json.Unmarshal(raw, &gotBody)
						return sseResponse(minimalOpenAISSE(api)), nil
					}),
				}
				p := openai.New(openai.WithHTTPClient(client))
				if _, err := p.Stream(mdl, reqCtx, ai.StreamOptions{
					Ctx:       context.Background(),
					APIKey:    "sk-test",
					SessionID: "sess-stable",
					Cache:     ai.CacheOptions{Retention: ai.CacheRetentionLong},
				}).Result(); err != nil {
					t.Fatalf("iter %d Result error: %v", i, err)
				}
				var curSys string
				if api == ai.APIOpenAIResponses {
					curSys = string(gotBody["instructions"])
				} else {
					var msgs []json.RawMessage
					_ = json.Unmarshal(gotBody["messages"], &msgs)
					if len(msgs) > 0 {
						curSys = string(msgs[0])
					}
				}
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
		})
	}
}

func TestOpenAIModelsStreamDowngradeNoDuplicate(t *testing.T) {
	apis := []ai.API{ai.APIOpenAICompletions, ai.APIOpenAIResponses}
	endpoints := []struct {
		name    string
		baseURL string
	}{
		{name: "official", baseURL: "https://api.openai.com/v1"},
		{name: "third-party", baseURL: "https://llmproxy.muxixyz.com/v1"},
	}

	for _, api := range apis {
		for _, ep := range endpoints {
			t.Run(string(api)+"/"+ep.name, func(t *testing.T) {
				client := &http.Client{
					Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
						return sseResponse(minimalOpenAISSE(api)), nil
					}),
				}
				p := openai.New(openai.WithHTTPClient(client))
				models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
				mdl := &ai.Model{
					BaseModel: ai.BaseModel{
						ID:       "gpt-short-only",
						Provider: "openai",
						API:      api,
						BaseURL:  ep.baseURL,
					},
					PromptCache: ai.ModelPromptCache{Short: 5 * time.Minute},
				}
				reqCtx := ai.RequestContext{Messages: []ai.Message{ai.NewUserText("hi")}}
				opts := ai.StreamOptions{
					Ctx:       context.Background(),
					APIKey:    "sk-test",
					SessionID: "sess-dedup",
					Cache:     ai.CacheOptions{Retention: ai.CacheRetentionLong},
				}

				for _, call := range []struct {
					label string
					fn    func() *ai.AssistantMessageEventStream
				}{
					{"Models.StreamSimple", func() *ai.AssistantMessageEventStream { return models.StreamSimple(mdl, reqCtx, opts) }},
					{"Models.Stream", func() *ai.AssistantMessageEventStream { return models.Stream(mdl, reqCtx, opts) }},
				} {
					msg, err := call.fn().Result()
					if err != nil {
						t.Fatalf("%s error: %v", call.label, err)
					}
					if len(msg.Diagnostics) != 1 || msg.Diagnostics[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded {
						t.Fatalf("%s Diagnostics = %+v, want exactly 1 downgrade diagnostic", call.label, msg.Diagnostics)
					}
				}
			})
		}
	}
}
