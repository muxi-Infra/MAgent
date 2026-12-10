package openai_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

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

	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotAuth = r.Header.Get("Authorization")
			gotCustomHeader = r.Header.Get("X-Trace-ID")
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
	req := ai.Request{
		Model: ai.ModelSpec{
			ID:       "deepseek-reasoner",
			Provider: "deepseek",
			API:      ai.APIOpenAICompletions,
			BaseURL:  "https://api.deepseek.com/v1",
			Pricing: ai.CostRates{
				Input:     2.0,
				Output:    8.0,
				CacheRead: 0.5,
			},
		},
		APIKey:  "sk-test-123",
		Headers: map[string]string{"X-Trace-ID": "trace-abc"},
		System:  "be concise",
		Tools: []ai.ToolDecl{{
			Name:        "read_file",
			Description: "read a file",
			Parameters:  json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"}}}`),
		}},
		Messages: []ai.Message{
			ai.NewUserText("hi"),
			&ai.AssistantMessage{
				Content: []ai.Block{
					ai.ThinkingBlock{Thinking: "prev think"},
					ai.TextBlock{Text: "prev text"},
				},
			},
			ai.NewUserText("next"),
		},
		Thinking:       ai.ThinkingHigh,
		ToolChoice:     ai.ToolChoiceAuto,
		SessionID:      "sess-1",
		SamplingParams: map[string]any{"top_p": 0.9},
	}

	var sawThinkingStart, sawTextEnd, sawToolEnd bool
	var final *ai.AssistantMessage
	for ev, err := range p.Stream(context.Background(), req) {
		if err != nil {
			t.Fatalf("unexpected stream error: %v", err)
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

	if !sawThinkingStart || !sawTextEnd || !sawToolEnd || final == nil {
		t.Fatalf("missing expected events: thinking=%v text=%v tool=%v final=%v", sawThinkingStart, sawTextEnd, sawToolEnd, final != nil)
	}
	if gotAuth != "Bearer sk-test-123" || gotCustomHeader != "trace-abc" {
		t.Fatalf("unexpected headers: auth=%q trace=%q", gotAuth, gotCustomHeader)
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

	if final.StopReason != ai.StopToolUse || final.ResponseID != "cmpl-1" || final.ResponseModel != "deepseek-reasoner" {
		t.Fatalf("unexpected final metadata: %+v", final)
	}
	if final.Usage.Input != 800 || final.Usage.CacheRead != 200 || final.Usage.Output != 500 || final.Usage.Reasoning != 100 {
		t.Fatalf("unexpected usage: %+v", final.Usage)
	}
	if final.Usage.Cost.Total <= 0 {
		t.Fatalf("expected positive computed cost, got %+v", final.Usage.Cost)
	}
}

func TestResponsesStreamAndToolCall(t *testing.T) {
	var gotBody map[string]any
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if !strings.HasSuffix(r.URL.Path, "/responses") {
				t.Fatalf("unexpected path: %s", r.URL.Path)
			}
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
	req := ai.Request{
		Model: ai.ModelSpec{
			ID:       "gpt-5",
			Provider: "openai",
			API:      ai.APIOpenAIResponses,
			BaseURL:  "https://api.openai.com/v1",
			Pricing:  ai.CostRates{Input: 10, Output: 30},
		},
		APIKey:   "sk-test",
		System:   "sys",
		Messages: []ai.Message{ai.NewUserText("ping")},
		Thinking: ai.ThinkingMedium,
	}

	msg, err := ai.Complete(context.Background(), p, req)
	if err != nil {
		t.Fatalf("Complete error: %v", err)
	}
	if msg.StopReason != ai.StopToolUse || msg.ResponseID != "resp_1" {
		t.Fatalf("unexpected msg: %+v", msg)
	}
	if len(msg.Content) != 3 {
		t.Fatalf("expected 3 content blocks (thinking, text, tool_call), got %d", len(msg.Content))
	}
	if msg.Usage.Input != 400 || msg.Usage.CacheRead != 100 || msg.Usage.Output != 200 {
		t.Fatalf("unexpected usage: %+v", msg.Usage)
	}
	if gotBody["instructions"] != "sys" {
		t.Fatalf("expected instructions=sys, got %v", gotBody["instructions"])
	}
}

func TestUnsupportedAPIKindEmitsStreamError(t *testing.T) {
	p := openai.New()
	req := ai.Request{
		Model: ai.ModelSpec{
			ID:  "claude-sonnet",
			API: ai.APIAnthropicMessages,
		},
	}

	var sawErrEvent bool
	partial, err := func() (*ai.AssistantMessage, error) {
		var pMsg *ai.AssistantMessage
		for ev, e := range p.Stream(context.Background(), req) {
			if se, ok := ev.(ai.StreamErrorEvent); ok {
				sawErrEvent = true
				pMsg = se.Partial
			}
			if e != nil {
				return pMsg, e
			}
		}
		return pMsg, nil
	}()
	if err == nil || !sawErrEvent || partial == nil || partial.StopReason != ai.StopError {
		t.Fatalf("expected StreamErrorEvent with StopError and err, got saw=%v partial=%+v err=%v", sawErrEvent, partial, err)
	}
}

func TestPromptCacheKeyAutoVsEnabledAndInvalidToolArgs(t *testing.T) {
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
	msg, err := ai.Complete(context.Background(), p, ai.Request{
		Model: ai.ModelSpec{
			ID:      "deepseek-chat",
			API:     ai.APIOpenAICompletions,
			BaseURL: "https://api.deepseek.com/v1",
		},
		SessionID: "sess-1",
		Messages:  []ai.Message{ai.NewUserText("hi")},
	})
	if err != nil {
		t.Fatalf("Complete error: %v", err)
	}
	if _, exists := bodies[0]["prompt_cache_key"]; exists {
		t.Fatalf("auto mode should not send prompt_cache_key to third-party endpoint")
	}
	tc, ok := msg.Content[0].(ai.ToolCallBlock)
	if !ok || tc.ArgumentsError == "" {
		t.Fatalf("expected ArgumentsError on invalid JSON tool call, got %+v", msg.Content[0])
	}

	// 2. enabled + 第三方 BaseURL -> 发送 prompt_cache_key
	_, err = ai.Complete(context.Background(), p, ai.Request{
		Model: ai.ModelSpec{
			ID:              "custom",
			API:             ai.APIOpenAICompletions,
			BaseURL:         "https://gateway.example.com/v1",
			ProviderOptions: json.RawMessage(`{"prompt_cache_key_mode":"enabled"}`),
		},
		SessionID: "sess-2",
		Messages:  []ai.Message{ai.NewUserText("hi")},
	})
	if err != nil {
		t.Fatalf("Complete error: %v", err)
	}
	if bodies[1]["prompt_cache_key"] != "sess-2" {
		t.Fatalf("enabled mode should send prompt_cache_key=sess-2, got %v", bodies[1]["prompt_cache_key"])
	}
}
