package anthropic_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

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

	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotAPIKey = r.Header.Get("X-Api-Key")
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
	opts := ai.StreamOptions{
		Ctx:            context.Background(),
		APIKey:         "sk-ant-test",
		CacheRetention: ai.CacheRetentionShort,
		ThinkingLevel:  ai.ThinkingLow,
	}

	msg, err := p.StreamSimple(model, reqCtx, opts).Result()
	if err != nil {
		t.Fatalf("Result error: %v", err)
	}
	if gotAPIKey != "sk-ant-test" {
		t.Fatalf("X-Api-Key = %q, want sk-ant-test", gotAPIKey)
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
