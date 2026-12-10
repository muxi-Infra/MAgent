package google_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/google"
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

func TestGoogleStreamThinkingTextToolAndCost(t *testing.T) {
	var gotBody map[string]any
	var gotAPIKey string

	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotAPIKey = r.Header.Get("X-Goog-Api-Key")
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotBody)

			chunks := []string{
				`{"responseId":"resp_g1","modelVersion":"gemini-2.5-pro","candidates":[{"content":{"role":"model","parts":[{"text":"analyzing...","thought":true,"thoughtSignature":"c2lnMQ=="}]}}]}`,
				`{"responseId":"resp_g1","modelVersion":"gemini-2.5-pro","candidates":[{"content":{"role":"model","parts":[{"text":"calling tool"}]}}]}`,
				`{"responseId":"resp_g1","modelVersion":"gemini-2.5-pro","candidates":[{"content":{"role":"model","parts":[{"functionCall":{"id":"fc_1","name":"search","args":{"q":"magent"}},"thoughtSignature":"c2lnMg=="}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1000,"cachedContentTokenCount":300,"candidatesTokenCount":100,"thoughtsTokenCount":50,"totalTokenCount":1150}}`,
			}
			var sb strings.Builder
			for _, c := range chunks {
				fmt.Fprintf(&sb, "data: %s\n\n", c)
			}
			return sseResponse(sb.String()), nil
		}),
	}

	p := google.New(google.WithHTTPClient(client))
	model := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "gemini-2.5-pro",
			Provider: "google",
			API:      ai.APIGoogleGenAI,
			BaseURL:  "https://generativelanguage.googleapis.com",
			Cost: ai.ModelCost{
				Input:     10,
				Output:    40,
				CacheRead: 2.5,
			},
		},
	}
	reqCtx := ai.RequestContext{
		System: ai.SystemState{
			Text: "be concise",
			Tools: []ai.Tool{{
				Name:        "search",
				Description: "web search",
				Parameters:  json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}`),
			}},
		},
		Messages: []ai.Message{
			ai.NewUserText("search magent"),
		},
	}
	opts := ai.StreamOptions{
		Ctx:            context.Background(),
		APIKey:         "AIza-test",
		ThinkingLevel:  ai.ThinkingLow,
		SamplingParams: map[string]json.RawMessage{"top_p": json.RawMessage(`0.85`)},
	}

	msg, err := p.StreamSimple(model, reqCtx, opts).Result()
	if err != nil {
		t.Fatalf("Result error: %v", err)
	}
	if gotAPIKey != "AIza-test" {
		t.Fatalf("x-goog-api-key = %q, want AIza-test", gotAPIKey)
	}
	if msg.StopReason != ai.StopReasonToolUse || msg.ResponseID != "resp_g1" || msg.ResponseModel != "gemini-2.5-pro" {
		t.Fatalf("unexpected msg metadata: %+v", msg)
	}
	if len(msg.Content) != 3 {
		t.Fatalf("expected 3 content blocks, got %d", len(msg.Content))
	}
	tb, ok := msg.Content[0].(ai.ThinkingContent)
	if !ok || tb.Thinking != "analyzing..." || tb.Signature != "c2lnMQ==" {
		t.Fatalf("unexpected thinking block: %+v", msg.Content[0])
	}
	tc, ok := msg.Content[2].(ai.ToolCall)
	if !ok || tc.Name != "search" || tc.ThoughtSignature != "c2lnMg==" {
		t.Fatalf("unexpected tool call block: %+v", msg.Content[2])
	}
	if msg.Usage.Input != 700 || msg.Usage.CacheRead != 300 || msg.Usage.Output != 150 || msg.Usage.Reasoning == nil || *msg.Usage.Reasoning != 50 {
		t.Fatalf("unexpected usage: %+v", msg.Usage)
	}
	if msg.Usage.Cost.Total <= 0 {
		t.Fatalf("expected positive cost, got %+v", msg.Usage.Cost)
	}
	if genCfg, ok := gotBody["generationConfig"].(map[string]any); !ok || genCfg["topP"] == nil {
		t.Fatalf("expected generationConfig.topP in request, got %v", gotBody["generationConfig"])
	}
}

func TestGoogleExtraSamplingParamsAndUnsupportedAPI(t *testing.T) {
	var gotBody map[string]any
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(r.Body)
			_ = json.Unmarshal(raw, &gotBody)
			sse := "data: " + `{"responseId":"resp_g2","modelVersion":"gemini-2.5-pro","candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}]}` + "\n\n"
			return sseResponse(sse), nil
		}),
	}

	p := google.New(google.WithHTTPClient(client))
	_, err := p.Stream(
		&ai.Model{
			BaseModel: ai.BaseModel{
				ID:      "gemini-2.5-pro",
				API:     ai.APIGoogleGenAI,
				BaseURL: "https://generativelanguage.googleapis.com",
			},
		},
		ai.RequestContext{Messages: []ai.Message{ai.NewUserText("hi")}},
		ai.StreamOptions{
			Ctx:    context.Background(),
			APIKey: "AIza-test",
			SamplingParams: map[string]json.RawMessage{
				"top_p":       json.RawMessage(`0.9`),
				"custom_flag": json.RawMessage(`"yes"`),
			},
		},
	).Result()
	if err != nil {
		t.Fatalf("Result error: %v", err)
	}
	genCfg, _ := gotBody["generationConfig"].(map[string]any)
	if genCfg["topP"] == nil || genCfg["custom_flag"] != "yes" {
		t.Fatalf("expected topP and custom_flag in generationConfig, got %v", genCfg)
	}

	partial, err := p.Stream(
		&ai.Model{
			BaseModel: ai.BaseModel{
				ID:  "gpt-4o",
				API: ai.APIOpenAICompletions,
			},
		},
		ai.RequestContext{},
		ai.StreamOptions{Ctx: context.Background()},
	).Result()
	if err == nil || partial == nil || partial.StopReason != ai.StopReasonError {
		t.Fatalf("expected StopReasonError on unsupported API, got partial=%+v err=%v", partial, err)
	}
}
