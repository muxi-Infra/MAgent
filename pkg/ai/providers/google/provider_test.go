package google_test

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
	var gotDefaultHeader string
	var gotDroppedHeader string

	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			gotAPIKey = r.Header.Get("X-Goog-Api-Key")
			gotDefaultHeader = r.Header.Get("X-Default")
			gotDroppedHeader = r.Header.Get("X-Drop")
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
			Headers:  map[string]string{"X-Default": "keep", "X-Drop": "remove-me"},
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
	temp := 0.25
	opts := ai.StreamOptions{
		Ctx:    context.Background(),
		APIKey: "AIza-test",
		Generation: ai.GenerationOptions{
			ThinkingLevel:  ai.ThinkingLow,
			Temperature:    &temp,
			MaxTokens:      1024,
			SamplingParams: map[string]json.RawMessage{"top_p": json.RawMessage(`0.85`)},
		},
		Transport: ai.TransportOptions{
			Headers: map[string]*string{"X-Drop": nil},
		},
	}

	msg, err := p.Stream(model, reqCtx, opts).Result()
	if err != nil {
		t.Fatalf("Result error: %v", err)
	}
	if gotAPIKey != "AIza-test" || gotDefaultHeader != "keep" || gotDroppedHeader != "" {
		t.Fatalf("unexpected headers: key=%q default=%q dropped=%q", gotAPIKey, gotDefaultHeader, gotDroppedHeader)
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
	} else {
		if genCfg["temperature"] != 0.25 || genCfg["maxOutputTokens"] != float64(1024) {
			t.Fatalf("unexpected generationConfig temperature/maxOutputTokens: %v", genCfg)
		}
		if tc, ok := genCfg["thinkingConfig"].(map[string]any); !ok || tc["includeThoughts"] != true {
			t.Fatalf("expected generationConfig.thinkingConfig.includeThoughts=true, got %v", genCfg["thinkingConfig"])
		}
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
			Generation: ai.GenerationOptions{
				SamplingParams: map[string]json.RawMessage{
					"top_p":       json.RawMessage(`0.9`),
					"custom_flag": json.RawMessage(`"yes"`),
				},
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

func TestGoogleContextOverflowAndNonOverflowErrors(t *testing.T) {
	cases := []struct {
		name         string
		status       int
		body         string
		wantCode     ai.ModelsErrorCode
		wantOverflow bool
		wantRetry    bool
	}{
		{
			name:     "400 INVALID_ARGUMENT input token count exceeds",
			status:   http.StatusBadRequest,
			body:     `{"error":{"code":400,"message":"The input token count (1050000) exceeds the maximum number of tokens allowed (1048576).","status":"INVALID_ARGUMENT"}}`,
			wantCode: ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false,
		},
		{
			name:     "400 INVALID_ARGUMENT request payload size exceeds",
			status:   http.StatusBadRequest,
			body:     `{"error":{"code":400,"message":"Request payload size exceeds the limit: 20971520 bytes.","status":"INVALID_ARGUMENT"}}`,
			wantCode: ai.ModelsErrorContextOverflow, wantOverflow: true, wantRetry: false,
		},
		{
			name:     "400 ordinary INVALID_ARGUMENT must not overflow",
			status:   http.StatusBadRequest,
			body:     `{"error":{"code":400,"message":"Unable to submit request because it has an empty text parameter.","status":"INVALID_ARGUMENT"}}`,
			wantCode: ai.ModelsErrorValidation, wantOverflow: false, wantRetry: false,
		},
		{
			name:     "403 permission denied must not overflow",
			status:   http.StatusForbidden,
			body:     `{"error":{"code":403,"message":"API key not valid.","status":"PERMISSION_DENIED"}}`,
			wantCode: ai.ModelsErrorAuth, wantOverflow: false, wantRetry: false,
		},
		{
			name:     "400 RESOURCE_EXHAUSTED with tokens phrase must not overflow",
			status:   http.StatusBadRequest,
			body:     `{"error":{"code":400,"message":"Too many tokens requested for current quota.","status":"RESOURCE_EXHAUSTED"}}`,
			wantCode: ai.ModelsErrorValidation, wantOverflow: false, wantRetry: false,
		},
		{
			name:     "429 RESOURCE_EXHAUSTED must not overflow",
			status:   http.StatusTooManyRequests,
			body:     `{"error":{"code":429,"message":"Resource has been exhausted (e.g. check quota).","status":"RESOURCE_EXHAUSTED"}}`,
			wantCode: ai.ModelsErrorProvider, wantOverflow: false, wantRetry: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client := &http.Client{
				Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
					return &http.Response{
						StatusCode: tc.status,
						Header:     http.Header{"Content-Type": []string{"application/json"}},
						Body:       io.NopCloser(strings.NewReader(tc.body)),
					}, nil
				}),
			}
			p := google.New(google.WithHTTPClient(client))
			mdl := &ai.Model{BaseModel: ai.BaseModel{ID: "gemini-2.5-pro", Provider: "google", API: ai.APIGoogleGenAI, BaseURL: "https://generativelanguage.googleapis.com"}}
			zero := 0
			partial, err := p.Stream(
				mdl,
				ai.RequestContext{Messages: []ai.Message{ai.NewUserText("hi")}},
				ai.StreamOptions{
					Ctx:       context.Background(),
					APIKey:    "AIza-test",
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

func TestGoogleCacheDowngradeConsistencyAndImplicitCacheUsage(t *testing.T) {
	client := &http.Client{
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			sse := "data: " + `{"responseId":"resp_cache","modelVersion":"gemini-2.5-pro","candidates":[{"content":{"role":"model","parts":[{"text":"cached ok"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":1000,"cachedContentTokenCount":400,"candidatesTokenCount":50,"totalTokenCount":1050}}` + "\n\n"
			return sseResponse(sse), nil
		}),
	}
	p := google.New(google.WithHTTPClient(client))
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
	mdl := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "gemini-2.5-pro",
			Provider: "google",
			API:      ai.APIGoogleGenAI,
			BaseURL:  "https://generativelanguage.googleapis.com",
		},
		PromptCache: ai.ModelPromptCache{Short: 5 * time.Minute},
	}
	reqCtx := ai.RequestContext{Messages: []ai.Message{ai.NewUserText("hi")}}
	opts := ai.StreamOptions{
		Ctx:    context.Background(),
		APIKey: "AIza-test",
		Cache:  ai.CacheOptions{Retention: ai.CacheRetentionLong},
	}

	for _, tc := range []struct {
		name string
		call func() *ai.AssistantMessageEventStream
	}{
		{name: "direct Provider.Stream", call: func() *ai.AssistantMessageEventStream { return p.Stream(mdl, reqCtx, opts) }},
		{name: "Models.StreamSimple", call: func() *ai.AssistantMessageEventStream { return models.StreamSimple(mdl, reqCtx, opts) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			msg, err := tc.call().Result()
			if err != nil {
				t.Fatalf("Result error: %v", err)
			}
			if msg.Usage.Input != 600 || msg.Usage.CacheRead != 400 || msg.Usage.Output != 50 {
				t.Fatalf("unexpected implicit cache usage: %+v", msg.Usage)
			}
			if len(msg.Diagnostics) != 1 || msg.Diagnostics[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded {
				t.Fatalf("Diagnostics = %+v, want exactly 1 %q diagnostic", msg.Diagnostics, ai.DiagnosticCodeCacheRetentionDowngraded)
			}
		})
	}
}
