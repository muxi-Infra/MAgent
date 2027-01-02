package arch_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/anthropic"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/openai"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type cacheTestTool struct{}

func (cacheTestTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        "lookup_doc",
		Description: "lookup documentation",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"topic":{"type":"string"}},"required":["topic"]}`),
	}
}

func (cacheTestTool) Execute(_ context.Context, _ agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "doc content"}}}, nil
}

func writeAnthropicTextSSE(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	payload, _ := json.Marshal(text)
	_, _ = io.WriteString(w,
		"event: message_start\ndata: "+`{"type":"message_start","message":{"id":"msg_e2e","type":"message","role":"assistant","model":"claude-sonnet-4-20250514","content":[],"stop_reason":null,"usage":{"input_tokens":100,"cache_read_input_tokens":50,"cache_creation_input_tokens":20,"output_tokens":0}}}`+"\n\n"+
			"event: content_block_start\ndata: "+`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`+"\n\n"+
			"event: content_block_delta\ndata: "+`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":`+string(payload)+`}}`+"\n\n"+
			"event: content_block_stop\ndata: "+`{"type":"content_block_stop","index":0}`+"\n\n"+
			"event: message_delta\ndata: "+`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":12}}`+"\n\n"+
			"event: message_stop\ndata: "+`{"type":"message_stop"}`+"\n\n",
	)
}

func writeOpenAICompletionTextSSE(w http.ResponseWriter, text string) {
	w.Header().Set("Content-Type", "text/event-stream")
	w.WriteHeader(http.StatusOK)
	payload, _ := json.Marshal(text)
	_, _ = io.WriteString(w,
		"data: "+`{"id":"chatcmpl_e2e","object":"chat.completion.chunk","created":1,"model":"glm-5.3-flash","choices":[{"index":0,"delta":{"content":`+string(payload)+`},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":10,"total_tokens":110}}`+"\n\n"+
			"data: [DONE]\n\n",
	)
}

func TestPromptCachingSessionEndToEnd_AnthropicDefaultsAndPrepareRequestOverride(t *testing.T) {
	var (
		mu     sync.Mutex
		bodies []map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		writeAnthropicTextSSE(w, "ack")
	}))
	defer srv.Close()

	models := ai.NewModels(ai.ModelsOptions{
		Providers: []ai.Provider{anthropic.New(anthropic.WithHTTPClient(srv.Client()))},
	})
	mdl := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "claude-sonnet-4-20250514",
			Provider: "anthropic",
			API:      ai.APIAnthropicMessages,
			BaseURL:  srv.URL,
		},
		ContextWindow: 200000,
		MaxTokens:     4096,
		PromptCache:   ai.ModelPromptCache{Short: 5 * time.Minute, Long: time.Hour},
	}

	st, err := jsonl.Create(t.Context(), filepath.Join(t.TempDir(), "anth-cache.jsonl"), store.SessionHeader{Version: 1, ID: "sess-anth-1"})
	if err != nil {
		t.Fatal(err)
	}

	var calls int
	s, err := session.Open(t.Context(), session.Options{
		Models:              models,
		Model:               mdl,
		Store:               st,
		Tools:               []session.Tool{cacheTestTool{}},
		SystemPromptBuilder: session.StaticSystemPrompt("You are a helpful caching test assistant."),
		StreamDefaults: agent.StreamDefaults{
			APIKey: "sk-ant-e2e",
			Cache:  ai.CacheOptions{Retention: ai.CacheRetentionShort},
		},
		PrepareRequest: func(_ context.Context, req session.RequestSnapshot) (session.RequestSnapshot, error) {
			calls++
			// 仅覆盖第 1 次请求为 long，第 2 次保持默认 short 以验证不污染后续请求。
			if calls == 1 {
				req.Cache.Retention = ai.CacheRetentionLong
			}
			return req, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	for _, text := range []string{"turn 1", "turn 2"} {
		if _, err := s.Prompt(t.Context(), session.Input{Text: text}); err != nil {
			t.Fatal(err)
		}
		if err := s.WaitForIdle(t.Context()); err != nil {
			t.Fatal(err)
		}
	}

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 2 {
		t.Fatalf("captured %d HTTP requests, want 2", len(bodies))
	}

	assertAnthropicBreakpoints := func(body map[string]any, wantTTL string) {
		t.Helper()
		checkCC := func(label string, raw any) {
			cc, ok := raw.(map[string]any)
			if !ok || cc["type"] != "ephemeral" {
				t.Fatalf("%s cache_control = %v, want ephemeral", label, raw)
			}
			if wantTTL == "" {
				if _, has := cc["ttl"]; has {
					t.Fatalf("%s cache_control = %v, want no ttl", label, cc)
				}
			} else if cc["ttl"] != wantTTL {
				t.Fatalf("%s cache_control.ttl = %v, want %q", label, cc["ttl"], wantTTL)
			}
		}

		tools := body["tools"].([]any)
		checkCC("tools[last]", tools[len(tools)-1].(map[string]any)["cache_control"])
		sysBlocks := body["system"].([]any)
		checkCC("system[last]", sysBlocks[len(sysBlocks)-1].(map[string]any)["cache_control"])
		msgs := body["messages"].([]any)
		lastBlocks := msgs[len(msgs)-1].(map[string]any)["content"].([]any)
		checkCC("messages[last]", lastBlocks[len(lastBlocks)-1].(map[string]any)["cache_control"])
	}

	// 第 1 次请求经 PrepareRequest 覆盖为 long (1h)
	assertAnthropicBreakpoints(bodies[0], "1h")
	// 第 2 次请求回落到 StreamDefaults 的 short (无 ttl)
	assertAnthropicBreakpoints(bodies[1], "")
}

func TestPromptCachingSessionEndToEnd_ModelDowngradeVisibleInSessionEvents(t *testing.T) {
	var (
		mu      sync.Mutex
		gotBody map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		mu.Lock()
		gotBody = body
		mu.Unlock()
		writeAnthropicTextSSE(w, "downgraded ok")
	}))
	defer srv.Close()

	models := ai.NewModels(ai.ModelsOptions{
		Providers: []ai.Provider{anthropic.New(anthropic.WithHTTPClient(srv.Client()))},
	})
	mdl := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "claude-short-only",
			Provider: "anthropic",
			API:      ai.APIAnthropicMessages,
			BaseURL:  srv.URL,
		},
		ContextWindow: 200000,
		MaxTokens:     4096,
		PromptCache:   ai.ModelPromptCache{Short: 5 * time.Minute},
	}

	st, err := jsonl.Create(t.Context(), filepath.Join(t.TempDir(), "downgrade.jsonl"), store.SessionHeader{Version: 1, ID: "sess-down-1"})
	if err != nil {
		t.Fatal(err)
	}
	s, err := session.Open(t.Context(), session.Options{
		Models:              models,
		Model:               mdl,
		Store:               st,
		SystemPromptBuilder: session.StaticSystemPrompt("sys"),
		StreamDefaults: agent.StreamDefaults{
			APIKey: "sk-ant-e2e",
			Cache:  ai.CacheOptions{Retention: ai.CacheRetentionLong},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close(context.Background()) }()

	var (
		evMu          sync.Mutex
		assistantMsgs []*ai.AssistantMessage
	)
	s.Subscribe(func(_ context.Context, ev session.Event) {
		if me, ok := ev.(session.MessageEnd); ok {
			if sm, ok := me.Message.(agent.StandardMessage); ok {
				if am, ok := sm.Message.(*ai.AssistantMessage); ok {
					evMu.Lock()
					assistantMsgs = append(assistantMsgs, am)
					evMu.Unlock()
				}
			}
		}
	})

	if _, err := s.Prompt(t.Context(), session.Input{Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	if err := s.WaitForIdle(t.Context()); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	sysBlocks := gotBody["system"].([]any)
	sysCC := sysBlocks[0].(map[string]any)["cache_control"].(map[string]any)
	mu.Unlock()
	if sysCC["type"] != "ephemeral" {
		t.Fatalf("system cache_control = %v, want ephemeral", sysCC)
	}
	if _, hasTTL := sysCC["ttl"]; hasTTL {
		t.Fatalf("expected downgraded short cache_control without ttl, got %v", sysCC)
	}

	evMu.Lock()
	defer evMu.Unlock()
	if len(assistantMsgs) != 1 {
		t.Fatalf("assistant messages = %d, want 1", len(assistantMsgs))
	}
	diags := assistantMsgs[0].Diagnostics
	if len(diags) != 1 || diags[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded {
		t.Fatalf("AssistantMessage.Diagnostics = %+v, want exactly 1 %q diagnostic", diags, ai.DiagnosticCodeCacheRetentionDowngraded)
	}
}

func TestPromptCachingSessionEndToEnd_OpenAIThirdPartyDowngradeAndPrepareRequestError(t *testing.T) {
	var (
		mu       sync.Mutex
		requests int
		gotBody  map[string]any
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		mu.Lock()
		requests++
		gotBody = body
		mu.Unlock()
		writeOpenAICompletionTextSSE(w, "gateway ok")
	}))
	defer srv.Close()

	models := ai.NewModels(ai.ModelsOptions{
		Providers: []ai.Provider{openai.New(openai.WithHTTPClient(srv.Client()))},
	})
	mdl := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "glm-5.3-flash",
			Provider: "openai",
			API:      ai.APIOpenAICompletions,
			BaseURL:  srv.URL + "/v1",
		},
		ContextWindow: 128000,
		MaxTokens:     4096,
	}

	// 1. 第三方兼容端点请求 long：不发 prompt_cache_key/prompt_cache_retention，并在会话事件流中可见降级诊断
	st1, err := jsonl.Create(t.Context(), filepath.Join(t.TempDir(), "oai-3p.jsonl"), store.SessionHeader{Version: 1, ID: "sess-oai-3p"})
	if err != nil {
		t.Fatal(err)
	}
	s1, err := session.Open(t.Context(), session.Options{
		Models:              models,
		Model:               mdl,
		Store:               st1,
		SystemPromptBuilder: session.StaticSystemPrompt("sys"),
		StreamDefaults: agent.StreamDefaults{
			APIKey: "sk-gw-e2e",
			Cache:  ai.CacheOptions{Retention: ai.CacheRetentionLong},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s1.Close(context.Background()) }()

	var (
		evMu          sync.Mutex
		assistantMsgs []*ai.AssistantMessage
	)
	s1.Subscribe(func(_ context.Context, ev session.Event) {
		if me, ok := ev.(session.MessageEnd); ok {
			if sm, ok := me.Message.(agent.StandardMessage); ok {
				if am, ok := sm.Message.(*ai.AssistantMessage); ok {
					evMu.Lock()
					assistantMsgs = append(assistantMsgs, am)
					evMu.Unlock()
				}
			}
		}
	})

	if _, err := s1.Prompt(t.Context(), session.Input{Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	if err := s1.WaitForIdle(t.Context()); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	if _, hasKey := gotBody["prompt_cache_key"]; hasKey {
		t.Fatalf("third-party endpoint must not receive prompt_cache_key: %v", gotBody["prompt_cache_key"])
	}
	if _, hasRet := gotBody["prompt_cache_retention"]; hasRet {
		t.Fatalf("third-party endpoint must not receive prompt_cache_retention: %v", gotBody["prompt_cache_retention"])
	}
	reqCountBefore := requests
	mu.Unlock()

	evMu.Lock()
	if len(assistantMsgs) != 1 || len(assistantMsgs[0].Diagnostics) != 1 || assistantMsgs[0].Diagnostics[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded {
		t.Fatalf("AssistantMessage.Diagnostics = %+v, want 1 downgrade diagnostic", assistantMsgs)
	}
	evMu.Unlock()

	// 2. PrepareRequest 返回错误时按 RunErrorHook 结算且不触发上游 HTTP 请求
	st2, err := jsonl.Create(t.Context(), filepath.Join(t.TempDir(), "hook-err.jsonl"), store.SessionHeader{Version: 1, ID: "sess-hook-err"})
	if err != nil {
		t.Fatal(err)
	}
	hookErr := errors.New("policy rejected request")
	s2, err := session.Open(t.Context(), session.Options{
		Models: models,
		Model:  mdl,
		Store:  st2,
		StreamDefaults: agent.StreamDefaults{
			APIKey: "sk-gw-e2e",
		},
		PrepareRequest: func(context.Context, session.RequestSnapshot) (session.RequestSnapshot, error) {
			return session.RequestSnapshot{}, hookErr
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s2.Close(context.Background()) }()

	if _, err := s2.Prompt(t.Context(), session.Input{Text: "blocked"}); err != nil {
		t.Fatal(err)
	}
	var runErr *session.RunError
	if err := s2.WaitForIdle(t.Context()); !errors.As(err, &runErr) || runErr.Kind != session.RunErrorHook || !errors.Is(err, hookErr) {
		t.Fatalf("WaitForIdle err = %v, want RunErrorHook wrapping %v", err, hookErr)
	}
	mu.Lock()
	if requests != reqCountBefore {
		t.Fatalf("expected no upstream HTTP request when PrepareRequest fails, got %d new requests", requests-reqCountBefore)
	}
	mu.Unlock()
}
