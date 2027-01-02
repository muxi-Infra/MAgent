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

type capturedHTTPServer struct {
	*httptest.Server
	mu     sync.Mutex
	bodies []map[string]any
}

func newCapturedHTTPServer(t *testing.T, writeSSE func(http.ResponseWriter)) *capturedHTTPServer {
	t.Helper()
	cs := &capturedHTTPServer{}
	cs.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(raw, &body)
		cs.mu.Lock()
		cs.bodies = append(cs.bodies, body)
		cs.mu.Unlock()
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		writeSSE(w)
	}))
	t.Cleanup(cs.Close)
	return cs
}

func (c *capturedHTTPServer) snapshot() []map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]map[string]any, len(c.bodies))
	copy(out, c.bodies)
	return out
}

func writeAnthropicAckSSE(w http.ResponseWriter) {
	_, _ = io.WriteString(w,
		"event: message_start\ndata: "+`{"type":"message_start","message":{"id":"msg_e2e","type":"message","role":"assistant","model":"claude-sonnet-4-20250514","content":[],"stop_reason":null,"usage":{"input_tokens":100,"cache_read_input_tokens":50,"cache_creation_input_tokens":20,"output_tokens":0}}}`+"\n\n"+
			"event: content_block_start\ndata: "+`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`+"\n\n"+
			"event: content_block_delta\ndata: "+`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"ack"}}`+"\n\n"+
			"event: content_block_stop\ndata: "+`{"type":"content_block_stop","index":0}`+"\n\n"+
			"event: message_delta\ndata: "+`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":12}}`+"\n\n"+
			"event: message_stop\ndata: "+`{"type":"message_stop"}`+"\n\n",
	)
}

func writeOpenAIAckSSE(w http.ResponseWriter) {
	_, _ = io.WriteString(w,
		"data: "+`{"id":"chatcmpl_e2e","object":"chat.completion.chunk","created":1,"model":"glm-5.3-flash","choices":[{"index":0,"delta":{"content":"ack"},"finish_reason":"stop"}],"usage":{"prompt_tokens":100,"completion_tokens":10,"total_tokens":110}}`+"\n\n"+
			"data: [DONE]\n\n",
	)
}

func openCacheTestSession(t *testing.T, id string, opts session.Options) (*session.Session, func() []*ai.AssistantMessage) {
	t.Helper()
	st, err := jsonl.Create(t.Context(), filepath.Join(t.TempDir(), id+".jsonl"), store.SessionHeader{Version: 1, ID: id})
	if err != nil {
		t.Fatal(err)
	}
	opts.Store = st
	s, err := session.Open(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })

	var (
		mu   sync.Mutex
		msgs []*ai.AssistantMessage
	)
	s.Subscribe(func(_ context.Context, ev session.Event) {
		if me, ok := ev.(session.MessageEnd); ok {
			if sm, ok := me.Message.(agent.StandardMessage); ok {
				if am, ok := sm.Message.(*ai.AssistantMessage); ok {
					mu.Lock()
					msgs = append(msgs, am)
					mu.Unlock()
				}
			}
		}
	})
	return s, func() []*ai.AssistantMessage {
		mu.Lock()
		defer mu.Unlock()
		out := make([]*ai.AssistantMessage, len(msgs))
		copy(out, msgs)
		return out
	}
}

func assertAnthropicBreakpoints(t *testing.T, body map[string]any, wantTTL string) {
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
	if tools, ok := body["tools"].([]any); ok && len(tools) > 0 {
		checkCC("tools[last]", tools[len(tools)-1].(map[string]any)["cache_control"])
	}
	sysBlocks := body["system"].([]any)
	checkCC("system[last]", sysBlocks[len(sysBlocks)-1].(map[string]any)["cache_control"])
	msgs := body["messages"].([]any)
	lastBlocks := msgs[len(msgs)-1].(map[string]any)["content"].([]any)
	checkCC("messages[last]", lastBlocks[len(lastBlocks)-1].(map[string]any)["cache_control"])
}

func TestPromptCachingSessionEndToEnd_AnthropicOverrideAndModelDowngrade(t *testing.T) {
	srv := newCapturedHTTPServer(t, writeAnthropicAckSSE)
	models := ai.NewModels(ai.ModelsOptions{
		Providers: []ai.Provider{anthropic.New(anthropic.WithHTTPClient(srv.Client()))},
	})

	// 1. 会话默认 short + PrepareRequest 仅覆盖第 1 次为 long，第 2 次恢复默认 short
	mdlFull := &ai.Model{
		BaseModel:     ai.BaseModel{ID: "claude-sonnet-4-20250514", Provider: "anthropic", API: ai.APIAnthropicMessages, BaseURL: srv.URL},
		ContextWindow: 200000, MaxTokens: 4096,
		PromptCache: ai.ModelPromptCache{Short: 5 * time.Minute, Long: time.Hour},
	}
	calls := 0
	s1, _ := openCacheTestSession(t, "sess-anth-1", session.Options{
		Models: models, Model: mdlFull, Tools: []session.Tool{cacheTestTool{}},
		SystemPromptBuilder: session.StaticSystemPrompt("You are a caching test assistant."),
		StreamDefaults:      agent.StreamDefaults{APIKey: "sk-ant-e2e", Cache: ai.CacheOptions{Retention: ai.CacheRetentionShort}},
		PrepareRequest: func(_ context.Context, req session.RequestSnapshot) (session.RequestSnapshot, error) {
			calls++
			if calls == 1 {
				req.Cache.Retention = ai.CacheRetentionLong
			}
			return req, nil
		},
	})
	for _, text := range []string{"turn 1", "turn 2"} {
		if _, err := s1.Prompt(t.Context(), session.Input{Text: text}); err != nil {
			t.Fatal(err)
		}
		if err := s1.WaitForIdle(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	bodies := srv.snapshot()
	if len(bodies) != 2 {
		t.Fatalf("captured %d HTTP requests, want 2", len(bodies))
	}
	assertAnthropicBreakpoints(t, bodies[0], "1h")
	assertAnthropicBreakpoints(t, bodies[1], "")

	// 2. 模型仅支持 short 但会话配置 long：自动降级为 short 并在会话事件流可见单条诊断
	mdlShort := &ai.Model{
		BaseModel:     ai.BaseModel{ID: "claude-short-only", Provider: "anthropic", API: ai.APIAnthropicMessages, BaseURL: srv.URL},
		ContextWindow: 200000, MaxTokens: 4096,
		PromptCache: ai.ModelPromptCache{Short: 5 * time.Minute},
	}
	s2, getMsgs := openCacheTestSession(t, "sess-down-1", session.Options{
		Models: models, Model: mdlShort, SystemPromptBuilder: session.StaticSystemPrompt("sys"),
		StreamDefaults: agent.StreamDefaults{APIKey: "sk-ant-e2e", Cache: ai.CacheOptions{Retention: ai.CacheRetentionLong}},
	})
	if _, err := s2.Prompt(t.Context(), session.Input{Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	if err := s2.WaitForIdle(t.Context()); err != nil {
		t.Fatal(err)
	}
	allBodies := srv.snapshot()
	assertAnthropicBreakpoints(t, allBodies[2], "")
	msgs := getMsgs()
	if len(msgs) != 1 || len(msgs[0].Diagnostics) != 1 || msgs[0].Diagnostics[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded {
		t.Fatalf("AssistantMessage.Diagnostics = %+v, want 1 downgrade diagnostic", msgs)
	}
}

func TestPromptCachingSessionEndToEnd_OpenAIThirdPartyDowngradeAndPrepareRequestError(t *testing.T) {
	srv := newCapturedHTTPServer(t, writeOpenAIAckSSE)
	models := ai.NewModels(ai.ModelsOptions{
		Providers: []ai.Provider{openai.New(openai.WithHTTPClient(srv.Client()))},
	})
	mdl := &ai.Model{
		BaseModel:     ai.BaseModel{ID: "glm-5.3-flash", Provider: "openai", API: ai.APIOpenAICompletions, BaseURL: srv.URL + "/v1"},
		ContextWindow: 128000, MaxTokens: 4096,
	}

	// 1. 第三方兼容端点请求 long：不发 prompt_cache_key/prompt_cache_retention，并在会话事件流可见降级诊断
	s1, getMsgs := openCacheTestSession(t, "sess-oai-3p", session.Options{
		Models: models, Model: mdl, SystemPromptBuilder: session.StaticSystemPrompt("sys"),
		StreamDefaults: agent.StreamDefaults{APIKey: "sk-gw-e2e", Cache: ai.CacheOptions{Retention: ai.CacheRetentionLong}},
	})
	if _, err := s1.Prompt(t.Context(), session.Input{Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	if err := s1.WaitForIdle(t.Context()); err != nil {
		t.Fatal(err)
	}
	bodies := srv.snapshot()
	if _, has := bodies[0]["prompt_cache_key"]; has {
		t.Fatalf("third-party endpoint must not receive prompt_cache_key: %v", bodies[0]["prompt_cache_key"])
	}
	if _, has := bodies[0]["prompt_cache_retention"]; has {
		t.Fatalf("third-party endpoint must not receive prompt_cache_retention: %v", bodies[0]["prompt_cache_retention"])
	}
	if msgs := getMsgs(); len(msgs) != 1 || len(msgs[0].Diagnostics) != 1 || msgs[0].Diagnostics[0].Code != ai.DiagnosticCodeCacheRetentionDowngraded {
		t.Fatalf("AssistantMessage.Diagnostics = %+v, want 1 downgrade diagnostic", msgs)
	}

	// 2. PrepareRequest 返回错误时按 RunErrorHook 结算且不触发上游 HTTP 请求
	hookErr := errors.New("policy rejected request")
	s2, _ := openCacheTestSession(t, "sess-hook-err", session.Options{
		Models: models, Model: mdl, StreamDefaults: agent.StreamDefaults{APIKey: "sk-gw-e2e"},
		PrepareRequest: func(context.Context, session.RequestSnapshot) (session.RequestSnapshot, error) {
			return session.RequestSnapshot{}, hookErr
		},
	})
	if _, err := s2.Prompt(t.Context(), session.Input{Text: "blocked"}); err != nil {
		t.Fatal(err)
	}
	var runErr *session.RunError
	if err := s2.WaitForIdle(t.Context()); !errors.As(err, &runErr) || runErr.Kind != session.RunErrorHook || !errors.Is(err, hookErr) {
		t.Fatalf("WaitForIdle err = %v, want RunErrorHook wrapping %v", err, hookErr)
	}
	if got := len(srv.snapshot()); got != 1 {
		t.Fatalf("expected no new upstream HTTP request when PrepareRequest fails, total=%d", got)
	}
}
