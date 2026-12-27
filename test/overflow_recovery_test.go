package arch_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/anthropic"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/google"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/openai"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

// TestOverflowRecoveryEndToEnd 通过真实 Provider + httptest + Session + JSONL 验证
// 溢出错误（含 HTTP 400 与 HTTP 200 SSE 流内错误）触发自动压缩并重试恢复的完整闭环。
func TestOverflowRecoveryEndToEnd(t *testing.T) {
	type e2eCase struct {
		name          string
		provider      func(client *http.Client) ai.Provider
		model         func(baseURL string) *ai.Model
		writeSuccess  func(w http.ResponseWriter, text string)
		writeOverflow func(w http.ResponseWriter)
	}

	cases := []e2eCase{
		{
			name: "anthropic_http_400_overflow",
			provider: func(client *http.Client) ai.Provider {
				return anthropic.New(anthropic.WithHTTPClient(client))
			},
			model: func(baseURL string) *ai.Model {
				return &ai.Model{
					BaseModel: ai.BaseModel{
						ID:       "claude-sonnet-4-20250514",
						Provider: "anthropic",
						API:      ai.APIAnthropicMessages,
						BaseURL:  baseURL,
					},
					ContextWindow: 200000,
					MaxTokens:     1024,
				}
			},
			writeSuccess: func(w http.ResponseWriter, text string) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				events := []struct{ name, data string }{
					{"message_start", `{"type":"message_start","message":{"id":"msg_ok","type":"message","role":"assistant","model":"claude-sonnet-4-20250514","content":[],"stop_reason":null,"usage":{"input_tokens":100,"output_tokens":1}}}`},
					{"content_block_start", `{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`},
					{"content_block_delta", fmt.Sprintf(`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":%q}}`, text)},
					{"content_block_stop", `{"type":"content_block_stop","index":0}`},
					{"message_delta", `{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":20}}`},
					{"message_stop", `{"type":"message_stop"}`},
				}
				for _, ev := range events {
					_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.name, ev.data)
				}
			},
			writeOverflow: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 205000 tokens > 200000 maximum"}}`)
			},
		},
		{
			name: "openai_responses_sse_overflow",
			provider: func(client *http.Client) ai.Provider {
				return openai.New(openai.WithHTTPClient(client))
			},
			model: func(baseURL string) *ai.Model {
				return &ai.Model{
					BaseModel: ai.BaseModel{
						ID:       "gpt-5",
						Provider: "openai",
						API:      ai.APIOpenAIResponses,
						BaseURL:  baseURL + "/v1",
					},
					ContextWindow: 128000,
					MaxTokens:     1024,
				}
			},
			writeSuccess: func(w http.ResponseWriter, text string) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				events := []struct{ name, data string }{
					{"response.created", `{"type":"response.created","response":{"id":"resp_ok","model":"gpt-5","status":"in_progress"}}`},
					{"response.output_text.delta", fmt.Sprintf(`{"type":"response.output_text.delta","delta":%q}`, text)},
					{"response.completed", `{"type":"response.completed","response":{"id":"resp_ok","model":"gpt-5","status":"completed","usage":{"input_tokens":100,"output_tokens":20,"total_tokens":120}}}`},
				}
				for _, ev := range events {
					_, _ = fmt.Fprintf(w, "event: %s\ndata: %s\n\n", ev.name, ev.data)
				}
			},
			writeOverflow: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				_, _ = io.WriteString(w, "event: response.failed\ndata: "+`{"type":"response.failed","response":{"id":"resp_ovf","model":"gpt-5","status":"failed","error":{"code":"context_length_exceeded","message":"Your input exceeds the context window of this model."}}}`+"\n\n")
			},
		},
		{
			name: "google_invalid_argument_overflow",
			provider: func(client *http.Client) ai.Provider {
				return google.New(google.WithHTTPClient(client))
			},
			model: func(baseURL string) *ai.Model {
				return &ai.Model{
					BaseModel: ai.BaseModel{
						ID:       "gemini-2.5-pro",
						Provider: "google",
						API:      ai.APIGoogleGenAI,
						BaseURL:  baseURL,
					},
					ContextWindow: 1048576,
					MaxTokens:     1024,
				}
			},
			writeSuccess: func(w http.ResponseWriter, text string) {
				w.Header().Set("Content-Type", "text/event-stream")
				w.WriteHeader(http.StatusOK)
				chunk, _ := json.Marshal(map[string]any{
					"responseId":   "resp_g_ok",
					"modelVersion": "gemini-2.5-pro",
					"candidates": []map[string]any{{
						"content": map[string]any{
							"role":  "model",
							"parts": []map[string]any{{"text": text}},
						},
						"finishReason": "STOP",
					}},
					"usageMetadata": map[string]any{
						"promptTokenCount":     100,
						"candidatesTokenCount": 20,
						"totalTokenCount":      120,
					},
				})
				_, _ = fmt.Fprintf(w, "data: %s\n\n", chunk)
			},
			writeOverflow: func(w http.ResponseWriter) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"code":400,"message":"The input token count (1050000) exceeds the maximum number of tokens allowed (1048576).","status":"INVALID_ARGUMENT"}}`)
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var mu sync.Mutex
			var reqBodies []string

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				mu.Lock()
				reqBodies = append(reqBodies, string(raw))
				callNum := len(reqBodies)
				mu.Unlock()

				switch callNum {
				case 1:
					// 第一轮：正常回答，建立可压缩的历史
					tc.writeSuccess(w, "turn-1-answer")
				case 2:
					// 第二轮首次尝试：返回真实上下文溢出错误（不得触发传输重试）
					tc.writeOverflow(w)
				case 3:
					// Session 自动压缩触发内置 Summarizer：返回摘要
					tc.writeSuccess(w, "compacted-turn-1-summary")
				case 4:
					// 压缩后的恢复重试请求：成功返回最终回复
					tc.writeSuccess(w, "recovered-turn-2-answer")
				default:
					t.Errorf("unexpected extra HTTP call #%d", callNum)
					w.WriteHeader(http.StatusInternalServerError)
				}
			}))
			defer srv.Close()

			storePath := filepath.Join(t.TempDir(), "overflow.jsonl")
			st, err := jsonl.Create(ctx, storePath, store.SessionHeader{
				ID:      "sess-e2e-" + tc.name,
				Version: jsonl.CurrentVersion,
			})
			if err != nil {
				t.Fatalf("jsonl.Create failed: %v", err)
			}

			mdl := tc.model(srv.URL)
			models := ai.NewModels(ai.ModelsOptions{
				Providers: []ai.Provider{tc.provider(srv.Client())},
			})
			maxTransportRetries := 2
			maxRunRetries := 1
			s, err := session.Open(ctx, session.Options{
				Models:              models,
				Model:               mdl,
				Store:               st,
				SystemPromptBuilder: session.StaticSystemPrompt("You are a concise assistant."),
				Retry: &session.RetryPolicy{
					MaxTransportRetries: &maxTransportRetries,
					MaxRunRetries:       &maxRunRetries,
				},
				ProviderEnv: map[string]string{
					"ANTHROPIC_API_KEY": "sk-ant-test",
					"OPENAI_API_KEY":    "sk-openai-test",
					"GEMINI_API_KEY":    "AIza-test",
				},
			})
			if err != nil {
				t.Fatalf("session.Open failed: %v", err)
			}
			defer func() { _ = s.Close(context.Background()) }()

			// 第一轮：先建立已提交的历史对话
			if _, err := s.Prompt(ctx, session.Input{Text: "turn-1-unique-history-payload"}); err != nil {
				t.Fatalf("turn 1 Prompt failed: %v", err)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				t.Fatalf("turn 1 WaitForIdle failed: %v", err)
			}

			// 第二轮：订阅恢复生命周期事件，验证溢出 → 压缩 → 重试成功闭环
			var evMu sync.Mutex
			var lifecycle []session.EventType
			var finalText string
			unsub := s.Subscribe(func(_ context.Context, ev session.Event) {
				evMu.Lock()
				defer evMu.Unlock()
				switch e := ev.(type) {
				case session.CompactionStart, session.CompactionEnd, session.RetryStart, session.RetryEnd, session.AgentSettled:
					lifecycle = append(lifecycle, ev.Type())
				case session.MessageEnd:
					if sm, ok := e.Message.(agent.StandardMessage); ok {
						if am, ok := sm.Message.(*ai.AssistantMessage); ok && am != nil && am.StopReason == ai.StopReasonStop {
							for _, c := range am.Content {
								if tc, ok := c.(ai.TextContent); ok {
									finalText += tc.Text
								}
							}
						}
					}
				}
			})
			defer unsub()

			if _, err := s.Prompt(ctx, session.Input{Text: "turn-2-question"}); err != nil {
				t.Fatalf("turn 2 Prompt failed: %v", err)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				t.Fatalf("turn 2 WaitForIdle failed: %v", err)
			}

			evMu.Lock()
			gotLifecycle := slices.Clone(lifecycle)
			gotFinal := finalText
			evMu.Unlock()

			wantLifecycle := []session.EventType{
				session.EventCompactionStart,
				session.EventCompactionEnd,
				session.EventRetryStart,
				session.EventRetryEnd,
				session.EventAgentSettled,
			}
			if !slices.Equal(gotLifecycle, wantLifecycle) {
				t.Fatalf("lifecycle = %v, want %v", gotLifecycle, wantLifecycle)
			}
			if gotFinal != "recovered-turn-2-answer" {
				t.Fatalf("expected recovered final reply, got %q", gotFinal)
			}

			mu.Lock()
			calls := len(reqBodies)
			retryReqBody := ""
			if calls >= 4 {
				retryReqBody = reqBodies[3]
			}
			mu.Unlock()

			// 精确 4 次请求（第 1 轮 + 溢出失败 1 次无传输重试 + 压缩摘要 1 次 + 恢复重试 1 次）
			if calls != 4 {
				t.Fatalf("HTTP call count = %d, want 4", calls)
			}
			if !strings.Contains(retryReqBody, "compacted-turn-1-summary") || !strings.Contains(retryReqBody, "turn-2-question") {
				t.Fatalf("retry request missing compacted summary or turn-2 question: %s", retryReqBody)
			}
			if strings.Contains(retryReqBody, "turn-1-unique-history-payload") {
				t.Fatalf("retry request still contains uncompacted turn-1 payload: %s", retryReqBody)
			}

			path, err := s.ActivePath(ctx)
			if err != nil {
				t.Fatalf("ActivePath failed: %v", err)
			}
			hasCompaction := slices.ContainsFunc(path.Items, func(e store.Entry) bool {
				return e.Type() == store.EntryTypeCompaction
			})
			if !hasCompaction {
				t.Fatalf("expected persisted CompactionEntry in ActivePath, got %d items", len(path.Items))
			}
		})
	}
}
