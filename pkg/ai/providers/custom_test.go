package providers_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func sseResp(body string) *http.Response {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestNewProviderRoutesAllAPIsAndCustomID(t *testing.T) {
	cases := []struct {
		name         string
		providerID   ai.ProviderID
		providerName string
		model        *ai.Model
		responseBody string
		wantText     string
		wantPathPart string
	}{
		{
			name:         "deepseek via openai-completions",
			providerID:   "deepseek",
			providerName: "DeepSeek",
			model: &ai.Model{
				BaseModel: ai.BaseModel{
					ID:       "deepseek-chat",
					Provider: "deepseek",
					API:      ai.APIOpenAICompletions,
					BaseURL:  "https://api.deepseek.com/v1",
				},
			},
			responseBody: "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"deepseek-chat\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"hello deepseek\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n",
			wantText:     "hello deepseek",
			wantPathPart: "/chat/completions",
		},
		{
			name:         "gateway via openai-responses",
			providerID:   "gateway",
			providerName: "Gateway",
			model: &ai.Model{
				BaseModel: ai.BaseModel{
					ID:       "gpt-4.1",
					Provider: "gateway",
					API:      ai.APIOpenAIResponses,
					BaseURL:  "https://gateway.example.com/v1",
				},
			},
			responseBody: strings.Join([]string{
				`event: response.created`,
				`data: {"type":"response.created","response":{"id":"resp_1","model":"gpt-4.1","status":"in_progress","output":[]}}`,
				``,
				`event: response.output_text.delta`,
				`data: {"type":"response.output_text.delta","delta":"hello responses","output_index":0,"content_index":0}`,
				``,
				`event: response.completed`,
				`data: {"type":"response.completed","response":{"id":"resp_1","model":"gpt-4.1","status":"completed","output":[]}}`,
				``,
			}, "\n"),
			wantText:     "hello responses",
			wantPathPart: "/responses",
		},
		{
			name:         "gateway via anthropic-messages",
			providerID:   "gateway",
			providerName: "Gateway",
			model: &ai.Model{
				BaseModel: ai.BaseModel{
					ID:       "claude-sonnet-4-5",
					Provider: "gateway",
					API:      ai.APIAnthropicMessages,
					BaseURL:  "https://gateway.example.com",
				},
			},
			responseBody: strings.Join([]string{
				`event: message_start`,
				`data: {"type":"message_start","message":{"id":"msg_1","model":"claude-sonnet-4-5","role":"assistant","content":[],"usage":{"input_tokens":10,"output_tokens":0}}}`,
				``,
				`event: content_block_start`,
				`data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
				``,
				`event: content_block_delta`,
				`data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello anthropic"}}`,
				``,
				`event: message_delta`,
				`data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}`,
				``,
				`event: message_stop`,
				`data: {"type":"message_stop"}`,
				``,
			}, "\n"),
			wantText:     "hello anthropic",
			wantPathPart: "/messages",
		},
		{
			name:         "gateway via google-generative-ai",
			providerID:   "gateway",
			providerName: "Gateway",
			model: &ai.Model{
				BaseModel: ai.BaseModel{
					ID:       "gemini-2.5-flash",
					Provider: "gateway",
					API:      ai.APIGoogleGenAI,
					BaseURL:  "https://gateway.example.com",
				},
			},
			responseBody: "data: {\"candidates\":[{\"content\":{\"role\":\"model\",\"parts\":[{\"text\":\"hello gemini\"}]},\"finishReason\":\"STOP\"}]}\n\n",
			wantText:     "hello gemini",
			wantPathPart: ":streamGenerateContent",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var gotPath string
			client := &http.Client{
				Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
					gotPath = r.URL.Path
					return sseResp(tc.responseBody), nil
				}),
			}

			p := providers.New(tc.providerID, providers.WithName(tc.providerName), providers.WithHTTPClient(client))
			if p.ID() != tc.providerID {
				t.Fatalf("ID() = %q, want %q", p.ID(), tc.providerID)
			}
			if p.Name() != tc.providerName {
				t.Fatalf("Name() = %q, want %q", p.Name(), tc.providerName)
			}

			models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
			if err := models.Register(tc.model); err != nil {
				t.Fatalf("Register failed: %v", err)
			}
			stream := models.StreamSimple(tc.model, ai.RequestContext{
				Messages: []ai.Message{ai.NewUserText("hi")},
			}, ai.StreamOptions{
				Ctx:    context.Background(),
				APIKey: "test-key",
			})
			msg, err := stream.Result()
			if err != nil {
				t.Fatalf("Result() error = %v", err)
			}
			if !strings.Contains(gotPath, tc.wantPathPart) {
				t.Fatalf("request path = %q, want containing %q", gotPath, tc.wantPathPart)
			}
			raw, _ := json.Marshal(msg.Content)
			if !strings.Contains(string(raw), tc.wantText) {
				t.Fatalf("content = %s, want containing %q", string(raw), tc.wantText)
			}
		})
	}
}

func TestNewProviderPropagatesHTTPClientErrors(t *testing.T) {
	sentinel := errors.New("ssrf blocked")
	client := &http.Client{
		Transport: roundTripFunc(func(_ *http.Request) (*http.Response, error) {
			return nil, sentinel
		}),
	}
	p := providers.New("deepseek", providers.WithHTTPClient(client))
	if p.Name() != "deepseek" {
		t.Fatalf("default Name() = %q, want deepseek", p.Name())
	}
	model := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "deepseek-chat",
			Provider: "deepseek",
			API:      ai.APIOpenAICompletions,
			BaseURL:  "https://api.deepseek.com/v1",
		},
	}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})
	_, err := models.StreamSimple(model, ai.RequestContext{
		Messages: []ai.Message{ai.NewUserText("hi")},
	}, ai.StreamOptions{
		Ctx:    context.Background(),
		APIKey: "test-key",
	}).Result()
	if !errors.Is(err, sentinel) {
		t.Fatalf("err = %v, want %v", err, sentinel)
	}
}

func TestModelsStreamSimpleWithCustomThinkingLevelMap(t *testing.T) {
	var gotBodies []map[string]any
	client := &http.Client{
		Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			raw, _ := io.ReadAll(r.Body)
			var body map[string]any
			_ = json.Unmarshal(raw, &body)
			gotBodies = append(gotBodies, body)
			return sseResp("data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"deepseek-reasoner\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n"), nil
		}),
	}
	p := providers.New("deepseek", providers.WithHTTPClient(client))
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{p}})

	mappedFull := "full"
	model := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "deepseek-reasoner",
			Provider: "deepseek",
			API:      ai.APIOpenAICompletions,
			BaseURL:  "https://api.deepseek.com/v1",
		},
		Reasoning: true,
		ThinkingLevelMap: map[ai.ThinkingLevel]*string{
			ai.ThinkingHigh:  &mappedFull,
			ai.ThinkingXHigh: nil, // 不支持时向下 clamp 到 high -> "full"
		},
	}

	// 1. 合法档位 high 映射为自定义字符串 "full" 后应顺利通过 streamutil.RunStream
	if _, err := models.StreamSimple(model, ai.RequestContext{
		Messages: []ai.Message{ai.NewUserText("hi")},
	}, ai.StreamOptions{
		Ctx:        context.Background(),
		APIKey:     "test-key",
		Generation: ai.GenerationOptions{ThinkingLevel: ai.ThinkingHigh},
	}).Result(); err != nil {
		t.Fatalf("StreamSimple with custom mapped ThinkingLevel failed: %v", err)
	}

	// 2. 不支持的 xhigh 向下 clamp 到 high -> "full" 也应正常通过
	if _, err := models.StreamSimple(model, ai.RequestContext{
		Messages: []ai.Message{ai.NewUserText("hi")},
	}, ai.StreamOptions{
		Ctx:        context.Background(),
		APIKey:     "test-key",
		Generation: ai.GenerationOptions{ThinkingLevel: ai.ThinkingXHigh},
	}).Result(); err != nil {
		t.Fatalf("StreamSimple with clamped custom ThinkingLevel failed: %v", err)
	}
	if len(gotBodies) != 2 {
		t.Fatalf("expected 2 requests, got %d", len(gotBodies))
	}

	// 3. 调用方直接把非标准目标词 "full" 当原始档位传给 StreamSimple 仍应被入口校验拒绝
	_, err := models.StreamSimple(model, ai.RequestContext{
		Messages: []ai.Message{ai.NewUserText("hi")},
	}, ai.StreamOptions{
		Ctx:        context.Background(),
		APIKey:     "test-key",
		Generation: ai.GenerationOptions{ThinkingLevel: ai.ThinkingLevel("full")},
	}).Result()
	var me *ai.ModelsError
	if !errors.As(err, &me) || me.Code != ai.ModelsErrorValidation {
		t.Fatalf("raw non-standard ThinkingLevel to StreamSimple err = %v, want ModelsErrorValidation", err)
	}
}
