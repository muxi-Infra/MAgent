//go:build integration

package arch_test

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/anthropic"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/google"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/openai"
)

var (
	loadEnvOnce sync.Once
	dotEnvCache map[string]string
	dotEnvPath  string
	dotEnvErr   error
)

type providerCase struct {
	name     string
	envKeys  []string
	provider ai.Provider
	model    *ai.Model
}

// integrationCases 构造各家真实 API 的测试用例配置，支持通过环境变量覆盖默认模型名。
func integrationCases(t *testing.T) []providerCase {
	t.Helper()
	loadDotEnv(t)
	return []providerCase{
		{
			name:     "openai-completions",
			envKeys:  []string{"OPENAI_API_KEY"},
			provider: openai.New(),
			model: &ai.Model{
				BaseModel: ai.BaseModel{
					ID:       ai.ModelID(envOrDefault("OPENAI_TEST_MODEL", "gpt-4o-mini")),
					API:      ai.APIOpenAICompletions,
					Provider: "openai",
					BaseURL:  strings.TrimSpace(os.Getenv("OPENAI_BASE_URL")),
				},
				MaxTokens: 256,
			},
		},
		{
			name:     "anthropic-messages",
			envKeys:  []string{"ANTHROPIC_API_KEY"},
			provider: anthropic.New(),
			model: &ai.Model{
				BaseModel: ai.BaseModel{
					ID:       ai.ModelID(envOrDefault("ANTHROPIC_TEST_MODEL", "claude-3-5-haiku-latest")),
					API:      ai.APIAnthropicMessages,
					Provider: "anthropic",
				},
				MaxTokens: 256,
			},
		},
		{
			name:     "google-genai",
			envKeys:  []string{"GEMINI_API_KEY", "GOOGLE_API_KEY"},
			provider: google.New(),
			model: &ai.Model{
				BaseModel: ai.BaseModel{
					ID:       ai.ModelID(envOrDefault("GOOGLE_TEST_MODEL", "gemini-2.5-flash")),
					API:      ai.APIGoogleGenAI,
					Provider: "google",
				},
				MaxTokens: 256,
			},
		},
	}
}

// TestModelIntegration_BasicStream 验证真实 API 下的基础流式文本输出与事件完整性。
func TestModelIntegration_BasicStream(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			models := ai.NewModels(ai.ModelsOptions{
				Providers: []ai.Provider{tc.provider},
			})

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			reqCtx := ai.NormalizeContext(
				ai.SystemState{Text: "你是一个简洁的助手，只回答问题本身。"},
				[]ai.Message{
					&ai.UserMessage{
						Content: []ai.Content{ai.TextContent{Text: "只回复：pong"}},
					},
				},
			)

			stream := models.StreamSimple(tc.model, reqCtx, ai.StreamOptions{
				Ctx:        ctx,
				Generation: ai.GenerationOptions{MaxTokens: 64},
				Transport:  ai.TransportOptions{MaxTransportRetries: ptrInt(0)},
				Hooks: ai.StreamHooks{
					OnPayload: func(raw json.RawMessage) {
						t.Logf("request payload: %s", raw)
					},
				},
			})

			var (
				sawStart bool
				sawDelta bool
				sawDone  bool
			)
			for {
				ev, ok := stream.Next()
				if !ok {
					break
				}
				switch e := ev.(type) {
				case ai.StreamStartEvent:
					sawStart = true
				case ai.TextDeltaEvent:
					if e.Delta != "" {
						sawDelta = true
					}
				case ai.StreamDoneEvent:
					sawDone = true
				case ai.StreamErrorEvent:
					t.Fatalf("收到错误事件: %v", e.Err)
				}
			}

			msg, err := stream.Result()
			if err != nil {
				t.Fatalf("stream.Result() 失败: %v", err)
			}
			if !sawStart || !sawDelta || !sawDone {
				t.Fatalf("流事件不完整: start=%v delta=%v done=%v", sawStart, sawDelta, sawDone)
			}
			if msg.StopReason != ai.StopReasonStop {
				t.Fatalf("期望 StopReason=%q, 实际=%q", ai.StopReasonStop, msg.StopReason)
			}
			if msg.Usage.Input <= 0 || msg.Usage.Output <= 0 {
				t.Fatalf("Usage 统计异常: %+v", msg.Usage)
			}
			t.Logf("回复文本=%q, usage=%+v", extractText(msg), msg.Usage)
		})
	}
}

// TestModelIntegration_ToolRoundTrip 验证真实 API 下的工具调用触发与多轮工具结果回传。
func TestModelIntegration_ToolRoundTrip(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			models := ai.NewModels(ai.ModelsOptions{
				Providers: []ai.Provider{tc.provider},
			})

			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()

			weatherTool := ai.Tool{
				Name:        "get_weather",
				Description: "查询指定城市的天气",
				Parameters:  json.RawMessage(`{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}`),
			}

			sys := ai.SystemState{
				Text:  "需要查询天气时必须调用 get_weather 工具。",
				Tools: []ai.Tool{weatherTool},
			}
			msgs := []ai.Message{
				&ai.UserMessage{
					Content: []ai.Content{ai.TextContent{Text: "帮我查一下北京今天天气"}},
				},
			}

			firstMsg, err := models.StreamSimple(tc.model, ai.NormalizeContext(sys, msgs), ai.StreamOptions{
				Ctx:        ctx,
				Generation: ai.GenerationOptions{MaxTokens: 256},
			}).Result()
			if err != nil {
				t.Fatalf("第一轮调用失败: %v", err)
			}
			if firstMsg.StopReason != ai.StopReasonToolUse {
				t.Fatalf("期望触发工具调用 StopReason=%q, 实际=%q, 文本=%q",
					ai.StopReasonToolUse, firstMsg.StopReason, extractText(firstMsg))
			}

			tcBlock, ok := firstToolCall(firstMsg)
			if !ok {
				t.Fatalf("未找到 ToolCall 内容块: %+v", firstMsg.Content)
			}
			if tcBlock.ArgumentsError != "" {
				t.Fatalf("工具参数解析失败: %s", tcBlock.ArgumentsError)
			}
			var args struct {
				City string `json:"city"`
			}
			if err := json.Unmarshal(tcBlock.Arguments, &args); err != nil || strings.TrimSpace(args.City) == "" {
				t.Fatalf("工具参数不符合预期: raw=%s err=%v", tcBlock.Arguments, err)
			}

			// 回传工具执行结果，验证多轮消息与协议回放兼容性
			msgs = append(msgs, firstMsg, &ai.ToolResultMessage{
				ToolCallID: tcBlock.ID,
				ToolName:   tcBlock.Name,
				Content:    []ai.Content{ai.TextContent{Text: "北京今天晴，22度"}},
			})

			secondMsg, err := models.StreamSimple(tc.model, ai.NormalizeContext(sys, msgs), ai.StreamOptions{
				Ctx:        ctx,
				Generation: ai.GenerationOptions{MaxTokens: 256},
			}).Result()
			if err != nil {
				t.Fatalf("第二轮调用失败: %v", err)
			}
			if secondMsg.StopReason != ai.StopReasonStop {
				t.Fatalf("期望第二轮正常结束 StopReason=%q, 实际=%q", ai.StopReasonStop, secondMsg.StopReason)
			}
			t.Logf("最终回复=%q", extractText(secondMsg))
		})
	}
}

func requireAnyEnv(t *testing.T, keys ...string) {
	t.Helper()
	for _, k := range keys {
		if strings.TrimSpace(os.Getenv(k)) != "" {
			return
		}
	}
	t.Skipf("未配置环境变量 %v，跳过真实 API 集成测试", keys)
}

func envOrDefault(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func ptrInt(v int) *int { return &v }

func extractText(msg *ai.AssistantMessage) string {
	var sb strings.Builder
	for _, c := range msg.Content {
		if tc, ok := c.(ai.TextContent); ok {
			sb.WriteString(tc.Text)
		}
	}
	return sb.String()
}

func firstToolCall(msg *ai.AssistantMessage) (ai.ToolCall, bool) {
	for _, c := range msg.Content {
		if tc, ok := c.(ai.ToolCall); ok {
			return tc, true
		}
	}
	return ai.ToolCall{}, false
}

// loadDotEnv 从当前目录到仓库根目录（go.mod 所在目录）加载 .env 文件；
// 仅读盘解析一次并缓存为只读 map，随后通过 t.Setenv 仅填充当前进程未设置的环境变量，避免全局污染。
func loadDotEnv(t *testing.T) {
	t.Helper()
	loadEnvOnce.Do(func() {
		envPath := findDotEnv()
		if envPath == "" {
			return
		}
		dotEnvPath = envPath
		f, err := os.Open(envPath)
		if err != nil {
			dotEnvErr = err
			return
		}
		defer f.Close()

		parsed := make(map[string]string)
		scanner := bufio.NewScanner(f)
		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			line = strings.TrimPrefix(line, "export ")
			key, val, ok := strings.Cut(line, "=")
			if !ok {
				continue
			}
			key = strings.TrimSpace(key)
			if key == "" {
				continue
			}
			parsed[key] = parseDotEnvValue(val)
		}
		if err := scanner.Err(); err != nil {
			dotEnvErr = err
		}
		dotEnvCache = parsed
	})
	if dotEnvErr != nil {
		t.Logf("读取 %s 失败，忽略: %v", dotEnvPath, dotEnvErr)
	}
	for k, v := range dotEnvCache {
		if _, exists := os.LookupEnv(k); !exists {
			t.Setenv(k, v)
		}
	}
}

func findDotEnv() string {
	dir, err := os.Getwd()
	if err != nil {
		return ""
	}
	for {
		candidate := filepath.Join(dir, ".env")
		if info, err := os.Stat(candidate); err == nil && !info.IsDir() {
			return candidate
		}
		// 遇到仓库根目录（go.mod）即停止向上扫描，防止越界读取宿主机上层目录的 .env。
		if info, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil && !info.IsDir() {
			return ""
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return ""
		}
		dir = parent
	}
}

func parseDotEnvValue(raw string) string {
	val := strings.TrimSpace(raw)
	if len(val) >= 2 {
		if (val[0] == '"' && val[len(val)-1] == '"') || (val[0] == '\'' && val[len(val)-1] == '\'') {
			return val[1 : len(val)-1]
		}
	}
	if idx := strings.Index(val, " #"); idx >= 0 {
		val = strings.TrimSpace(val[:idx])
	}
	return val
}
