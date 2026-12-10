// Command agent-smoke 使用真实的 OpenAI 兼容模型与 Agent Runner 跑通一轮端到端工具调用循环。
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/openai"
)

const defaultPrompt = "请先调用 get_current_time 获取当前时间，再调用 calc 计算 12345 * 6789，最后用中文汇总结果。"

type smokeTool struct {
	decl    ai.ToolDecl
	execute func(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error)
}

func (t *smokeTool) Decl() ai.ToolDecl                  { return t.decl }
func (t *smokeTool) ExecutionMode() agent.ExecutionMode { return agent.ExecParallel }
func (t *smokeTool) Annotations() agent.ToolAnnotations {
	return agent.ToolAnnotations{ReadOnly: true, Idempotent: true}
}
func (t *smokeTool) Execute(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
	return t.execute(ctx, call)
}

func withAPIKey(apiKey string) ai.ProviderMiddleware {
	return func(next ai.Provider) ai.Provider {
		return providerFunc(func(ctx context.Context, req ai.Request) iter.Seq2[ai.StreamEvent, error] {
			if req.APIKey == "" {
				req.APIKey = apiKey
			}
			return next.Stream(ctx, req)
		})
	}
}

type providerFunc func(ctx context.Context, req ai.Request) iter.Seq2[ai.StreamEvent, error]

func (f providerFunc) Stream(ctx context.Context, req ai.Request) iter.Seq2[ai.StreamEvent, error] {
	return f(ctx, req)
}

func buildSmokeRegistry() (*agent.ToolRegistry, error) {
	timeTool := &smokeTool{
		decl: ai.ToolDecl{
			Name:        "get_current_time",
			Description: "返回本机当前 RFC3339 格式时间。",
			Parameters:  json.RawMessage(`{"type":"object","properties":{},"additionalProperties":false}`),
		},
		execute: func(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
			now := time.Now().Format(time.RFC3339)
			return agent.ToolResult{
				Content: []ai.Block{ai.TextBlock{Text: now}},
			}, nil
		},
	}

	calcTool := &smokeTool{
		decl: ai.ToolDecl{
			Name:        "calc",
			Description: "对两个数值执行基础四则运算（add/sub/mul/div）。",
			Parameters: json.RawMessage(`{
				"type": "object",
				"properties": {
					"op": {"type": "string", "enum": ["add", "sub", "mul", "div"]},
					"a":  {"type": "number"},
					"b":  {"type": "number"}
				},
				"required": ["op", "a", "b"],
				"additionalProperties": false
			}`),
		},
		execute: func(_ context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
			var input struct {
				Op string  `json:"op"`
				A  float64 `json:"a"`
				B  float64 `json:"b"`
			}
			args := call.Validated
			if len(args) == 0 {
				args = call.Arguments
			}
			if err := json.Unmarshal(args, &input); err != nil {
				return agent.ToolResult{
					Content: []ai.Block{ai.TextBlock{Text: fmt.Sprintf("invalid calc args: %v", err)}},
					IsError: true,
				}, nil
			}
			var out float64
			switch input.Op {
			case "add":
				out = input.A + input.B
			case "sub":
				out = input.A - input.B
			case "mul":
				out = input.A * input.B
			case "div":
				if input.B == 0 {
					return agent.ToolResult{
						Content: []ai.Block{ai.TextBlock{Text: "division by zero"}},
						IsError: true,
					}, nil
				}
				out = input.A / input.B
			default:
				return agent.ToolResult{
					Content: []ai.Block{ai.TextBlock{Text: fmt.Sprintf("unsupported op %q", input.Op)}},
					IsError: true,
				}, nil
			}
			return agent.ToolResult{
				Content: []ai.Block{ai.TextBlock{Text: fmt.Sprintf("%g", out)}},
			}, nil
		},
	}

	return agent.NewToolRegistry(timeTool, calcTool)
}

func main() {
	apiKey := strings.TrimSpace(os.Getenv("OPENAI_API_KEY"))
	if apiKey == "" {
		_, _ = fmt.Fprintln(os.Stderr, "[Error] 请先设置环境变量 OPENAI_API_KEY（可选: OPENAI_BASE_URL、OPENAI_MODEL）")
		os.Exit(1)
	}
	baseURL := strings.TrimSpace(os.Getenv("OPENAI_BASE_URL"))
	modelID := strings.TrimSpace(os.Getenv("OPENAI_MODEL"))
	if modelID == "" {
		modelID = "gpt-4o-mini"
	}

	prompt := defaultPrompt
	if len(os.Args) > 1 {
		prompt = strings.Join(os.Args[1:], " ")
	}

	reg, err := buildSmokeRegistry()
	if err != nil {
		_, _ = fmt.Fprintf(os.Stderr, "[Error] 初始化工具注册表失败: %v\n", err)
		os.Exit(1)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	provider := withAPIKey(apiKey)(openai.New())
	middlewares := []agent.ToolMiddleware{
		agent.ObserveTool(logger, nil),
		agent.NewSchemaValidator(reg.Get),
		agent.TimeoutAndTruncate(10*time.Second, 8192),
	}
	runner := agent.NewRunner(provider, middlewares, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	req := agent.RunRequest{
		Model: ai.ModelSpec{
			ID:       modelID,
			API:      ai.APIOpenAICompletions,
			Provider: "openai",
			BaseURL:  baseURL,
		},
		System:      "你是一个严谨的助手。涉及当前时间和数值计算时，必须调用相应工具，不要心算或猜测。",
		Tools:       reg.List(),
		NewMessages: []ai.Message{ai.NewUserText(prompt)},
	}

	var streamingText bool
	for ev, err := range runner.Run(ctx, req) {
		if err != nil {
			if streamingText {
				fmt.Println()
			}
			_, _ = fmt.Fprintf(os.Stderr, "[Error] 运行失败: %v\n", err)
			os.Exit(1)
		}

		switch e := ev.(type) {
		case agent.TurnStartEvent:
			fmt.Printf("[Turn %d]\n", e.TurnIndex)
		case agent.MessageUpdateEvent:
			if delta, ok := e.StreamEvent.(ai.TextDeltaEvent); ok {
				fmt.Print(delta.Delta)
				streamingText = true
			}
		case agent.ToolExecStartEvent:
			if streamingText {
				fmt.Println()
				streamingText = false
			}
			fmt.Printf("[ToolStart] %s args=%s\n", e.ToolName, strings.TrimSpace(string(e.Args)))
		case agent.ToolExecEndEvent:
			fmt.Printf("[ToolEnd] %s duration=%s is_error=%v\n", e.ToolName, e.Duration, e.Result.IsError)
		case agent.TurnEndEvent:
			if streamingText {
				fmt.Println()
				streamingText = false
			}
			if e.Assistant != nil {
				fmt.Printf("[TurnEnd] stop=%s input=%d output=%d total=%d\n",
					e.Assistant.StopReason,
					e.Assistant.Usage.Input,
					e.Assistant.Usage.Output,
					e.Assistant.Usage.TotalTokens,
				)
			}
		case agent.EndEvent:
			fmt.Printf("[Done] new_messages=%d\n", len(e.NewMessages))
		}
	}
}
