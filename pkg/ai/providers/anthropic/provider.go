package anthropic

import (
	"context"
	"encoding/json"
	"fmt"
	"iter"
	"net/http"
	"strings"

	sdk "github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/internal/streamutil"
)

// Option 配置 Anthropic Provider 实例。
type Option func(*Provider)

// WithHTTPClient 注入自定义 HTTP 客户端，用于复用连接池、代理或测试注入。
func WithHTTPClient(client *http.Client) Option {
	return func(p *Provider) {
		p.httpClient = client
	}
}

// Provider 实现 Anthropic Messages 协议的 ai.Provider。
// 实例无状态，凭据与 BaseURL 在每次 Stream 调用时按 ai.Request 动态生效。
type Provider struct {
	httpClient *http.Client
}

// New 创建 Anthropic Provider 实例。
func New(opts ...Option) *Provider {
	p := &Provider{}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
}

// Stream 执行 Anthropic Messages 流式调用，并将响应事件统一为 ai.StreamEvent。
func (p *Provider) Stream(ctx context.Context, req ai.Request) iter.Seq2[ai.StreamEvent, error] {
	return func(yield func(ai.StreamEvent, error) bool) {
		emitter := streamutil.NewEmitter(req, yield)

		if req.Model.API != "" && req.Model.API != ai.APIAnthropicMessages {
			emitter.Fail(ctx, fmt.Errorf("anthropic: unsupported APIKind %q", req.Model.API), ai.Usage{})
			return
		}

		params, err := buildMessageParams(req)
		if err != nil {
			emitter.Fail(ctx, err, ai.Usage{})
			return
		}

		client := sdk.NewClient(p.buildRequestOptions(req)...)
		stream := client.Messages.NewStreaming(ctx, params)
		defer func() { _ = stream.Close() }()

		var (
			usage   ai.Usage
			rawStop string
		)

		for stream.Next() {
			ev := stream.Current()
			switch ev.Type {
			case "message_start":
				emitter.SetMeta(ev.Message.ID, string(ev.Message.Model))
				usage.Input = int(ev.Message.Usage.InputTokens)
				usage.CacheRead = int(ev.Message.Usage.CacheReadInputTokens)
				usage.CacheWrite = int(ev.Message.Usage.CacheCreationInputTokens)
				if !emitter.EnsureStarted() {
					return
				}

			case "content_block_start":
				idx := int(ev.Index)
				switch ev.ContentBlock.Type {
				case "thinking":
					if !emitter.AppendThinking("", ev.ContentBlock.Signature, false) {
						return
					}
				case "redacted_thinking":
					if !emitter.AppendThinking(ev.ContentBlock.Data, "", true) {
						return
					}
				case "tool_use":
					if !emitter.AppendToolCall(idx, ev.ContentBlock.ID, ev.ContentBlock.Name, "", "") {
						return
					}
				}

			case "content_block_delta":
				idx := int(ev.Index)
				switch ev.Delta.Type {
				case "text_delta":
					if !emitter.AppendText(ev.Delta.Text) {
						return
					}
				case "thinking_delta":
					if !emitter.AppendThinking(ev.Delta.Thinking, "", false) {
						return
					}
				case "signature_delta":
					if !emitter.AppendThinking("", ev.Delta.Signature, false) {
						return
					}
				case "input_json_delta":
					if !emitter.AppendToolCall(idx, "", "", ev.Delta.PartialJSON, "") {
						return
					}
				}

			case "message_delta":
				if ev.Delta.StopReason != "" {
					rawStop = string(ev.Delta.StopReason)
				}
				if ev.Usage.OutputTokens > 0 {
					usage.Output = int(ev.Usage.OutputTokens)
				}
				if ev.Usage.InputTokens > 0 {
					usage.Input = int(ev.Usage.InputTokens)
				}
				if ev.Usage.CacheReadInputTokens > 0 {
					usage.CacheRead = int(ev.Usage.CacheReadInputTokens)
				}
				if ev.Usage.CacheCreationInputTokens > 0 {
					usage.CacheWrite = int(ev.Usage.CacheCreationInputTokens)
				}
			}
		}

		if err := stream.Err(); err != nil {
			emitter.Fail(ctx, err, usage)
			return
		}
		if ctx.Err() != nil {
			emitter.Fail(ctx, ctx.Err(), usage)
			return
		}

		emitter.Done(mapStopReason(rawStop, emitter.HasToolCalls()), rawStop, usage)
	}
}

func (p *Provider) buildRequestOptions(req ai.Request) []option.RequestOption {
	var opts []option.RequestOption
	if p.httpClient != nil {
		opts = append(opts, option.WithHTTPClient(p.httpClient))
	}
	if req.APIKey != "" {
		opts = append(opts, option.WithAPIKey(req.APIKey))
	}
	if req.Model.BaseURL != "" {
		opts = append(opts, option.WithBaseURL(strings.TrimRight(req.Model.BaseURL, "/")))
	}
	for k, v := range req.Model.Headers {
		opts = append(opts, option.WithHeader(k, v))
	}
	for k, v := range req.Headers {
		opts = append(opts, option.WithHeader(k, v))
	}
	for k, v := range req.SamplingParams {
		opts = append(opts, option.WithJSONSet(k, v))
	}
	return opts
}

func buildMessageParams(req ai.Request) (sdk.MessageNewParams, error) {
	maxTokens := int64(4096)
	if req.Model.MaxTokens > 0 {
		maxTokens = int64(req.Model.MaxTokens)
	}
	if req.MaxTokens != nil {
		maxTokens = int64(*req.MaxTokens)
	}

	msgs, err := convertMessages(req.Messages)
	if err != nil {
		return sdk.MessageNewParams{}, err
	}

	params := sdk.MessageNewParams{
		Model:     sdk.Model(req.Model.ID),
		MaxTokens: maxTokens,
		Messages:  msgs,
	}

	if req.System != "" {
		sysBlock := sdk.TextBlockParam{Text: req.System}
		if req.CacheRetention != "" && req.CacheRetention != ai.CacheRetentionNone {
			sysBlock.CacheControl = sdk.NewCacheControlEphemeralParam()
		}
		params.System = []sdk.TextBlockParam{sysBlock}
	}

	if req.Temperature != nil {
		params.Temperature = sdk.Float(*req.Temperature)
	}

	if budget := thinkingBudget(req.Thinking); budget > 0 {
		// Anthropic 要求 max_tokens > budget_tokens
		if params.MaxTokens <= budget {
			if req.MaxTokens == nil {
				params.MaxTokens = budget + 4096
			} else if params.MaxTokens > 1024 {
				budget = params.MaxTokens - 1024
			}
		}
		params.Thinking = sdk.ThinkingConfigParamOfEnabled(budget)
	}

	if len(req.Tools) > 0 {
		tools := make([]sdk.ToolUnionParam, 0, len(req.Tools))
		for _, t := range req.Tools {
			var schema sdk.ToolInputSchemaParam
			if len(t.Parameters) > 0 {
				var raw map[string]any
				if err := json.Unmarshal(t.Parameters, &raw); err != nil {
					return sdk.MessageNewParams{}, fmt.Errorf("anthropic: invalid tool schema for %q: %w", t.Name, err)
				}
				schema.Properties = raw["properties"]
				if reqFields, ok := raw["required"].([]any); ok {
					for _, rf := range reqFields {
						if s, ok := rf.(string); ok {
							schema.Required = append(schema.Required, s)
						}
					}
				}
				if extra, ok := raw["additionalProperties"]; ok {
					schema.ExtraFields = map[string]any{"additionalProperties": extra}
				}
			}
			tp := sdk.ToolParam{
				Name:        t.Name,
				InputSchema: schema,
			}
			if t.Description != "" {
				tp.Description = sdk.String(t.Description)
			}
			tools = append(tools, sdk.ToolUnionParam{OfTool: &tp})
		}
		params.Tools = tools

		switch req.ToolChoice {
		case ai.ToolChoiceAuto:
			params.ToolChoice = sdk.ToolChoiceUnionParam{OfAuto: &sdk.ToolChoiceAutoParam{}}
		case ai.ToolChoiceNone:
			params.ToolChoice = sdk.ToolChoiceUnionParam{OfNone: &sdk.ToolChoiceNoneParam{}}
		}
	}

	return params, nil
}

func convertMessages(msgs []ai.Message) ([]sdk.MessageParam, error) {
	out := make([]sdk.MessageParam, 0, len(msgs))
	for i := 0; i < len(msgs); i++ {
		switch m := msgs[i].(type) {
		case *ai.UserMessage:
			blocks := convertUserBlocks(m.Content)
			if len(blocks) > 0 {
				out = append(out, sdk.NewUserMessage(blocks...))
			}

		case *ai.AssistantMessage:
			blocks := convertAssistantBlocks(m.Content)
			if len(blocks) > 0 {
				out = append(out, sdk.NewAssistantMessage(blocks...))
			}

		case *ai.ToolResultMessage:
			// Anthropic 要求 user/assistant 交替出现，连续的 tool_result 合并进同一条 user 消息。
			var blocks []sdk.ContentBlockParamUnion
			for i < len(msgs) {
				tr, ok := msgs[i].(*ai.ToolResultMessage)
				if !ok {
					break
				}
				blocks = append(blocks, sdk.NewToolResultBlock(tr.ToolCallID, streamutil.JoinTextBlocks(tr.Content), tr.IsError))
				i++
			}
			i--
			out = append(out, sdk.NewUserMessage(blocks...))

		default:
			return nil, fmt.Errorf("anthropic: unsupported message type %T", msgs[i])
		}
	}
	return out, nil
}

func convertUserBlocks(blocks []ai.Block) []sdk.ContentBlockParamUnion {
	out := make([]sdk.ContentBlockParamUnion, 0, len(blocks))
	for _, blk := range blocks {
		switch b := blk.(type) {
		case ai.TextBlock:
			if b.Text != "" {
				out = append(out, sdk.NewTextBlock(b.Text))
			}
		case ai.ImageBlock:
			out = append(out, sdk.NewImageBlockBase64(b.MIMEType, b.Data))
		}
	}
	return out
}

func convertAssistantBlocks(blocks []ai.Block) []sdk.ContentBlockParamUnion {
	out := make([]sdk.ContentBlockParamUnion, 0, len(blocks))
	for _, blk := range blocks {
		switch b := blk.(type) {
		case ai.ThinkingBlock:
			if b.Redacted {
				out = append(out, sdk.NewRedactedThinkingBlock(b.Thinking))
			} else if b.ThinkingSignature != "" {
				out = append(out, sdk.NewThinkingBlock(b.ThinkingSignature, b.Thinking))
			}
		case ai.TextBlock:
			if b.Text != "" {
				out = append(out, sdk.NewTextBlock(b.Text))
			}
		case ai.ToolCallBlock:
			var input any = map[string]any{}
			if len(b.Arguments) > 0 && json.Valid(b.Arguments) {
				_ = json.Unmarshal(b.Arguments, &input)
			}
			out = append(out, sdk.NewToolUseBlock(b.ID, input, b.Name))
		}
	}
	return out
}

func thinkingBudget(level ai.ThinkingLevel) int64 {
	switch level {
	case ai.ThinkingMinimal:
		return 1024
	case ai.ThinkingLow:
		return 4096
	case ai.ThinkingMedium:
		return 10240
	case ai.ThinkingHigh:
		return 20480
	default:
		return 0
	}
}

func mapStopReason(raw string, hasTools bool) ai.StopReason {
	switch raw {
	case "tool_use":
		return ai.StopToolUse
	case "max_tokens":
		return ai.StopLength
	case "refusal":
		return ai.StopError
	case "end_turn", "stop_sequence", "":
		if hasTools {
			return ai.StopToolUse
		}
		return ai.StopNormal
	default:
		return ai.StopNormal
	}
}
