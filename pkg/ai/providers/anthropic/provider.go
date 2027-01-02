package anthropic

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	sdk "github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/internal/streamutil"
)

// Option 配置 Anthropic Provider / Translator 实例。
type Option func(*Translator)

// WithHTTPClient 注入自定义 HTTP 客户端，用于复用连接池、代理或测试注入。
func WithHTTPClient(client *http.Client) Option {
	return func(t *Translator) {
		t.httpClient = client
	}
}

// Translator 实现 Anthropic Messages 协议的 ai.Translator。
type Translator struct {
	httpClient *http.Client
}

// NewTranslator 创建 Anthropic Messages 协议转换器。
func NewTranslator(opts ...Option) *Translator {
	t := &Translator{}
	for _, opt := range opts {
		if opt != nil {
			opt(t)
		}
	}
	return t
}

// Stream 执行 Anthropic Messages 协议流式调用。
func (t *Translator) Stream(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	return streamutil.RunStream(model, reqCtx, opts, func(ctx context.Context, emitter *streamutil.Emitter, resolvedOpts ai.StreamOptions) {
		t.runStream(ctx, emitter, model, reqCtx, resolvedOpts)
	})
}

// Provider 实现 Anthropic 供应商的 ai.Provider，内部按 model.API 路由到 Translator。
type Provider struct {
	*streamutil.TranslatorProvider
}

// New 创建 Anthropic Provider 实例。
func New(opts ...Option) *Provider {
	return &Provider{
		TranslatorProvider: streamutil.NewSingleAPIProvider("anthropic", "Anthropic", ai.APIAnthropicMessages, NewTranslator(opts...)),
	}
}

func (t *Translator) runStream(ctx context.Context, emitter *streamutil.Emitter, model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) {
	if model.API != "" && model.API != ai.APIAnthropicMessages {
		emitter.Fail(ctx, &ai.ModelsError{
			Code:    ai.ModelsErrorValidation,
			Message: fmt.Sprintf("anthropic: unsupported API %q", model.API),
		}, ai.Usage{})
		return
	}

	reqOpts, err := t.buildRequestOptions(model, opts, emitter.StatusTracker())
	if err != nil {
		emitter.Fail(ctx, err, ai.Usage{})
		return
	}

	params, err := buildMessageParams(model, reqCtx, opts)
	if err != nil {
		emitter.Fail(ctx, err, ai.Usage{})
		return
	}

	client := sdk.NewClient(reqOpts...)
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
				if !emitter.AppendThinking("", ev.ContentBlock.Data, true) {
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
		emitter.FailWithDetail(ctx, err, anthropicErrorDetail(err), usage)
		return
	}
	if ctx.Err() != nil {
		emitter.Fail(ctx, ctx.Err(), usage)
		return
	}

	emitter.Done(mapStopReason(rawStop, emitter.HasToolCalls()), rawStop, usage)
}

func (t *Translator) buildRequestOptions(model *ai.Model, opts ai.StreamOptions, tracker *streamutil.StatusTracker) ([]option.RequestOption, error) {
	resolved, err := streamutil.ResolveCommonOptions(t.httpClient, model, opts, tracker, "ANTHROPIC_API_KEY", "ANTHROPIC_BASE_URL")
	if err != nil {
		return nil, err
	}
	var reqOpts []option.RequestOption
	if resolved.HTTPClient != nil {
		reqOpts = append(reqOpts, option.WithHTTPClient(resolved.HTTPClient))
	}
	if resolved.APIKey != "" {
		reqOpts = append(reqOpts, option.WithAPIKey(resolved.APIKey))
	}
	if resolved.BaseURL != "" {
		reqOpts = append(reqOpts, option.WithBaseURL(strings.TrimRight(resolved.BaseURL, "/")))
	}
	for k, v := range resolved.Headers {
		reqOpts = append(reqOpts, option.WithHeader(k, v))
	}
	for k, v := range resolved.SamplingParams {
		reqOpts = append(reqOpts, option.WithJSONSet(k, v))
	}
	return reqOpts, nil
}

func buildMessageParams(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) (sdk.MessageNewParams, error) {
	maxTokens := int64(4096)
	if model.MaxTokens > 0 {
		maxTokens = int64(model.MaxTokens)
	}
	if opts.Generation.MaxTokens > 0 {
		maxTokens = int64(opts.Generation.MaxTokens)
	}

	msgs, err := convertMessages(reqCtx.Messages)
	if err != nil {
		return sdk.MessageNewParams{}, err
	}

	params := sdk.MessageNewParams{
		Model:     sdk.Model(model.ID),
		MaxTokens: maxTokens,
		Messages:  msgs,
	}

	cacheControl, enableCache := buildCacheControl(opts.Cache.Retention)

	if sysText := reqCtx.System.FullText(); sysText != "" {
		sysBlock := sdk.TextBlockParam{Text: sysText}
		if enableCache {
			sysBlock.CacheControl = cacheControl
		}
		params.System = []sdk.TextBlockParam{sysBlock}
	}

	if enableCache {
		applyMessageCacheBreakpoint(params.Messages, cacheControl)
	}

	if opts.Generation.Temperature != nil {
		params.Temperature = sdk.Float(*opts.Generation.Temperature)
	}

	if budget := streamutil.ThinkingBudget(opts.Generation.ThinkingLevel, opts.Generation.ThinkingBudgets); budget > 0 {
		// Anthropic 要求 max_tokens > budget_tokens
		if params.MaxTokens <= budget {
			if opts.Generation.MaxTokens <= 0 {
				params.MaxTokens = budget + 4096
			} else if params.MaxTokens > 1024 {
				budget = params.MaxTokens - 1024
			}
		}
		params.Thinking = sdk.ThinkingConfigParamOfEnabled(budget)
	}

	if len(reqCtx.System.Tools) > 0 {
		tools := make([]sdk.ToolUnionParam, 0, len(reqCtx.System.Tools))
		for _, t := range reqCtx.System.Tools {
			var schema sdk.ToolInputSchemaParam
			raw, err := streamutil.DecodeToolSchema("anthropic", t)
			if err != nil {
				return sdk.MessageNewParams{}, err
			}
			if raw != nil {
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
		if enableCache {
			if last := tools[len(tools)-1].OfTool; last != nil {
				last.CacheControl = cacheControl
			}
		}
		params.Tools = tools
	}

	return params, nil
}

// buildCacheControl 将生效的 CacheRetention 映射为 Anthropic ephemeral cache_control 参数。
// short 省略 ttl（沿用服务端默认 5m，兼顾兼容代理），long 显式设置 1h。
func buildCacheControl(retention ai.CacheRetention) (sdk.CacheControlEphemeralParam, bool) {
	switch retention {
	case ai.CacheRetentionShort:
		return sdk.NewCacheControlEphemeralParam(), true
	case ai.CacheRetentionLong:
		cc := sdk.NewCacheControlEphemeralParam()
		cc.TTL = sdk.CacheControlEphemeralTTLTTL1h
		return cc, true
	default:
		return sdk.CacheControlEphemeralParam{}, false
	}
}

// applyMessageCacheBreakpoint 从消息列表末尾向前查找最后一个可缓存内容块并打断点，
// 跳过 Anthropic 协议禁止设置 cache_control 的 thinking / redacted_thinking 块。
func applyMessageCacheBreakpoint(msgs []sdk.MessageParam, cc sdk.CacheControlEphemeralParam) {
	for i := len(msgs) - 1; i >= 0; i-- {
		for j := len(msgs[i].Content) - 1; j >= 0; j-- {
			if setBlockCacheControl(&msgs[i].Content[j], cc) {
				return
			}
		}
	}
}

func setBlockCacheControl(block *sdk.ContentBlockParamUnion, cc sdk.CacheControlEphemeralParam) bool {
	if block == nil {
		return false
	}
	switch {
	case block.OfText != nil:
		block.OfText.CacheControl = cc
		return true
	case block.OfImage != nil:
		block.OfImage.CacheControl = cc
		return true
	case block.OfToolUse != nil:
		block.OfToolUse.CacheControl = cc
		return true
	case block.OfToolResult != nil:
		block.OfToolResult.CacheControl = cc
		return true
	default:
		return false
	}
}

func convertMessages(msgs []ai.Message) ([]sdk.MessageParam, error) {
	out := make([]sdk.MessageParam, 0, len(msgs))
	for i := 0; i < len(msgs); i++ {
		switch m := msgs[i].(type) {
		case *ai.UserMessage:
			blocks := convertUserContents(m.Content)
			if len(blocks) > 0 {
				out = append(out, sdk.NewUserMessage(blocks...))
			}

		case *ai.AssistantMessage:
			blocks := convertAssistantContents(m.Content)
			if len(blocks) > 0 {
				out = append(out, sdk.NewAssistantMessage(blocks...))
			}

		case *ai.ToolResultMessage:
			// Anthropic 要求 user/assistant 交替出现，连续的 toolResult 合并进同一条 user 消息。
			var blocks []sdk.ContentBlockParamUnion
			for i < len(msgs) {
				tr, ok := msgs[i].(*ai.ToolResultMessage)
				if !ok {
					break
				}
				blocks = append(blocks, sdk.NewToolResultBlock(tr.ToolCallID, streamutil.JoinTextContents(tr.Content), tr.IsError))
				i++
			}
			i--
			out = append(out, sdk.NewUserMessage(blocks...))

		default:
			return nil, &ai.ModelsError{
				Code:    ai.ModelsErrorValidation,
				Message: fmt.Sprintf("anthropic: unsupported message type %T", msgs[i]),
			}
		}
	}
	return out, nil
}

func convertUserContents(contents []ai.Content) []sdk.ContentBlockParamUnion {
	out := make([]sdk.ContentBlockParamUnion, 0, len(contents))
	for _, content := range contents {
		switch c := content.(type) {
		case ai.TextContent:
			if c.Text != "" {
				out = append(out, sdk.NewTextBlock(c.Text))
			}
		case ai.ImageContent:
			out = append(out, sdk.NewImageBlockBase64(c.MIMEType, base64.StdEncoding.EncodeToString(c.Data)))
		}
	}
	return out
}

func convertAssistantContents(contents []ai.Content) []sdk.ContentBlockParamUnion {
	out := make([]sdk.ContentBlockParamUnion, 0, len(contents))
	for _, content := range contents {
		switch c := content.(type) {
		case ai.ThinkingContent:
			if c.Redacted {
				out = append(out, sdk.NewRedactedThinkingBlock(c.Signature))
			} else if c.Signature != "" {
				out = append(out, sdk.NewThinkingBlock(c.Signature, c.Thinking))
			}
		case ai.TextContent:
			if c.Text != "" {
				out = append(out, sdk.NewTextBlock(c.Text))
			}
		case ai.ToolCall:
			var input any = map[string]any{}
			if len(c.Arguments) > 0 && json.Valid(c.Arguments) {
				_ = json.Unmarshal(c.Arguments, &input)
			}
			out = append(out, sdk.NewToolUseBlock(c.ID, input, c.Name))
		}
	}
	return out
}

func mapStopReason(raw string, hasTools bool) ai.StopReason {
	switch raw {
	case "tool_use":
		return ai.StopReasonToolUse
	case "max_tokens":
		return ai.StopReasonLength
	case "refusal":
		return ai.StopReasonError
	case "end_turn", "stop_sequence", "":
		if hasTools {
			return ai.StopReasonToolUse
		}
		return ai.StopReasonStop
	default:
		return ai.StopReasonStop
	}
}

// anthropicErrorDetail 从 Anthropic SDK 错误（HTTP 响应或 SSE error 事件）提取结构化元数据。
func anthropicErrorDetail(err error) streamutil.ErrorDetail {
	var detail streamutil.ErrorDetail
	var raw string

	var apiErr *sdk.Error
	if errors.As(err, &apiErr) && apiErr != nil {
		detail.StatusCode = apiErr.StatusCode
		detail.ErrorType = string(apiErr.Type())
		raw = apiErr.RawJSON()
		detail.Message = raw
	} else if err != nil {
		// 当底层 RoundTripper 未填充 resp.Request 时，SDK SSE 解码器会退化为
		// "received error while streaming: <json>"，此处兜底解析其中的 JSON 信封。
		msg := err.Error()
		if idx := strings.IndexByte(msg, '{'); idx >= 0 {
			raw = msg[idx:]
		}
	}

	var envelope struct {
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if raw != "" && json.Unmarshal([]byte(raw), &envelope) == nil {
		if detail.ErrorType == "" {
			detail.ErrorType = envelope.Error.Type
		}
		if envelope.Error.Message != "" {
			detail.Message = envelope.Error.Message
		}
	}
	if detail.Message == "" && err != nil {
		detail.Message = err.Error()
	}
	return detail
}
