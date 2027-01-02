package openai

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/internal/streamutil"
	sdk "github.com/openai/openai-go"
	"github.com/openai/openai-go/option"
	"github.com/openai/openai-go/packages/param"
	"github.com/openai/openai-go/packages/respjson"
	"github.com/openai/openai-go/shared"
)

func streamCompletions(
	ctx context.Context,
	client sdk.Client,
	model *ai.Model,
	reqCtx ai.RequestContext,
	opts ai.StreamOptions,
	baseOpts []option.RequestOption,
	emitter *streamutil.Emitter,
) {

	compat, err := ResolveCompat(model)
	if err != nil {
		emitter.Fail(ctx, fmt.Errorf("openai: decode compat options: %w", err), ai.Usage{})
		return
	}

	params, extraOpts, err := buildCompletionParams(model, reqCtx, opts, compat)
	if err != nil {
		emitter.Fail(ctx, err, ai.Usage{})
		return
	}

	reqOpts := append(append([]option.RequestOption{}, baseOpts...), extraOpts...)
	stream := client.Chat.Completions.NewStreaming(ctx, params, reqOpts...)
	defer func() { _ = stream.Close() }()

	var (
		usage     ai.Usage
		rawFinish string
	)

	for stream.Next() {
		chunk := stream.Current()
		emitter.SetMeta(chunk.ID, chunk.Model)

		if chunk.Usage.PromptTokens > 0 || chunk.Usage.CompletionTokens > 0 || chunk.Usage.TotalTokens > 0 {
			usage = mapCompletionUsage(chunk.Usage)
		}

		if len(chunk.Choices) == 0 {
			continue
		}
		choice := chunk.Choices[0]
		if choice.FinishReason != "" {
			rawFinish = choice.FinishReason
		}

		delta := choice.Delta
		if thinking, sig := extractDeltaThinking(delta.JSON.ExtraFields); thinking != "" {
			if !emitter.AppendThinking(thinking, sig, false) {
				return
			}
		}
		if delta.Content != "" {
			if !emitter.AppendText(delta.Content) {
				return
			}
		}
		for _, tc := range delta.ToolCalls {
			if !emitter.AppendToolCall(int(tc.Index), tc.ID, tc.Function.Name, tc.Function.Arguments, "") {
				return
			}
		}
	}

	if err := stream.Err(); err != nil {
		emitter.FailWithDetail(ctx, err, openaiErrorDetail(err), usage)
		return
	}
	if ctx.Err() != nil {
		emitter.Fail(ctx, ctx.Err(), usage)
		return
	}

	stopReason := mapCompletionStopReason(rawFinish, compat, emitter.HasToolCalls())
	emitter.Done(stopReason, rawFinish, usage)
}

func buildCompletionParams(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions, compat Compat) (sdk.ChatCompletionNewParams, []option.RequestOption, error) {
	var extraOpts []option.RequestOption

	messages, msgOpts, err := convertCompletionMessages(reqCtx.System.FullText(), reqCtx.Messages, compat)
	if err != nil {
		return sdk.ChatCompletionNewParams{}, nil, err
	}
	extraOpts = append(extraOpts, msgOpts...)

	params := sdk.ChatCompletionNewParams{
		Model:    shared.ChatModel(model.ID),
		Messages: messages,
	}

	if opts.Generation.Temperature != nil {
		params.Temperature = sdk.Float(*opts.Generation.Temperature)
	}
	maxTokens := opts.Generation.MaxTokens
	if maxTokens <= 0 {
		maxTokens = model.MaxTokens
	}
	if maxTokens > 0 {
		switch compat.MaxTokensField {
		case MaxTokensFieldMaxCompletionTokens:
			params.MaxCompletionTokens = sdk.Int(int64(maxTokens))
		default:
			params.MaxTokens = sdk.Int(int64(maxTokens))
		}
	}
	if compat.SupportsUsageInStreaming != nil && *compat.SupportsUsageInStreaming {
		params.StreamOptions = sdk.ChatCompletionStreamOptionsParam{
			IncludeUsage: sdk.Bool(true),
		}
	}

	if len(reqCtx.System.Tools) > 0 {
		tools := make([]sdk.ChatCompletionToolParam, 0, len(reqCtx.System.Tools))
		for _, t := range reqCtx.System.Tools {
			schemaMap, err := streamutil.DecodeToolSchema("openai", t)
			if err != nil {
				return sdk.ChatCompletionNewParams{}, nil, err
			}
			fn := shared.FunctionDefinitionParam{
				Name:       t.Name,
				Parameters: shared.FunctionParameters(schemaMap),
			}
			if t.Description != "" {
				fn.Description = sdk.String(t.Description)
			}
			tools = append(tools, sdk.ChatCompletionToolParam{Function: fn})
		}
		params.Tools = tools
	}

	extraOpts = append(extraOpts, applyCompletionThinking(&params, opts.Generation.ThinkingLevel, compat)...)

	if shouldSendPromptCacheKey(model, opts, compat) {
		extraOpts = append(extraOpts, option.WithJSONSet("prompt_cache_key", opts.SessionID))
	}

	return params, extraOpts, nil
}

func convertCompletionMessages(
	system string,
	msgs []ai.Message,
	compat Compat,
) ([]sdk.ChatCompletionMessageParamUnion, []option.RequestOption, error) {
	out := make([]sdk.ChatCompletionMessageParamUnion, 0, len(msgs)+1)
	var extraOpts []option.RequestOption

	if system != "" {
		if compat.SupportsDeveloperRole != nil && *compat.SupportsDeveloperRole {
			out = append(out, sdk.DeveloperMessage(system))
		} else {
			out = append(out, sdk.SystemMessage(system))
		}
	}

	for i, msg := range msgs {
		switch m := msg.(type) {
		case *ai.UserMessage:
			out = append(out, convertCompletionUserMessage(m))
		case *ai.AssistantMessage:
			asst, thinking := convertCompletionAssistantMessage(m, compat)
			idx := len(out)
			out = append(out, asst)
			if thinking != "" && compat.RequiresReasoningContentOnAssistant != nil && *compat.RequiresReasoningContentOnAssistant {
				extraOpts = append(extraOpts, option.WithJSONSet(fmt.Sprintf("messages.%d.reasoning_content", idx), thinking))
			}
		case *ai.ToolResultMessage:
			idx := len(out)
			out = append(out, sdk.ToolMessage(streamutil.JoinTextContents(m.Content), m.ToolCallID))
			if m.ToolName != "" && compat.RequiresToolResultName != nil && *compat.RequiresToolResultName {
				extraOpts = append(extraOpts, option.WithJSONSet(fmt.Sprintf("messages.%d.name", idx), m.ToolName))
			}
			if compat.RequiresAssistantAfterToolResult != nil && *compat.RequiresAssistantAfterToolResult {
				// 部分兼容端点要求 tool 消息后紧跟 assistant 消息，仅在下一条不是 assistant 时补空占位
				isLastOrNotAssistant := i+1 >= len(msgs)
				if !isLastOrNotAssistant {
					_, isAsst := msgs[i+1].(*ai.AssistantMessage)
					isLastOrNotAssistant = !isAsst
				}
				if isLastOrNotAssistant {
					out = append(out, sdk.AssistantMessage(""))
				}
			}
		default:
			return nil, nil, fmt.Errorf("openai: unsupported message type %T", msg)
		}
	}

	return out, extraOpts, nil
}

func convertCompletionUserMessage(m *ai.UserMessage) sdk.ChatCompletionMessageParamUnion {
	hasImage := false
	for _, content := range m.Content {
		if _, ok := content.(ai.ImageContent); ok {
			hasImage = true
			break
		}
	}
	if !hasImage {
		return sdk.UserMessage(streamutil.JoinTextContents(m.Content))
	}

	parts := make([]sdk.ChatCompletionContentPartUnionParam, 0, len(m.Content))
	for _, content := range m.Content {
		switch c := content.(type) {
		case ai.TextContent:
			parts = append(parts, sdk.TextContentPart(c.Text))
		case ai.ImageContent:
			url := fmt.Sprintf("data:%s;base64,%s", c.MIMEType, base64.StdEncoding.EncodeToString(c.Data))
			parts = append(parts, sdk.ImageContentPart(sdk.ChatCompletionContentPartImageImageURLParam{
				URL: url,
			}))
		}
	}
	return sdk.UserMessage(parts)
}

func convertCompletionAssistantMessage(m *ai.AssistantMessage, compat Compat) (sdk.ChatCompletionMessageParamUnion, string) {
	var (
		textBuf   strings.Builder
		thinkBuf  strings.Builder
		toolCalls []sdk.ChatCompletionMessageToolCallParam
	)
	for _, content := range m.Content {
		switch c := content.(type) {
		case ai.TextContent:
			textBuf.WriteString(c.Text)
		case ai.ThinkingContent:
			thinkBuf.WriteString(c.Thinking)
		case ai.ToolCall:
			args := strings.TrimSpace(string(c.Arguments))
			if args == "" {
				args = "{}"
			}
			toolCalls = append(toolCalls, sdk.ChatCompletionMessageToolCallParam{
				ID: c.ID,
				Function: sdk.ChatCompletionMessageToolCallFunctionParam{
					Name:      c.Name,
					Arguments: args,
				},
			})
		}
	}

	var asst sdk.ChatCompletionAssistantMessageParam
	if textBuf.Len() > 0 || (compat.RequiresNonNullAssistantContent != nil && *compat.RequiresNonNullAssistantContent) {
		asst.Content = sdk.ChatCompletionAssistantMessageParamContentUnion{
			OfString: param.NewOpt(textBuf.String()),
		}
	}
	if len(toolCalls) > 0 {
		asst.ToolCalls = toolCalls
	}
	return sdk.ChatCompletionMessageParamUnion{OfAssistant: &asst}, thinkBuf.String()
}

func applyCompletionThinking(params *sdk.ChatCompletionNewParams, level ai.ThinkingLevel, compat Compat) []option.RequestOption {
	if level == "" {
		return nil
	}
	switch compat.ThinkingFormat {
	case ThinkingFormatDeepSeek, ThinkingFormatZai:
		mode := "enabled"
		if level == ai.ThinkingOff {
			mode = "disabled"
		}
		return []option.RequestOption{option.WithJSONSet("thinking", map[string]any{"type": mode})}
	case ThinkingFormatQwen:
		return []option.RequestOption{option.WithJSONSet("enable_thinking", level != ai.ThinkingOff)}
	case ThinkingFormatChatTemplate:
		return []option.RequestOption{option.WithJSONSet("chat_template_kwargs", map[string]any{"enable_thinking": level != ai.ThinkingOff})}
	case ThinkingFormatOpenRouter:
		if effort, ok := reasoningEffort(level); ok {
			return []option.RequestOption{option.WithJSONSet("reasoning", map[string]any{"effort": string(effort)})}
		}
	default:
		if effort, ok := reasoningEffort(level); ok {
			params.ReasoningEffort = effort
		}
	}
	return nil
}

func extractDeltaThinking(extra map[string]respjson.Field) (string, string) {
	for _, key := range []string{"reasoning_content", "reasoning", "reasoning_text"} {
		fld, ok := extra[key]
		if !ok {
			continue
		}
		raw := fld.Raw()
		if raw == "" || raw == "null" {
			continue
		}
		var s string
		if err := json.Unmarshal([]byte(raw), &s); err == nil && s != "" {
			return s, key
		}
	}
	return "", ""
}

func mapCompletionUsage(u sdk.CompletionUsage) ai.Usage {
	cached := int(u.PromptTokensDetails.CachedTokens)
	input := int(u.PromptTokens)
	if input >= cached {
		input -= cached
	}
	reasoningVal := int(u.CompletionTokensDetails.ReasoningTokens)
	var reasoning *int
	if reasoningVal > 0 {
		reasoning = &reasoningVal
	}
	return ai.Usage{
		Input:     input,
		Output:    int(u.CompletionTokens),
		CacheRead: cached,
		Reasoning: reasoning,
		Total:     int(u.TotalTokens),
	}
}

func shouldSendPromptCacheKey(model *ai.Model, opts ai.StreamOptions, compat Compat) bool {
	if opts.SessionID == "" {
		return false
	}
	switch compat.PromptCacheKeyMode {
	case PromptCacheKeyEnabled:
		return true
	case PromptCacheKeyDisabled:
		return false
	default: // PromptCacheKeyAuto: 仅对确认支持的 OpenAI 官方端点默认发送
		base := strings.ToLower(strings.TrimSpace(model.BaseURL))
		return base == "" || strings.Contains(base, "api.openai.com")
	}
}

func mapCompletionStopReason(raw string, compat Compat, hasTools bool) ai.StopReason {
	if compat.SupportsFinishReason != nil && !*compat.SupportsFinishReason {
		if hasTools {
			return ai.StopReasonToolUse
		}
		return ai.StopReasonStop
	}
	switch raw {
	case "tool_calls", "function_call":
		return ai.StopReasonToolUse
	case "length":
		return ai.StopReasonLength
	case "content_filter":
		return ai.StopReasonError
	case "stop", "":
		if hasTools {
			return ai.StopReasonToolUse
		}
		return ai.StopReasonStop
	default:
		return ai.StopReasonStop
	}
}
