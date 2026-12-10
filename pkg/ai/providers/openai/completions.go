package openai

import (
	"context"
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
	req ai.Request,
	baseOpts []option.RequestOption,
	yield func(ai.StreamEvent, error) bool,
) {
	emitter := streamutil.NewEmitter(req, yield)

	compat, err := ResolveCompat(req.Model)
	if err != nil {
		emitter.Fail(ctx, fmt.Errorf("openai: decode compat options: %w", err), ai.Usage{})
		return
	}

	params, extraOpts, err := buildCompletionParams(req, compat)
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
		emitter.Fail(ctx, err, usage)
		return
	}
	if ctx.Err() != nil {
		emitter.Fail(ctx, ctx.Err(), usage)
		return
	}

	stopReason := mapCompletionStopReason(rawFinish, compat, emitter.HasToolCalls())
	emitter.Done(stopReason, rawFinish, usage)
}

func buildCompletionParams(req ai.Request, compat Compat) (sdk.ChatCompletionNewParams, []option.RequestOption, error) {
	var extraOpts []option.RequestOption

	messages, msgOpts, err := convertCompletionMessages(req.System, req.Messages, compat)
	if err != nil {
		return sdk.ChatCompletionNewParams{}, nil, err
	}
	extraOpts = append(extraOpts, msgOpts...)

	params := sdk.ChatCompletionNewParams{
		Model:    shared.ChatModel(req.Model.ID),
		Messages: messages,
	}

	if req.Temperature != nil {
		params.Temperature = sdk.Float(*req.Temperature)
	}
	if req.MaxTokens != nil {
		switch compat.MaxTokensField {
		case MaxTokensFieldMaxCompletionTokens:
			params.MaxCompletionTokens = sdk.Int(int64(*req.MaxTokens))
		default:
			params.MaxTokens = sdk.Int(int64(*req.MaxTokens))
		}
	}
	if compat.SupportsUsageInStreaming != nil && *compat.SupportsUsageInStreaming {
		params.StreamOptions = sdk.ChatCompletionStreamOptionsParam{
			IncludeUsage: sdk.Bool(true),
		}
	}

	if len(req.Tools) > 0 {
		tools := make([]sdk.ChatCompletionToolParam, 0, len(req.Tools))
		for _, t := range req.Tools {
			var schemaMap map[string]any
			if len(t.Parameters) > 0 {
				if err := json.Unmarshal(t.Parameters, &schemaMap); err != nil {
					return sdk.ChatCompletionNewParams{}, nil, fmt.Errorf("openai: invalid tool schema for %q: %w", t.Name, err)
				}
			}
			fn := shared.FunctionDefinitionParam{
				Name:       t.Name,
				Parameters: shared.FunctionParameters(schemaMap),
			}
			if t.Description != "" {
				fn.Description = sdk.String(t.Description)
			}
			if compat.SupportsStrictTools != nil && *compat.SupportsStrictTools && t.Strict != nil {
				fn.Strict = sdk.Bool(*t.Strict)
			}
			tools = append(tools, sdk.ChatCompletionToolParam{Function: fn})
		}
		params.Tools = tools

		switch req.ToolChoice {
		case ai.ToolChoiceAuto:
			params.ToolChoice = sdk.ChatCompletionToolChoiceOptionUnionParam{OfAuto: sdk.String("auto")}
		case ai.ToolChoiceNone:
			params.ToolChoice = sdk.ChatCompletionToolChoiceOptionUnionParam{OfAuto: sdk.String("none")}
		}
	}

	extraOpts = append(extraOpts, applyCompletionThinking(&params, req.Thinking, compat)...)

	if shouldSendPromptCacheKey(req, compat) {
		extraOpts = append(extraOpts, option.WithJSONSet("prompt_cache_key", req.SessionID))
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
			out = append(out, sdk.ToolMessage(streamutil.JoinTextBlocks(m.Content), m.ToolCallID))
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
	for _, blk := range m.Content {
		if _, ok := blk.(ai.ImageBlock); ok {
			hasImage = true
			break
		}
	}
	if !hasImage {
		return sdk.UserMessage(streamutil.JoinTextBlocks(m.Content))
	}

	parts := make([]sdk.ChatCompletionContentPartUnionParam, 0, len(m.Content))
	for _, blk := range m.Content {
		switch b := blk.(type) {
		case ai.TextBlock:
			parts = append(parts, sdk.TextContentPart(b.Text))
		case ai.ImageBlock:
			url := fmt.Sprintf("data:%s;base64,%s", b.MIMEType, b.Data)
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
	for _, blk := range m.Content {
		switch b := blk.(type) {
		case ai.TextBlock:
			textBuf.WriteString(b.Text)
		case ai.ThinkingBlock:
			thinkBuf.WriteString(b.Thinking)
		case ai.ToolCallBlock:
			args := strings.TrimSpace(string(b.Arguments))
			if args == "" {
				args = "{}"
			}
			toolCalls = append(toolCalls, sdk.ChatCompletionMessageToolCallParam{
				ID: b.ID,
				Function: sdk.ChatCompletionMessageToolCallFunctionParam{
					Name:      b.Name,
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
	return ai.Usage{
		Input:       input,
		Output:      int(u.CompletionTokens),
		CacheRead:   cached,
		Reasoning:   int(u.CompletionTokensDetails.ReasoningTokens),
		TotalTokens: int(u.TotalTokens),
	}
}

func shouldSendPromptCacheKey(req ai.Request, compat Compat) bool {
	if req.SessionID == "" {
		return false
	}
	switch compat.PromptCacheKeyMode {
	case PromptCacheKeyEnabled:
		return true
	case PromptCacheKeyDisabled:
		return false
	default: // PromptCacheKeyAuto: 仅对确认支持的 OpenAI 官方端点默认发送
		base := strings.ToLower(strings.TrimSpace(req.Model.BaseURL))
		return base == "" || strings.Contains(base, "api.openai.com")
	}
}

func mapCompletionStopReason(raw string, compat Compat, hasTools bool) ai.StopReason {
	if compat.SupportsFinishReason != nil && !*compat.SupportsFinishReason {
		if hasTools {
			return ai.StopToolUse
		}
		return ai.StopNormal
	}
	switch raw {
	case "tool_calls", "function_call":
		return ai.StopToolUse
	case "length":
		return ai.StopLength
	case "content_filter":
		return ai.StopError
	case "stop", "":
		if hasTools {
			return ai.StopToolUse
		}
		return ai.StopNormal
	default:
		return ai.StopNormal
	}
}
