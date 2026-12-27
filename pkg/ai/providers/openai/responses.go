package openai

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/internal/streamutil"
	sdk "github.com/openai/openai-go"
	"github.com/openai/openai-go/option"
	"github.com/openai/openai-go/responses"
	"github.com/openai/openai-go/shared"
)

func streamResponses(
	ctx context.Context,
	client sdk.Client,
	model *ai.Model,
	reqCtx ai.RequestContext,
	opts ai.StreamOptions,
	baseOpts []option.RequestOption,
	emitter *streamutil.Emitter,
) {

	params, extraOpts, err := buildResponseParams(model, reqCtx, opts)
	if err != nil {
		emitter.Fail(ctx, err, ai.Usage{})
		return
	}

	reqOpts := append(append([]option.RequestOption{}, baseOpts...), extraOpts...)
	stream := client.Responses.NewStreaming(ctx, params, reqOpts...)
	defer func() { _ = stream.Close() }()

	var (
		usage     ai.Usage
		rawReason string
		stopSet   bool
		stop      ai.StopReason
	)

	for stream.Next() {
		ev := stream.Current()
		switch ev.Type {
		case "response.created", "response.in_progress":
			emitter.SetMeta(ev.Response.ID, ev.Response.Model)
			if !emitter.EnsureStarted() {
				return
			}

		case "response.output_item.added":
			if ev.Item.Type == "function_call" {
				if !emitter.AppendToolCall(int(ev.OutputIndex), ev.Item.CallID, ev.Item.Name, "", "") {
					return
				}
			}

		case "response.output_text.delta":
			if !emitter.AppendText(ev.Delta.OfString) {
				return
			}

		case "response.reasoning_summary_text.delta", "response.reasoning_summary.delta":
			if !emitter.AppendThinking(ev.Delta.OfString, "", false) {
				return
			}

		case "response.function_call_arguments.delta":
			if !emitter.AppendToolCall(int(ev.OutputIndex), "", "", ev.Delta.OfString, "") {
				return
			}

		case "response.completed":
			emitter.SetMeta(ev.Response.ID, ev.Response.Model)
			usage = mapResponseUsage(ev.Response.Usage)
			rawReason = string(ev.Response.Status)
			stopSet = true
			if emitter.HasToolCalls() {
				stop = ai.StopReasonToolUse
			} else {
				stop = ai.StopReasonStop
			}

		case "response.incomplete":
			emitter.SetMeta(ev.Response.ID, ev.Response.Model)
			usage = mapResponseUsage(ev.Response.Usage)
			rawReason = ev.Response.IncompleteDetails.Reason
			if rawReason == "" {
				rawReason = string(ev.Response.Status)
			}
			stopSet = true
			if ev.Response.IncompleteDetails.Reason == "max_output_tokens" {
				stop = ai.StopReasonLength
			} else {
				stop = ai.StopReasonError
			}

		case "response.failed":
			emitter.SetMeta(ev.Response.ID, ev.Response.Model)
			usage = mapResponseUsage(ev.Response.Usage)
			code := string(ev.Response.Error.Code)
			msg := ev.Response.Error.Message
			if msg == "" {
				msg = "response failed"
			}
			errText := fmt.Sprintf("openai responses: %s", msg)
			if code != "" {
				errText = fmt.Sprintf("openai responses (%s): %s", code, msg)
			}
			emitter.FailWithDetail(ctx, errors.New(errText), streamutil.ErrorDetail{
				ProviderCode: code,
				Message:      msg,
			}, usage)
			return

		case "error":
			code := ev.Code
			msg := ev.Message
			if msg == "" {
				msg = "stream error"
			}
			errText := fmt.Sprintf("openai responses: %s", msg)
			if code != "" {
				errText = fmt.Sprintf("openai responses (%s): %s", code, msg)
			}
			emitter.FailWithDetail(ctx, errors.New(errText), streamutil.ErrorDetail{
				ProviderCode: code,
				Message:      msg,
			}, usage)
			return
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

	if !stopSet {
		if emitter.HasToolCalls() {
			stop = ai.StopReasonToolUse
		} else {
			stop = ai.StopReasonStop
		}
	}
	emitter.Done(stop, rawReason, usage)
}

func buildResponseParams(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) (responses.ResponseNewParams, []option.RequestOption, error) {
	items, err := convertResponseInput(reqCtx.Messages)
	if err != nil {
		return responses.ResponseNewParams{}, nil, err
	}

	params := responses.ResponseNewParams{
		Model: shared.ResponsesModel(model.ID),
		Input: responses.ResponseNewParamsInputUnion{
			OfInputItemList: responses.ResponseInputParam(items),
		},
	}
	if sysText := reqCtx.System.FullText(); sysText != "" {
		params.Instructions = sdk.String(sysText)
	}
	if opts.Temperature != nil {
		params.Temperature = sdk.Float(*opts.Temperature)
	}
	maxTokens := opts.MaxTokens
	if maxTokens <= 0 {
		maxTokens = model.MaxTokens
	}
	if maxTokens > 0 {
		params.MaxOutputTokens = sdk.Int(int64(maxTokens))
	}
	if effort, ok := reasoningEffort(opts.ThinkingLevel); ok {
		params.Reasoning = shared.ReasoningParam{Effort: effort}
	}

	if len(reqCtx.System.Tools) > 0 {
		tools := make([]responses.ToolUnionParam, 0, len(reqCtx.System.Tools))
		for _, t := range reqCtx.System.Tools {
			schemaMap, err := streamutil.DecodeToolSchema("openai responses", t)
			if err != nil {
				return responses.ResponseNewParams{}, nil, err
			}
			tp := responses.ToolParamOfFunction(t.Name, schemaMap, false)
			if t.Description != "" && tp.OfFunction != nil {
				tp.OfFunction.Description = sdk.String(t.Description)
			}
			tools = append(tools, tp)
		}
		params.Tools = tools
	}

	var extraOpts []option.RequestOption
	if opts.SessionID != "" {
		extraOpts = append(extraOpts, option.WithJSONSet("prompt_cache_key", opts.SessionID))
	}
	return params, extraOpts, nil
}

func convertResponseInput(msgs []ai.Message) ([]responses.ResponseInputItemUnionParam, error) {
	items := make([]responses.ResponseInputItemUnionParam, 0, len(msgs))
	for _, msg := range msgs {
		switch m := msg.(type) {
		case *ai.UserMessage:
			items = append(items, convertResponseUserMessage(m))
		case *ai.AssistantMessage:
			if text := streamutil.JoinTextContents(m.Content); text != "" {
				items = append(items, responses.ResponseInputItemParamOfMessage(text, responses.EasyInputMessageRoleAssistant))
			}
			for _, content := range m.Content {
				if tc, ok := content.(ai.ToolCall); ok {
					args := strings.TrimSpace(string(tc.Arguments))
					if args == "" {
						args = "{}"
					}
					items = append(items, responses.ResponseInputItemParamOfFunctionCall(args, tc.ID, tc.Name))
				}
			}
		case *ai.ToolResultMessage:
			items = append(items, responses.ResponseInputItemParamOfFunctionCallOutput(m.ToolCallID, streamutil.JoinTextContents(m.Content)))
		default:
			return nil, fmt.Errorf("openai responses: unsupported message type %T", msg)
		}
	}
	return items, nil
}

func convertResponseUserMessage(m *ai.UserMessage) responses.ResponseInputItemUnionParam {
	hasImage := false
	for _, content := range m.Content {
		if _, ok := content.(ai.ImageContent); ok {
			hasImage = true
			break
		}
	}
	if !hasImage {
		return responses.ResponseInputItemParamOfMessage(streamutil.JoinTextContents(m.Content), responses.EasyInputMessageRoleUser)
	}

	parts := make(responses.ResponseInputMessageContentListParam, 0, len(m.Content))
	for _, content := range m.Content {
		switch c := content.(type) {
		case ai.TextContent:
			parts = append(parts, responses.ResponseInputContentParamOfInputText(c.Text))
		case ai.ImageContent:
			url := fmt.Sprintf("data:%s;base64,%s", c.MIMEType, base64.StdEncoding.EncodeToString(c.Data))
			parts = append(parts, responses.ResponseInputContentUnionParam{
				OfInputImage: &responses.ResponseInputImageParam{
					Detail:   responses.ResponseInputImageDetailAuto,
					ImageURL: sdk.String(url),
				},
			})
		}
	}
	return responses.ResponseInputItemParamOfMessage(parts, responses.EasyInputMessageRoleUser)
}

func mapResponseUsage(u responses.ResponseUsage) ai.Usage {
	cached := int(u.InputTokensDetails.CachedTokens)
	input := int(u.InputTokens)
	if input >= cached {
		input -= cached
	}
	reasoningVal := int(u.OutputTokensDetails.ReasoningTokens)
	var reasoning *int
	if reasoningVal > 0 {
		reasoning = &reasoningVal
	}
	return ai.Usage{
		Input:     input,
		Output:    int(u.OutputTokens),
		CacheRead: cached,
		Reasoning: reasoning,
		Total:     int(u.TotalTokens),
	}
}
