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
	"github.com/openai/openai-go/responses"
	"github.com/openai/openai-go/shared"
)

func streamResponses(
	ctx context.Context,
	client sdk.Client,
	req ai.Request,
	baseOpts []option.RequestOption,
	yield func(ai.StreamEvent, error) bool,
) {
	emitter := streamutil.NewEmitter(req, yield)

	params, extraOpts, err := buildResponseParams(req)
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
				stop = ai.StopToolUse
			} else {
				stop = ai.StopNormal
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
				stop = ai.StopLength
			} else {
				stop = ai.StopError
			}

		case "response.failed":
			emitter.SetMeta(ev.Response.ID, ev.Response.Model)
			usage = mapResponseUsage(ev.Response.Usage)
			msg := ev.Response.Error.Message
			if msg == "" {
				msg = "response failed"
			}
			emitter.Fail(ctx, fmt.Errorf("openai responses: %s", msg), usage)
			return

		case "error":
			msg := ev.Message
			if msg == "" {
				msg = "stream error"
			}
			emitter.Fail(ctx, fmt.Errorf("openai responses: %s", msg), usage)
			return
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

	if !stopSet {
		if emitter.HasToolCalls() {
			stop = ai.StopToolUse
		} else {
			stop = ai.StopNormal
		}
	}
	emitter.Done(stop, rawReason, usage)
}

func buildResponseParams(req ai.Request) (responses.ResponseNewParams, []option.RequestOption, error) {
	items, err := convertResponseInput(req.Messages)
	if err != nil {
		return responses.ResponseNewParams{}, nil, err
	}

	params := responses.ResponseNewParams{
		Model: shared.ResponsesModel(req.Model.ID),
		Input: responses.ResponseNewParamsInputUnion{
			OfInputItemList: responses.ResponseInputParam(items),
		},
	}
	if req.System != "" {
		params.Instructions = sdk.String(req.System)
	}
	if req.Temperature != nil {
		params.Temperature = sdk.Float(*req.Temperature)
	}
	if req.MaxTokens != nil {
		params.MaxOutputTokens = sdk.Int(int64(*req.MaxTokens))
	}
	if effort, ok := reasoningEffort(req.Thinking); ok {
		params.Reasoning = shared.ReasoningParam{Effort: effort}
	}

	if len(req.Tools) > 0 {
		tools := make([]responses.ToolUnionParam, 0, len(req.Tools))
		for _, t := range req.Tools {
			var schemaMap map[string]any
			if len(t.Parameters) > 0 {
				if err := json.Unmarshal(t.Parameters, &schemaMap); err != nil {
					return responses.ResponseNewParams{}, nil, fmt.Errorf("openai responses: invalid tool schema for %q: %w", t.Name, err)
				}
			}
			strict := false
			if t.Strict != nil {
				strict = *t.Strict
			}
			tp := responses.ToolParamOfFunction(t.Name, schemaMap, strict)
			if t.Description != "" && tp.OfFunction != nil {
				tp.OfFunction.Description = sdk.String(t.Description)
			}
			tools = append(tools, tp)
		}
		params.Tools = tools

		switch req.ToolChoice {
		case ai.ToolChoiceAuto:
			params.ToolChoice = responses.ResponseNewParamsToolChoiceUnion{
				OfToolChoiceMode: sdk.Opt(responses.ToolChoiceOptionsAuto),
			}
		case ai.ToolChoiceNone:
			params.ToolChoice = responses.ResponseNewParamsToolChoiceUnion{
				OfToolChoiceMode: sdk.Opt(responses.ToolChoiceOptionsNone),
			}
		}
	}

	var extraOpts []option.RequestOption
	if req.SessionID != "" {
		extraOpts = append(extraOpts, option.WithJSONSet("prompt_cache_key", req.SessionID))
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
			if text := streamutil.JoinTextBlocks(m.Content); text != "" {
				items = append(items, responses.ResponseInputItemParamOfMessage(text, responses.EasyInputMessageRoleAssistant))
			}
			for _, blk := range m.Content {
				if tc, ok := blk.(ai.ToolCallBlock); ok {
					args := strings.TrimSpace(string(tc.Arguments))
					if args == "" {
						args = "{}"
					}
					items = append(items, responses.ResponseInputItemParamOfFunctionCall(args, tc.ID, tc.Name))
				}
			}
		case *ai.ToolResultMessage:
			items = append(items, responses.ResponseInputItemParamOfFunctionCallOutput(m.ToolCallID, streamutil.JoinTextBlocks(m.Content)))
		default:
			return nil, fmt.Errorf("openai responses: unsupported message type %T", msg)
		}
	}
	return items, nil
}

func convertResponseUserMessage(m *ai.UserMessage) responses.ResponseInputItemUnionParam {
	hasImage := false
	for _, blk := range m.Content {
		if _, ok := blk.(ai.ImageBlock); ok {
			hasImage = true
			break
		}
	}
	if !hasImage {
		return responses.ResponseInputItemParamOfMessage(streamutil.JoinTextBlocks(m.Content), responses.EasyInputMessageRoleUser)
	}

	parts := make(responses.ResponseInputMessageContentListParam, 0, len(m.Content))
	for _, blk := range m.Content {
		switch b := blk.(type) {
		case ai.TextBlock:
			parts = append(parts, responses.ResponseInputContentParamOfInputText(b.Text))
		case ai.ImageBlock:
			url := fmt.Sprintf("data:%s;base64,%s", b.MIMEType, b.Data)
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
	return ai.Usage{
		Input:       input,
		Output:      int(u.OutputTokens),
		CacheRead:   cached,
		Reasoning:   int(u.OutputTokensDetails.ReasoningTokens),
		TotalTokens: int(u.TotalTokens),
	}
}
