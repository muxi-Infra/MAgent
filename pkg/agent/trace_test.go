package agent

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestSummarizeChatInputIncludesSystemPromptAcrossTurns(t *testing.T) {
	ctx := ai.RequestContext{
		System: ai.SystemState{
			Text: "你是华中师范大学校园助手。",
			Sections: []ai.PromptSection{
				{Name: "skills", Text: "可用技能：ccnu-table-analysis"},
			},
			Tools: []ai.Tool{
				{Name: "ccnu_kb__search", Description: "检索华师知识库"},
			},
		},
		Messages: []ai.Message{
			&ai.UserMessage{Content: []ai.Content{ai.TextContent{Text: "转专业截止时间？"}}},
			&ai.AssistantMessage{Content: []ai.Content{
				ai.ToolCall{ID: "call_1", Name: "ccnu_kb__search", Arguments: json.RawMessage(`{"query":"转专业"}`)},
			}},
			&ai.ToolResultMessage{ToolName: "ccnu_kb__search", Content: []ai.Content{ai.TextContent{Text: "2023年11月27日"}}},
		},
	}

	raw := summarizeChatInput(ctx, 8192, false)
	if !utf8.ValidString(raw) {
		t.Fatalf("expected valid UTF-8, got %q", raw)
	}
	var parsed traceModelInput
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		t.Fatalf("expected valid JSON, got err=%v raw=%s", err, raw)
	}
	if len(parsed.Messages) != 4 {
		t.Fatalf("expected 4 messages (system + 3 turns), got %d: %+v", len(parsed.Messages), parsed.Messages)
	}
	if parsed.Messages[0].Role != "system" {
		t.Fatalf("first message role=%q, want system", parsed.Messages[0].Role)
	}
	if !strings.Contains(parsed.Messages[0].Content, "华中师范大学校园助手") || !strings.Contains(parsed.Messages[0].Content, "ccnu-table-analysis") {
		t.Fatalf("system message missing FullText content: %q", parsed.Messages[0].Content)
	}
	if parsed.Messages[2].Role != "assistant" || len(parsed.Messages[2].ToolCalls) != 1 {
		t.Fatalf("expected assistant message with 1 tool_call, got %+v", parsed.Messages[2])
	}
	if parsed.Messages[3].Role != "tool" || parsed.Messages[3].Name != "ccnu_kb__search" {
		t.Fatalf("expected tool message with name ccnu_kb__search, got %+v", parsed.Messages[3])
	}
	if len(parsed.Tools) != 1 || parsed.Tools[0].Function.Name != "ccnu_kb__search" {
		t.Fatalf("expected 1 tool def, got %+v", parsed.Tools)
	}
}

func TestClipTraceTextValidUTF8OnChineseBoundary(t *testing.T) {
	s := strings.Repeat("华中师范大学马克思主义学院", 200)
	clipped := ClipTraceText(s, 100)
	if !utf8.ValidString(clipped) {
		t.Fatalf("ClipTraceText produced invalid UTF-8")
	}
	if len(clipped) > 100 {
		t.Fatalf("expected len(clipped) <= 100, got %d", len(clipped))
	}
	if !strings.HasSuffix(clipped, "...(truncated)") {
		t.Fatalf("expected truncation suffix, got %q", clipped)
	}
}

func TestSummarizeChatInputRespectsMaxBytesWithManyToolCalls(t *testing.T) {
	calls := make([]ai.Content, 0, 8)
	for i := 0; i < 8; i++ {
		calls = append(calls, ai.ToolCall{
			ID:        "call",
			Name:      "search_docs",
			Arguments: json.RawMessage(`{"q":"` + strings.Repeat("a", 300) + `"}`),
		})
	}
	ctx := ai.RequestContext{
		System: ai.SystemState{Text: strings.Repeat("s", 600)},
		Messages: []ai.Message{
			&ai.UserMessage{Content: []ai.Content{ai.TextContent{Text: strings.Repeat("u", 400)}}},
			&ai.AssistantMessage{Content: calls},
			&ai.ToolResultMessage{ToolName: "search_docs", Content: []ai.Content{ai.TextContent{Text: strings.Repeat("r", 400)}}},
		},
	}

	raw := summarizeChatInput(ctx, 1024, false)
	if len(raw) > 1024 {
		t.Fatalf("expected len(raw) <= 1024, got %d", len(raw))
	}
	var parsed traceModelInput
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		t.Fatalf("expected valid JSON, got %v", err)
	}
}

type traceTestTool struct{}

func (traceTestTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        "kb_search",
		Description: "search",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}}}`),
	}
}

func (traceTestTool) Execute(_ context.Context, _ ToolCall, _ func(PartialResult)) (ToolResult, error) {
	return ToolResult{
		Content: []ai.Content{ai.TextContent{Text: `[offloaded: ref="off_123"] result`}},
	}, nil
}

func TestAgentRunEmitsChatAndToolSpansAndRespectsOffMode(t *testing.T) {
	prevTP := otel.GetTracerProvider()
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	otel.SetTracerProvider(tp)
	t.Cleanup(func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(prevTP)
	})

	runWithCapture := func(captureMode string) []sdktrace.ReadOnlySpan {
		sr = tracetest.NewSpanRecorder()
		tp = sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
		otel.SetTracerProvider(tp)

		turn := 0
		streamFn := func(_ *ai.Model, _ ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
			s, sink := ai.NewAssistantMessageEventStream()
			go func() {
				turn++
				if turn == 1 {
					msg := &ai.AssistantMessage{
						StopReason: ai.StopReasonToolUse,
						Usage:      ai.Usage{Input: 10, Output: 5},
						Content: []ai.Content{
							ai.ToolCall{ID: "c1", Name: "kb_search", Arguments: json.RawMessage(`{"q":"hello"}`)},
						},
					}
					sink.Send(ai.ToolCallStartEvent{Index: 0, ID: "c1", Name: "kb_search"})
					sink.Done(msg)
				} else {
					msg := &ai.AssistantMessage{
						StopReason: ai.StopReasonStop,
						Usage:      ai.Usage{Input: 15, Output: 8},
						Content:    []ai.Content{ai.TextContent{Text: "final answer"}},
					}
					sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "final answer"})
					sink.Done(msg)
				}
			}()
			return s
		}

		_, err := Run(context.Background(), RunRequest{
			Model: &ai.Model{BaseModel: ai.BaseModel{ID: "gpt-4o-mini", Provider: "openai"}},
			System: ai.SystemState{
				Text: "secret-system-prompt",
			},
			Tools: []Tool{traceTestTool{}},
			Messages: []AgentMessage{
				WrapMessage(&ai.UserMessage{Content: []ai.Content{ai.TextContent{Text: "secret-user-input"}}}),
			},
			ConvertToLlm: func(msgs []AgentMessage) []ai.Message {
				out := make([]ai.Message, 0, len(msgs))
				for _, m := range msgs {
					if sm, ok := m.(StandardMessage); ok {
						out = append(out, sm.Message)
					}
				}
				return out
			},
			StreamFn: streamFn,
			TraceConfig: TraceConfig{
				ContentCapture:    captureMode,
				MaxAttributeBytes: 4096,
			},
		})
		if err != nil {
			t.Fatalf("Run failed: %v", err)
		}
		return sr.Ended()
	}

	fullSpans := runWithCapture(TraceCaptureFull)
	if len(fullSpans) != 3 {
		t.Fatalf("expected 3 spans (2 chat + 1 execute_tool), got %d", len(fullSpans))
	}
	var sawRetrieverOffload bool
	for _, sp := range fullSpans {
		if sp.Name() == "execute_tool kb_search" {
			for _, attr := range sp.Attributes() {
				if attr.Key == "magent.offload.ref" && attr.Value.AsString() == "off_123" {
					sawRetrieverOffload = true
				}
			}
		}
	}
	if !sawRetrieverOffload {
		t.Fatal("expected execute_tool span to capture magent.offload.ref=off_123")
	}

	offSpans := runWithCapture(TraceCaptureOff)
	for _, sp := range offSpans {
		for _, attr := range sp.Attributes() {
			switch attr.Key {
			case "cozeloop.input", "cozeloop.output", "gen_ai.system_instructions", "gen_ai.prompt", "gen_ai.completion", "gen_ai.tool.call.arguments", "gen_ai.tool.call.result":
				t.Fatalf("contentCapture=off must not record %s", attr.Key)
			}
		}
	}
}

func TestFinishChatSpanMarksStopReasonError(t *testing.T) {
	sr := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sr))
	defer func() { _ = tp.Shutdown(context.Background()) }()

	_, span := tp.Tracer("test").Start(context.Background(), "chat")
	finishChatSpan(span, &ai.AssistantMessage{
		StopReason:   ai.StopReasonError,
		ErrorMessage: "upstream 502",
	}, nil, 0, false, false, 0)

	ended := sr.Ended()
	if len(ended) != 1 || ended[0].Status().Code != codes.Error || ended[0].Status().Description != "upstream 502" {
		t.Fatalf("expected error span status for StopReasonError, got %+v", ended)
	}
}
