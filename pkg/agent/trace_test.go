package agent

import (
	"encoding/json"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/ai"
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

	raw := summarizeChatInput(ctx, 8192)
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
	if !strings.HasSuffix(clipped, "...(truncated)") {
		t.Fatalf("expected truncation suffix, got %q", clipped)
	}
}
