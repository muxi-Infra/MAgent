package ai_test

import (
	"encoding/json"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestTransformDegradesImages(t *testing.T) {
	req := ai.Request{
		Model: ai.ModelSpec{SupportsImage: false},
		Messages: []ai.Message{
			&ai.UserMessage{Content: []ai.Block{
				ai.TextBlock{Text: "看图"},
				ai.ImageBlock{Data: "eA==", MIMEType: "image/png"},
			}},
		},
	}

	got := ai.TransformMessages(req)
	user := got.Messages[0].(*ai.UserMessage)
	if len(user.Content) != 2 {
		t.Fatalf("content len = %d, want 2", len(user.Content))
	}
	if _, ok := user.Content[1].(ai.TextBlock); !ok {
		t.Fatalf("image not degraded, got %T", user.Content[1])
	}

	original := req.Messages[0].(*ai.UserMessage)
	if _, ok := original.Content[1].(ai.ImageBlock); !ok {
		t.Fatal("input mutated")
	}
}

func TestTransformStripsThinkingAcrossModels(t *testing.T) {
	req := ai.Request{
		Model: ai.ModelSpec{Provider: "openai", API: ai.APIOpenAICompletions, ID: "gpt"},
		Messages: []ai.Message{
			&ai.AssistantMessage{
				Provider: "anthropic", API: ai.APIAnthropicMessages, Model: "claude",
				Content: []ai.Block{
					ai.ThinkingBlock{Thinking: "secret"},
					ai.TextBlock{Text: "answer"},
				},
			},
		},
	}

	got := ai.TransformMessages(req)
	msg := got.Messages[0].(*ai.AssistantMessage)
	if len(msg.Content) != 1 {
		t.Fatalf("content len = %d, want 1", len(msg.Content))
	}
	if _, ok := msg.Content[0].(ai.ThinkingBlock); ok {
		t.Fatal("thinking not stripped")
	}

	original := req.Messages[0].(*ai.AssistantMessage)
	if len(original.Content) != 2 {
		t.Fatal("input mutated")
	}
}

func TestTransformNormalizesToolCallIDs(t *testing.T) {
	longID := "call|with|illegal|chars|and|a|very|long|tail|1234567890"
	req := ai.Request{
		Model: ai.ModelSpec{Provider: "p", API: ai.APIOpenAICompletions, ID: "m"},
		Messages: []ai.Message{
			&ai.AssistantMessage{
				Provider: "p", API: ai.APIOpenAICompletions, Model: "m",
				StopReason: ai.StopToolUse,
				Content:    []ai.Block{ai.ToolCallBlock{ID: longID, Name: "read"}},
			},
			&ai.ToolResultMessage{ToolCallID: longID, ToolName: "read"},
		},
	}

	got := ai.TransformMessages(req)
	a := got.Messages[0].(*ai.AssistantMessage)
	call := a.Content[0].(ai.ToolCallBlock)
	tr := got.Messages[1].(*ai.ToolResultMessage)
	if call.ID == longID || len(call.ID) > 40 {
		t.Fatalf("id not normalized: %q", call.ID)
	}
	if tr.ToolCallID != call.ID {
		t.Fatalf("tool result id %q != call id %q", tr.ToolCallID, call.ID)
	}
}

func TestTransformSkipsFailedTurn(t *testing.T) {
	req := ai.Request{
		Model: ai.ModelSpec{},
		Messages: []ai.Message{
			&ai.UserMessage{Content: []ai.Block{ai.TextBlock{Text: "hi"}}},
			&ai.AssistantMessage{
				StopReason: ai.StopError,
				Content: []ai.Block{
					ai.ToolCallBlock{ID: "c1", Name: "read", Arguments: json.RawMessage(`{}`)},
				},
			},
			&ai.ToolResultMessage{ToolCallID: "c1", ToolName: "read"},
			&ai.UserMessage{Content: []ai.Block{ai.TextBlock{Text: "again"}}},
		},
	}

	got := ai.TransformMessages(req)
	if len(got.Messages) != 2 {
		t.Fatalf("messages = %d, want 2", len(got.Messages))
	}
	if _, ok := got.Messages[0].(*ai.UserMessage); !ok {
		t.Fatalf("first = %T", got.Messages[0])
	}
	if _, ok := got.Messages[1].(*ai.UserMessage); !ok {
		t.Fatalf("second = %T", got.Messages[1])
	}
}

func TestTransformSynthesizesMissingToolResult(t *testing.T) {
	req := ai.Request{
		Model: ai.ModelSpec{},
		Messages: []ai.Message{
			&ai.AssistantMessage{
				StopReason: ai.StopToolUse,
				Content: []ai.Block{
					ai.ToolCallBlock{ID: "c1", Name: "read", Arguments: json.RawMessage(`{}`)},
				},
			},
		},
	}

	got := ai.TransformMessages(req)
	if len(got.Messages) != 2 {
		t.Fatalf("messages = %d, want 2", len(got.Messages))
	}
	tr, ok := got.Messages[1].(*ai.ToolResultMessage)
	if !ok || !tr.IsError || tr.ToolCallID != "c1" {
		t.Fatalf("synthesized result = %#v", got.Messages[1])
	}
}
