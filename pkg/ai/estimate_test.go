package ai_test

import (
	"encoding/json"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestEstimateTokensASCII(t *testing.T) {
	got := ai.EstimateTokens([]ai.Message{ai.NewUserText("hello world")})
	if got != 7 {
		t.Fatalf("EstimateTokens = %d, want 7 (4 overhead + 3 for 11 ASCII chars)", got)
	}
}

func TestEstimateTokensCJK(t *testing.T) {
	got := ai.EstimateTokens([]ai.Message{ai.NewUserText("你好世界")})
	if got != 7 {
		t.Fatalf("EstimateTokens = %d, want 7 (4 overhead + 3 for 4 non-ASCII chars at 1.5 chars/token)", got)
	}
}

func TestEstimateTokensToolCall(t *testing.T) {
	msg := &ai.AssistantMessage{Content: []ai.Content{
		ai.ToolCall{ID: "c1", Name: "read", Arguments: json.RawMessage(`{"path":"a.txt"}`)},
	}}
	got := ai.EstimateTokens([]ai.Message{msg})
	if got != 17 {
		t.Fatalf("EstimateTokens = %d, want 17", got)
	}
}

func TestEstimateTokensImage(t *testing.T) {
	msg := &ai.UserMessage{Content: []ai.Content{
		ai.ImageContent{Data: []byte("fake"), MIMEType: "image/png"},
	}}
	got := ai.EstimateTokens([]ai.Message{msg})
	if got != 89 {
		t.Fatalf("EstimateTokens = %d, want 89 (4 overhead + 85 image)", got)
	}
}

func TestEstimateTokensNilMessagesDoNotPanic(t *testing.T) {
	var nilUser *ai.UserMessage
	var nilAssistant *ai.AssistantMessage
	var nilToolResult *ai.ToolResultMessage

	got := ai.EstimateTokens([]ai.Message{
		nil,
		nilUser,
		nilAssistant,
		nilToolResult,
		ai.NewUserText("hi"),
	})
	if got != 5 {
		t.Fatalf("EstimateTokens = %d, want 5 (4 overhead + 1 for \"hi\")", got)
	}
}
