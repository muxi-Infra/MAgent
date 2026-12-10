package openai

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestStreamText(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"你\"}}]}\n\n")
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"好\"}}]}\n\n")
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":10,\"completion_tokens\":2}}\n\n")
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	client := New("test-key", srv.URL)
	req := ai.Request{
		Model:    ai.ModelSpec{ID: "gpt-test", API: ai.APIOpenAICompletions, Provider: "openai"},
		Messages: []ai.Message{ai.NewUserText("hi")},
	}

	var text string
	for ev, err := range client.Stream(context.Background(), req) {
		if err != nil {
			t.Fatalf("stream error: %v", err)
		}
		switch e := ev.(type) {
		case ai.TextDeltaEvent:
			text += e.Delta
		case ai.StreamDoneEvent:
			if e.Message.Usage.Input != 10 || e.Message.StopReason != ai.StopNormal {
				t.Fatalf("unexpected done: %+v", e.Message)
			}
		}
	}
	if text != "你好" {
		t.Fatalf("text = %q, want 你好", text)
	}
}

func TestStreamToolCallLoop(t *testing.T) {
	round := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		round++
		if round == 1 {
			_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"read\",\"arguments\":\"{\\\"path\\\":\\\"a.txt\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n")
			_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
			return
		}
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\n")
		_, _ = fmt.Fprint(w, "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":1}}\n\n")
		_, _ = fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer srv.Close()

	client := New("test-key", srv.URL)
	req := ai.Request{
		Model:    ai.ModelSpec{ID: "gpt-test", API: ai.APIOpenAICompletions, Provider: "openai"},
		Messages: []ai.Message{ai.NewUserText("read a.txt")},
	}

	var final string
	for turn := 0; turn < 3; turn++ {
		var calls []ai.ToolCallBlock
		var done *ai.AssistantMessage

		for ev, err := range client.Stream(context.Background(), req) {
			if err != nil {
				t.Fatalf("turn %d stream error: %v", turn, err)
			}
			switch e := ev.(type) {
			case ai.ToolCallEndEvent:
				calls = append(calls, e.ToolCall)
			case ai.StreamDoneEvent:
				done = e.Message
			}
		}
		if done == nil {
			t.Fatalf("turn %d: no done event", turn)
		}
		req.Messages = append(req.Messages, done)

		if len(calls) == 0 {
			final = textOf(done)
			break
		}
		for _, call := range calls {
			req.Messages = append(req.Messages, &ai.ToolResultMessage{
				ToolCallID: call.ID,
				ToolName:   call.Name,
				Content:    []ai.Block{ai.TextBlock{Text: "file content"}},
			})
		}
	}

	if final != "done" {
		t.Fatalf("final = %q, want done", final)
	}
	if round != 2 {
		t.Fatalf("server rounds = %d, want 2", round)
	}
}

func textOf(m *ai.AssistantMessage) string {
	var s string
	for _, b := range m.Content {
		if t, ok := b.(ai.TextBlock); ok {
			s += t.Text
		}
	}
	return s
}

