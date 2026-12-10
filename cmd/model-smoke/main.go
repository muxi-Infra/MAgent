// Command model-smoke 用真实密钥跑一次模型调用，验证适配器。
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/openai"
)

func main() {
	key := os.Getenv("OPENAI_API_KEY")
	base := os.Getenv("OPENAI_BASE_URL")
	model := os.Getenv("OPENAI_MODEL")
	if model == "" {
		model = "gpt-4o-mini"
	}

	client := openai.New(key, base)
	req := ai.Request{
		Model:    ai.ModelSpec{ID: model, API: ai.APIOpenAICompletions, Provider: "openai"},
		Messages: []ai.Message{ai.NewUserText("用一句话介绍你自己")},
	}

	for ev, err := range client.Stream(context.Background(), req) {
		if err != nil {
			fmt.Println("error:", err)
			return
		}
		switch e := ev.(type) {
		case ai.TextDeltaEvent:
			fmt.Print(e.Delta)
		case ai.StreamDoneEvent:
			fmt.Printf("\n\nusage=%+v stop=%s\n", e.Message.Usage, e.Message.StopReason)
		}
	}
}
