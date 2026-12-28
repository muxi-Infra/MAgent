package service

import (
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

func extractInputTextForTrace(in session.Input) string {
	var parts []string
	if strings.TrimSpace(in.Text) != "" {
		parts = append(parts, in.Text)
	}
	if len(in.Images) > 0 {
		parts = append(parts, "[images]")
	}
	return strings.Join(parts, "\n")
}

func extractAssistantTextForTrace(am *ai.AssistantMessage) string {
	if am == nil {
		return ""
	}
	var parts []string
	for _, block := range am.Content {
		switch b := block.(type) {
		case ai.TextContent:
			if strings.TrimSpace(b.Text) != "" {
				parts = append(parts, b.Text)
			}
		case *ai.TextContent:
			if b != nil && strings.TrimSpace(b.Text) != "" {
				parts = append(parts, b.Text)
			}
		}
	}
	return strings.Join(parts, "\n")
}
