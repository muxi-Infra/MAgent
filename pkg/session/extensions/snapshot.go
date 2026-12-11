package extensions

import (
	"bytes"
	"slices"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// cloneMessage 隔离标准消息中的可变字段，防止扩展原地修改转录。
func cloneMessage(message ai.Message) ai.Message {
	switch m := message.(type) {
	case *ai.UserMessage:
		if v := clonePtr(m); v != nil {
			v.Content = cloneContent(v.Content)
			return v
		}
	case *ai.AssistantMessage:
		if v := clonePtr(m); v != nil {
			v.Content = cloneContent(v.Content)
			v.Diagnostics = slices.Clone(v.Diagnostics)
			v.Usage.Reasoning = clonePtr(v.Usage.Reasoning)
			return v
		}
	case *ai.ToolResultMessage:
		if v := clonePtr(m); v != nil {
			v.Content = cloneContent(v.Content)
			v.Details = bytes.Clone(v.Details)
			v.Usage = cloneUsage(v.Usage)
			return v
		}
	}
	return message
}

func cloneContent(content []ai.Content) []ai.Content {
	out := slices.Clone(content)
	for i, block := range out {
		switch b := block.(type) {
		case ai.ImageContent:
			b.Data = bytes.Clone(b.Data)
			out[i] = b
		case ai.ToolCall:
			b.Arguments = bytes.Clone(b.Arguments)
			out[i] = b
		case *ai.ImageContent:
			if v := clonePtr(b); v != nil {
				v.Data = bytes.Clone(v.Data)
				out[i] = v
			}
		case *ai.ToolCall:
			if v := clonePtr(b); v != nil {
				v.Arguments = bytes.Clone(v.Arguments)
				out[i] = v
			}
		case *ai.TextContent:
			out[i] = clonePtr(b)
		case *ai.ThinkingContent:
			out[i] = clonePtr(b)
		}
	}
	return out
}

func cloneUsage(usage *ai.Usage) *ai.Usage {
	v := clonePtr(usage)
	if v != nil {
		v.Reasoning = clonePtr(v.Reasoning)
	}
	return v
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
