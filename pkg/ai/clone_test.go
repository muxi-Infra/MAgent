package ai_test

import (
	"reflect"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestCloneMessage(t *testing.T) {
	reasoning := 3
	user := &ai.UserMessage{Content: []ai.Content{&ai.TextContent{Text: "问题"}, ai.ImageContent{Data: []byte{1}}}}
	reply := &ai.AssistantMessage{
		Content:     []ai.Content{&ai.ThinkingContent{Thinking: "分析"}, ai.ToolCall{ID: "t1", Arguments: []byte("{}")}},
		Diagnostics: []ai.Diagnostic{{Code: "retry"}},
		Usage:       ai.Usage{Reasoning: &reasoning},
	}
	result := &ai.ToolResultMessage{ToolCallID: "t1", Details: []byte("{}"), Usage: &ai.Usage{Total: 5}}

	u := ai.CloneMessage(user).(*ai.UserMessage)
	a := ai.CloneMessage(reply).(*ai.AssistantMessage)
	r := ai.CloneMessage(result).(*ai.ToolResultMessage)
	if !reflect.DeepEqual(u, user) || !reflect.DeepEqual(a, reply) || !reflect.DeepEqual(r, result) {
		t.Fatal("消息副本与原始内容不一致")
	}

	u.Content[0].(*ai.TextContent).Text = "改写"
	u.Content[1].(ai.ImageContent).Data[0] = 0
	a.Content[0].(*ai.ThinkingContent).Thinking = "改写"
	a.Content[1].(ai.ToolCall).Arguments[0] = '!'
	a.Diagnostics[0].Code = "changed"
	*a.Usage.Reasoning = 0
	r.Details[0] = '!'
	r.Usage.Total = 0

	if user.Content[0].(*ai.TextContent).Text != "问题" || user.Content[1].(ai.ImageContent).Data[0] != 1 {
		t.Error("修改副本影响了原始用户消息")
	}
	if reply.Content[0].(*ai.ThinkingContent).Thinking != "分析" || string(reply.Content[1].(ai.ToolCall).Arguments) != "{}" ||
		reply.Diagnostics[0].Code != "retry" || *reply.Usage.Reasoning != 3 {
		t.Error("修改副本影响了原始助手消息")
	}
	if string(result.Details) != "{}" || result.Usage.Total != 5 {
		t.Error("修改副本影响了原始工具结果")
	}
}
