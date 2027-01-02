package ai_test

import (
	"encoding/json"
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

func TestCloneStreamOptionGroups(t *testing.T) {
	temp := 0.7
	gen := ai.GenerationOptions{
		ThinkingLevel:   ai.ThinkingHigh,
		ThinkingBudgets: map[ai.ThinkingLevel]int{ai.ThinkingHigh: 4096},
		Temperature:     &temp,
		MaxTokens:       1024,
		SamplingParams:  map[string]json.RawMessage{"top_p": json.RawMessage(`0.9`)},
	}
	genCopy := gen.Clone()
	*genCopy.Temperature = 0.1
	genCopy.ThinkingBudgets[ai.ThinkingHigh] = 1
	genCopy.SamplingParams["top_p"][0] = '1'
	if *gen.Temperature != 0.7 || gen.ThinkingBudgets[ai.ThinkingHigh] != 4096 || string(gen.SamplingParams["top_p"]) != `0.9` {
		t.Fatalf("GenerationOptions.Clone 未隔离原始字段: %+v", gen)
	}

	val := "v1"
	retries := 2
	tr := ai.TransportOptions{
		Mode:                ai.TransportSSE,
		Identity:            ai.ClientIdentity{UserAgent: "ua", Attribution: map[string]string{"app": "a"}},
		Headers:             map[string]*string{"X-Keep": &val, "X-Drop": nil},
		Env:                 map[string]string{"K": "V"},
		MaxRetryDelayMs:     500,
		MaxTransportRetries: &retries,
	}
	trCopy := tr.Clone()
	trCopy.Identity.Attribution["app"] = "b"
	*trCopy.Headers["X-Keep"] = "v2"
	trCopy.Env["K"] = "W"
	*trCopy.MaxTransportRetries = 9
	if tr.Identity.Attribution["app"] != "a" || *tr.Headers["X-Keep"] != "v1" || tr.Env["K"] != "V" || *tr.MaxTransportRetries != 2 {
		t.Fatalf("TransportOptions.Clone 未隔离原始字段: %+v", tr)
	}
	if ptr, exists := trCopy.Headers["X-Drop"]; !exists || ptr != nil {
		t.Fatalf("TransportOptions.Clone 丢失 nil 墓碑: exists=%v ptr=%v", exists, ptr)
	}
}
