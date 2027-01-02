package ai_test

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

var at = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

func TestContentsRoundTrip(t *testing.T) {
	contents := ai.Contents{
		ai.TextContent{Text: "你好", Signature: "sig-text"},
		ai.ThinkingContent{Thinking: "推理", Signature: "sig-thinking", Redacted: true},
		ai.ImageContent{Data: []byte("hi"), MIMEType: "image/png"},
		ai.ToolCall{
			ID:               "call_1",
			Name:             "read_skill",
			Arguments:        json.RawMessage(`{"name":"x"}`),
			ArgumentsError:   "invalid json",
			Namespace:        "core",
			ThoughtSignature: "sig-thought",
		},
	}
	wantTypes := []ai.ContentType{
		ai.ContentTypeText,
		ai.ContentTypeThinking,
		ai.ContentTypeImage,
		ai.ContentTypeToolCall,
	}

	data, err := json.Marshal(contents)
	if err != nil {
		t.Fatalf("编码内容块失败: %v", err)
	}

	var typed []struct {
		Type ai.ContentType `json:"type"`
	}
	if err := json.Unmarshal(data, &typed); err != nil {
		t.Fatalf("解析 type 判别字段失败: %v", err)
	}
	if len(typed) != len(wantTypes) {
		t.Fatalf("内容块数量 = %d，期望 %d", len(typed), len(wantTypes))
	}
	for i, want := range wantTypes {
		if typed[i].Type != want {
			t.Errorf("第 %d 个内容块 type = %q，期望 %q", i, typed[i].Type, want)
		}
	}
	if !strings.Contains(string(data), `"type":"toolCall"`) {
		t.Errorf("工具调用块类型应为 camelCase: %s", data)
	}

	var got ai.Contents
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("解码内容块失败: %v", err)
	}
	if !reflect.DeepEqual(got, contents) {
		t.Errorf("内容块往返不一致:\n got %#v\nwant %#v", got, contents)
	}
}

func TestMessagesRoundTrip(t *testing.T) {
	reasoning := 5
	messages := ai.Messages{
		&ai.UserMessage{
			Content:   []ai.Content{ai.TextContent{Text: "hi"}, ai.ImageContent{Data: []byte("hi"), MIMEType: "image/png"}},
			Timestamp: at,
		},
		&ai.AssistantMessage{
			Content: []ai.Content{
				ai.ThinkingContent{Thinking: "推理"},
				ai.TextContent{Text: "hello"},
				ai.ToolCall{ID: "call_1", Name: "read_skill", Arguments: json.RawMessage(`{}`)},
			},
			API:           ai.APIOpenAICompletions,
			Provider:      "openai-compat",
			Model:         "deepseek-chat",
			ResponseModel: "deepseek-chat-0925",
			ResponseID:    "resp_1",
			Usage: ai.Usage{
				Input:      10,
				Output:     20,
				CacheRead:  3,
				CacheWrite: 4,
				Reasoning:  &reasoning,
				Total:      37,
				Cost: ai.UsageCost{
					Input:      0.1,
					Output:     0.2,
					CacheRead:  0.01,
					CacheWrite: 0.02,
					Total:      0.33,
				},
			},
			StopReason:    ai.StopReasonToolUse,
			RawStopReason: "tool_calls",
			Diagnostics: []ai.Diagnostic{
				{Code: "retry", Message: "retried once", Attempts: 2},
			},
			Duration:  1500 * time.Millisecond,
			Timestamp: at,
		},
		&ai.ToolResultMessage{
			ToolCallID: "call_1",
			ToolName:   "read_skill",
			Content:    []ai.Content{ai.TextContent{Text: "ok"}},
			Details:    json.RawMessage(`{"bytes":12}`),
			IsError:    true,
			Duration:   250 * time.Millisecond,
			Timestamp:  at,
		},
	}
	wantRoles := []ai.Role{ai.RoleUser, ai.RoleAssistant, ai.RoleToolResult}

	data, err := json.Marshal(messages)
	if err != nil {
		t.Fatalf("编码消息失败: %v", err)
	}

	var headers []struct {
		Role    ai.Role `json:"role"`
		Content []struct {
			Type ai.ContentType `json:"type"`
		} `json:"content"`
	}
	if err := json.Unmarshal(data, &headers); err != nil {
		t.Fatalf("解析判别字段失败: %v", err)
	}
	if len(headers) != len(wantRoles) {
		t.Fatalf("消息数量 = %d，期望 %d", len(headers), len(wantRoles))
	}
	for i, want := range wantRoles {
		if headers[i].Role != want {
			t.Errorf("第 %d 条消息 role = %q，期望 %q", i, headers[i].Role, want)
		}
		for j, blk := range headers[i].Content {
			if blk.Type == "" {
				t.Errorf("第 %d 条消息的第 %d 个内容块缺少 type 判别字段", i, j)
			}
		}
	}
	if !strings.Contains(string(data), `"role":"toolResult"`) {
		t.Errorf("工具结果角色应为 camelCase: %s", data)
	}
	if !strings.Contains(string(data), `"stopReason":"toolUse"`) {
		t.Errorf("终止原因应为 camelCase: %s", data)
	}

	var got ai.Messages
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("解码消息失败: %v", err)
	}
	if !reflect.DeepEqual(got, messages) {
		t.Errorf("消息往返不一致:\n got %#v\nwant %#v", got, messages)
	}
}

func TestUnmarshalRejectsDisallowedUserAndToolResultContent(t *testing.T) {
	if _, err := ai.UnmarshalMessage([]byte(`{"role":"user","content":[{"type":"thinking","thinking":"x"}]}`)); err == nil {
		t.Error("UserMessage 包含 thinking 块时 UnmarshalJSON 应当报错")
	}
	if _, err := ai.UnmarshalMessage([]byte(`{"role":"toolResult","toolCallId":"1","toolName":"t","content":[{"type":"toolCall","id":"1","name":"t","arguments":{}}]}`)); err == nil {
		t.Error("ToolResultMessage 包含 toolCall 块时 UnmarshalJSON 应当报错")
	}

	var u ai.UserMessage
	if err := json.Unmarshal([]byte(`{"role":"user","content":[{"type":"thinking","thinking":"x"}]}`), &u); err == nil {
		t.Error("直接反序列化 UserMessage 包含 thinking 块时应当报错")
	}
	var tr ai.ToolResultMessage
	if err := json.Unmarshal([]byte(`{"role":"toolResult","toolCallId":"1","toolName":"t","content":[{"type":"text","text":"ok"}]}`), &tr); err != nil {
		t.Fatalf("直接反序列化合法 ToolResultMessage 失败: %v", err)
	}
	if len(tr.Content) != 1 || tr.Content[0].Type() != ai.ContentTypeText {
		t.Fatalf("直接反序列化 ToolResultMessage 内容不匹配: %#v", tr.Content)
	}
}

func TestNormalizeContextFiltersDisallowedContents(t *testing.T) {
	sys := ai.SystemState{
		Text:     "sys",
		Sections: []ai.PromptSection{{Name: "base", Text: "b"}},
		Tools:    []ai.Tool{{Name: "read"}},
	}
	msgs := []ai.Message{
		&ai.UserMessage{
			Content: []ai.Content{
				ai.TextContent{Text: "hi"},
				ai.ThinkingContent{Thinking: "should-strip"},
			},
		},
		&ai.ToolResultMessage{
			ToolCallID: "c1",
			ToolName:   "read",
			Content: []ai.Content{
				ai.TextContent{Text: "ok"},
				ai.ToolCall{ID: "c2", Name: "x"},
			},
		},
	}

	got := ai.NormalizeContext(sys, msgs)
	if len(got.Messages) != 2 {
		t.Fatalf("Messages len = %d, want 2", len(got.Messages))
	}
	u := got.Messages[0].(*ai.UserMessage)
	if len(u.Content) != 1 || u.Content[0].Type() != ai.ContentTypeText {
		t.Fatalf("UserMessage content not normalized: %#v", u.Content)
	}
	tr := got.Messages[1].(*ai.ToolResultMessage)
	if len(tr.Content) != 1 || tr.Content[0].Type() != ai.ContentTypeText {
		t.Fatalf("ToolResultMessage content not normalized: %#v", tr.Content)
	}
}

func TestUnmarshalMessageDispatchesByRole(t *testing.T) {
	data, err := json.Marshal(ai.NewUserText("hi"))
	if err != nil {
		t.Fatalf("编码失败: %v", err)
	}

	got, err := ai.UnmarshalMessage(data)
	if err != nil {
		t.Fatalf("UnmarshalMessage 失败: %v", err)
	}
	user, ok := got.(*ai.UserMessage)
	if !ok {
		t.Fatalf("解码结果类型 = %T，期望 *ai.UserMessage", got)
	}
	if len(user.Content) != 1 || user.Content[0].Type() != ai.ContentTypeText {
		t.Errorf("内容块不符合预期: %#v", user.Content)
	}

	if _, err := ai.UnmarshalMessage([]byte(`{"role":"system","content":[]}`)); err == nil {
		t.Error("未知消息角色应当报错")
	}
	if _, err := ai.UnmarshalContent([]byte(`{"type":"audio"}`)); err == nil {
		t.Error("未知内容块类型应当报错")
	}
}

func TestToolCallMarshalHandlesEmptyAndInvalidArguments(t *testing.T) {
	cases := []struct {
		name         string
		block        ai.ToolCall
		wantErrField string
	}{
		{
			name: "空切片参数应安全序列化",
			block: ai.ToolCall{
				ID:        "call_empty",
				Name:      "read_skill",
				Arguments: json.RawMessage{},
			},
		},
		{
			name: "非法JSON且无诊断信息时应兜底序列化并补全错误",
			block: ai.ToolCall{
				ID:        "call_bad",
				Name:      "read_skill",
				Arguments: json.RawMessage(`{"city":"bei`),
			},
			wantErrField: `invalid json arguments: {"city":"bei`,
		},
		{
			name: "非法JSON且已有诊断信息时应保留原诊断信息",
			block: ai.ToolCall{
				ID:             "call_bad_with_err",
				Name:           "read_skill",
				Arguments:      json.RawMessage(`{bad`),
				ArgumentsError: "unexpected EOF",
			},
			wantErrField: "unexpected EOF",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := ai.MarshalContent(tc.block)
			if err != nil {
				t.Fatalf("序列化失败: %v", err)
			}

			got, err := ai.UnmarshalContent(data)
			if err != nil {
				t.Fatalf("反序列化失败: %v", err)
			}
			call, ok := got.(ai.ToolCall)
			if !ok {
				t.Fatalf("解码类型 = %T，期望 ai.ToolCall", got)
			}
			if call.Arguments != nil {
				t.Errorf("兜底后 Arguments 应为 nil，实际 %q", call.Arguments)
			}
			if call.ArgumentsError != tc.wantErrField {
				t.Errorf("ArgumentsError = %q，期望 %q", call.ArgumentsError, tc.wantErrField)
			}
		})
	}
}

func TestMarshalMessageByValueIncludesRole(t *testing.T) {
	cases := []struct {
		name     string
		value    any
		wantRole ai.Role
	}{
		{
			name: "UserMessage 值序列化应携带 role",
			value: ai.UserMessage{
				Content:   []ai.Content{ai.TextContent{Text: "hi"}},
				Timestamp: at,
			},
			wantRole: ai.RoleUser,
		},
		{
			name: "AssistantMessage 值序列化应携带 role",
			value: ai.AssistantMessage{
				Content:    []ai.Content{ai.TextContent{Text: "hello"}},
				API:        ai.APIOpenAICompletions,
				Provider:   "openai-compat",
				Model:      "deepseek-chat",
				StopReason: ai.StopReasonStop,
				Timestamp:  at,
			},
			wantRole: ai.RoleAssistant,
		},
		{
			name: "ToolResultMessage 值序列化应携带 role",
			value: ai.ToolResultMessage{
				ToolCallID: "call_1",
				ToolName:   "read_skill",
				Content:    []ai.Content{ai.TextContent{Text: "ok"}},
				Timestamp:  at,
			},
			wantRole: ai.RoleToolResult,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data, err := json.Marshal(tc.value)
			if err != nil {
				t.Fatalf("值序列化失败: %v", err)
			}

			got, err := ai.UnmarshalMessage(data)
			if err != nil {
				t.Fatalf("反序列化失败: %v", err)
			}
			if got.Role() != tc.wantRole {
				t.Errorf("Role = %q，期望 %q", got.Role(), tc.wantRole)
			}
		})
	}
}

func TestStreamOptionsMarshalOmitsSecretsAndHooks(t *testing.T) {
	temp := 0.5
	headerSecret := "secret-header-token"
	retries := 1
	opts := ai.StreamOptions{
		Ctx:       context.Background(),
		APIKey:    "sk-top-secret-key",
		SessionID: "sess-42",
		Generation: ai.GenerationOptions{
			ThinkingLevel:  ai.ThinkingMedium,
			Temperature:    &temp,
			MaxTokens:      512,
			SamplingParams: map[string]json.RawMessage{"top_p": json.RawMessage(`0.9`)},
		},
		Cache: ai.CacheOptions{Retention: ai.CacheRetentionShort},
		Transport: ai.TransportOptions{
			Mode:                ai.TransportSSE,
			Identity:            ai.ClientIdentity{UserAgent: "magent-test"},
			Headers:             map[string]*string{"Authorization": &headerSecret},
			Env:                 map[string]string{"OPENAI_API_KEY": "env-secret-key"},
			MaxRetryDelayMs:     500,
			MaxTransportRetries: &retries,
		},
		Hooks: ai.StreamHooks{
			OnPayload:             func(json.RawMessage) {},
			OnResponse:            func(json.RawMessage) {},
			OnProviderStreamEvent: func(json.RawMessage) {},
		},
	}

	raw, err := json.Marshal(opts)
	if err != nil {
		t.Fatalf("StreamOptions 序列化不应因 Hooks 或 Ctx 报错: %v", err)
	}
	text := string(raw)
	for _, secret := range []string{"sk-top-secret-key", "secret-header-token", "env-secret-key"} {
		if strings.Contains(text, secret) {
			t.Fatalf("序列化结果泄露敏感信息 %q: %s", secret, text)
		}
	}
	for _, expected := range []string{`"sessionId":"sess-42"`, `"maxTokens":512`, `"retention":"short"`, `"mode":"sse"`} {
		if !strings.Contains(text, expected) {
			t.Fatalf("序列化结果缺少公开字段 %s: %s", expected, text)
		}
	}
}
