package ai_test

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

var at = time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

func TestBlocksRoundTrip(t *testing.T) {
	blocks := ai.Blocks{
		ai.TextBlock{Text: "你好", TextSignature: "sig-text"},
		ai.ThinkingBlock{Thinking: "推理", ThinkingSignature: "sig-thinking", Redacted: true},
		ai.ImageBlock{Data: "aGk=", MIMEType: "image/png"},
		ai.ToolCallBlock{
			ID:               "call_1",
			Name:             "read_skill",
			Arguments:        json.RawMessage(`{"name":"x"}`),
			ArgumentsError:   "invalid json",
			ThoughtSignature: "sig-thought",
		},
	}
	wantTypes := []ai.BlockType{
		ai.BlockTypeText,
		ai.BlockTypeThinking,
		ai.BlockTypeImage,
		ai.BlockTypeToolCall,
	}

	data, err := json.Marshal(blocks)
	if err != nil {
		t.Fatalf("编码内容块失败: %v", err)
	}

	var typed []struct {
		Type ai.BlockType `json:"type"`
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
	if !strings.Contains(string(data), `"type":"tool_call"`) {
		t.Errorf("工具调用块类型应为 snake_case: %s", data)
	}

	var got ai.Blocks
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("解码内容块失败: %v", err)
	}
	if !reflect.DeepEqual(got, blocks) {
		t.Errorf("内容块往返不一致:\n got %#v\nwant %#v", got, blocks)
	}
}

func TestMessagesRoundTrip(t *testing.T) {
	messages := ai.Messages{
		&ai.UserMessage{
			Content: []ai.Block{ai.TextBlock{Text: "hi"}, ai.ImageBlock{Data: "aGk=", MIMEType: "image/png"}},
			At:      at,
		},
		&ai.AssistantMessage{
			Content: []ai.Block{
				ai.ThinkingBlock{Thinking: "推理"},
				ai.TextBlock{Text: "hello"},
				ai.ToolCallBlock{ID: "call_1", Name: "read_skill", Arguments: json.RawMessage(`{}`)},
			},
			API:           ai.APIOpenAICompletions,
			Provider:      "openai-compat",
			Model:         "deepseek-chat",
			ResponseModel: "deepseek-chat-0925",
			ResponseID:    "resp_1",
			ThinkingLevel: ai.ThinkingMedium,
			Usage: ai.Usage{
				Input:       10,
				Output:      20,
				CacheRead:   3,
				CacheWrite:  4,
				Reasoning:   5,
				TotalTokens: 37,
				Cost: ai.CostBreakdown{
					Input:      0.1,
					Output:     0.2,
					CacheRead:  0.01,
					CacheWrite: 0.02,
					Total:      0.33,
				},
			},
			StopReason:    ai.StopToolUse,
			RawStopReason: "tool_calls",
			Duration:      ai.Millis(1500 * time.Millisecond),
			At:            at,
		},
		&ai.ToolResultMessage{
			ToolCallID: "call_1",
			ToolName:   "read_skill",
			Content:    []ai.Block{ai.TextBlock{Text: "ok"}},
			Details:    json.RawMessage(`{"bytes":12}`),
			IsError:    true,
			Duration:   ai.Millis(250 * time.Millisecond),
			At:         at,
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
			Type ai.BlockType `json:"type"`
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
	if !strings.Contains(string(data), `"role":"tool_result"`) {
		t.Errorf("工具结果角色应为 snake_case: %s", data)
	}
	if !strings.Contains(string(data), `"stop_reason":"tool_use"`) {
		t.Errorf("终止原因应为 snake_case: %s", data)
	}

	var got ai.Messages
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatalf("解码消息失败: %v", err)
	}
	if !reflect.DeepEqual(got, messages) {
		t.Errorf("消息往返不一致:\n got %#v\nwant %#v", got, messages)
	}
}

func TestDurationSerializesAsMilliseconds(t *testing.T) {
	data, err := json.Marshal(&ai.ToolResultMessage{
		ToolCallID: "call_1",
		ToolName:   "read_skill",
		Content:    []ai.Block{ai.TextBlock{Text: "ok"}},
		Duration:   ai.Millis(1500 * time.Millisecond),
		At:         at,
	})
	if err != nil {
		t.Fatalf("编码失败: %v", err)
	}
	if !strings.Contains(string(data), `"duration_ms":1500`) {
		t.Errorf("耗时未按毫秒序列化: %s", data)
	}

	got, err := ai.UnmarshalMessage(data)
	if err != nil {
		t.Fatalf("解码失败: %v", err)
	}
	if got.(*ai.ToolResultMessage).Duration != ai.Millis(1500*time.Millisecond) {
		t.Errorf("耗时往返不一致: %v", got.(*ai.ToolResultMessage).Duration)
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
	if len(user.Content) != 1 || user.Content[0].BlockType() != ai.BlockTypeText {
		t.Errorf("内容块不符合预期: %#v", user.Content)
	}

	if _, err := ai.UnmarshalMessage([]byte(`{"role":"system","content":[]}`)); err == nil {
		t.Error("未知消息角色应当报错")
	}
	if _, err := ai.UnmarshalBlock([]byte(`{"type":"audio"}`)); err == nil {
		t.Error("未知内容块类型应当报错")
	}
}

func TestToolCallBlockMarshalHandlesEmptyAndInvalidArguments(t *testing.T) {
	cases := []struct {
		name         string
		block        ai.ToolCallBlock
		wantErrField string
	}{
		{
			name: "空切片参数应安全序列化",
			block: ai.ToolCallBlock{
				ID:        "call_empty",
				Name:      "read_skill",
				Arguments: json.RawMessage{},
			},
		},
		{
			name: "非法JSON且无诊断信息时应兜底序列化并补全错误",
			block: ai.ToolCallBlock{
				ID:        "call_bad",
				Name:      "read_skill",
				Arguments: json.RawMessage(`{"city":"bei`),
			},
			wantErrField: `invalid json arguments: {"city":"bei`,
		},
		{
			name: "非法JSON且已有诊断信息时应保留原诊断信息",
			block: ai.ToolCallBlock{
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
			data, err := ai.MarshalBlock(tc.block)
			if err != nil {
				t.Fatalf("序列化失败: %v", err)
			}

			got, err := ai.UnmarshalBlock(data)
			if err != nil {
				t.Fatalf("反序列化失败: %v", err)
			}
			call, ok := got.(ai.ToolCallBlock)
			if !ok {
				t.Fatalf("解码类型 = %T，期望 ai.ToolCallBlock", got)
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
				Content: []ai.Block{ai.TextBlock{Text: "hi"}},
				At:      at,
			},
			wantRole: ai.RoleUser,
		},
		{
			name: "AssistantMessage 值序列化应携带 role",
			value: ai.AssistantMessage{
				Content:    []ai.Block{ai.TextBlock{Text: "hello"}},
				API:        ai.APIOpenAICompletions,
				Provider:   "openai-compat",
				Model:      "deepseek-chat",
				StopReason: ai.StopNormal,
				At:         at,
			},
			wantRole: ai.RoleAssistant,
		},
		{
			name: "ToolResultMessage 值序列化应携带 role",
			value: ai.ToolResultMessage{
				ToolCallID: "call_1",
				ToolName:   "read_skill",
				Content:    []ai.Block{ai.TextBlock{Text: "ok"}},
				At:         at,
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
