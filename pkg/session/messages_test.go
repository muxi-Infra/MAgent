package session

import (
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type note struct {
	text   string
	hidden bool
}

func (*note) AgentRole() string { return "note" }

func noteRole() MessageRole {
	return MessageRole{
		Role: "note",
		New:  func() agent.AgentMessage { return &note{} },
		Convert: func(m agent.AgentMessage) []ai.Message {
			n := m.(*note)
			if n.hidden {
				return nil
			}
			return []ai.Message{ai.NewUserText(n.text)}
		},
	}
}

func TestMessageRoleRegistration(t *testing.T) {
	for _, name := range []string{"", "assistant", RoleCompactionSummary, RoleBranchSummary, RoleCustom, "note"} {
		role := noteRole()
		role.Role = name
		opts := testOptions()
		opts.MessageRoles = []MessageRole{noteRole(), role}
		if _, err := newSession(opts); !errors.Is(err, ErrInvalidOptions) {
			t.Errorf("角色 %q 应被拒绝，实际: %v", name, err)
		}
	}
}

func TestConvertToLlm(t *testing.T) {
	opts := testOptions()
	opts.MessageRoles = []MessageRole{noteRole()}
	s, err := newSession(opts)
	if err != nil {
		t.Fatal(err)
	}
	user := ai.NewUserText("问题")
	ok := &ai.AssistantMessage{StopReason: ai.StopReasonToolUse, Content: []ai.Content{ai.ToolCall{ID: "ok"}}}
	result := &ai.ToolResultMessage{ToolCallID: "ok"}
	for _, reason := range []ai.StopReason{ai.StopReasonError, ai.StopReasonAborted, ai.StopReasonLength} {
		t.Run(string(reason), func(t *testing.T) {
			failed := &ai.AssistantMessage{StopReason: reason, Content: []ai.Content{ai.ToolCall{ID: "failed"}}}
			messages := []agent.AgentMessage{
				agent.WrapMessage(user), &note{text: "仅界面可见", hidden: true},
				agent.WrapMessage(failed), agent.WrapMessage(&ai.ToolResultMessage{ToolCallID: "failed"}),
				&note{text: "补充信息"}, agent.WrapMessage(ok), agent.WrapMessage(result),
			}
			original := slices.Clone(messages)
			got := s.history.roles.convertToLlm(messages)
			if len(got) != 4 || got[0] != user || got[2] != ok || got[3] != result {
				t.Fatalf("过滤后的消息序列不符: %#v", got)
			}
			if got[1].(*ai.UserMessage).Content[0].(ai.TextContent).Text != "补充信息" {
				t.Fatal("自定义消息转换错误")
			}
			if !slices.Equal(messages, original) || user.Content[0].(ai.TextContent).Text != "问题" ||
				failed.StopReason != reason || failed.Content[0].(ai.ToolCall).ID != "failed" {
				t.Fatal("转换不应修改原转录")
			}
		})
	}
}

func TestConvertCustomPanic(t *testing.T) {
	role := noteRole()
	role.Convert = func(agent.AgentMessage) []ai.Message { panic("转换失败") }
	roles := messageRoles{role.Role: role}
	user := ai.NewUserText("继续")
	got := roles.convertToLlm([]agent.AgentMessage{&note{text: "内部数据"}, agent.WrapMessage(user)})
	if len(got) != 1 || got[0] != user {
		t.Fatalf("转换异常应仅隐藏对应的自定义消息: %#v", got)
	}
}

func TestConvertToLlmReusedToolCallID(t *testing.T) {
	call := ai.ToolCall{ID: "t1"}
	failed := &ai.AssistantMessage{StopReason: ai.StopReasonLength, Content: []ai.Content{call}}
	retry := &ai.AssistantMessage{StopReason: ai.StopReasonToolUse, Content: []ai.Content{call}}
	result := &ai.ToolResultMessage{ToolCallID: call.ID}
	got := messageRoles{}.convertToLlm([]agent.AgentMessage{
		agent.WrapMessage(failed), agent.WrapMessage(retry), agent.WrapMessage(result),
	})
	if len(got) != 2 || got[0] != retry || got[1] != result {
		t.Fatalf("重试成功的工具结果被误删: %#v", got)
	}
}

func TestConvertToLlmBuiltinMessages(t *testing.T) {
	ts := time.Unix(1700000000, 0)
	custom := &CustomAgentMessage{Content: []ai.Content{ai.TextContent{Text: "指针自定义"}}, Timestamp: ts}
	got := messageRoles{}.convertToLlm([]agent.AgentMessage{
		CompactionSummaryMessage{Summary: "压缩摘要", Timestamp: ts},
		&BranchSummaryMessage{Summary: "分支摘要", Timestamp: ts},
		CustomAgentMessage{Content: []ai.Content{ai.TextContent{Text: "内置自定义"}}, Timestamp: ts},
		&CompactionSummaryMessage{Summary: "指针摘要", Timestamp: ts}, custom,
		CompactionSummaryMessage{},
		&CustomAgentMessage{},
		(*BranchSummaryMessage)(nil),
	})
	if len(got) != 5 {
		t.Fatalf("内置非标准消息数量 = %d，期望 5: %#v", len(got), got)
	}
	for i, want := range []string{"压缩摘要", "分支摘要", "内置自定义", "指针摘要", "指针自定义"} {
		u, ok := got[i].(*ai.UserMessage)
		if !ok || len(u.Content) != 1 || u.Content[0].(ai.TextContent).Text != want || !u.Timestamp.Equal(ts) {
			t.Fatalf("第 %d 条转换结果不符: %#v", i, got[i])
		}
	}
	got[4].(*ai.UserMessage).Content[0] = ai.TextContent{Text: "modified"}
	if custom.Content[0].(ai.TextContent).Text != "指针自定义" {
		t.Fatal("修改模型输入影响了原消息")
	}
}

func TestConvertInterruptedToolCalls(t *testing.T) {
	done := ai.ToolCall{ID: "done"}
	missing := &ai.ToolCall{ID: "missing"}
	partial := &ai.AssistantMessage{StopReason: ai.StopReasonToolUse, Content: []ai.Content{done, missing}}
	result := &ai.ToolResultMessage{ToolCallID: done.ID}
	interrupted := &ai.AssistantMessage{StopReason: ai.StopReasonToolUse, Content: []ai.Content{ai.ToolCall{ID: "missing"}}}
	next := ai.NewUserText("新的问题")
	got := messageRoles{}.convertToLlm([]agent.AgentMessage{
		agent.WrapMessage(partial), agent.WrapMessage(result),
		agent.WrapMessage(&ai.ToolResultMessage{ToolCallID: "orphan"}),
		agent.WrapMessage(interrupted), agent.WrapMessage(next),
	})
	if len(got) != 3 || got[1] != result || got[2] != next {
		t.Fatalf("未正确保留配对结果和新输入: %#v", got)
	}
	content := got[0].(*ai.AssistantMessage).Content
	if len(content) != 1 || content[0].(ai.ToolCall).ID != done.ID || len(partial.Content) != 2 || len(interrupted.Content) != 1 {
		t.Fatal("应仅从模型上下文移除未配对调用")
	}
}
