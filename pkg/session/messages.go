package session

import (
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/transcript"
)

// 内置非标准 AgentMessage 角色常量。
const (
	RoleCompactionSummary = transcript.RoleCompactionSummary
	RoleBranchSummary     = transcript.RoleBranchSummary
	RoleCustom            = transcript.RoleCustom
)

// 内置非标准 AgentMessage 类型别名导出，避免循环依赖。
type (
	CompactionSummaryMessage = transcript.CompactionSummaryMessage
	BranchSummaryMessage     = transcript.BranchSummaryMessage
	CustomAgentMessage       = transcript.CustomAgentMessage
)

// messageRoles 按角色保存当前会话的自定义消息构造与转换规则。
type messageRoles map[string]MessageRole

func newMessageRoles(roles []MessageRole) (messageRoles, error) {
	byRole := make(messageRoles, len(roles))
	for _, role := range roles {
		if strings.TrimSpace(role.Role) == "" || role.New == nil || role.Convert == nil {
			return nil, fmt.Errorf("%w: incomplete message role %q", ErrInvalidOptions, role.Role)
		}
		switch role.Role {
		case string(ai.RoleUser), string(ai.RoleAssistant), string(ai.RoleToolResult),
			RoleCompactionSummary, RoleBranchSummary, RoleCustom:
			return nil, fmt.Errorf("%w: reserved message role %q", ErrInvalidOptions, role.Role)
		}
		if _, ok := byRole[role.Role]; ok {
			return nil, fmt.Errorf("%w: duplicate message role %q", ErrInvalidOptions, role.Role)
		}
		byRole[role.Role] = role
	}
	return byRole, nil
}

// convertToLlm 只过滤模型输入，保留转录中失败或截断的回复及其配对结果。
func (roles messageRoles) convertToLlm(messages []agent.AgentMessage) []ai.Message {
	out := make([]ai.Message, 0, len(messages))
	appendMessage := func(message ai.Message) {
		switch m := message.(type) {
		case *ai.UserMessage:
			if m == nil {
				return
			}
		case *ai.AssistantMessage:
			if m == nil {
				return
			}
		case *ai.ToolResultMessage:
			if m == nil {
				return
			}
		default:
			return
		}
		out = append(out, message)
	}

	for _, message := range messages {
		switch m := message.(type) {
		case nil:
			continue
		case agent.StandardMessage:
			appendMessage(m.Message)
		case *agent.StandardMessage:
			if m != nil {
				appendMessage(m.Message)
			}
		case CompactionSummaryMessage:
			appendMessage(summaryUserMessage(m.Summary, m.Timestamp))
		case *CompactionSummaryMessage:
			if m != nil {
				appendMessage(summaryUserMessage(m.Summary, m.Timestamp))
			}
		case BranchSummaryMessage:
			appendMessage(summaryUserMessage(m.Summary, m.Timestamp))
		case *BranchSummaryMessage:
			if m != nil {
				appendMessage(summaryUserMessage(m.Summary, m.Timestamp))
			}
		case CustomAgentMessage:
			appendMessage(customAgentUserMessage(m))
		case *CustomAgentMessage:
			if m != nil {
				appendMessage(customAgentUserMessage(*m))
			}
		default:
			for _, converted := range roles.convertCustom(m) {
				appendMessage(converted)
			}
		}
	}
	return filterToolTurns(out)
}

// filterToolTurns 在转换后的消息切片上按轮配对，避免不同轮次复用调用 ID 时相互影响。
func filterToolTurns(messages []ai.Message) []ai.Message {
	out := messages[:0]
	for i := 0; i < len(messages); i++ {
		switch m := messages[i].(type) {
		case *ai.UserMessage:
			out = append(out, m)
		case *ai.AssistantMessage:
			start := i + 1
			for i+1 < len(messages) && messages[i+1].Role() == ai.RoleToolResult {
				i++
			}
			if m.StopReason == ai.StopReasonError || m.StopReason == ai.StopReasonAborted || m.StopReason == ai.StopReasonLength {
				continue
			}

			out = appendToolTurn(out, m, messages[start:i+1])
		}
	}
	return out
}

// appendToolTurn 仅保留调用和结果都存在的工具对。取消或写入失败时，原转录仍然保留。
func appendToolTurn(out []ai.Message, reply *ai.AssistantMessage, results []ai.Message) []ai.Message {
	paired := make(map[string]bool, len(results))
	for _, result := range results {
		paired[result.(*ai.ToolResultMessage).ToolCallID] = false
	}
	var content []ai.Content
	for i, block := range reply.Content {
		id, call := toolCallID(block)
		if call {
			if _, ok := paired[id]; !ok {
				if content == nil {
					content = make([]ai.Content, i, len(reply.Content))
					copy(content, reply.Content[:i])
				}
				continue
			}
			paired[id] = true
		}
		if content != nil {
			content = append(content, block)
		}
	}
	if content != nil {
		if len(content) == 0 {
			return out
		}
		v := *reply
		v.Content = content
		reply = &v
	}
	out = append(out, reply)
	for _, result := range results {
		if paired[result.(*ai.ToolResultMessage).ToolCallID] {
			out = append(out, result)
		}
	}
	return out
}

func toolCallID(block ai.Content) (string, bool) {
	switch call := block.(type) {
	case ai.ToolCall:
		return call.ID, true
	case *ai.ToolCall:
		if call != nil {
			return call.ID, true
		}
	}
	return "", false
}

func (roles messageRoles) convertCustom(message agent.AgentMessage) []ai.Message {
	// 自定义消息无法转换时只隐藏该条，避免将原始业务载荷泄露给模型。
	defer func() {
		if recover() != nil {
			slog.Error("session: custom message conversion panicked", "type", fmt.Sprintf("%T", message))
		}
	}()
	if role, ok := roles[message.AgentRole()]; ok {
		return role.Convert(message)
	}
	return nil
}

// summaryUserMessage 将压缩或分支摘要转为模型可读的用户消息，空摘要时跳过。
func summaryUserMessage(summary string, ts time.Time) ai.Message {
	if summary == "" {
		return nil
	}
	return &ai.UserMessage{
		Content:   []ai.Content{ai.TextContent{Text: summary}},
		Timestamp: ts,
	}
}

// customAgentUserMessage 将内置自定义消息转为模型可读的用户消息，空内容时跳过。
func customAgentUserMessage(m CustomAgentMessage) ai.Message {
	if len(m.Content) == 0 {
		return nil
	}
	return &ai.UserMessage{
		Content:   ai.CloneContents(m.Content),
		Timestamp: m.Timestamp,
	}
}
