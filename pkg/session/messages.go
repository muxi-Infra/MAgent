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
	// 自定义转换也可能产出助手消息和工具结果，统一按转录顺序过滤。
	excluded := make(map[string]bool)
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
			failed := m.StopReason == ai.StopReasonError ||
				m.StopReason == ai.StopReasonAborted || m.StopReason == ai.StopReasonLength
			if failed || len(excluded) > 0 {
				updateExcluded(excluded, m.Content, failed)
			}
			if failed {
				return
			}
		case *ai.ToolResultMessage:
			if m == nil || excluded[m.ToolCallID] {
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
	return out
}

// 后续成功的调用可能复用先前失败的 ID。
func updateExcluded(excluded map[string]bool, content []ai.Content, failed bool) {
	for _, block := range content {
		var id string
		switch call := block.(type) {
		case ai.ToolCall:
			id = call.ID
		case *ai.ToolCall:
			if call == nil {
				continue
			}
			id = call.ID
		default:
			continue
		}
		if failed {
			excluded[id] = true
		} else {
			delete(excluded, id)
		}
	}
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
		Content:   m.Content,
		Timestamp: m.Timestamp,
	}
}
