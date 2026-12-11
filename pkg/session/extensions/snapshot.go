package extensions

import (
	"bytes"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/transcript"
)

func cloneAgentMessage(message agent.AgentMessage) agent.AgentMessage {
	switch m := message.(type) {
	case agent.StandardMessage:
		m.Message = ai.CloneMessage(m.Message)
		return m
	case *agent.StandardMessage:
		if m != nil {
			return &agent.StandardMessage{Message: ai.CloneMessage(m.Message)}
		}
	case transcript.CustomAgentMessage:
		return cloneCustomMessage(m)
	case *transcript.CustomAgentMessage:
		if m != nil {
			v := cloneCustomMessage(*m)
			return &v
		}
	case *transcript.CompactionSummaryMessage:
		if m != nil {
			v := *m
			return &v
		}
	case *transcript.BranchSummaryMessage:
		if m != nil {
			v := *m
			return &v
		}
	}
	return message
}

func cloneCustomMessage(m transcript.CustomAgentMessage) transcript.CustomAgentMessage {
	m.Content = ai.CloneContents(m.Content)
	m.Details = bytes.Clone(m.Details)
	return m
}
