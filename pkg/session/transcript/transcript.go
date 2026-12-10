package transcript

import (
	"errors"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

var errNotImplemented = errors.New("transcript: not implemented")

// Result 是沿会话树激活路径重建出的消息列表与状态快照。
type Result struct {
	Messages       []agent.AgentMessage
	System         ai.SystemState
	Provider       ai.ProviderID
	ModelID        ai.ModelID
	ThinkingLevel  ai.ThinkingLevel
	TokensEstimate int
}

// Build 从 leafID 沿 parentId 回溯到根并按规则归约为当前上下文快照（暂未实现，保留 Schema 签名）。
func Build(entries []store.Entry, leafID store.EntryID) (Result, error) {
	return Result{}, errNotImplemented
}
