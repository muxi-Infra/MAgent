package compaction

import (
	"context"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// Summarizer 定义生成上下文压缩摘要或分支摘要的抽象接口。
type Summarizer interface {
	Summarize(ctx context.Context, in SummaryInput) (Summary, error)
}

// SummaryInput 封装单次摘要请求所需的合法消息与增量上下文。
type SummaryInput struct {
	Messages           []ai.Message
	Previous           string
	TokensBefore       int
	CustomInstructions string
}

// Summary 表示 Summarizer 返回的摘要正文、用量与可选详情。
type Summary struct {
	Text    string
	Usage   *ai.Usage
	Details any
}

// Config 定义压缩阈值与保留窗口配置。
type Config struct {
	ReserveTokens      int
	KeepRecentTokens   int
	CustomInstructions string
}

// ShouldCompact 判断当前上下文 token 是否已超过压缩阈值（暂未实现，保留 Schema 签名）。
func ShouldCompact(contextTokens, contextWindow, reserveTokens int) bool {
	return false
}

// EstimateContextTokens 估算当前转录消息的 token 占用（暂未实现，保留 Schema 签名）。
func EstimateContextTokens(messages []agent.AgentMessage) int {
	return 0
}

// FindCutPoint 在激活路径上查找合法的压缩切点（暂未实现，保留 Schema 签名）。
func FindCutPoint(entries []store.Entry, path []store.EntryID, keepRecentTokens int) (firstKept store.EntryID, isTurnSplit bool) {
	return "", false
}

// LowestCommonAncestor 查找会话树中两个节点的最近公共祖先（暂未实现，保留 Schema 签名）。
func LowestCommonAncestor(byID map[store.EntryID]store.Entry, a, b store.EntryID) store.EntryID {
	return ""
}
