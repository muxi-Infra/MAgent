package compaction

import (
	"context"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/transcript"
)

// SummaryMode 标识 Summarizer 需要生成的摘要模式。
type SummaryMode string

const (
	// SummaryModeCompaction 表示默认的主上下文压缩摘要。
	SummaryModeCompaction SummaryMode = ""
	// SummaryModeTurnPrefix 表示被切断 Turn 的前缀摘要。
	SummaryModeTurnPrefix SummaryMode = "turn_prefix"
	// SummaryModeBranch 表示分支切换时的 5-section 摘要。
	SummaryModeBranch SummaryMode = "branch"
)

// Summarizer 定义生成上下文压缩摘要或分支摘要的抽象接口。
type Summarizer interface {
	Summarize(ctx context.Context, in SummaryInput) (Summary, error)
}

// SummaryInput 封装单次摘要请求所需的合法消息与增量上下文。
type SummaryInput struct {
	Mode               SummaryMode
	Messages           []ai.Message
	Previous           string
	TokensBefore       int
	CustomInstructions string
}

// Summary 表示 Summarizer 返回的摘要正文、用量、实际执行模型与可选详情。
type Summary struct {
	Text     string
	Usage    *ai.Usage
	Provider ai.ProviderID
	ModelID  ai.ModelID
	Details  any
}

// Config 定义压缩阈值与保留窗口配置。
type Config struct {
	ReserveTokens      int
	KeepRecentTokens   int
	CustomInstructions string
}

// ShouldCompact 判断当前上下文 token 是否已超过压缩阈值。
func ShouldCompact(contextTokens, contextWindow, reserveTokens int) bool {
	if contextWindow <= 0 {
		return false
	}
	if reserveTokens < 0 {
		reserveTokens = 0
	}
	threshold := contextWindow - reserveTokens
	return contextTokens > threshold
}

// EstimateContextTokens 估算当前转录消息的 token 占用。
func EstimateContextTokens(messages []agent.AgentMessage) int {
	return transcript.EstimateMessagesTokens(messages)
}

// FindCutPoint 在激活路径上查找合法的压缩切点。
// 切点遵守不孤立 toolResult 的规则；若切点落在 Turn 内部的 assistant 消息上，则返回 isTurnSplit = true。
func FindCutPoint(entries []store.Entry, path []store.EntryID, keepRecentTokens int) (firstKept store.EntryID, isTurnSplit bool) {
	if len(path) == 0 {
		return "", false
	}

	byID := make(map[store.EntryID]store.Entry, len(entries))
	for _, e := range entries {
		if e != nil {
			byID[e.Base().ID] = e
		}
	}

	// 找到最后一个 CompactionEntry，之前的条目不参与本次切分。
	startIdx := 0
	for i := len(path) - 1; i >= 0; i-- {
		if _, ok := byID[path[i]].(*store.CompactionEntry); ok {
			startIdx = i + 1
			break
		}
	}
	if startIdx >= len(path) {
		return "", false
	}

	if keepRecentTokens < 0 {
		keepRecentTokens = 0
	}

	// 从后往前累计 token，直到达到 keepRecentTokens。
	// 当 keepRecentTokens == 0 时，从最后一条条目开始向合法切点对齐。
	cutIdx := len(path) - 1
	if keepRecentTokens > 0 {
		accumulated := 0
		for i := len(path) - 1; i >= startIdx; i-- {
			e := byID[path[i]]
			accumulated += estimateEntryTokens(e)
			cutIdx = i
			if accumulated >= keepRecentTokens {
				break
			}
		}
		// 若整段路径累计仍未达到保留预算，说明没有可压缩的历史条目，返回空切点。
		if accumulated < keepRecentTokens {
			return "", false
		}
	}

	// 从 cutIdx 向前查找最近的合法切点，避免把 toolResult 留在保留侧而丢失前置 assistant。
	// 若切点退回至 startIdx（即没有位于其前的可压缩历史），返回空切点。
	for i := cutIdx; i > startIdx; i-- {
		if isValidCutEntry(byID[path[i]]) {
			return path[i], isTurnSplitEntry(byID[path[i]])
		}
	}

	// 若前方没有合法切点，向后查找第一个合法切点。
	for i := cutIdx + 1; i < len(path); i++ {
		if isValidCutEntry(byID[path[i]]) {
			return path[i], isTurnSplitEntry(byID[path[i]])
		}
	}

	return "", false
}

// LowestCommonAncestor 查找会话树中两个节点的最近公共祖先。
func LowestCommonAncestor(byID map[store.EntryID]store.Entry, a, b store.EntryID) store.EntryID {
	if len(byID) == 0 || a == "" || b == "" {
		return ""
	}

	ancestorsA := make(map[store.EntryID]struct{})
	visitedA := make(map[store.EntryID]struct{})
	for cur := a; cur != ""; {
		if _, seen := visitedA[cur]; seen {
			break
		}
		visitedA[cur] = struct{}{}
		e, ok := byID[cur]
		if !ok || e == nil {
			break
		}
		ancestorsA[cur] = struct{}{}
		cur = e.Base().ParentID
	}

	visitedB := make(map[store.EntryID]struct{})
	for cur := b; cur != ""; {
		if _, seen := visitedB[cur]; seen {
			break
		}
		visitedB[cur] = struct{}{}
		if _, match := ancestorsA[cur]; match {
			return cur
		}
		e, ok := byID[cur]
		if !ok || e == nil {
			break
		}
		cur = e.Base().ParentID
	}
	return ""
}

func isValidCutEntry(e store.Entry) bool {
	switch v := e.(type) {
	case *store.MessageEntry:
		switch ai.Role(v.Role) {
		case ai.RoleUser, ai.RoleAssistant:
			return true
		case ai.RoleToolResult:
			return false
		default:
			return true
		}
	case *store.BranchSummaryEntry, *store.CustomMessageEntry:
		return true
	default:
		return false
	}
}

func isTurnSplitEntry(e store.Entry) bool {
	me, ok := e.(*store.MessageEntry)
	if !ok {
		return false
	}
	return ai.Role(me.Role) == ai.RoleAssistant
}

func estimateEntryTokens(e store.Entry) int {
	switch v := e.(type) {
	case *store.MessageEntry:
		if msg, ok, err := transcript.DecodeStandardMessage(v.Role, v.Payload); ok && err == nil {
			return ai.EstimateTokens([]ai.Message{msg})
		}
	case *store.BranchSummaryEntry:
		if strings.TrimSpace(v.Summary) != "" {
			return ai.EstimateTokens([]ai.Message{ai.NewUserText(v.Summary)})
		}
	case *store.CustomMessageEntry:
		if len(v.Content) > 0 {
			return ai.EstimateTokens([]ai.Message{&ai.UserMessage{Content: v.Content, Timestamp: v.Timestamp}})
		}
	}
	return 0
}
