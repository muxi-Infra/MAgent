package session

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
)

const (
	prunedToolResultPrefix = "[pruned tool result:"
	minPrunableResultChars = 200
	defaultMinPruneTokens  = 2000
	defaultMaxToolArgChars = 500
)

// projectContext 是 L1 上下文投影裁剪的单一接缝：
// 负责执行分层裁剪、发射 ContextPruned 事件，并返回裁剪后消息、是否发生变更及节省的 token 估算。
func projectContext(
	ctx context.Context,
	messages []agent.AgentMessage,
	model *ai.Model,
	reserveTokens int,
	policy *ContextPolicy,
	events *eventDispatcher,
) (projected []agent.AgentMessage, changed bool, savedTokens int) {
	out, stats := pruneContext(messages, model, reserveTokens, policy)
	if stats.PrunedToolResults == 0 && stats.PrunedToolCalls == 0 {
		return out, false, 0
	}
	if events != nil {
		events.Emit(ctx, stats)
	}
	saved := max(stats.TokensBefore-stats.TokensAfter, 0)
	return out, true, saved
}

// pruneContext 对即将发送给模型的消息列表执行 L1 确定性分层裁剪。
// 仅生成新的消息投影副本，不修改原始切片中的消息或持久化条目。
func pruneContext(
	messages []agent.AgentMessage,
	model *ai.Model,
	reserveTokens int,
	policy *ContextPolicy,
) ([]agent.AgentMessage, ContextPruned) {
	if policy == nil || policy.DisablePruning || model == nil || model.ContextWindow <= 0 || len(messages) == 0 {
		return messages, ContextPruned{}
	}

	threshold := computePruneThreshold(model.ContextWindow, reserveTokens, policy)
	if threshold <= 0 {
		return messages, ContextPruned{}
	}

	tokensBefore := compaction.EstimateContextTokens(messages)
	if tokensBefore <= threshold {
		return messages, ContextPruned{}
	}

	protectedStart := findProtectedStart(messages, policy.KeepRecentToolResults)
	if protectedStart <= 0 {
		return messages, ContextPruned{}
	}

	out := slices.Clone(messages)
	excess := tokensBefore - threshold
	minPrune := min(defaultMinPruneTokens, max(threshold/4, 1))
	targetSave := max(excess, minPrune)
	saved := 0
	var stats ContextPruned
	stats.TokensBefore = tokensBefore

	// 第一层：将保护区之前的较早大型工具结果替换为紧凑占位，保留工具名、错误状态及 L0 卸载指针。
	for i := 0; i < protectedStart; i++ {
		tr, ok := standardMessage(out[i]).(*ai.ToolResultMessage)
		if !ok || tr == nil {
			continue
		}
		replaced, delta := pruneToolResultMessage(tr)
		if replaced == nil || delta <= 0 {
			continue
		}
		out[i] = agent.WrapMessage(replaced)
		saved += delta
		stats.PrunedToolResults++
		if saved >= targetSave && tokensBefore-saved <= threshold {
			break
		}
	}

	// 第二层：若第一层后仍高于目标，截断保护区之前较早工具调用的超大参数。
	if saved < targetSave || tokensBefore-saved > threshold {
		for i := 0; i < protectedStart; i++ {
			am, ok := standardMessage(out[i]).(*ai.AssistantMessage)
			if !ok || am == nil {
				continue
			}
			replaced, prunedCalls, delta := pruneAssistantToolArgs(am, defaultMaxToolArgChars)
			if replaced == nil || prunedCalls == 0 || delta <= 0 {
				continue
			}
			out[i] = agent.WrapMessage(replaced)
			saved += delta
			stats.PrunedToolCalls += prunedCalls
			if saved >= targetSave && tokensBefore-saved <= threshold {
				break
			}
		}
	}

	if stats.PrunedToolResults == 0 && stats.PrunedToolCalls == 0 {
		return messages, ContextPruned{}
	}
	stats.TokensAfter = compaction.EstimateContextTokens(out)
	return out, stats
}

// computePruneThreshold 计算 L1 裁剪触发阈值，并确保其严格低于 L2 摘要压缩阈值。
func computePruneThreshold(contextWindow, reserveTokens int, policy *ContextPolicy) int {
	if contextWindow <= 0 {
		return 0
	}
	if reserveTokens < 0 {
		reserveTokens = 0
	}
	summaryThreshold := contextWindow - reserveTokens

	threshold := policy.PruneTriggerTokens
	if threshold <= 0 {
		threshold = int(float64(contextWindow) * policy.PruneTriggerRatio)
	}
	if summaryThreshold > 1 && threshold >= summaryThreshold {
		threshold = max(int(float64(summaryThreshold)*0.85), 1)
	}
	if threshold < 0 {
		return 0
	}
	return threshold
}

// findProtectedStart 返回受保护区间（当前轮 + 最近 N 条工具结果）的起始下标。
func findProtectedStart(messages []agent.AgentMessage, keepRecentToolResults int) int {
	protected := len(messages)

	// 当前轮（最后一条 UserMessage 及其后的工具调用链）不裁剪。
	for i := len(messages) - 1; i >= 0; i-- {
		if _, ok := standardMessage(messages[i]).(*ai.UserMessage); ok {
			protected = i
			break
		}
	}

	// 保留最近 N 条工具结果不被裁剪。
	if keepRecentToolResults > 0 {
		kept := 0
		for i := len(messages) - 1; i >= 0; i-- {
			if _, ok := standardMessage(messages[i]).(*ai.ToolResultMessage); ok {
				kept++
				if i < protected {
					protected = i
				}
				if kept >= keepRecentToolResults {
					break
				}
			}
		}
	}
	return protected
}

func pruneToolResultMessage(tr *ai.ToolResultMessage) (*ai.ToolResultMessage, int) {
	combined, nonTexts, ok := splitTextContent(tr.Content)
	if !ok {
		return nil, 0
	}
	if strings.HasPrefix(combined, prunedToolResultPrefix) {
		return nil, 0
	}
	origChars := utf8.RuneCountInString(combined)
	if origChars <= minPrunableResultChars {
		return nil, 0
	}

	status := "ok"
	if tr.IsError {
		status = "error"
	}
	placeholder := fmt.Sprintf("%s tool=%s status=%s chars=%d", prunedToolResultPrefix, tr.ToolName, status, origChars)
	if ref := parseOffloadRef(combined); ref != "" {
		placeholder += " offloaded_ref=" + strconv.Quote(ref)
	}
	placeholder += "]"

	cloned := *tr
	cloned.Content = make([]ai.Content, 0, 1+len(nonTexts))
	cloned.Content = append(cloned.Content, ai.TextContent{Text: placeholder})
	cloned.Content = append(cloned.Content, nonTexts...)

	beforeTokens := ai.EstimateTokens([]ai.Message{tr})
	afterTokens := ai.EstimateTokens([]ai.Message{&cloned})
	delta := beforeTokens - afterTokens
	if delta <= 0 {
		return nil, 0
	}
	return &cloned, delta
}

func pruneAssistantToolArgs(am *ai.AssistantMessage, maxArgChars int) (*ai.AssistantMessage, int, int) {
	if maxArgChars <= 0 || len(am.Content) == 0 {
		return nil, 0, 0
	}
	var clonedContent []ai.Content
	prunedCalls := 0
	for i, c := range am.Content {
		tc, ok := c.(ai.ToolCall)
		if !ok {
			continue
		}
		trimmed, changed := truncateToolArguments(tc.Arguments, maxArgChars)
		if !changed {
			continue
		}
		if clonedContent == nil {
			clonedContent = slices.Clone(am.Content)
		}
		tc.Arguments = trimmed
		clonedContent[i] = tc
		prunedCalls++
	}
	if prunedCalls == 0 {
		return nil, 0, 0
	}
	cloned := *am
	cloned.Content = clonedContent
	beforeTokens := ai.EstimateTokens([]ai.Message{am})
	afterTokens := ai.EstimateTokens([]ai.Message{&cloned})
	delta := beforeTokens - afterTokens
	if delta < 0 {
		delta = 0
	}
	return &cloned, prunedCalls, delta
}

func truncateToolArguments(raw json.RawMessage, maxArgChars int) (json.RawMessage, bool) {
	if len(raw) == 0 {
		return raw, false
	}
	const suffix = "...(truncated)"
	minTruncatable := maxArgChars + len(suffix)
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err == nil && obj != nil {
		changed := false
		for k, v := range obj {
			if s, ok := v.(string); ok && utf8.RuneCountInString(s) > minTruncatable {
				runes := []rune(s)
				obj[k] = string(runes[:maxArgChars]) + suffix
				changed = true
			}
		}
		if !changed {
			return raw, false
		}
		encoded, err := json.Marshal(obj)
		if err != nil {
			return raw, false
		}
		return encoded, true
	}

	rawStr := string(raw)
	if utf8.RuneCountInString(rawStr) <= minTruncatable {
		return raw, false
	}
	runes := []rune(rawStr)
	encoded, err := json.Marshal(map[string]string{
		"_truncated": string(runes[:maxArgChars]) + suffix,
	})
	if err != nil {
		return raw, false
	}
	return encoded, true
}
