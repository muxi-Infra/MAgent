package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/transcript"
)

// compactor 封装自动/手动压缩控制与摘要器调用，不直接持有可变会话状态。
type compactor struct {
	opts    Options
	history *historyStore
	events  *eventDispatcher
}

func newCompactor(opts Options, history *historyStore, events *eventDispatcher) *compactor {
	return &compactor{opts: opts, history: history, events: events}
}

// Compact 手动压缩激活分支，不受自动压缩开关限制。
func (s *Session) Compact(ctx context.Context, opts CompactOptions) (CompactionResult, error) {
	endChange, err := s.life.TryBeginChange(ctx)
	if err != nil {
		return CompactionResult{}, err
	}
	return s.compactManual(ctx, opts, endChange)
}

func (s *Session) compactManual(ctx context.Context, opts CompactOptions, endChange func()) (CompactionResult, error) {
	defer endChange()
	system, err := s.buildSystem(ctx)
	if err != nil {
		return CompactionResult{}, err
	}
	return s.compactor.Compact(ctx, CompactionManual, system, opts.CustomInstructions)
}

func (s *Session) startCompactAsync(opts CompactOptions, endChange func()) {
	go func() {
		if _, err := s.compactManual(context.Background(), opts, endChange); err != nil {
			slog.Warn("session: extension compaction request failed", "error", err)
		}
	}()
}

// compactHistory 按转录顺序保留消息与条目的对应关系，便于将切点还原为条目 ID。
type compactHistory struct {
	messages []agent.AgentMessage
	entries  []store.Entry
	previous string
	tokens   int
}

func (c *compactor) compactHistory() (compactHistory, error) {
	path, leaf := c.history.ActiveEntriesPath()
	history, err := c.history.TranscriptAt(leaf)
	if err != nil {
		return compactHistory{}, err
	}
	h := compactHistory{messages: history.Messages, tokens: history.TokensEstimate}
	// 上次保留的消息位于压缩条目之前，增量摘要也必须覆盖它们。
	start, after := 0, 0
	for i := len(path) - 1; i >= 0; i-- {
		if entry, ok := path[i].(*store.CompactionEntry); ok {
			h.previous = entry.Summary
			h.messages = h.messages[1:]
			after = i + 1
			start = after
			if entry.FirstKeptEntryID != "" {
				start = slices.IndexFunc(path, func(e store.Entry) bool { return e.Base().ID == entry.FirstKeptEntryID })
			}
			break
		}
	}
	// 压缩前的 Usage 包含已经被摘要替代的历史，只采用压缩后最新的有效用量。
	usageAt, used := 0, 0
	for i := start; i < len(path); i++ {
		if !transcript.CanProject(path[i]) {
			continue
		}
		h.entries = append(h.entries, path[i])
		if i >= after {
			n := len(h.entries)
			if m, ok := standardMessage(h.messages[n-1]).(*ai.AssistantMessage); ok && validReply(m.StopReason) && m.Usage.Total > 0 {
				usageAt, used = n, m.Usage.Total
			}
		}
	}
	if used > 0 {
		h.tokens = used + compaction.EstimateContextTokens(h.messages[usageAt:])
	}
	return h, nil
}

func (h compactHistory) cut(keep int) (int, bool) {
	ids := make([]store.EntryID, 0, len(h.entries))
	for i, e := range h.entries {
		// 只允许在用户消息或完整助手消息处切分，工具结果仅参与保留预算。
		switch m := standardMessage(h.messages[i]).(type) {
		case *ai.UserMessage, *ai.ToolResultMessage:
		case *ai.AssistantMessage:
			if m.StopReason != ai.StopReasonStop && m.StopReason != ai.StopReasonToolUse {
				continue
			}
		default:
			continue
		}
		ids = append(ids, e.Base().ID)
	}
	id, split := compaction.FindCutPoint(h.entries, ids, keep)
	return slices.IndexFunc(h.entries, func(e store.Entry) bool { return e.Base().ID == id }), split
}

func (c *compactor) Compact(ctx context.Context, reason CompactionReason, system ai.SystemState, instructions string) (result CompactionResult, err error) {
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	model := c.history.Model()
	policy := c.opts.Compaction
	auto := reason == CompactionNextTurn || reason == CompactionThreshold
	if auto && (policy.Disabled || model == nil || model.ContextWindow <= 0) {
		return result, nil
	}
	h, err := c.compactHistory()
	if err != nil {
		c.events.Emit(ctx, CompactionStart{Reason: reason})
		c.events.Emit(ctx, CompactionEnd{Reason: reason, Error: err.Error()})
		return result, err
	}
	// CompactionNextTurn 且未进入 L2 摘要时，事件留给 prepareNextTurn 统一发射；
	// 若确定进入 L2 摘要，则在 CompactionStart 前发射本次摘要前裁剪事件。
	prunedMsgs, prunedStats := pruneContext(h.messages, model, policy.ReserveTokens, c.opts.Context)
	hasPruned := prunedStats.PrunedToolResults > 0 || prunedStats.PrunedToolCalls > 0
	effectiveTokens := h.tokens
	if hasPruned {
		if saved := prunedStats.TokensBefore - prunedStats.TokensAfter; saved > 0 {
			effectiveTokens = max(h.tokens-saved, 0)
		}
	}
	if auto && !compaction.ShouldCompact(effectiveTokens, model.ContextWindow, policy.ReserveTokens) {
		if reason != CompactionNextTurn && hasPruned {
			c.events.Emit(ctx, prunedStats)
		}
		return result, nil
	}
	cut, split := h.cut(policy.KeepRecentTokens)
	if cut <= 0 && reason == CompactionOverflow {
		// 已经溢出时优先保住最近的输入，避免原样重发超限请求。
		cut, split = h.cut(1)
	}
	if cut <= 0 && auto {
		if reason != CompactionNextTurn && hasPruned {
			c.events.Emit(ctx, prunedStats)
		}
		return result, nil
	}
	if hasPruned {
		c.events.Emit(ctx, prunedStats)
	}
	result.TokensBefore = effectiveTokens
	c.events.Emit(ctx, CompactionStart{Reason: reason, TokensBefore: effectiveTokens})
	var summaryProvider ai.ProviderID
	var summaryModelID ai.ModelID
	defer func() {
		end := CompactionEnd{
			Reason:       reason,
			TokensBefore: effectiveTokens,
			TokensAfter:  result.TokensAfter,
			Usage:        result.Usage.Clone(),
			Provider:     summaryProvider,
			ModelID:      summaryModelID,
		}
		if err != nil {
			end.Error = err.Error()
		}
		c.events.Emit(ctx, end)
	}()
	if cut <= 0 {
		return result, fmt.Errorf("%w: no history to compact", ErrInvalidState)
	}
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	input := compaction.SummaryInput{Previous: h.previous, TokensBefore: effectiveTokens, CustomInstructions: instructions}
	main := prunedMsgs[:cut]
	var prefix []agent.AgentMessage
	if split {
		for i := cut - 1; i >= 0; i-- {
			if _, ok := standardMessage(main[i]).(*ai.UserMessage); ok {
				prefix, main = main[i:], main[:i]
				break
			}
		}
	}
	input.Messages = c.history.ConvertToLLM(main)
	// 切在首轮时只需生成前缀摘要，避免请求空的主摘要。
	if len(prefix) > 0 && len(input.Messages) == 0 && input.Previous == "" {
		input.Mode = compaction.SummaryModeTurnPrefix
		input.Messages = c.history.ConvertToLLM(prefix)
		prefix = nil
	}
	summary, details, err := c.Summarize(ctx, input, prefix)
	result.Usage = summary.Usage.Clone()
	summaryProvider, summaryModelID = summary.Provider, summary.ModelID
	if summaryModelID == "" && c.opts.Summarizer == nil && model != nil && (err == nil || summary.Usage != nil) {
		summaryProvider, summaryModelID = model.Provider, model.ID
	}
	if err != nil {
		return result, err
	}
	entry := &store.CompactionEntry{
		Summary: summary.Text, FirstKeptEntryID: h.entries[cut].Base().ID,
		TokensBefore: h.tokens, System: system, Usage: summary.Usage.Clone(), Details: details,
	}
	if err := c.history.AppendEntry(ctx, entry); err != nil {
		return result, err
	}
	result.EntryID, result.Summary, result.FirstKeptEntryID = entry.ID, entry.Summary, entry.FirstKeptEntryID
	result.TokensAfter = compaction.EstimateContextTokens(prunedMsgs[cut:]) + ai.EstimateTokens([]ai.Message{ai.NewUserText(summary.Text)})
	result.Details = summary.Details
	return result, nil
}

func (c *compactor) Summarize(ctx context.Context, input compaction.SummaryInput, prefix []agent.AgentMessage) (compaction.Summary, json.RawMessage, error) {
	summarizer := c.opts.Summarizer
	if summarizer == nil {
		opts := []compaction.SummarizerOption{
			compaction.WithThinkingLevel(c.history.ThinkingLevel()),
			compaction.WithStreamFunc(c.summarizerStreamFunc()),
		}
		if input.Mode == compaction.SummaryModeBranch {
			opts = append(opts, compaction.WithMaxTokens(2048))
		}
		var err error
		summarizer, err = compaction.NewSummarizer(c.opts.Models, c.history.Model(), opts...)
		if err != nil {
			return compaction.Summary{}, nil, err
		}
	}
	summarizer = checkedSummarizer{summarizer}
	var summary compaction.Summary
	var err error
	if len(prefix) > 0 {
		turn := compaction.SummaryInput{
			Messages: c.history.ConvertToLLM(prefix), TokensBefore: input.TokensBefore,
			CustomInstructions: input.CustomInstructions,
		}
		summary, err = compaction.CompactWithSplit(ctx, summarizer, input, turn)
	} else {
		summary, err = summarizer.Summarize(ctx, input)
	}
	if err != nil {
		return summary, nil, err
	}
	if ctx.Err() != nil {
		return summary, nil, ctx.Err()
	}
	var details json.RawMessage
	if summary.Details != nil {
		details, err = json.Marshal(summary.Details)
	}
	return summary, details, err
}

// summarizerStreamFunc 复用 Session 凭证与 ProviderEnv 解析规则，避免摘要调用丢失鉴权配置。
func (c *compactor) summarizerStreamFunc() compaction.StreamFunc {
	return func(ctx context.Context, mdl *ai.Model, rc ai.RequestContext, opts ai.StreamOptions) (*ai.AssistantMessage, error) {
		opts.Ctx = ctx
		if opts.SessionID == "" {
			opts.SessionID = c.history.SessionID()
		}
		if opts.Cache.Retention == "" && c.opts.StreamDefaults.Cache.Retention == ai.CacheRetentionNone {
			opts.Cache.Retention = ai.CacheRetentionNone
		}
		if opts.Transport.Env == nil {
			opts.Transport.Env = maps.Clone(c.opts.ProviderEnv)
		}
		if opts.APIKey == "" {
			key, err := c.resolveAPIKey(ctx, mdl)
			if err != nil {
				return nil, err
			}
			opts.APIKey = key
		}
		if opts.Transport.MaxTransportRetries == nil && c.opts.StreamDefaults.Transport.MaxTransportRetries != nil {
			v := *c.opts.StreamDefaults.Transport.MaxTransportRetries
			opts.Transport.MaxTransportRetries = &v
		}
		return c.opts.Models.StreamSimple(mdl, rc, opts).Result()
	}
}

// resolveAPIKey 优先级：GetAPIKey > StreamDefaults.APIKey（同 Provider/BaseURL）> ProviderEnv（交由 Provider 解析）。
func (c *compactor) resolveAPIKey(ctx context.Context, mdl *ai.Model) (string, error) {
	if c.opts.GetAPIKey != nil && mdl != nil {
		key, err := c.opts.GetAPIKey(ctx, mdl.Provider)
		if err != nil {
			return "", err
		}
		if key != "" {
			return key, nil
		}
	}
	if mdl != nil && c.opts.Model != nil &&
		mdl.Provider == c.opts.Model.Provider && mdl.BaseURL == c.opts.Model.BaseURL {
		return c.opts.StreamDefaults.APIKey, nil
	}
	return "", nil
}

// 切分 Turn 时两个摘要在不同协程生成。任一回调失败都不能把不完整摘要写入历史。
type checkedSummarizer struct{ compaction.Summarizer }

func (s checkedSummarizer) Summarize(ctx context.Context, in compaction.SummaryInput) (summary compaction.Summary, err error) {
	defer func() {
		if v := recover(); v != nil {
			err = fmt.Errorf("session: summarizer panicked (%T)", v)
		}
	}()
	if ctx.Err() != nil {
		return summary, ctx.Err()
	}
	summary, err = s.Summarizer.Summarize(ctx, in)
	if err == nil && strings.TrimSpace(summary.Text) == "" {
		err = errors.New("session: empty summary")
	}
	return summary, err
}
