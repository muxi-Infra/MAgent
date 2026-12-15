package session

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// Compact 手动压缩激活分支，不受自动压缩开关限制。
func (s *Session) Compact(ctx context.Context, opts CompactOptions) (CompactionResult, error) {
	if err := s.beginChange(ctx); err != nil {
		return CompactionResult{}, err
	}
	return s.compactManual(ctx, opts)
}

func (s *Session) compactManual(ctx context.Context, opts CompactOptions) (CompactionResult, error) {
	defer s.endChange()
	system, err := s.buildSystem(ctx)
	if err != nil {
		return CompactionResult{}, err
	}
	return s.compact(ctx, CompactionManual, system, opts.CustomInstructions)
}

// compactHistory 按转录顺序保留消息与条目的对应关系，便于将切点还原为条目 ID。
type compactHistory struct {
	messages []agent.AgentMessage
	entries  []store.Entry
	previous string
	tokens   int
}

func (s *Session) compactHistory() (compactHistory, error) {
	history, err := s.transcriptAt(s.leafID)
	if err != nil {
		return compactHistory{}, err
	}
	h := compactHistory{messages: history.Messages, tokens: history.TokensEstimate}
	path := activeEntries(s.entries, s.leafID)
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
		switch path[i].(type) {
		case *store.MessageEntry, *store.BranchSummaryEntry, *store.CustomMessageEntry:
			h.entries = append(h.entries, path[i])
			if i >= after {
				n := len(h.entries)
				if m, ok := standardMessage(h.messages[n-1]).(*ai.AssistantMessage); ok && validReply(m.StopReason) && m.Usage.Total > 0 {
					usageAt, used = n, m.Usage.Total
				}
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

func (s *Session) compact(ctx context.Context, reason CompactionReason, system ai.SystemState, instructions string) (result CompactionResult, err error) {
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	policy := s.opts.Compaction
	auto := reason == CompactionNextTurn || reason == CompactionThreshold
	if auto && (policy.Disabled || s.model == nil || s.model.ContextWindow <= 0) {
		return result, nil
	}
	h, err := s.compactHistory()
	if err != nil {
		s.emit(ctx, CompactionStart{Reason: reason})
		s.emit(ctx, CompactionEnd{Reason: reason, Error: err.Error()})
		return result, err
	}
	if auto && !compaction.ShouldCompact(h.tokens, s.model.ContextWindow, policy.ReserveTokens) {
		return result, nil
	}
	cut, split := h.cut(policy.KeepRecentTokens)
	if cut <= 0 && reason == CompactionOverflow {
		// 已经溢出时优先保住最近的输入，避免原样重发超限请求。
		cut, split = h.cut(1)
	}
	if cut <= 0 && auto {
		return result, nil
	}
	result.TokensBefore = h.tokens
	s.emit(ctx, CompactionStart{Reason: reason, TokensBefore: h.tokens})
	defer func() {
		end := CompactionEnd{Reason: reason, TokensBefore: h.tokens, TokensAfter: result.TokensAfter}
		if err != nil {
			end.Error = err.Error()
		}
		s.emit(ctx, end)
	}()
	if cut <= 0 {
		return result, fmt.Errorf("%w: no history to compact", ErrInvalidState)
	}
	if ctx.Err() != nil {
		return result, ctx.Err()
	}
	input := compaction.SummaryInput{Previous: h.previous, TokensBefore: h.tokens, CustomInstructions: instructions}
	main := h.messages[:cut]
	var prefix []agent.AgentMessage
	if split {
		for i := cut - 1; i >= 0; i-- {
			if _, ok := standardMessage(main[i]).(*ai.UserMessage); ok {
				prefix, main = main[i:], main[:i]
				break
			}
		}
	}
	input.Messages = s.roles.convertToLlm(main)
	// 切在首轮时只需生成前缀摘要，避免请求空的主摘要。
	if len(prefix) > 0 && len(input.Messages) == 0 && input.Previous == "" {
		input.Mode = compaction.SummaryModeTurnPrefix
		input.Messages = s.roles.convertToLlm(prefix)
		prefix = nil
	}
	summary, details, err := s.summarize(ctx, input, prefix)
	if err != nil {
		return result, err
	}
	entry := &store.CompactionEntry{
		Summary: summary.Text, FirstKeptEntryID: h.entries[cut].Base().ID,
		TokensBefore: h.tokens, System: system, Usage: summary.Usage.Clone(), Details: details,
	}
	if err := s.appendEntry(ctx, entry); err != nil {
		return result, err
	}
	result.EntryID, result.Summary, result.FirstKeptEntryID = entry.ID, entry.Summary, entry.FirstKeptEntryID
	result.TokensAfter = compaction.EstimateContextTokens(h.messages[cut:]) + ai.EstimateTokens([]ai.Message{ai.NewUserText(summary.Text)})
	result.Usage, result.Details = summary.Usage.Clone(), summary.Details
	return result, nil
}

func (s *Session) summarize(ctx context.Context, input compaction.SummaryInput, prefix []agent.AgentMessage) (compaction.Summary, json.RawMessage, error) {
	summarizer := s.opts.Summarizer
	if summarizer == nil {
		opts := []compaction.SummarizerOption{
			compaction.WithThinkingLevel(s.thinkingLevel),
			compaction.WithStreamFunc(s.summarizerStreamFunc()),
		}
		if input.Mode == compaction.SummaryModeBranch {
			opts = append(opts, compaction.WithMaxTokens(2048))
		}
		var err error
		summarizer, err = compaction.NewSummarizer(s.opts.Models, cloneModel(s.model), opts...)
		if err != nil {
			return compaction.Summary{}, nil, err
		}
	}
	summarizer = checkedSummarizer{summarizer}
	var summary compaction.Summary
	var err error
	if len(prefix) > 0 {
		turn := compaction.SummaryInput{
			Messages: s.roles.convertToLlm(prefix), TokensBefore: input.TokensBefore,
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
func (s *Session) summarizerStreamFunc() compaction.StreamFunc {
	return func(ctx context.Context, mdl *ai.Model, rc ai.RequestContext, opts ai.StreamOptions) (*ai.AssistantMessage, error) {
		opts.Ctx = ctx
		if opts.SessionID == "" {
			opts.SessionID = s.header.ID
		}
		if opts.Env == nil {
			opts.Env = maps.Clone(s.opts.ProviderEnv)
		}
		if opts.APIKey == "" {
			key, err := s.resolveAPIKey(ctx, mdl)
			if err != nil {
				return nil, err
			}
			opts.APIKey = key
		}
		if opts.MaxTransportRetries == nil && s.opts.StreamDefaults.MaxTransportRetries != nil {
			v := *s.opts.StreamDefaults.MaxTransportRetries
			opts.MaxTransportRetries = &v
		}
		return s.opts.Models.StreamSimple(mdl, rc, opts).Result()
	}
}

// resolveAPIKey 优先级：GetAPIKey > StreamDefaults.APIKey（同 Provider/BaseURL）> ProviderEnv（交由 Provider 解析）。
func (s *Session) resolveAPIKey(ctx context.Context, mdl *ai.Model) (string, error) {
	if s.opts.GetAPIKey != nil && mdl != nil {
		key, err := s.opts.GetAPIKey(ctx, mdl.Provider)
		if err != nil {
			return "", err
		}
		if key != "" {
			return key, nil
		}
	}
	if mdl != nil && s.opts.Model != nil &&
		mdl.Provider == s.opts.Model.Provider && mdl.BaseURL == s.opts.Model.BaseURL {
		return s.opts.StreamDefaults.APIKey, nil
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
