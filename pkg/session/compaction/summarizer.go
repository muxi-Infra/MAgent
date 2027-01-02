package compaction

import (
	"context"
	"errors"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"golang.org/x/sync/errgroup"
)

var (
	errMissingModels = errors.New("compaction: models registry is nil")
	errMissingModel  = errors.New("compaction: model is nil")
)

// StreamFunc 抽象单次同步模型调用，便于测试注入 Mock。
type StreamFunc func(ctx context.Context, model *ai.Model, req ai.RequestContext, opts ai.StreamOptions) (*ai.AssistantMessage, error)

// SummarizerOption 配置内置通用 Summarizer 的可选参数。
type SummarizerOption func(*defaultSummarizer)

// WithStreamFunc 覆盖默认的 *ai.Models.StreamSimple 调用。
func WithStreamFunc(fn StreamFunc) SummarizerOption {
	return func(s *defaultSummarizer) {
		if fn != nil {
			s.streamFn = fn
		}
	}
}

// WithThinkingLevel 设置摘要调用的推理深度。
func WithThinkingLevel(level ai.ThinkingLevel) SummarizerOption {
	return func(s *defaultSummarizer) {
		s.thinkingLevel = level
	}
}

// WithMaxTokens 设置摘要调用的最大输出 token。
func WithMaxTokens(maxTokens int) SummarizerOption {
	return func(s *defaultSummarizer) {
		s.maxTokens = maxTokens
	}
}

type defaultSummarizer struct {
	models        *ai.Models
	model         *ai.Model
	streamFn      StreamFunc
	thinkingLevel ai.ThinkingLevel
	maxTokens     int
}

// NewSummarizer 创建内置通用 Summarizer，支持主摘要、turnPrefix 摘要与 5-section 分支摘要。
func NewSummarizer(models *ai.Models, model *ai.Model, opts ...SummarizerOption) (Summarizer, error) {
	s := &defaultSummarizer{
		models: models,
		model:  model,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	if s.model == nil {
		return nil, errMissingModel
	}
	if s.streamFn == nil {
		if s.models == nil {
			return nil, errMissingModels
		}
		s.streamFn = func(ctx context.Context, mdl *ai.Model, req ai.RequestContext, streamOpts ai.StreamOptions) (*ai.AssistantMessage, error) {
			streamOpts.Ctx = ctx
			return s.models.StreamSimple(mdl, req, streamOpts).Result()
		}
	}
	return s, nil
}

// Summarize 根据 SummaryInput.Mode 生成对应模式的摘要。
func (s *defaultSummarizer) Summarize(ctx context.Context, in SummaryInput) (Summary, error) {
	if err := ctx.Err(); err != nil {
		return Summary{}, err
	}

	req := ai.RequestContext{
		System: ai.SystemState{
			Text: buildSystemPrompt(in.Mode),
		},
		Messages: buildSummaryMessages(in),
	}

	streamOpts := ai.StreamOptions{
		Ctx: ctx,
		Generation: ai.GenerationOptions{
			ThinkingLevel: s.thinkingLevel,
			MaxTokens:     s.maxTokens,
		},
	}

	msg, err := s.streamFn(ctx, s.model, req, streamOpts)
	if err != nil {
		return Summary{}, err
	}
	if msg == nil {
		return Summary{}, errors.New("compaction: summarizer returned nil assistant message")
	}

	usage := msg.Usage
	return Summary{
		Text:     extractAssistantText(msg),
		Usage:    &usage,
		Provider: s.model.Provider,
		ModelID:  s.model.ID,
	}, nil
}

// CompactWithSplit 在发生 Turn 切分时并发执行主摘要与 turnPrefix 摘要，并合并结果与用量。
func CompactWithSplit(ctx context.Context, s Summarizer, mainIn, prefixIn SummaryInput) (Summary, error) {
	if s == nil {
		return Summary{}, errors.New("compaction: summarizer is nil")
	}
	mainIn.Mode = SummaryModeCompaction
	prefixIn.Mode = SummaryModeTurnPrefix

	var mainSum, prefixSum Summary
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var err error
		mainSum, err = s.Summarize(gctx, mainIn)
		return err
	})
	g.Go(func() error {
		var err error
		prefixSum, err = s.Summarize(gctx, prefixIn)
		return err
	})
	if err := g.Wait(); err != nil {
		provider, modelID := mainSum.Provider, mainSum.ModelID
		if modelID == "" {
			provider, modelID = prefixSum.Provider, prefixSum.ModelID
		}
		return Summary{
			Usage:    mergeUsage(mainSum.Usage, prefixSum.Usage),
			Provider: provider,
			ModelID:  modelID,
		}, err
	}

	var parts []string
	if t := strings.TrimSpace(mainSum.Text); t != "" {
		parts = append(parts, t)
	}
	if t := strings.TrimSpace(prefixSum.Text); t != "" {
		parts = append(parts, "### Current Turn Prefix\n"+t)
	}

	provider, modelID := mainSum.Provider, mainSum.ModelID
	if modelID == "" {
		provider, modelID = prefixSum.Provider, prefixSum.ModelID
	}
	return Summary{
		Text:     strings.Join(parts, "\n\n"),
		Usage:    mergeUsage(mainSum.Usage, prefixSum.Usage),
		Provider: provider,
		ModelID:  modelID,
	}, nil
}

func buildSystemPrompt(mode SummaryMode) string {
	switch mode {
	case SummaryModeTurnPrefix:
		return "You are summarizing the early prefix of an ongoing assistant turn that was split during context compaction. Concisely capture the user intent, tool actions already taken, and partial findings so the remaining turn steps remain coherent."
	case SummaryModeBranch:
		return "You are summarizing an abandoned conversation branch before switching branches. Produce a structured summary with exactly these 5 sections:\n1. ## Goal\n2. ## Constraints & Preferences\n3. ## Progress\n4. ## Key Decisions & Context\n5. ## Next Steps"
	default:
		return "You are a context compaction summarizer. Summarize the conversation history accurately and concisely, preserving key facts, file paths, symbol names, decisions, constraints, and open tasks so work can continue seamlessly."
	}
}

func buildSummaryMessages(in SummaryInput) []ai.Message {
	msgs := make([]ai.Message, 0, len(in.Messages)+1)
	msgs = append(msgs, in.Messages...)

	var prompt strings.Builder
	switch in.Mode {
	case SummaryModeTurnPrefix:
		prompt.WriteString("Summarize the prefix of this turn concisely.")
	case SummaryModeBranch:
		prompt.WriteString("Summarize the conversation branch above using the 5 required sections.")
	default:
		if strings.TrimSpace(in.Previous) != "" {
			prompt.WriteString("Previous compaction summary:\n")
			prompt.WriteString(in.Previous)
			prompt.WriteString("\n\nUpdate and merge the previous summary with the new messages above.")
		} else {
			prompt.WriteString("Summarize the conversation above.")
		}
	}

	if instr := strings.TrimSpace(in.CustomInstructions); instr != "" {
		prompt.WriteString("\n\nAdditional instructions:\n")
		prompt.WriteString(instr)
	}

	msgs = append(msgs, ai.NewUserText(prompt.String()))
	return msgs
}

func extractAssistantText(msg *ai.AssistantMessage) string {
	var parts []string
	for _, c := range msg.Content {
		if tc, ok := c.(ai.TextContent); ok && tc.Text != "" {
			parts = append(parts, tc.Text)
		}
	}
	return strings.TrimSpace(strings.Join(parts, "\n"))
}

func mergeUsage(a, b *ai.Usage) *ai.Usage {
	if a == nil && b == nil {
		return nil
	}
	var out ai.Usage
	for _, u := range []*ai.Usage{a, b} {
		if u == nil {
			continue
		}
		out.Input += u.Input
		out.Output += u.Output
		out.CacheRead += u.CacheRead
		out.CacheWrite += u.CacheWrite
		out.Total += u.Total
		out.Cost.Input += u.Cost.Input
		out.Cost.Output += u.Cost.Output
		out.Cost.CacheRead += u.Cost.CacheRead
		out.Cost.CacheWrite += u.Cost.CacheWrite
		out.Cost.Total += u.Cost.Total
	}
	if out.Total == 0 && (out.Input > 0 || out.Output > 0) {
		out.Total = out.Input + out.Output
	}
	return &out
}
