package session

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
)

type panicSummarizer struct{}

func (panicSummarizer) Summarize(context.Context, compaction.SummaryInput) (compaction.Summary, error) {
	panic("boom")
}

func TestCompactor_EmptyHistoryAndAutoSkip(t *testing.T) {
	ctx := t.Context()
	st, models, m1, _ := newTestHistoryDeps(t)
	hs := newHistoryStore(st, models, m1, ai.ThinkingOff, nil, nil)
	if err := hs.Restore(ctx); err != nil {
		t.Fatal(err)
	}
	ev := newEventDispatcher(nil)
	defer ev.Close()

	c := newCompactor(Options{
		Models: models,
		Model:  m1,
		Compaction: &CompactionPolicy{
			ReserveTokens:    512,
			KeepRecentTokens: 128,
		},
	}, hs, ev)

	// 手动压缩空历史应返回 ErrInvalidState。
	if _, err := c.Compact(ctx, CompactionManual, ai.SystemState{}, ""); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("Compact(empty) = %v, want ErrInvalidState", err)
	}

	// 自动压缩在 token 未超阈值时直接跳过（nil error, empty EntryID）。
	res, err := c.Compact(ctx, CompactionThreshold, ai.SystemState{}, "")
	if err != nil || res.EntryID != "" {
		t.Fatalf("Compact(threshold empty) = %+v, %v", res, err)
	}

	// 摘要器 panic 应被 checkedSummarizer 捕获为 error。
	c.opts.Summarizer = panicSummarizer{}
	_, _, err = c.Summarize(ctx, compaction.SummaryInput{Messages: []ai.Message{ai.NewUserText("hi")}}, nil)
	if err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Fatalf("Summarize panic error = %v, want panicked error", err)
	}
}
