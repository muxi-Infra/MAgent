package session

import (
	"context"

	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// Rewind 切换到指定条目，原分支仍可从 Tree 和 Entries 读取。
func (s *Session) Rewind(ctx context.Context, target store.EntryID, opts RewindOptions) error {
	endChange, err := s.life.TryBeginChange(ctx)
	if err != nil {
		return err
	}
	defer endChange()
	if target == "" {
		return ErrNoEntry
	}
	if target == s.history.LeafID() {
		return nil
	}
	state, err := s.history.BranchState(target)
	if err != nil {
		return err
	}
	var branch *store.BranchSummaryEntry
	if opts.SummarizeBranch {
		branch, err = s.branchSummary(ctx, target, opts.CustomInstructions)
		if err != nil {
			return err
		}
	}
	if err := s.history.CommitRewind(ctx, target, branch, state); err != nil {
		return err
	}
	s.events.SetErrorMessage("")
	leaf := s.history.LeafID()
	s.emit(ctx, LeafChanged{LeafID: leaf})
	return nil
}

func (s *Session) branchSummary(ctx context.Context, target store.EntryID, instructions string) (*store.BranchSummaryEntry, error) {
	messages, tokens, leaf, err := s.history.AbandonedBranchMessages(target)
	if err != nil {
		return nil, err
	}
	if len(messages) == 0 {
		return nil, nil
	}
	summary, details, err := s.compactor.Summarize(ctx, compaction.SummaryInput{
		Mode: compaction.SummaryModeBranch, Messages: messages,
		TokensBefore: tokens, CustomInstructions: instructions,
	}, nil)
	if err != nil {
		return nil, err
	}
	return &store.BranchSummaryEntry{BaseEntry: newBase(target), FromID: leaf, Summary: summary.Text, Usage: summary.Usage.Clone(), Details: details}, nil
}
