package session

import (
	"context"
	"slices"

	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// Rewind 切换到指定条目，原分支仍可从 Tree 和 Entries 读取。
func (s *Session) Rewind(ctx context.Context, target store.EntryID, opts RewindOptions) error {
	if err := s.beginChange(ctx); err != nil {
		return err
	}
	defer s.endChange()
	if target == "" {
		return ErrNoEntry
	}
	if target == s.leafID {
		return nil
	}
	state, err := s.branchState(target)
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
	// Append 本身推进叶节点。先生成摘要，避免生成或写入失败时改变原分支。
	if branch != nil {
		if err := s.opts.Store.Append(ctx, branch); err != nil {
			return err
		}
		target = branch.ID
	} else if err := s.opts.Store.SetLeaf(ctx, target); err != nil {
		return err
	}
	s.mu.Lock()
	if branch != nil {
		s.entries = append(s.entries, branch)
	}
	s.leafID = target
	s.applyBranch(state)
	s.mu.Unlock()
	s.emit(ctx, LeafChanged{LeafID: target})
	return nil
}

func (s *Session) branchSummary(ctx context.Context, target store.EntryID, instructions string) (*store.BranchSummaryEntry, error) {
	byID := make(map[store.EntryID]store.Entry, len(s.entries))
	for _, e := range s.entries {
		byID[e.Base().ID] = e
	}
	common := compaction.LowestCommonAncestor(byID, s.leafID, target)
	// 压缩摘要可能混入公共祖先的内容。仅在副本中串联被放弃分支的原始消息。
	var path []store.Entry
	for id := s.leafID; id != common; id = byID[id].Base().ParentID {
		path = append(path, byID[id])
	}
	slices.Reverse(path)
	history, err := s.replayMessages(path)
	if err != nil {
		return nil, err
	}
	messages := s.roles.convertToLlm(history.Messages)
	if len(messages) == 0 {
		return nil, nil
	}
	summary, details, err := s.summarize(ctx, compaction.SummaryInput{
		Mode: compaction.SummaryModeBranch, Messages: messages,
		TokensBefore: history.TokensEstimate, CustomInstructions: instructions,
	}, nil)
	if err != nil {
		return nil, err
	}
	return &store.BranchSummaryEntry{BaseEntry: newBase(target), FromID: s.leafID, Summary: summary.Text, Usage: summary.Usage.Clone(), Details: details}, nil
}
