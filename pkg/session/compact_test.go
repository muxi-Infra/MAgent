package session

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type summaryFunc func(context.Context, compaction.SummaryInput) (compaction.Summary, error)

func (f summaryFunc) Summarize(ctx context.Context, in compaction.SummaryInput) (compaction.Summary, error) {
	return f(ctx, in)
}

func addTurn(t *testing.T, s *Session, question, answer string) {
	t.Helper()
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply(answer))}, agent.AgentEnd{})
	}
	if err := runPrompt(t, s, question); err != nil {
		t.Fatal(err)
	}
}

func TestCompactAndReopen(t *testing.T) {
	ctx := t.Context()
	opts, path := sessionOptions(t)
	opts.Compaction = &CompactionPolicy{Disabled: true, KeepRecentTokens: ai.EstimateTokens([]ai.Message{reply("ok")}) + 1}
	opts.SystemPromptBuilder = StaticSystemPrompt("locked")
	var previous []string
	opts.Summarizer = summaryFunc(func(_ context.Context, in compaction.SummaryInput) (compaction.Summary, error) {
		previous = append(previous, in.Previous)
		if len(in.Messages) != 2 || in.CustomInstructions != "manual" {
			t.Error(in)
		}
		return compaction.Summary{Text: "summary", Details: map[string]int{"count": 1}, Usage: &ai.Usage{Total: 7}}, nil
	})
	s := openSession(t, opts)
	addTurn(t, s, "first", "ok")
	for _, text := range []string{"second", "third"} {
		addTurn(t, s, text, "ok")
		before, _ := s.ActivePath(ctx)
		res, err := s.Compact(ctx, CompactOptions{CustomInstructions: "manual"})
		if err != nil || res.FirstKeptEntryID != before.Items[len(before.Items)-2].Base().ID || res.EntryID != s.State().LeafID || res.TokensAfter == 0 {
			t.Fatal(res, err)
		}
		res.Usage.Total = 0
	}
	if !slices.Equal(previous, []string{"", "summary"}) {
		t.Fatal(previous)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	st, err := jsonl.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	opts.Store = st
	reopened := openSession(t, opts)
	history, err := reopened.history.TranscriptAt(reopened.State().LeafID)
	if err != nil || len(history.Messages) != 3 || history.System.Text != "locked" || history.Messages[0].(CompactionSummaryMessage).Summary != "summary" || standardMessage(history.Messages[1]).(*ai.UserMessage).Content[0].(ai.TextContent).Text != "third" {
		t.Fatal(history, err)
	}
	entries, _ := reopened.ActivePath(ctx)
	entry := entries.Items[len(entries.Items)-1].(*store.CompactionEntry)
	if entry.Usage.Total != 7 || len(entry.Details) == 0 {
		t.Fatal(entry)
	}
	if _, err := reopened.Continue(ctx); !errors.Is(err, ErrInvalidState) {
		t.Fatal("压缩后仍以 stop 结束，不应再次请求模型", err)
	}
}

func TestSplitCompaction(t *testing.T) {
	opts, _ := sessionOptions(t)
	opts.Compaction = &CompactionPolicy{KeepRecentTokens: 1}
	opts.Summarizer = summaryFunc(func(_ context.Context, in compaction.SummaryInput) (compaction.Summary, error) {
		if in.Mode == compaction.SummaryModeTurnPrefix {
			if len(in.Messages) != 1 || in.Messages[0].(*ai.UserMessage).Content[0].(ai.TextContent).Text != "second" {
				t.Error(in)
			}
			return compaction.Summary{Text: "prefix", Usage: &ai.Usage{Total: 2}}, nil
		}
		if len(in.Messages) != 2 {
			t.Error(in)
		}
		return compaction.Summary{Text: "main", Usage: &ai.Usage{Total: 1}}, nil
	})
	s := openSession(t, opts)
	addTurn(t, s, "first", "ok")
	addTurn(t, s, "second", "ok")
	leaf := s.State().LeafID
	res, err := s.Compact(t.Context(), CompactOptions{})
	if err != nil || res.FirstKeptEntryID != leaf || !strings.Contains(res.Summary, "prefix") || !strings.Contains(res.Summary, "main") || res.Usage.Total != 3 {
		t.Fatal(res, err)
	}
}

func TestCompactSingleTurn(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		opts, _ := sessionOptions(t)
		opts.Compaction = &CompactionPolicy{KeepRecentTokens: 1}
		opts.Extensions = []Extension{func(r Registrar) {
			r.OnEvent(func(ec ExtensionContext, ev Event) {
				if ev.Type() == EventAgentSettled {
					ec.RequestCompact("prefix")
				}
			})
		}}
		opts.Summarizer = summaryFunc(func(_ context.Context, in compaction.SummaryInput) (compaction.Summary, error) {
			if in.Mode != compaction.SummaryModeTurnPrefix || len(in.Messages) != 1 || in.CustomInstructions != "prefix" {
				t.Error(in)
			}
			return compaction.Summary{Text: "prefix"}, nil
		})
		s := openSession(t, opts)
		addTurn(t, s, "first", "ok")
		synctest.Wait()
		path, err := s.ActivePath(t.Context())
		if err != nil || len(path.Items) != 3 || path.Items[2].Type() != store.EntryTypeCompaction {
			t.Fatal("结算回调请求的压缩未落盘", path, err)
		}
	})
}

func TestCompactPromptFailure(t *testing.T) {
	opts, _ := sessionOptions(t)
	opts.Compaction = &CompactionPolicy{KeepRecentTokens: 1}
	fail := false
	opts.SystemPromptBuilder = promptBuilder(func(SystemPromptState) (SystemPrompt, error) {
		if fail {
			panic("builder failed")
		}
		return SystemPrompt{}, nil
	})
	s := openSession(t, opts)
	addTurn(t, s, "first", "ok")
	leaf := s.State().LeafID
	fail = true
	if _, err := s.Compact(t.Context(), CompactOptions{}); err == nil || !s.extCtx.IsIdle() || s.State().LeafID != leaf {
		t.Fatal("构建失败后应返回错误并释放会话", err)
	}
}

func TestAutomaticCompaction(t *testing.T) {
	for _, reason := range []CompactionReason{CompactionThreshold, CompactionNextTurn, CompactionManual} {
		t.Run(string(reason), func(t *testing.T) {
			opts, _ := sessionOptions(t)
			opts.Model.ContextWindow = 1000
			opts.Compaction = &CompactionPolicy{ReserveTokens: 100, KeepRecentTokens: ai.EstimateTokens([]ai.Message{reply("ok")}) + 1}
			opts.SystemPromptBuilder = StaticSystemPrompt("locked")
			opts.Summarizer = summaryFunc(func(_ context.Context, in compaction.SummaryInput) (compaction.Summary, error) {
				if reason == CompactionThreshold {
					return compaction.Summary{}, errors.New("failed")
				}
				if reason == CompactionManual && in.CustomInstructions != "requested" {
					t.Error(in)
				}
				return compaction.Summary{Text: "summary"}, nil
			})
			s := openSession(t, opts)
			addTurn(t, s, "first", "ok")
			var ends []CompactionEnd
			s.Subscribe(func(_ context.Context, event Event) {
				if e, ok := event.(CompactionEnd); ok {
					ends = append(ends, e)
				}
			})
			s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
				msg := reply("ok")
				msg.Usage.Total = 920
				if _, err := playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(msg)}); err != nil {
					return agent.RunResult{}, err
				}
				switch reason {
				case CompactionManual:
					s.extCtx.RequestCompact("requested")
				case CompactionNextTurn:
					next, err := req.PrepareNextTurn(ctx, agent.TurnSnapshot{Message: msg, ToolResults: []ToolResult{{}}})
					if err != nil || next.Context == nil || next.Context.System.Text != "locked" || len(next.Context.Messages) != 3 {
						t.Error(next, err)
					}
				}
				return playEvents(ctx, req, agent.AgentEnd{})
			}
			if err := runPrompt(t, s, "second"); err != nil {
				t.Fatal(err)
			}
			if len(ends) != 1 || ends[0].Reason != reason || ends[0].TokensBefore != 920 {
				t.Fatal(ends)
			}
			path, _ := s.ActivePath(t.Context())
			if reason == CompactionThreshold {
				if ends[0].Error == "" || len(path.Items) != 4 {
					t.Fatal(ends, path)
				}
			} else if ends[0].Error != "" || len(path.Items) != 5 {
				t.Fatal(ends, path)
			}
		})
	}
}

func TestRequestedCompactionKeepsFollowUp(t *testing.T) {
	opts, _ := sessionOptions(t)
	s := openSession(t, opts)
	var events []EventType
	s.Subscribe(func(_ context.Context, event Event) {
		switch e := event.(type) {
		case CompactionEnd:
			if e.Reason != CompactionManual || e.Error == "" {
				t.Error(e)
			}
		case AgentSettled:
			if e.Err != nil {
				t.Error(e.Err)
			}
		default:
			return
		}
		events = append(events, event.Type())
	})
	calls := 0
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		calls++
		if calls == 1 {
			s.extCtx.RequestCompact("short history")
			if err := s.extCtx.SendFollowUp("later"); err != nil {
				t.Error(err)
			}
		}
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.AgentEnd{})
	}
	if err := runPrompt(t, s, "first"); err != nil || calls != 2 || !slices.Equal(events, []EventType{EventCompactionEnd, EventAgentSettled}) {
		t.Fatal(err, calls, events)
	}
}

func TestRewindAndBranchSummary(t *testing.T) {
	ctx := t.Context()
	opts, path := sessionOptions(t)
	opts.Models = ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{catalog{}}})
	cause := errors.New("branch failed")
	fail := true
	opts.Summarizer = summaryFunc(func(_ context.Context, in compaction.SummaryInput) (compaction.Summary, error) {
		if in.Mode != compaction.SummaryModeBranch || len(in.Messages) != 2 || in.CustomInstructions != "remember" {
			t.Error(in)
		}
		if fail {
			return compaction.Summary{}, cause
		}
		return compaction.Summary{Text: "branch"}, nil
	})
	s := openSession(t, opts)
	addTurn(t, s, "base", "ok")
	root := s.State().LeafID
	if err := s.SetModel(ctx, catalog{}.ChatModels()[0]); err != nil {
		t.Fatal(err)
	}
	if err := s.SetThinkingLevel(ctx, ai.ThinkingHigh); err != nil {
		t.Fatal(err)
	}
	addTurn(t, s, "alternative", "ok")
	old := s.State().LeafID
	options := RewindOptions{SummarizeBranch: true, CustomInstructions: "remember"}
	if err := s.Rewind(ctx, root, options); !errors.Is(err, cause) || s.State().LeafID != old {
		t.Fatal(err, s.State())
	}
	if leaf, _, err := opts.Store.Leaf(ctx); err != nil || leaf != old {
		t.Fatal(leaf, err)
	}
	fail = false
	var changed store.EntryID
	s.Subscribe(func(_ context.Context, event Event) {
		if e, ok := event.(LeafChanged); ok {
			changed = e.LeafID
		}
	})
	if err := s.Rewind(ctx, root, options); err != nil {
		t.Fatal(err)
	}
	state := s.State()
	if state.Model.ID != "test" || state.ThinkingLevel != ai.ThinkingOff || changed != state.LeafID {
		t.Fatal(state, changed)
	}
	active, err := s.ActivePath(ctx)
	if err != nil || len(active.Items) != 3 {
		t.Fatal(active, err)
	}
	summary := active.Items[2].(*store.BranchSummaryEntry)
	if summary.FromID != old || summary.ParentID != root || summary.Summary != "branch" {
		t.Fatal(summary)
	}
	if err := s.Rewind(ctx, old, RewindOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	st, err := jsonl.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	opts.Store = st
	restored := openSession(t, opts)
	state = restored.State()
	if state.LeafID != old || state.Model.ID != "new" || state.ThinkingLevel != ai.ThinkingHigh {
		t.Fatal(state)
	}
	if all, err := restored.Entries(ctx, ""); err != nil || len(all.Items) != 7 {
		t.Fatal(all, err)
	}
}

func TestRewindAcrossCompaction(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	opts.Compaction = &CompactionPolicy{KeepRecentTokens: ai.EstimateTokens([]ai.Message{reply("ok")}) + 1}
	var questions []string
	opts.Summarizer = summaryFunc(func(_ context.Context, in compaction.SummaryInput) (compaction.Summary, error) {
		if in.Mode == compaction.SummaryModeBranch {
			for _, m := range in.Messages {
				if u, ok := m.(*ai.UserMessage); ok {
					questions = append(questions, u.Content[0].(ai.TextContent).Text)
				}
			}
		}
		return compaction.Summary{Text: "summary"}, nil
	})
	s := openSession(t, opts)
	addTurn(t, s, "shared", "ok")
	common := s.State().LeafID
	addTurn(t, s, "earlier", "ok")
	addTurn(t, s, "latest", "ok")
	if _, err := s.Compact(ctx, CompactOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := s.Rewind(ctx, common, RewindOptions{SummarizeBranch: true}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(questions, []string{"earlier", "latest"}) {
		t.Fatal(questions)
	}
}

func TestCompactionEnd_EmitsUsageAndModel(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	opts.Compaction = &CompactionPolicy{KeepRecentTokens: ai.EstimateTokens([]ai.Message{reply("ok")}) + 1}
	opts.Summarizer = summaryFunc(func(_ context.Context, _ compaction.SummaryInput) (compaction.Summary, error) {
		return compaction.Summary{
			Text:     "summary with usage",
			Usage:    &ai.Usage{Input: 120, Output: 45},
			Provider: "test-provider",
			ModelID:  "summary-model",
		}, nil
	})
	s := openSession(t, opts)
	var gotEnd *CompactionEnd
	s.Subscribe(func(_ context.Context, event Event) {
		if e, ok := event.(CompactionEnd); ok {
			cp := e
			gotEnd = &cp
		}
	})
	addTurn(t, s, "first", "ok")
	addTurn(t, s, "second", "ok")
	if _, err := s.Compact(ctx, CompactOptions{}); err != nil {
		t.Fatal(err)
	}
	if gotEnd == nil || gotEnd.Usage == nil || gotEnd.Usage.Input != 120 || gotEnd.Usage.Output != 45 {
		t.Fatalf("expected CompactionEnd usage Input=120 Output=45, got %+v", gotEnd)
	}
	if gotEnd.Provider != "test-provider" || gotEnd.ModelID != "summary-model" {
		t.Fatalf("expected summary model test-provider/summary-model, got %s/%s", gotEnd.Provider, gotEnd.ModelID)
	}
}

func TestCompactionEnd_PreservesUsageOnEmptySummaryError(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	opts.Compaction = &CompactionPolicy{KeepRecentTokens: ai.EstimateTokens([]ai.Message{reply("ok")}) + 1}
	opts.Summarizer = summaryFunc(func(_ context.Context, _ compaction.SummaryInput) (compaction.Summary, error) {
		return compaction.Summary{
			Text:     "   ", // 触发 checkedSummarizer 空摘要错误
			Usage:    &ai.Usage{Input: 88, Output: 12},
			Provider: "test-provider",
			ModelID:  "summary-model",
		}, nil
	})
	s := openSession(t, opts)
	var gotEnd *CompactionEnd
	s.Subscribe(func(_ context.Context, event Event) {
		if e, ok := event.(CompactionEnd); ok {
			cp := e
			gotEnd = &cp
		}
	})
	addTurn(t, s, "first", "ok")
	addTurn(t, s, "second", "ok")
	if _, err := s.Compact(ctx, CompactOptions{}); err == nil {
		t.Fatal("expected empty summary error")
	}
	if gotEnd == nil || gotEnd.Error == "" || gotEnd.Usage == nil || gotEnd.Usage.Input != 88 || gotEnd.ModelID != "summary-model" {
		t.Fatalf("expected usage and model preserved on error, got %+v", gotEnd)
	}
}

func TestCompact_EmptyHistoryAndSummarizerPanic(t *testing.T) {
	t.Run("empty history returns ErrInvalidState", func(t *testing.T) {
		ctx := t.Context()
		opts, _ := sessionOptions(t)
		s := openSession(t, opts)
		if _, err := s.Compact(ctx, CompactOptions{}); !errors.Is(err, ErrInvalidState) {
			t.Fatalf("Compact(empty) = %v, want ErrInvalidState", err)
		}
		if !s.extCtx.IsIdle() {
			t.Fatal("expected session to return to idle after empty compact error")
		}
	})

	t.Run("summarizer panic is recovered as error", func(t *testing.T) {
		ctx := t.Context()
		opts, _ := sessionOptions(t)
		opts.Compaction = &CompactionPolicy{KeepRecentTokens: 1}
		opts.Summarizer = summaryFunc(func(context.Context, compaction.SummaryInput) (compaction.Summary, error) {
			panic("boom")
		})
		s := openSession(t, opts)
		addTurn(t, s, "first", "ok")
		leaf := s.State().LeafID

		var gotEnd *CompactionEnd
		s.Subscribe(func(_ context.Context, event Event) {
			if e, ok := event.(CompactionEnd); ok {
				cp := e
				gotEnd = &cp
			}
		})

		_, err := s.Compact(ctx, CompactOptions{})
		if err == nil || !strings.Contains(err.Error(), "panicked") {
			t.Fatalf("Compact panic error = %v, want panicked error", err)
		}
		if s.State().LeafID != leaf || !s.extCtx.IsIdle() {
			t.Fatalf("session state corrupted after summarizer panic: leaf=%q idle=%v", s.State().LeafID, s.extCtx.IsIdle())
		}
		if gotEnd == nil || !strings.Contains(gotEnd.Error, "panicked") {
			t.Fatalf("expected CompactionEnd with panicked error, got %+v", gotEnd)
		}
	})
}

func TestRewindBeforeFirstCommittedAssistantResetsCommitted(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	opts.Models = ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{catalog{}}})
	s := openSession(t, opts)

	// 提交首轮完整对话后，配置变更会立即落盘持久化。
	addTurn(t, s, "u1", "a1")
	entries, err := s.ActivePath(ctx)
	if err != nil || len(entries.Items) != 2 {
		t.Fatalf("ActivePath = %+v, %v", entries, err)
	}
	userEntryID := entries.Items[0].Base().ID

	newModel := catalog{}.ChatModels()[0]
	if err := s.SetModel(ctx, newModel); err != nil {
		t.Fatal(err)
	}
	beforeRewind, err := opts.Store.Entries(ctx, "")
	if err != nil || len(beforeRewind) != 3 {
		t.Fatalf("expected 3 entries before rewind, got %d (%v)", len(beforeRewind), err)
	}

	// 回退到首条已提交 assistant 之前的用户消息节点，应重置 committed=false。
	if err := s.Rewind(ctx, userEntryID, RewindOptions{}); err != nil {
		t.Fatal(err)
	}
	if state := s.State(); state.LeafID != userEntryID || state.Model.ID != "test" || state.ThinkingLevel != ai.ThinkingOff {
		t.Fatalf("unexpected state after rewind: %+v", state)
	}

	// committed=false 时切换模型与思考等级只更新内存状态，不应提前落盘持久化。
	if err := s.SetModel(ctx, newModel); err != nil {
		t.Fatal(err)
	}
	if err := s.SetThinkingLevel(ctx, ai.ThinkingHigh); err != nil {
		t.Fatal(err)
	}
	if state := s.State(); state.Model.ID != "new" || state.ThinkingLevel != ai.ThinkingHigh || state.LeafID != userEntryID {
		t.Fatalf("unexpected in-memory config after rewind: %+v", state)
	}
	afterConfig, err := opts.Store.Entries(ctx, "")
	if err != nil || len(afterConfig) != len(beforeRewind) {
		t.Fatalf("expected no persisted config entries while uncommitted, before=%d after=%d err=%v", len(beforeRewind), len(afterConfig), err)
	}
}

type captureCacheProvider struct {
	id         ai.ProviderID
	lastOpts   ai.StreamOptions
	streamCall int
}

func (p *captureCacheProvider) ID() ai.ProviderID { return p.id }
func (p *captureCacheProvider) Name() string      { return string(p.id) }
func (p *captureCacheProvider) Stream(_ *ai.Model, _ ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
	p.streamCall++
	p.lastOpts = opts
	s, sink := ai.NewAssistantMessageEventStream()
	sink.Done(reply("summary text"))
	return s
}

func TestSummarizerStreamFuncPreservesCacheRetentionNoneOnly(t *testing.T) {
	cases := []struct {
		name             string
		sessionRetention ai.CacheRetention
		wantSummaryRet   ai.CacheRetention
	}{
		{
			name:             "explicit none propagates to compaction summarizer",
			sessionRetention: ai.CacheRetentionNone,
			wantSummaryRet:   ai.CacheRetentionNone,
		},
		{
			name:             "long does not propagate to one-off compaction summarizer",
			sessionRetention: ai.CacheRetentionLong,
			wantSummaryRet:   "",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			prov := &captureCacheProvider{id: "cap"}
			opts, _ := sessionOptions(t)
			opts.Models = ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{prov}})
			opts.Model = &ai.Model{BaseModel: ai.BaseModel{ID: "m1", Provider: "cap"}}
			opts.StreamDefaults.Cache.Retention = tc.sessionRetention
			s := openSession(t, opts)

			streamFn := s.compactor.summarizerStreamFunc()
			_, err := streamFn(t.Context(), opts.Model, ai.RequestContext{Messages: []ai.Message{ai.NewUserText("summarize")}}, ai.StreamOptions{})
			if err != nil {
				t.Fatalf("summarizerStreamFunc error: %v", err)
			}
			if prov.streamCall != 1 {
				t.Fatalf("streamCall = %d, want 1", prov.streamCall)
			}
			if prov.lastOpts.Cache.Retention != tc.wantSummaryRet {
				t.Fatalf("summarizer opts.Cache.Retention = %q, want %q", prov.lastOpts.Cache.Retention, tc.wantSummaryRet)
			}
		})
	}
}
