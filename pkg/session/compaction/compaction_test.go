package compaction_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/transcript"
)

func TestShouldCompact(t *testing.T) {
	if compaction.ShouldCompact(800, 1000, 200) {
		t.Fatal("exact threshold should not trigger compaction")
	}
	if !compaction.ShouldCompact(801, 1000, 200) {
		t.Fatal("exceeding threshold should trigger compaction")
	}
	if compaction.ShouldCompact(900, 0, 200) {
		t.Fatal("zero context window should not trigger compaction")
	}
	if !compaction.ShouldCompact(1001, 1000, -10) {
		t.Fatal("negative reserveTokens should clamp to 0")
	}
}

func TestEstimateContextTokens(t *testing.T) {
	msgs := []agent.AgentMessage{
		agent.WrapMessage(ai.NewUserText("hello")),
		transcript.CompactionSummaryMessage{Summary: "prev"},
		transcript.BranchSummaryMessage{Summary: "branch"},
		transcript.CustomAgentMessage{Content: []ai.Content{ai.TextContent{Text: "custom"}}},
	}
	// 当前 ai.EstimateTokens 为占位实现返回 0，验证不 panic 且返回 >= 0
	if got := compaction.EstimateContextTokens(msgs); got < 0 {
		t.Fatalf("unexpected negative tokens: %d", got)
	}
}

func TestFindCutPoint(t *testing.T) {
	now := time.Now().UTC()
	entries := []store.Entry{
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "u1", Timestamp: now}, Role: "user", Payload: json.RawMessage(`{}`)},
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "a1", ParentID: "u1", Timestamp: now}, Role: "assistant", Payload: json.RawMessage(`{}`)},
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "tr1", ParentID: "a1", Timestamp: now}, Role: "toolResult", Payload: json.RawMessage(`{}`)},
	}

	// toolResult 不是合法切点，应向前退回至 a1，且 a1 属于 Turn 切分
	firstKept, split := compaction.FindCutPoint(entries, []store.EntryID{"u1", "a1", "tr1"}, 0)
	if firstKept != "a1" || !split {
		t.Fatalf("FindCutPoint = (%q, %v), want (a1, true)", firstKept, split)
	}

	// 若路径末尾是 user，则 firstKept 落在该 user 上且不是 Turn 切分
	entries = append(entries, &store.MessageEntry{
		BaseEntry: store.BaseEntry{ID: "u2", ParentID: "tr1", Timestamp: now},
		Role:      "user",
		Payload:   json.RawMessage(`{}`),
	})
	firstKept, split = compaction.FindCutPoint(entries, []store.EntryID{"u1", "a1", "tr1", "u2"}, 0)
	if firstKept != "u2" || split {
		t.Fatalf("FindCutPoint = (%q, %v), want (u2, false)", firstKept, split)
	}

	// 当 keepRecentTokens > 0 且路径累计不足该阈值时，不应产生切点
	firstKept, split = compaction.FindCutPoint(entries, []store.EntryID{"u1", "a1", "tr1", "u2"}, 100)
	if firstKept != "" || split {
		t.Fatalf("FindCutPoint under budget = (%q, %v), want (\"\", false)", firstKept, split)
	}

	// 仅有一条条目时，即使 keepRecentTokens == 0 也没有位于其前的可压缩历史，应返回空切点
	firstKept, split = compaction.FindCutPoint(entries[:1], []store.EntryID{"u1"}, 0)
	if firstKept != "" || split {
		t.Fatalf("FindCutPoint single entry = (%q, %v), want (\"\", false)", firstKept, split)
	}
}

func TestLowestCommonAncestor(t *testing.T) {
	byID := map[store.EntryID]store.Entry{
		"r":  &store.MessageEntry{BaseEntry: store.BaseEntry{ID: "r"}},
		"a1": &store.MessageEntry{BaseEntry: store.BaseEntry{ID: "a1", ParentID: "r"}},
		"a2": &store.MessageEntry{BaseEntry: store.BaseEntry{ID: "a2", ParentID: "a1"}},
		"b1": &store.MessageEntry{BaseEntry: store.BaseEntry{ID: "b1", ParentID: "a1"}},
		"x":  &store.MessageEntry{BaseEntry: store.BaseEntry{ID: "x"}},
	}

	if lca := compaction.LowestCommonAncestor(byID, "a2", "b1"); lca != "a1" {
		t.Fatalf("LCA(a2, b1) = %q, want a1", lca)
	}
	if lca := compaction.LowestCommonAncestor(byID, "a1", "a2"); lca != "a1" {
		t.Fatalf("LCA(a1, a2) = %q, want a1", lca)
	}
	if lca := compaction.LowestCommonAncestor(byID, "a2", "x"); lca != "" {
		t.Fatalf("LCA(a2, x) = %q, want empty", lca)
	}
}

func TestDefaultSummarizerModesAndCompactWithSplit(t *testing.T) {
	ctx := context.Background()
	model := &ai.Model{BaseModel: ai.BaseModel{ID: "mock-model", Provider: "mock"}}

	s, err := compaction.NewSummarizer(nil, model, compaction.WithStreamFunc(
		func(_ context.Context, _ *ai.Model, req ai.RequestContext, _ ai.StreamOptions) (*ai.AssistantMessage, error) {
			sys := req.System.Text
			var reply string
			switch {
			case strings.Contains(sys, "5 sections"):
				reply = "## Goal\nTest\n## Constraints & Preferences\nNone\n## Progress\nDone\n## Key Decisions & Context\nOK\n## Next Steps\nContinue"
			case strings.Contains(sys, "early prefix"):
				reply = "turn prefix summary"
			default:
				reply = "main compaction summary"
			}
			return &ai.AssistantMessage{
				Content: []ai.Content{ai.TextContent{Text: reply}},
				Usage:   ai.Usage{Input: 10, Output: 5, Total: 15},
			}, nil
		},
	))
	if err != nil {
		t.Fatalf("NewSummarizer failed: %v", err)
	}

	branchSum, err := s.Summarize(ctx, compaction.SummaryInput{
		Mode:     compaction.SummaryModeBranch,
		Messages: []ai.Message{ai.NewUserText("branch msg")},
	})
	if err != nil {
		t.Fatalf("branch Summarize failed: %v", err)
	}
	if !strings.Contains(branchSum.Text, "## Goal") || !strings.Contains(branchSum.Text, "## Next Steps") {
		t.Fatalf("unexpected branch summary: %q", branchSum.Text)
	}

	merged, err := compaction.CompactWithSplit(
		ctx,
		s,
		compaction.SummaryInput{Messages: []ai.Message{ai.NewUserText("old")}},
		compaction.SummaryInput{Messages: []ai.Message{ai.NewUserText("prefix")}},
	)
	if err != nil {
		t.Fatalf("CompactWithSplit failed: %v", err)
	}
	if !strings.Contains(merged.Text, "main compaction summary") || !strings.Contains(merged.Text, "turn prefix summary") {
		t.Fatalf("unexpected merged summary: %q", merged.Text)
	}
	if merged.Usage == nil || merged.Usage.Total != 30 {
		t.Fatalf("expected merged Total=30, got %+v", merged.Usage)
	}
}

type mockProvider struct {
	model *ai.Model
}

func (p *mockProvider) ID() ai.ProviderID          { return p.model.Provider }
func (p *mockProvider) Name() string               { return "mock" }
func (p *mockProvider) BaseURL() string            { return "" }
func (p *mockProvider) Headers() map[string]string { return nil }
func (p *mockProvider) ChatModels() []*ai.Model    { return []*ai.Model{p.model} }
func (p *mockProvider) Stream(_ *ai.Model, _ ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
	return p.emit()
}
func (p *mockProvider) StreamSimple(_ *ai.Model, _ ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
	return p.emit()
}
func (p *mockProvider) emit() *ai.AssistantMessageEventStream {
	s, sink := ai.NewAssistantMessageEventStream()
	sink.Done(&ai.AssistantMessage{
		Content: []ai.Content{ai.TextContent{Text: "models stream summary"}},
		Usage:   ai.Usage{Input: 3, Output: 2, Total: 5},
	})
	return s
}

func TestDefaultSummarizerWithModelsAndErrors(t *testing.T) {
	ctx := context.Background()
	model := &ai.Model{BaseModel: ai.BaseModel{ID: "mock-model", Provider: "mock"}}
	models := ai.NewModels(ai.ModelsOptions{
		Providers: []ai.Provider{&mockProvider{model: model}},
	})

	s, err := compaction.NewSummarizer(models, model)
	if err != nil {
		t.Fatalf("NewSummarizer(models) failed: %v", err)
	}
	res, err := s.Summarize(ctx, compaction.SummaryInput{
		Messages: []ai.Message{ai.NewUserText("hello")},
	})
	if err != nil {
		t.Fatalf("Summarize via Models failed: %v", err)
	}
	if res.Text != "models stream summary" || res.Usage == nil || res.Usage.Total != 5 {
		t.Fatalf("unexpected Models summary result: %+v", res)
	}

	// 测试 CompactWithSplit 在子任务失败时的错误传播
	wantErr := errors.New("boom")
	failing, err := compaction.NewSummarizer(nil, model, compaction.WithStreamFunc(
		func(_ context.Context, _ *ai.Model, req ai.RequestContext, _ ai.StreamOptions) (*ai.AssistantMessage, error) {
			if strings.Contains(req.System.Text, "early prefix") {
				return nil, wantErr
			}
			return &ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
		},
	))
	if err != nil {
		t.Fatalf("NewSummarizer(failing) failed: %v", err)
	}
	if _, err := compaction.CompactWithSplit(ctx, failing, compaction.SummaryInput{}, compaction.SummaryInput{}); !errors.Is(err, wantErr) {
		t.Fatalf("expected error %v, got %v", wantErr, err)
	}
}
