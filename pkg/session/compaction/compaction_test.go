package compaction_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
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
	if got := compaction.EstimateContextTokens(nil); got != 0 {
		t.Fatalf("EstimateContextTokens(nil) = %d, want 0", got)
	}
	if got := compaction.EstimateContextTokens([]agent.AgentMessage{}); got != 0 {
		t.Fatalf("EstimateContextTokens(empty) = %d, want 0", got)
	}

	steps := []struct {
		name string
		msg  agent.AgentMessage
	}{
		{name: "standard user message", msg: agent.WrapMessage(ai.NewUserText("hello world from user"))},
		{name: "compaction summary", msg: transcript.CompactionSummaryMessage{Summary: "previous compaction summary"}},
		{name: "branch summary", msg: transcript.BranchSummaryMessage{Summary: "abandoned branch summary"}},
		{name: "custom agent message", msg: transcript.CustomAgentMessage{Content: []ai.Content{ai.TextContent{Text: "custom agent payload"}}}},
	}

	var msgs []agent.AgentMessage
	prev := 0
	for _, step := range steps {
		msgs = append(msgs, step.msg)
		got := compaction.EstimateContextTokens(msgs)
		if got <= prev {
			t.Fatalf("after adding %s: EstimateContextTokens = %d, want strictly greater than %d", step.name, got, prev)
		}
		prev = got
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

func firstUserText(msgs []ai.Message) string {
	for _, m := range msgs {
		um, ok := m.(*ai.UserMessage)
		if !ok || um == nil {
			continue
		}
		for _, c := range um.Content {
			if tc, ok := c.(ai.TextContent); ok {
				return tc.Text
			}
		}
	}
	return ""
}

func TestDefaultSummarizerModesAndCompactWithSplit(t *testing.T) {
	ctx := context.Background()
	model := &ai.Model{BaseModel: ai.BaseModel{ID: "mock-model", Provider: "mock"}}

	var mu sync.Mutex
	systemPrompts := make(map[string]string)

	s, err := compaction.NewSummarizer(nil, model, compaction.WithStreamFunc(
		func(_ context.Context, _ *ai.Model, req ai.RequestContext, _ ai.StreamOptions) (*ai.AssistantMessage, error) {
			marker := firstUserText(req.Messages)
			var reply string
			switch marker {
			case "branch-input":
				reply = "## Goal\nTest\n## Constraints & Preferences\nNone\n## Progress\nDone\n## Key Decisions & Context\nOK\n## Next Steps\nContinue"
			case "prefix-input":
				reply = "turn prefix summary"
			case "main-input":
				reply = "main compaction summary"
			default:
				return nil, fmt.Errorf("unexpected summary input marker: %q", marker)
			}
			mu.Lock()
			systemPrompts[marker] = req.System.Text
			mu.Unlock()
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
		Messages: []ai.Message{ai.NewUserText("branch-input")},
	})
	if err != nil {
		t.Fatalf("branch Summarize failed: %v", err)
	}
	if !strings.Contains(branchSum.Text, "## Goal") || !strings.Contains(branchSum.Text, "## Next Steps") {
		t.Fatalf("unexpected branch summary: %q", branchSum.Text)
	}
	if branchSum.Provider != "mock" || branchSum.ModelID != "mock-model" {
		t.Fatalf("branch provider/model mismatch: (%q, %q)", branchSum.Provider, branchSum.ModelID)
	}

	merged, err := compaction.CompactWithSplit(
		ctx,
		s,
		compaction.SummaryInput{Messages: []ai.Message{ai.NewUserText("main-input")}},
		compaction.SummaryInput{Messages: []ai.Message{ai.NewUserText("prefix-input")}},
	)
	if err != nil {
		t.Fatalf("CompactWithSplit failed: %v", err)
	}
	wantMerged := "main compaction summary\n\n### Current Turn Prefix\nturn prefix summary"
	if merged.Text != wantMerged {
		t.Fatalf("merged summary = %q, want %q", merged.Text, wantMerged)
	}
	if merged.Provider != "mock" || merged.ModelID != "mock-model" {
		t.Fatalf("merged provider/model mismatch: (%q, %q)", merged.Provider, merged.ModelID)
	}
	if merged.Usage == nil || merged.Usage.Input != 20 || merged.Usage.Output != 10 || merged.Usage.Total != 30 {
		t.Fatalf("expected merged Usage(Input=20, Output=10, Total=30), got %+v", merged.Usage)
	}

	// 验证三种模式均下发了非空且互不相同的系统提示词，避免与具体文案强耦合。
	branchSys := strings.TrimSpace(systemPrompts["branch-input"])
	mainSys := strings.TrimSpace(systemPrompts["main-input"])
	prefixSys := strings.TrimSpace(systemPrompts["prefix-input"])
	if branchSys == "" || mainSys == "" || prefixSys == "" {
		t.Fatalf("expected non-empty system prompts for all modes, got branch=%q main=%q prefix=%q", branchSys, mainSys, prefixSys)
	}
	if branchSys == mainSys || branchSys == prefixSys || mainSys == prefixSys {
		t.Fatalf("expected distinct system prompts across modes, got branch=%q main=%q prefix=%q", branchSys, mainSys, prefixSys)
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
			if firstUserText(req.Messages) == "failing-prefix-input" {
				return nil, wantErr
			}
			return &ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: "ok"}}}, nil
		},
	))
	if err != nil {
		t.Fatalf("NewSummarizer(failing) failed: %v", err)
	}
	_, err = compaction.CompactWithSplit(
		ctx,
		failing,
		compaction.SummaryInput{Messages: []ai.Message{ai.NewUserText("main-ok-input")}},
		compaction.SummaryInput{Messages: []ai.Message{ai.NewUserText("failing-prefix-input")}},
	)
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected error %v, got %v", wantErr, err)
	}
}
