package transcript_test

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/transcript"
)

type customTestMsg struct {
	Note string `json:"note"`
}

func (customTestMsg) AgentRole() string { return "my_custom" }

func mustJSON(t *testing.T, v any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestBuildWithCompactionAndBranches(t *testing.T) {
	now := time.Now().UTC()

	u1 := ai.NewUserText("q1")
	a1 := &ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: "a1"}}, Timestamp: now}
	u2 := ai.NewUserText("q2")
	a2 := &ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: "a2"}}, Timestamp: now}
	u3 := ai.NewUserText("q3")

	entries := []store.Entry{
		&store.ModelChangeEntry{
			BaseEntry: store.BaseEntry{ID: "m1", Timestamp: now},
			Provider:  "openai",
			ModelID:   "gpt-4o",
		},
		&store.ThinkingLevelChangeEntry{
			BaseEntry: store.BaseEntry{ID: "t1", ParentID: "m1", Timestamp: now},
			Level:     ai.ThinkingMedium,
		},
		&store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "e1", ParentID: "t1", Timestamp: now},
			Role:      "user",
			Payload:   mustJSON(t, u1),
		},
		&store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "e2", ParentID: "e1", Timestamp: now},
			Role:      "assistant",
			Payload:   mustJSON(t, a1),
		},
		// 另一条未被激活的分支
		&store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "dead", ParentID: "e1", Timestamp: now},
			Role:      "user",
			Payload:   mustJSON(t, ai.NewUserText("dead branch")),
		},
		&store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "e3", ParentID: "e2", Timestamp: now},
			Role:      "user",
			Payload:   mustJSON(t, u2),
		},
		&store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "e4", ParentID: "e3", Timestamp: now},
			Role:      "assistant",
			Payload:   mustJSON(t, a2),
		},
		&store.CompactionEntry{
			BaseEntry:        store.BaseEntry{ID: "c1", ParentID: "e4", Timestamp: now},
			Summary:          "compacted q1/a1",
			FirstKeptEntryID: "e3",
			TokensBefore:     500,
			System:           ai.SystemState{Text: "new-system"},
		},
		&store.BranchSummaryEntry{
			BaseEntry: store.BaseEntry{ID: "b1", ParentID: "c1", Timestamp: now},
			FromID:    "dead",
			Summary:   "discarded branch summary",
		},
		&store.CustomMessageEntry{
			BaseEntry:  store.BaseEntry{ID: "cm1", ParentID: "b1", Timestamp: now},
			CustomType: "hint",
			Content:    []ai.Content{ai.TextContent{Text: "keep going"}},
			Display:    true,
		},
		&store.SessionInfoEntry{
			BaseEntry: store.BaseEntry{ID: "info", ParentID: "cm1", Timestamp: now},
			Name:      "ignored",
		},
		&store.LabelEntry{
			BaseEntry: store.BaseEntry{ID: "lbl", ParentID: "info", Timestamp: now},
			TargetID:  "e3",
			Label:     "kept",
		},
		&store.CustomEntry{
			BaseEntry:  store.BaseEntry{ID: "ce", ParentID: "lbl", Timestamp: now},
			CustomType: "ext",
		},
		&store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "e5", ParentID: "ce", Timestamp: now},
			Role:      "user",
			Payload:   mustJSON(t, u3),
		},
	}

	res, err := transcript.Build(entries, "e5")
	if err != nil {
		t.Fatalf("Build failed: %v", err)
	}

	if res.Provider != "openai" || res.ModelID != "gpt-4o" || res.ThinkingLevel != ai.ThinkingMedium {
		t.Fatalf("unexpected runtime params: %+v", res)
	}
	if res.System.Text != "new-system" {
		t.Fatalf("expected System.Text = new-system, got %q", res.System.Text)
	}

	// 预期消息序列：CompactionSummaryMessage, u2, a2, BranchSummaryMessage, CustomAgentMessage, u3
	wantRoles := []string{
		session.RoleCompactionSummary,
		"user",
		"assistant",
		session.RoleBranchSummary,
		session.RoleCustom,
		"user",
	}
	if len(res.Messages) != len(wantRoles) {
		t.Fatalf("got %d messages, want %d", len(res.Messages), len(wantRoles))
	}
	for i, want := range wantRoles {
		if got := res.Messages[i].AgentRole(); got != want {
			t.Errorf("msg[%d] role = %q, want %q", i, got, want)
		}
	}
}

func TestBuildUnknownAndCustomRoles(t *testing.T) {
	now := time.Now().UTC()
	entries := []store.Entry{
		&store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "e1", Timestamp: now},
			Role:      "my_custom",
			Payload:   json.RawMessage(`{"note":"hello"}`),
		},
	}

	if _, err := transcript.Build(entries, "e1"); !errors.Is(err, session.ErrUnknownRole) {
		t.Fatalf("expected ErrUnknownRole, got %v", err)
	}

	res, err := transcript.BuildWithRoles(entries, "e1", map[string]transcript.RoleDecoder{
		"my_custom": func(payload json.RawMessage) (agent.AgentMessage, error) {
			var m customTestMsg
			if err := json.Unmarshal(payload, &m); err != nil {
				return nil, err
			}
			return m, nil
		},
	})
	if err != nil {
		t.Fatalf("BuildWithRoles failed: %v", err)
	}
	if len(res.Messages) != 1 || res.Messages[0].AgentRole() != "my_custom" {
		t.Fatalf("unexpected messages: %#v", res.Messages)
	}
}

func TestBuildCycleAndMissingFirstKept(t *testing.T) {
	now := time.Now().UTC()

	// 1. parentId 成环应报错而非死循环
	cyclic := []store.Entry{
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "a", ParentID: "b", Timestamp: now}, Role: "user", Payload: json.RawMessage(`{}`)},
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "b", ParentID: "a", Timestamp: now}, Role: "user", Payload: json.RawMessage(`{}`)},
	}
	if _, err := transcript.Build(cyclic, "a"); err == nil {
		t.Fatal("expected cycle error, got nil")
	}

	// 2. FirstKeptEntryID 指向不存在条目时返回 ErrNoEntry
	missingKept := []store.Entry{
		&store.CompactionEntry{
			BaseEntry:        store.BaseEntry{ID: "c1", Timestamp: now},
			Summary:          "sum",
			FirstKeptEntryID: "does-not-exist",
		},
	}
	if _, err := transcript.Build(missingKept, "c1"); !errors.Is(err, session.ErrNoEntry) {
		t.Fatalf("expected ErrNoEntry for missing FirstKeptEntryID, got %v", err)
	}
}

func TestCanProject(t *testing.T) {
	cases := []struct {
		name  string
		entry store.Entry
		want  bool
	}{
		{name: "nil", entry: nil, want: false},
		{name: "message", entry: &store.MessageEntry{}, want: true},
		{name: "branch_summary", entry: &store.BranchSummaryEntry{}, want: true},
		{name: "custom_message", entry: &store.CustomMessageEntry{}, want: true},
		{name: "model_change", entry: &store.ModelChangeEntry{}, want: false},
		{name: "thinking_level_change", entry: &store.ThinkingLevelChangeEntry{}, want: false},
		{name: "session_info", entry: &store.SessionInfoEntry{}, want: false},
		{name: "label", entry: &store.LabelEntry{}, want: false},
		{name: "custom", entry: &store.CustomEntry{}, want: false},
		{name: "compaction", entry: &store.CompactionEntry{}, want: false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := transcript.CanProject(tc.entry); got != tc.want {
				t.Fatalf("CanProject(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}
