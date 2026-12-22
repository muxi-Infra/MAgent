package jsonl_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
	"github.com/muxi-Infra/MAgent/pkg/session/store/storetest"
)

func TestJSONLStoreContract(t *testing.T) {
	storetest.RunContractTests(t, func(t *testing.T) store.Factory {
		return jsonl.NewFactory(t.TempDir(), jsonl.Options{})
	})
}

func TestCreateAppendReopenAndTree(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "nested", "session.jsonl")
	now := time.Now().UTC().Truncate(time.Millisecond)

	header := store.SessionHeader{
		Version:   1,
		ID:        "sess-1",
		Cwd:       "/tmp/work",
		Profile:   "default",
		CreatedAt: now,
	}

	s, err := jsonl.Create(ctx, path, header)
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	defer func() { _ = s.Close() }()

	if _, hasLeaf, err := s.Leaf(ctx); err != nil || hasLeaf {
		t.Fatalf("expected no leaf initially, got hasLeaf=%v err=%v", hasLeaf, err)
	}

	entries := []store.Entry{
		&store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "e1", Timestamp: now},
			Role:      "user",
			Payload:   json.RawMessage(`{"content":[{"type":"text","text":"hi"}]}`),
		},
		&store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "e2", ParentID: "e1", Timestamp: now},
			Role:      "assistant",
			Payload:   json.RawMessage(`{"content":[{"type":"text","text":"hello"}]}`),
		},
		&store.CompactionEntry{
			BaseEntry:        store.BaseEntry{ID: "e3", ParentID: "e2", Timestamp: now},
			Summary:          "summary",
			FirstKeptEntryID: "e2",
			TokensBefore:     100,
			System:           ai.SystemState{Text: "sys"},
		},
		&store.BranchSummaryEntry{
			BaseEntry: store.BaseEntry{ID: "e4", ParentID: "e1", Timestamp: now},
			FromID:    "e2",
			Summary:   "branch summary",
		},
		&store.CustomMessageEntry{
			BaseEntry:  store.BaseEntry{ID: "e5", ParentID: "e4", Timestamp: now},
			CustomType: "note",
			Content:    []ai.Content{ai.TextContent{Text: "custom text"}},
			Display:    true,
		},
		&store.ModelChangeEntry{
			BaseEntry: store.BaseEntry{ID: "e6", ParentID: "e5", Timestamp: now},
			Provider:  "openai",
			ModelID:   "gpt-4o",
		},
		&store.ThinkingLevelChangeEntry{
			BaseEntry: store.BaseEntry{ID: "e7", ParentID: "e6", Timestamp: now},
			Level:     ai.ThinkingHigh,
		},
		&store.SessionInfoEntry{
			BaseEntry: store.BaseEntry{ID: "e8", ParentID: "e7", Timestamp: now},
			Name:      "test session",
		},
		&store.LabelEntry{
			BaseEntry: store.BaseEntry{ID: "e9", ParentID: "e8", Timestamp: now},
			TargetID:  "e1",
			Label:     "root",
		},
		&store.CustomEntry{
			BaseEntry:  store.BaseEntry{ID: "e10", ParentID: "e9", Timestamp: now},
			CustomType: "meta",
			Data:       json.RawMessage(`{"k":"v"}`),
		},
	}

	for _, e := range entries {
		if err := s.Append(ctx, e); err != nil {
			t.Fatalf("Append(%s) failed: %v", e.Base().ID, err)
		}
	}

	if err := s.SetLeaf(ctx, "e3"); err != nil {
		t.Fatalf("SetLeaf failed: %v", err)
	}

	// 幂等关闭并重新打开
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("second Close failed: %v", err)
	}

	reopened, err := jsonl.Open(ctx, path)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	gotHeader, err := reopened.Header(ctx)
	if err != nil {
		t.Fatalf("Header failed: %v", err)
	}
	if gotHeader.ID != header.ID || gotHeader.Profile != header.Profile {
		t.Fatalf("header mismatch: got %+v, want %+v", gotHeader, header)
	}

	leaf, ok, err := reopened.Leaf(ctx)
	if err != nil || !ok || leaf != "e3" {
		t.Fatalf("Leaf mismatch: got (%q, %v, %v), want (e3, true, nil)", leaf, ok, err)
	}

	children, err := reopened.Children(ctx, "e1")
	if err != nil {
		t.Fatalf("Children failed: %v", err)
	}
	if len(children) != 2 || children[0] != "e2" || children[1] != "e4" {
		t.Fatalf("Children(e1) = %v, want [e2 e4]", children)
	}

	sinceEntries, err := reopened.Entries(ctx, "e8")
	if err != nil {
		t.Fatalf("Entries(since=e8) failed: %v", err)
	}
	if len(sinceEntries) != 2 || sinceEntries[0].Base().ID != "e9" || sinceEntries[1].Base().ID != "e10" {
		t.Fatalf("Entries(since=e8) = %v, want [e9 e10]", sinceEntries)
	}

	gotCustomMsg, err := reopened.Get(ctx, "e5")
	if err != nil {
		t.Fatalf("Get(e5) failed: %v", err)
	}
	cm, ok := gotCustomMsg.(*store.CustomMessageEntry)
	if !ok || len(cm.Content) != 1 {
		t.Fatalf("unexpected custom message entry: %#v", gotCustomMsg)
	}

	if _, err := reopened.Get(ctx, "missing"); !errors.Is(err, session.ErrNoEntry) {
		t.Fatalf("Get(missing) err = %v, want ErrNoEntry", err)
	}

	// 悬空 ParentID 必须在 Append 时立即报错
	err = reopened.Append(ctx, &store.MessageEntry{
		BaseEntry: store.BaseEntry{ID: "orphan", ParentID: "non-existent", Timestamp: now},
		Role:      "user",
		Payload:   json.RawMessage(`{}`),
	})
	if !errors.Is(err, session.ErrNoEntry) {
		t.Fatalf("Append with missing parent err = %v, want ErrNoEntry", err)
	}
}

func TestLockVersionAndCorruptHandling(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	// 1. 文件锁测试
	p1 := filepath.Join(dir, "locked.jsonl")
	s1, err := jsonl.Create(ctx, p1, store.SessionHeader{ID: "s1", CreatedAt: time.Now()})
	if err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	defer func() { _ = s1.Close() }()

	if _, err := jsonl.Open(ctx, p1); !errors.Is(err, session.ErrLocked) {
		t.Fatalf("expected ErrLocked on concurrent Open, got %v", err)
	}

	// 2. 不支持的版本
	p2 := filepath.Join(dir, "bad_version.jsonl")
	if err := os.WriteFile(p2, []byte(`{"version":99,"id":"s2"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := jsonl.Open(ctx, p2); !errors.Is(err, session.ErrUnsupportedVersion) {
		t.Fatalf("expected ErrUnsupportedVersion, got %v", err)
	}

	// 3. 损坏行错误
	p3 := filepath.Join(dir, "corrupt.jsonl")
	content := `{"version":1,"id":"s3"}` + "\n" +
		`{"type":"message","id":"e1","role":"user","payload":{}}` + "\n" +
		`{not valid json` + "\n"
	if err := os.WriteFile(p3, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = jsonl.Open(ctx, p3)
	var corrupt *session.CorruptSessionError
	if !errors.As(err, &corrupt) {
		t.Fatalf("expected CorruptSessionError, got %v", err)
	}
	if corrupt.Line != 3 {
		t.Fatalf("expected corrupt line 3, got %d", corrupt.Line)
	}

	// 4. 磁盘文件中存在悬空 ParentID 时 Open 应返回 CorruptSessionError
	p4 := filepath.Join(dir, "dangling_parent.jsonl")
	danglingContent := `{"version":1,"id":"s4"}` + "\n" +
		`{"type":"message","id":"e1","parentId":"missing-parent","role":"user","payload":{}}` + "\n"
	if err := os.WriteFile(p4, []byte(danglingContent), 0o644); err != nil {
		t.Fatal(err)
	}
	_, err = jsonl.Open(ctx, p4)
	if !errors.As(err, &corrupt) || corrupt.Line != 2 {
		t.Fatalf("expected CorruptSessionError at line 2, got %v", err)
	}
}
