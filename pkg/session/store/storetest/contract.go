// Package storetest 提供 store.Factory 与 store.Store 的共享语义契约测试套件。
package storetest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

var seq atomic.Int64

func uniqueSessionID(prefix string) string {
	return fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), seq.Add(1))
}

// RunContractTests 对任意 store.Factory 实现运行统一的存储契约测试。
func RunContractTests(t *testing.T, makeFactory func(t *testing.T) store.Factory) {
	t.Helper()

	t.Run("CreateHeaderAndVersion", func(t *testing.T) {
		ctx := context.Background()
		f := makeFactory(t)
		now := time.Now().UTC().Truncate(time.Millisecond)
		sid := uniqueSessionID("contract-hdr")

		if _, err := f.Create(ctx, store.SessionHeader{
			Version:   99,
			ID:        uniqueSessionID("bad-ver"),
			CreatedAt: now,
		}); !errors.Is(err, store.ErrUnsupportedVersion) {
			t.Fatalf("Create unsupported version err = %v, want ErrUnsupportedVersion", err)
		}

		header := store.SessionHeader{
			Version:       store.CurrentVersion,
			ID:            sid,
			Cwd:           "/tmp/work",
			CreatedAt:     now,
			ParentSession: "parent-0",
			Profile:       "assistant",
		}
		s, err := f.Create(ctx, header)
		if err != nil {
			t.Fatalf("Create failed: %v", err)
		}
		got, err := s.Header(ctx)
		if err != nil {
			t.Fatalf("Header failed: %v", err)
		}
		if got.ID != header.ID || got.Cwd != header.Cwd || got.Profile != header.Profile || got.ParentSession != header.ParentSession || got.Version != store.CurrentVersion {
			t.Fatalf("Header mismatch: got %+v, want %+v", got, header)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		// 重复创建同 ID 必须报错
		if dup, err := f.Create(ctx, header); err == nil {
			_ = dup.Close()
			t.Fatalf("expected error on duplicate Create(%s)", sid)
		}
	})

	t.Run("AppendAllTypesSetLeafAndReopen", func(t *testing.T) {
		ctx := context.Background()
		f := makeFactory(t)
		now := time.Now().UTC().Truncate(time.Millisecond)
		sid := uniqueSessionID("contract-tree")

		header := store.SessionHeader{
			Version:   store.CurrentVersion,
			ID:        sid,
			Cwd:       "/tmp/work",
			CreatedAt: now,
			Profile:   "default",
		}
		s, err := f.Create(ctx, header)
		if err != nil {
			t.Fatalf("Create failed: %v", err)
		}

		if _, hasLeaf, err := s.Leaf(ctx); err != nil || hasLeaf {
			t.Fatalf("initial Leaf = (%v, %v), want hasLeaf=false err=nil", hasLeaf, err)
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
			leaf, hasLeaf, err := s.Leaf(ctx)
			if err != nil || !hasLeaf || leaf != e.Base().ID {
				t.Fatalf("after Append(%s), Leaf = (%q, %v, %v)", e.Base().ID, leaf, hasLeaf, err)
			}
		}

		if err := s.SetLeaf(ctx, "e3"); err != nil {
			t.Fatalf("SetLeaf(e3) failed: %v", err)
		}
		if err := s.SetLeaf(ctx, ""); !errors.Is(err, store.ErrNoEntry) {
			t.Fatalf("SetLeaf('') err = %v, want ErrNoEntry", err)
		}
		if err := s.SetLeaf(ctx, "non-existent"); !errors.Is(err, store.ErrNoEntry) {
			t.Fatalf("SetLeaf(missing) err = %v, want ErrNoEntry", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("Close failed: %v", err)
		}

		reopened, err := f.Open(ctx, sid)
		if err != nil {
			t.Fatalf("Open(%s) failed: %v", sid, err)
		}
		defer func() { _ = reopened.Close() }()

		leaf, ok, err := reopened.Leaf(ctx)
		if err != nil || !ok || leaf != "e3" {
			t.Fatalf("reopened Leaf = (%q, %v, %v), want (e3, true, nil)", leaf, ok, err)
		}

		children, err := reopened.Children(ctx, "e1")
		if err != nil {
			t.Fatalf("Children(e1) failed: %v", err)
		}
		if len(children) != 2 || children[0] != "e2" || children[1] != "e4" {
			t.Fatalf("Children(e1) = %v, want [e2 e4]", children)
		}

		allEntries, err := reopened.Entries(ctx, "")
		if err != nil || len(allEntries) != len(entries) {
			t.Fatalf("Entries('') = (%d, %v), want %d", len(allEntries), err, len(entries))
		}

		sinceEntries, err := reopened.Entries(ctx, "e8")
		if err != nil {
			t.Fatalf("Entries(since=e8) failed: %v", err)
		}
		if len(sinceEntries) != 2 || sinceEntries[0].Base().ID != "e9" || sinceEntries[1].Base().ID != "e10" {
			t.Fatalf("Entries(since=e8) = %v, want [e9 e10]", sinceEntries)
		}
		if _, err := reopened.Entries(ctx, "missing"); !errors.Is(err, store.ErrNoEntry) {
			t.Fatalf("Entries(missing) err = %v, want ErrNoEntry", err)
		}

		gotCustomMsg, err := reopened.Get(ctx, "e5")
		if err != nil {
			t.Fatalf("Get(e5) failed: %v", err)
		}
		cm, ok := gotCustomMsg.(*store.CustomMessageEntry)
		if !ok || len(cm.Content) != 1 {
			t.Fatalf("unexpected custom message entry: %#v", gotCustomMsg)
		}
		if _, err := reopened.Get(ctx, "missing"); !errors.Is(err, store.ErrNoEntry) {
			t.Fatalf("Get(missing) err = %v, want ErrNoEntry", err)
		}
	})

	t.Run("AppendValidationErrors", func(t *testing.T) {
		ctx := context.Background()
		f := makeFactory(t)
		now := time.Now().UTC().Truncate(time.Millisecond)
		sid := uniqueSessionID("contract-val")

		s, err := f.Create(ctx, store.SessionHeader{
			Version:   store.CurrentVersion,
			ID:        sid,
			CreatedAt: now,
		})
		if err != nil {
			t.Fatalf("Create failed: %v", err)
		}
		defer func() { _ = s.Close() }()

		if err := s.Append(ctx, nil); err == nil {
			t.Fatal("expected error for Append(nil)")
		}
		if err := s.Append(ctx, &store.MessageEntry{
			BaseEntry: store.BaseEntry{Timestamp: now},
			Role:      "user",
			Payload:   json.RawMessage(`{}`),
		}); err == nil {
			t.Fatal("expected error for empty EntryID")
		}
		if err := s.Append(ctx, &store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "orphan", ParentID: "missing-parent", Timestamp: now},
			Role:      "user",
			Payload:   json.RawMessage(`{}`),
		}); !errors.Is(err, store.ErrNoEntry) {
			t.Fatalf("Append with missing parent err = %v, want ErrNoEntry", err)
		}

		root := &store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "e1", Timestamp: now},
			Role:      "user",
			Payload:   json.RawMessage(`{}`),
		}
		if err := s.Append(ctx, root); err != nil {
			t.Fatalf("Append(e1) failed: %v", err)
		}
		if err := s.Append(ctx, root); err == nil {
			t.Fatal("expected error for duplicate EntryID")
		}
	})

	t.Run("CloseIdempotencyAndClosedErrors", func(t *testing.T) {
		ctx := context.Background()
		f := makeFactory(t)
		s, err := f.Create(ctx, store.SessionHeader{
			Version:   store.CurrentVersion,
			ID:        uniqueSessionID("contract-close"),
			CreatedAt: time.Now().UTC(),
		})
		if err != nil {
			t.Fatalf("Create failed: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("first Close failed: %v", err)
		}
		if err := s.Close(); err != nil {
			t.Fatalf("second Close failed: %v", err)
		}
		if _, err := s.Header(ctx); err == nil {
			t.Fatal("expected Header error after Close")
		}
		if _, _, err := s.Leaf(ctx); err == nil {
			t.Fatal("expected Leaf error after Close")
		}
		if err := s.SetLeaf(ctx, ""); err == nil {
			t.Fatal("expected SetLeaf error after Close")
		}
		if _, err := s.Children(ctx, ""); err == nil {
			t.Fatal("expected Children error after Close")
		}
		if _, err := s.Entries(ctx, ""); err == nil {
			t.Fatal("expected Entries error after Close")
		}
		if _, err := s.Get(ctx, "e1"); err == nil {
			t.Fatal("expected Get error after Close")
		}
		if err := s.Append(ctx, &store.SessionInfoEntry{BaseEntry: store.BaseEntry{ID: "e1"}}); err == nil {
			t.Fatal("expected Append error after Close")
		}
	})
}
