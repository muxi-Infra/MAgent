package memory

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/storetest"
)

func TestMemoryStore_Contract(t *testing.T) {
	storetest.RunContractTests(t, func(t *testing.T) store.Factory {
		t.Helper()
		return NewFactory()
	})
}

func TestMemoryStore_EphemeralStandalone(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC()
	s, err := New(store.SessionHeader{
		Version:   store.CurrentVersion,
		ID:        "ephemeral-1",
		CreatedAt: now,
	})
	if err != nil {
		t.Fatalf("New failed: %v", err)
	}
	if err := s.Append(ctx, &store.MessageEntry{
		BaseEntry: store.BaseEntry{ID: "m1", Timestamp: now},
		Role:      "user",
		Payload:   json.RawMessage(`{"content":[{"type":"text","text":"hi"}]}`),
	}); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	leaf, ok, err := s.Leaf(ctx)
	if err != nil || !ok || leaf != "m1" {
		t.Fatalf("Leaf = (%v, %v, %v), want (m1, true, nil)", leaf, ok, err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if _, err := s.Header(ctx); !errors.Is(err, errStoreClosed) {
		t.Fatalf("expected errStoreClosed after Close, got %v", err)
	}

	// 验证 Version=0 自动归一化为 CurrentVersion，且拒绝纯空白 session ID。
	zeroVer, err := New(store.SessionHeader{ID: "  ephemeral-2  "})
	if err != nil {
		t.Fatalf("New with zero version failed: %v", err)
	}
	hdr, err := zeroVer.Header(ctx)
	if err != nil || hdr.Version != store.CurrentVersion || hdr.ID != "ephemeral-2" {
		t.Fatalf("normalized header mismatch: %+v err=%v", hdr, err)
	}
	if _, err := New(store.SessionHeader{ID: "   "}); !errors.Is(err, errEmptySessID) {
		t.Fatalf("expected errEmptySessID for whitespace ID, got %v", err)
	}
}
