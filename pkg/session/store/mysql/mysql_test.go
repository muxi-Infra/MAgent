package mysql_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/mysql"
	"github.com/muxi-Infra/MAgent/pkg/session/store/storetest"
)

var testSessionSeq atomic.Int64

func openTestDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("MAGENT_MYSQL_DSN"))
	if dsn == "" {
		t.Skip("set MAGENT_MYSQL_DSN to run MySQL store tests")
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("db.PingContext failed: %v", err)
	}
	if err := mysql.EnsureSchema(ctx, db); err != nil {
		t.Fatalf("EnsureSchema failed: %v", err)
	}
	return db
}

func TestMySQLNilDBGuards(t *testing.T) {
	if _, err := mysql.NewFactory(nil); err == nil {
		t.Fatal("NewFactory(nil) should return error")
	}
	if err := mysql.EnsureSchema(context.Background(), nil); err == nil {
		t.Fatal("EnsureSchema(nil) should return error")
	}
}

func TestMySQLEnsureSchemaIdempotent(t *testing.T) {
	db := openTestDB(t)
	ctx := context.Background()
	if err := mysql.EnsureSchema(ctx, db); err != nil {
		t.Fatalf("second EnsureSchema failed: %v", err)
	}
}

func TestMySQLStoreContract(t *testing.T) {
	db := openTestDB(t)
	storetest.RunContractTests(t, func(t *testing.T) store.Factory {
		f, err := mysql.NewFactory(db)
		if err != nil {
			t.Fatalf("NewFactory failed: %v", err)
		}
		return f
	})
}

func newTestSession(t *testing.T, ctx context.Context, prefix string) (*sql.DB, *mysql.Factory, string, store.Store) {
	t.Helper()
	db := openTestDB(t)
	f, err := mysql.NewFactory(db)
	if err != nil {
		t.Fatal(err)
	}
	sid := fmt.Sprintf("%s-%d-%d", prefix, time.Now().UnixNano(), testSessionSeq.Add(1))
	s, err := f.Create(ctx, store.SessionHeader{
		Version:   store.CurrentVersion,
		ID:        sid,
		CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = db.ExecContext(cleanCtx, `DELETE FROM entries WHERE session_id = ?`, sid)
		_, _ = db.ExecContext(cleanCtx, `DELETE FROM sessions WHERE id = ?`, sid)
	})
	return db, f, sid, s
}

func TestMySQLCloseDoesNotCloseSharedDB(t *testing.T) {
	ctx := context.Background()
	db, f, sid, s := newTestSession(t, ctx, "mysql-close")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// 宿主共享的 *sql.DB 必须保持可用。
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("shared *sql.DB closed unexpectedly: %v", err)
	}
	reopened, err := f.Open(ctx, sid)
	if err != nil {
		t.Fatalf("reopen after Close failed: %v", err)
	}
	_ = reopened.Close()
}

func TestMySQLConcurrentMultiInstanceWrites(t *testing.T) {
	ctx := context.Background()
	_, f, sid, initStore := newTestSession(t, ctx, "mysql-conc")
	now := time.Now().UTC().Truncate(time.Millisecond)
	if err := initStore.Append(ctx, &store.MessageEntry{
		BaseEntry: store.BaseEntry{ID: "root", Timestamp: now},
		Role:      "user",
		Payload:   json.RawMessage(`{"content":[{"type":"text","text":"root"}]}`),
	}); err != nil {
		t.Fatal(err)
	}
	_ = initStore.Close()

	// 模拟多个独立实例同时打开同一会话并发写入。
	const workers = 4
	const perWorker = 10
	stores := make([]store.Store, workers)
	for i := range stores {
		st, err := f.Open(ctx, sid)
		if err != nil {
			t.Fatal(err)
		}
		stores[i] = st
		defer func(st store.Store) { _ = st.Close() }(st)
	}

	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerIdx int, st store.Store) {
			defer wg.Done()
			parent := store.EntryID("root")
			for j := 0; j < perWorker; j++ {
				id := store.EntryID(fmt.Sprintf("w%d-%d", workerIdx, j))
				if err := st.Append(ctx, &store.MessageEntry{
					BaseEntry: store.BaseEntry{ID: id, ParentID: parent, Timestamp: now},
					Role:      "user",
					Payload:   json.RawMessage(`{"content":[{"type":"text","text":"msg"}]}`),
				}); err != nil {
					errs <- err
					return
				}
				parent = id
			}
		}(w, stores[w])
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Append failed: %v", err)
	}

	verifier, err := f.Open(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = verifier.Close() }()

	entries, err := verifier.Entries(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	wantTotal := 1 + workers*perWorker
	if len(entries) != wantTotal {
		t.Fatalf("len(entries) = %d, want %d", len(entries), wantTotal)
	}

	seen := make(map[store.EntryID]bool, len(entries))
	for _, e := range entries {
		base := e.Base()
		if seen[base.ID] {
			t.Fatalf("duplicate entry id %q", base.ID)
		}
		if base.ParentID != "" && !seen[base.ParentID] {
			t.Fatalf("orphan parent %q for %q", base.ParentID, base.ID)
		}
		seen[base.ID] = true
	}

	leaf, hasLeaf, err := verifier.Leaf(ctx)
	if err != nil || !hasLeaf {
		t.Fatalf("Leaf = (%q, %v, %v), want hasLeaf=true", leaf, hasLeaf, err)
	}
	if leaf != entries[len(entries)-1].Base().ID {
		t.Fatalf("Leaf = %q, want last appended entry %q", leaf, entries[len(entries)-1].Base().ID)
	}
}

func TestMySQLConcurrentAppendAndSetLeaf(t *testing.T) {
	ctx := context.Background()
	_, f, sid, initStore := newTestSession(t, ctx, "mysql-leaf-race")
	now := time.Now().UTC().Truncate(time.Millisecond)
	seed := []store.Entry{
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "root", Timestamp: now}, Role: "user", Payload: json.RawMessage(`{}`)},
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "branch-a", ParentID: "root", Timestamp: now}, Role: "user", Payload: json.RawMessage(`{}`)},
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "branch-b", ParentID: "root", Timestamp: now}, Role: "user", Payload: json.RawMessage(`{}`)},
	}
	for _, e := range seed {
		if err := initStore.Append(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	_ = initStore.Close()

	stAppend, err := f.Open(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stAppend.Close() }()

	stLeaf, err := f.Open(ctx, sid)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = stLeaf.Close() }()

	const iterations = 15
	var wg sync.WaitGroup
	errs := make(chan error, iterations*2)

	wg.Add(1)
	go func() {
		defer wg.Done()
		parent := store.EntryID("root")
		for i := 0; i < iterations; i++ {
			id := store.EntryID(fmt.Sprintf("app-%d", i))
			if err := stAppend.Append(ctx, &store.MessageEntry{
				BaseEntry: store.BaseEntry{ID: id, ParentID: parent, Timestamp: now},
				Role:      "user",
				Payload:   json.RawMessage(`{}`),
			}); err != nil {
				errs <- err
				return
			}
			parent = id
		}
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		targets := []store.EntryID{"branch-a", "branch-b"}
		for i := 0; i < iterations; i++ {
			if err := stLeaf.SetLeaf(ctx, targets[i%len(targets)]); err != nil {
				errs <- err
				return
			}
		}
	}()

	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent Append/SetLeaf failed: %v", err)
	}

	entries, err := stAppend.Entries(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != len(seed)+iterations {
		t.Fatalf("len(entries) = %d, want %d", len(entries), len(seed)+iterations)
	}
	leaf, hasLeaf, err := stLeaf.Leaf(ctx)
	if err != nil || !hasLeaf {
		t.Fatalf("Leaf = (%q, %v, %v), want hasLeaf=true", leaf, hasLeaf, err)
	}
	if _, err := stAppend.Get(ctx, leaf); err != nil {
		t.Fatalf("final Leaf %q does not exist: %v", leaf, err)
	}
}

func TestMySQLLargePayloadWithinPacketLimit(t *testing.T) {
	ctx := context.Background()
	_, _, _, s := newTestSession(t, ctx, "mysql-large")
	defer func() { _ = s.Close() }()

	bigText := strings.Repeat("a", 512*1024)
	payload, _ := json.Marshal(map[string]string{"text": bigText})
	if err := s.Append(ctx, &store.MessageEntry{
		BaseEntry: store.BaseEntry{ID: "big-1", Timestamp: time.Now().UTC()},
		Role:      "user",
		Payload:   payload,
	}); err != nil {
		t.Fatalf("Append large payload failed: %v", err)
	}
	got, err := s.Get(ctx, "big-1")
	if err != nil {
		t.Fatalf("Get large payload failed: %v", err)
	}
	if len(got.(*store.MessageEntry).Payload) != len(payload) {
		t.Fatalf("large payload size mismatch: got %d, want %d", len(got.(*store.MessageEntry).Payload), len(payload))
	}
}
