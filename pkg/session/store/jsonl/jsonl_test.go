package jsonl_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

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

func TestCreateNestedDirAndDirectOpen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "nested", "deep", "session.jsonl")
	now := time.Now().UTC().Truncate(time.Millisecond)

	header := store.SessionHeader{
		Version:   store.CurrentVersion,
		ID:        "sess-nested",
		Cwd:       "/tmp/work",
		Profile:   "default",
		CreatedAt: now,
	}

	s, err := jsonl.Create(ctx, path, header)
	if err != nil {
		t.Fatalf("Create nested dir failed: %v", err)
	}
	if err := s.Append(ctx, &store.MessageEntry{
		BaseEntry: store.BaseEntry{ID: "e1", Timestamp: now},
		Role:      "user",
		Payload:   json.RawMessage(`{"content":[{"type":"text","text":"hi"}]}`),
	}); err != nil {
		_ = s.Close()
		t.Fatalf("Append failed: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	reopened, err := jsonl.Open(ctx, path)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	gotHeader, err := reopened.Header(ctx)
	if err != nil || gotHeader.ID != header.ID || gotHeader.Profile != header.Profile {
		t.Fatalf("Header = (%+v, %v), want ID=%q Profile=%q", gotHeader, err, header.ID, header.Profile)
	}
	gotEntry, err := reopened.Get(ctx, "e1")
	if err != nil {
		t.Fatalf("Get(e1) failed: %v", err)
	}
	msg, ok := gotEntry.(*store.MessageEntry)
	if !ok || msg.Role != "user" {
		t.Fatalf("unexpected entry: %#v", gotEntry)
	}

	// Factory 应拒绝路径穿越与非法分隔符 sessionID
	f := jsonl.NewFactory(t.TempDir(), jsonl.Options{})
	for _, badID := range []string{"", " ", ".", "..", "../escape", "sub/sess", `sub\sess`} {
		if st, err := f.Create(ctx, store.SessionHeader{ID: badID, CreatedAt: now}); err == nil {
			_ = st.Close()
			t.Fatalf("Factory.Create(%q) expected error, got nil", badID)
		}
		if st, err := f.Open(ctx, badID); err == nil {
			_ = st.Close()
			t.Fatalf("Factory.Open(%q) expected error, got nil", badID)
		}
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
