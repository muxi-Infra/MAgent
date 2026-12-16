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
)

func TestOpenRecoversTruncatedTailOnlyWhenOptedIn(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	writeValid := func(path string) {
		s, err := jsonl.Create(ctx, path, store.SessionHeader{Version: jsonl.CurrentVersion, ID: "s", CreatedAt: time.Now()})
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Append(ctx, &store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: "e1", Timestamp: time.Now()},
			Role:      "user",
			Payload:   json.RawMessage(`{"content":[{"type":"text","text":"hi"}]}`),
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	appendPartial := func(path string) {
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.WriteString(`{"type":"message","id":"trunc`); err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}

	strict := filepath.Join(dir, "strict.jsonl")
	writeValid(strict)
	appendPartial(strict)
	if _, err := jsonl.Open(ctx, strict); err == nil {
		t.Fatal("默认 Open 遇到截断尾部应失败")
	} else {
		var corrupt *session.CorruptSessionError
		if !errors.As(err, &corrupt) {
			t.Fatalf("期望 CorruptSessionError，得到 %v", err)
		}
	}

	recoverable := filepath.Join(dir, "recover.jsonl")
	writeValid(recoverable)
	appendPartial(recoverable)
	st, err := jsonl.OpenWithOptions(ctx, recoverable, jsonl.Options{RecoverTruncatedTail: true})
	if err != nil {
		t.Fatalf("开启恢复后应成功打开: %v", err)
	}
	if !st.RecoveredTail() {
		t.Fatal("RecoveredTail 应为 true")
	}
	entries, err := st.Entries(ctx, "")
	if err != nil || len(entries) != 1 || entries[0].Base().ID != "e1" {
		t.Fatalf("恢复后应保留完整记录: %v %v", entries, err)
	}
	// 恢复后可继续追加
	if err := st.Append(ctx, &store.MessageEntry{
		BaseEntry: store.BaseEntry{ID: "e2", ParentID: "e1", Timestamp: time.Now()},
		Role:      "assistant",
		Payload:   json.RawMessage(`{"content":[{"type":"text","text":"ok"}]}`),
	}); err != nil {
		t.Fatalf("恢复后追加失败: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := jsonl.Open(ctx, recoverable)
	if err != nil {
		t.Fatalf("再次严格打开失败: %v", err)
	}
	defer func() { _ = st2.Close() }()
	if st2.RecoveredTail() {
		t.Fatal("正常文件 RecoveredTail 应为 false")
	}
	entries, err = st2.Entries(ctx, "")
	if err != nil || len(entries) != 2 {
		t.Fatalf("entries = %v err=%v", entries, err)
	}

	// 首行 Header 本身不完整时不应被截断成空文件，保留损坏现场
	brokenHeader := filepath.Join(dir, "broken-header.jsonl")
	rawBroken := `{"version":1,"id":"half`
	if err := os.WriteFile(brokenHeader, []byte(rawBroken), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := jsonl.OpenWithOptions(ctx, brokenHeader, jsonl.Options{RecoverTruncatedTail: true}); err == nil {
		t.Fatal("首行损坏应打开失败")
	}
	content, err := os.ReadFile(brokenHeader)
	if err != nil || string(content) != rawBroken {
		t.Fatalf("首行损坏不应清空原文件: content=%q err=%v", string(content), err)
	}
}
