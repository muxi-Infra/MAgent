package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

func TestGetSessionSnapshotAndListMessagesIdle(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1"},
	})

	view, err := env.svc.CreateSession(ctx, "app1", "u1", "assistant", "历史查询")
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}

	// 通过真实 SessionStore 写入模型变更与 3 条主分支消息。
	st, err := env.store.ForRun(false).Open(ctx, view.SessionID)
	if err != nil {
		t.Fatalf("open session store failed: %v", err)
	}
	t0 := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	appendMsg := func(id, parent store.EntryID, role string, msg any, at time.Time) {
		t.Helper()
		raw, err := json.Marshal(msg)
		if err != nil {
			t.Fatal(err)
		}
		if err := st.Append(ctx, &store.MessageEntry{
			BaseEntry: store.BaseEntry{ID: id, ParentID: parent, Timestamp: at},
			Role:      role,
			Payload:   raw,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Append(ctx, &store.ModelChangeEntry{
		BaseEntry: store.BaseEntry{ID: "e0", Timestamp: t0},
		Provider:  "openai",
		ModelID:   "m1",
	}); err != nil {
		t.Fatal(err)
	}
	appendMsg("e1", "e0", "user", &ai.UserMessage{Content: []ai.Content{ai.TextContent{Text: "第一句"}}, Timestamp: t0.Add(time.Second)}, t0.Add(time.Second))
	appendMsg("e2", "e1", "assistant", &ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: "回复一"}}, Timestamp: t0.Add(2 * time.Second)}, t0.Add(2*time.Second))
	appendMsg("e3", "e2", "user", &ai.UserMessage{Content: []ai.Content{ai.TextContent{Text: "第二句"}}, Timestamp: t0.Add(3 * time.Second)}, t0.Add(3*time.Second))
	_ = st.Close()

	// 跨用户返回 403，不存在返回 404。
	if _, err := env.svc.GetSessionSnapshot(ctx, "app1", "u2", view.SessionID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("cross-user snapshot err=%v, want ErrForbidden", err)
	}
	if _, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", "sess_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing snapshot err=%v, want ErrNotFound", err)
	}

	// 空闲快照包含当前 Profile 元数据与 LeafID，无活跃 Run。
	snap, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", view.SessionID)
	if err != nil {
		t.Fatalf("GetSessionSnapshot failed: %v", err)
	}
	if snap.SessionID != view.SessionID || snap.AgentID != "assistant" || snap.Provider != "openai" || snap.Model != "m1" || snap.LeafID != "e3" {
		t.Fatalf("unexpected snapshot: %+v", snap)
	}
	if snap.IsStreaming || snap.ActiveRunID != "" || snap.LastEventID != 0 {
		t.Fatalf("idle snapshot should not be streaming: %+v", snap)
	}
	if snap.PendingApprovals == nil || len(snap.PendingApprovals) != 0 || snap.PendingToolCalls == nil || len(snap.PendingToolCalls) != 0 {
		t.Fatalf("expected non-nil empty slices for pending fields: %+v", snap)
	}

	// 原始消息倒序分页，每页内部时间正序。
	if _, err := env.svc.ListMessages(ctx, "app1", "u1", view.SessionID, "", 201); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("limit > 200 err=%v, want ErrInvalidArgument", err)
	}
	page1, err := env.svc.ListMessages(ctx, "app1", "u1", view.SessionID, "", 2)
	if err != nil {
		t.Fatalf("ListMessages page1 failed: %v", err)
	}
	if !page1.HasMore || page1.ActiveRunID != "" || page1.AfterEventID != nil || len(page1.Messages) != 2 {
		t.Fatalf("unexpected page1: %+v", page1)
	}
	// 空闲态 ListMessages 序列化时必须省略 after_event_id 与 active_run_id。
	rawIdlePage, err := json.Marshal(page1)
	if err != nil {
		t.Fatalf("marshal idle MessagePage failed: %v", err)
	}
	if strings.Contains(string(rawIdlePage), `"after_event_id"`) || strings.Contains(string(rawIdlePage), `"active_run_id"`) {
		t.Fatalf("idle MessagePage must omit after_event_id and active_run_id, got %s", rawIdlePage)
	}
	if page1.Messages[0].EntryID != "e2" || page1.Messages[1].EntryID != "e3" {
		t.Fatalf("page1 order = [%s, %s], want [e2, e3]", page1.Messages[0].EntryID, page1.Messages[1].EntryID)
	}
	if page1.Messages[0].Role != "assistant" || page1.Messages[1].Role != "user" {
		t.Fatalf("unexpected roles: %+v", page1.Messages)
	}

	page2, err := env.svc.ListMessages(ctx, "app1", "u1", view.SessionID, page1.Messages[0].EntryID, 2)
	if err != nil {
		t.Fatalf("ListMessages page2 failed: %v", err)
	}
	if page2.HasMore || len(page2.Messages) != 1 || page2.Messages[0].EntryID != "e1" {
		t.Fatalf("unexpected page2: %+v", page2)
	}

	if _, err := env.svc.ListMessages(ctx, "app1", "u1", view.SessionID, "unknown_entry", 10); !errors.Is(err, ErrNotFound) {
		t.Fatalf("unknown before_id err=%v, want ErrNotFound", err)
	}

	// Q5：当原 Profile 从最新激活配置中删除后，只读快照仍返回 200 OK 并从历史 ModelChangeEntry 回退模型信息。
	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "other-agent", Provider: "openai", Model: "m2"},
	})
	degradedSnap, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", view.SessionID)
	if err != nil {
		t.Fatalf("GetSessionSnapshot with deleted profile should degrade to 200 OK, got err=%v", err)
	}
	if degradedSnap.Provider != "openai" || degradedSnap.Model != "m1" || len(degradedSnap.Tools) != 0 || degradedSnap.LeafID != "e3" {
		t.Fatalf("unexpected degraded snapshot: %+v", degradedSnap)
	}
}

func TestListMessagesActiveZeroEventAfterEventIDJSON(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	rt := env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1"},
	})

	view, err := env.svc.CreateSession(ctx, "app1", "u1", "assistant", "零事件游标测试")
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}

	// 1. 空闲态通过真实 ListMessages 返回值校验：序列化省略 after_event_id。
	idlePage, err := env.svc.ListMessages(ctx, "app1", "u1", view.SessionID, "", 50)
	if err != nil {
		t.Fatalf("idle ListMessages failed: %v", err)
	}
	rawIdle, err := json.Marshal(idlePage)
	if err != nil {
		t.Fatalf("marshal idle page failed: %v", err)
	}
	if strings.Contains(string(rawIdle), `"after_event_id"`) {
		t.Fatalf("expected idle ListMessages JSON to omit after_event_id, got %s", rawIdle)
	}

	// 2. 活跃 Run 零事件态（broadcaster 尚未发出任何帧，LastEventID == 0）：
	// 通过真实 ListMessages 返回值校验序列化保留 "after_event_id":0。
	st, err := env.store.ForRun(false).Open(ctx, view.SessionID)
	if err != nil {
		t.Fatalf("open session store failed: %v", err)
	}
	sess, err := rt.OpenSession(ctx, st, "assistant")
	if err != nil {
		_ = st.Close()
		t.Fatalf("OpenSession failed: %v", err)
	}
	broadcaster := newRunBroadcaster(view.SessionID, "run_zero_event", 16, env.svc.newID)
	run := &activeRun{
		runID:          "run_zero_event",
		sessionID:      view.SessionID,
		appID:          "app1",
		userID:         "u1",
		agentID:        "assistant",
		sess:           sess,
		broadcaster:    broadcaster,
		settledBarrier: make(chan struct{}),
	}
	env.svc.mu.Lock()
	env.svc.activeRuns[view.SessionID] = run
	env.svc.mu.Unlock()
	defer func() {
		env.svc.mu.Lock()
		delete(env.svc.activeRuns, view.SessionID)
		env.svc.mu.Unlock()
		broadcaster.Drain()
		_ = sess.Close(context.Background())
	}()

	activePage, err := env.svc.ListMessages(ctx, "app1", "u1", view.SessionID, "", 50)
	if err != nil {
		t.Fatalf("active zero-event ListMessages failed: %v", err)
	}
	if activePage.ActiveRunID != "run_zero_event" || activePage.AfterEventID == nil || *activePage.AfterEventID != 0 {
		t.Fatalf("unexpected active zero-event page: %+v", activePage)
	}
	rawActive, err := json.Marshal(activePage)
	if err != nil {
		t.Fatalf("marshal active page failed: %v", err)
	}
	if !strings.Contains(string(rawActive), `"after_event_id":0`) {
		t.Fatalf("expected active zero-event ListMessages JSON to preserve after_event_id:0, got %s", rawActive)
	}
}
