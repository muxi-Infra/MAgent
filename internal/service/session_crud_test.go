package service

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

func TestCreateListAndArchiveSession(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)
	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1", Sandbox: true},
	})

	// 未知 agent_id 或超长标题应拦截。
	if _, err := env.svc.CreateSession(ctx, "app1", "u1", "missing", "hi"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("CreateSession unknown agent err=%v, want ErrNotFound", err)
	}
	if _, err := env.svc.CreateSession(ctx, "app1", "u1", "assistant", strings.Repeat("a", 256)); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("CreateSession long title err=%v, want ErrInvalidArgument", err)
	}

	// 正常创建持久化会话不应提前打开沙箱。
	view, err := env.svc.CreateSession(ctx, "app1", "u1", "assistant", "订单退款咨询")
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	if view.SessionID == "" || view.AgentID != "assistant" || view.Status != storage.SessionStatusActive {
		t.Fatalf("unexpected SessionView: %+v", view)
	}
	if len(env.workspace.opens) != 0 {
		t.Fatalf("CreateSession must not open sandbox early, opens=%d", len(env.workspace.opens))
	}

	// 列表查询仅返回当前 (app_id, user_id) 归属会话。
	items, total, err := env.svc.ListSessions(ctx, "app1", "u1", storage.SessionStatusActive, 1, 20)
	if err != nil || total != 1 || len(items) != 1 || items[0].SessionID != view.SessionID {
		t.Fatalf("ListSessions u1 = (%+v, %d, %v), want 1 item", items, total, err)
	}
	otherItems, otherTotal, err := env.svc.ListSessions(ctx, "app1", "u2", storage.SessionStatusActive, 1, 20)
	if err != nil || otherTotal != 0 || len(otherItems) != 0 {
		t.Fatalf("ListSessions u2 = (%+v, %d, %v), want 0", otherItems, otherTotal, err)
	}

	// 跨用户/跨应用归档返回 ErrForbidden (403)，不存在返回 ErrNotFound (404)。
	if _, err := env.svc.ArchiveSession(ctx, "app1", "u2", view.SessionID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("cross-user ArchiveSession err=%v, want ErrForbidden", err)
	}
	if _, err := env.svc.ArchiveSession(ctx, "app1", "u1", "sess_missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing ArchiveSession err=%v, want ErrNotFound", err)
	}

	// OSS 清理失败时必须中断归档且不把 DB 标为 archived，方便调用方幂等重试。
	env.offload.deleteErr = errSimulatedOSS
	if _, err := env.svc.ArchiveSession(ctx, "app1", "u1", view.SessionID); !errors.Is(err, errSimulatedOSS) {
		t.Fatalf("ArchiveSession with OSS error = %v, want %v", err, errSimulatedOSS)
	}
	rec, err := env.store.GetSession(ctx, "app1", "u1", view.SessionID)
	if err != nil || rec.Status != storage.SessionStatusActive {
		t.Fatalf("session must stay active after OSS delete failure: rec=%+v err=%v", rec, err)
	}

	// 恢复 OSS 后归档成功，并支持幂等重入。
	env.offload.deleteErr = nil
	archived, err := env.svc.ArchiveSession(ctx, "app1", "u1", view.SessionID)
	if err != nil || archived.Status != storage.SessionStatusArchived {
		t.Fatalf("ArchiveSession = (%+v, %v), want archived", archived, err)
	}
	if len(env.offload.deleted) != 1 || env.offload.deleted[0] != "app1/"+view.SessionID {
		t.Fatalf("expected OSS DeleteSession for app1/%s, got %v", view.SessionID, env.offload.deleted)
	}
	archivedAgain, err := env.svc.ArchiveSession(ctx, "app1", "u1", view.SessionID)
	if err != nil || archivedAgain.Status != storage.SessionStatusArchived {
		t.Fatalf("idempotent ArchiveSession = (%+v, %v), want archived", archivedAgain, err)
	}
}
