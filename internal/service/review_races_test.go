package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// hookStoreFactory 在边界包裹 store.Factory，方便在 OpenSession 读取历史树时精确制造慢 I/O 窗口复现并发竞态。
type hookStoreFactory struct {
	base         store.Factory
	onEntries    func(sessionID string)
	onAfterClose func(sessionID string)
}

func (f *hookStoreFactory) Create(ctx context.Context, header store.SessionHeader) (store.Store, error) {
	return f.base.Create(ctx, header)
}

func (f *hookStoreFactory) Open(ctx context.Context, sessionID string) (store.Store, error) {
	st, err := f.base.Open(ctx, sessionID)
	if err != nil {
		return nil, err
	}
	return &hookStore{Store: st, sessionID: sessionID, onEntries: f.onEntries, onAfterClose: f.onAfterClose}, nil
}

type hookStore struct {
	store.Store
	sessionID    string
	onEntries    func(sessionID string)
	onAfterClose func(sessionID string)
}

func (s *hookStore) Entries(ctx context.Context, since store.EntryID) ([]store.Entry, error) {
	if s.onEntries != nil {
		s.onEntries(s.sessionID)
	}
	return s.Store.Entries(ctx, since)
}

func (s *hookStore) Close() error {
	err := s.Store.Close()
	if s.onAfterClose != nil {
		s.onAfterClose(s.sessionID)
	}
	return err
}

type hookSessionStoreProvider struct {
	persistent store.Factory
	ephemeral  store.Factory
}

func (p *hookSessionStoreProvider) ForRun(ephemeral bool) store.Factory {
	if ephemeral {
		return p.ephemeral
	}
	return p.persistent
}

func TestLaunchRunConcurrencyNoNilPanicOrDrainEscape(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	openEntered := make(chan struct{})
	openRelease := make(chan struct{})
	var openOnce, releaseOnce sync.Once
	releaseOpen := func() { releaseOnce.Do(func() { close(openRelease) }) }
	defer releaseOpen()

	env.svc.deps.SessionStore = &hookSessionStoreProvider{
		persistent: &hookStoreFactory{
			base: env.store.ForRun(false),
			onEntries: func(_ string) {
				openOnce.Do(func() {
					close(openEntered)
					<-openRelease
				})
			},
		},
		ephemeral: env.store.ForRun(true),
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1"},
	})

	sess, err := env.svc.CreateSession(ctx, "app1", "u1", "assistant", "启动并发测试")
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}

	startDone := make(chan struct {
		stream *RunStream
		err    error
	}, 1)
	go func() {
		st, err := env.svc.StartSessionRun(ctx, "app1", "u1", sess.SessionID, UserInput{Text: "hello"})
		startDone <- struct {
			stream *RunStream
			err    error
		}{st, err}
	}()

	<-openEntered

	// 在 OpenSession 尚未返回前：
	// 1) 同会话并发二次 StartSessionRun 必须返回 ErrSessionBusy；
	if _, err := env.svc.StartSessionRun(ctx, "app1", "u1", sess.SessionID, UserInput{Text: "dup"}); !errors.Is(err, ErrSessionBusy) {
		t.Fatalf("concurrent StartSessionRun during startup err=%v, want ErrSessionBusy", err)
	}
	// 2) 并发 GetSessionSnapshot / ListMessages / Steer / Abort 绝不可触发 nil pointer panic 或 Data Race。
	if _, err := env.svc.GetSessionSnapshot(ctx, "app1", "u1", sess.SessionID); err != nil {
		t.Fatalf("GetSessionSnapshot during startup failed: %v", err)
	}
	if _, err := env.svc.ListMessages(ctx, "app1", "u1", sess.SessionID, "", 20); err != nil {
		t.Fatalf("ListMessages during startup failed: %v", err)
	}
	if _, err := env.svc.Steer(ctx, "app1", "u1", sess.SessionID, UserInput{Text: "steer"}); !errors.Is(err, ErrRunNotActive) {
		t.Fatalf("Steer during startup err=%v, want ErrRunNotActive", err)
	}
	if _, err := env.svc.Abort(ctx, "app1", "u1", sess.SessionID); !errors.Is(err, ErrRunNotActive) {
		t.Fatalf("Abort during startup err=%v, want ErrRunNotActive", err)
	}

	// 3) 若在 OpenSession 期间触发 Drain，待 OpenSession 返回后不得逃逸启动新 Run。
	drainDone := make(chan error, 1)
	go func() {
		dctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		drainDone <- env.svc.Drain(dctx)
	}()
	waitUntil(t, 2*time.Second, func() bool {
		return errors.Is(env.svc.Ready(ctx), ErrServiceDraining)
	})

	releaseOpen()
	res := <-startDone
	if res.stream != nil {
		res.stream.Close()
	}
	if !errors.Is(res.err, ErrServiceDraining) {
		t.Fatalf("StartSessionRun released after Drain err=%v, want ErrServiceDraining", res.err)
	}
	if err := <-drainDone; err != nil {
		t.Fatalf("Drain failed: %v", err)
	}
}

func TestListMessagesDuringSettlingStoreClose(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	closeEntered := make(chan struct{})
	closeRelease := make(chan struct{})
	var closeTriggered atomic.Bool
	var releaseOnce sync.Once
	releaseClose := func() { releaseOnce.Do(func() { close(closeRelease) }) }
	defer releaseClose()
	env.svc.deps.SessionStore = &hookSessionStoreProvider{
		persistent: &hookStoreFactory{
			base: env.store.ForRun(false),
			onAfterClose: func(_ string) {
				if closeTriggered.CompareAndSwap(false, true) {
					close(closeEntered)
					<-closeRelease
				}
			},
		},
		ephemeral: env.store.ForRun(true),
	}

	env.provider.handlers = []func(context.Context, int, *ai.Model, ai.RequestContext, *ai.AssistantMessageEventSink){
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.ToolCall{ID: "c1", Name: "bash", Arguments: []byte(`{"command":"echo 1"}`)}},
				StopReason: ai.StopReasonToolUse,
				Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
			})
		},
		func(_ context.Context, _ int, model *ai.Model, _ ai.RequestContext, sink *ai.AssistantMessageEventSink) {
			sink.Done(&ai.AssistantMessage{
				Provider:   model.Provider,
				Model:      model.ID,
				Content:    []ai.Content{ai.TextContent{Text: "done"}},
				StopReason: ai.StopReasonStop,
				Usage:      ai.Usage{Input: 10, Output: 5, Total: 15},
			})
		},
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "coder", Provider: "openai", Model: "m1", Sandbox: true},
	})

	stream, err := env.svc.StartRun(ctx, "app1", "u1", StartRunRequest{
		AgentID: "coder",
		Input:   UserInput{Text: "跑命令"},
	})
	if err != nil {
		t.Fatalf("StartRun failed: %v", err)
	}

	// 等待进入 Store.Close() 完成之后、activeRuns 摘除之前的窗口。
	<-closeEntered
	page, err := env.svc.ListMessages(ctx, "app1", "u1", stream.SessionID, "", 50)
	releaseClose()
	if err != nil {
		t.Fatalf("ListMessages during settling store close must not fail with store closed, got err=%v", err)
	}
	if len(page.Messages) == 0 {
		t.Fatalf("expected persisted messages during settling, got %+v", page)
	}
	collectStream(t, stream, 5*time.Second)
}

func TestArchiveSessionBlocksConcurrentStartSessionRun(t *testing.T) {
	ctx := context.Background()
	env := newTestEnv(t)

	ossEntered := make(chan struct{})
	ossRelease := make(chan struct{})
	var ossReleaseOnce sync.Once
	releaseOSS := func() { ossReleaseOnce.Do(func() { close(ossRelease) }) }
	defer releaseOSS()
	env.svc.deps.Offload = &blockingOffloadService{
		base: env.offload,
		onDelete: func() {
			close(ossEntered)
			<-ossRelease
		},
	}

	env.mountRuntime("app1", []runtime.AgentProfile{
		{Name: "assistant", Provider: "openai", Model: "m1"},
	})

	sess, err := env.svc.CreateSession(ctx, "app1", "u1", "assistant", "归档竞态测试")
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}

	archDone := make(chan error, 1)
	go func() {
		_, err := env.svc.ArchiveSession(ctx, "app1", "u1", sess.SessionID)
		archDone <- err
	}()

	<-ossEntered

	// 归档正在清理 OSS 期间，同会话禁止并发启动新 Run。
	stream, err := env.svc.StartSessionRun(ctx, "app1", "u1", sess.SessionID, UserInput{Text: "should be blocked"})
	if stream != nil {
		stream.Close()
	}
	if !errors.Is(err, ErrSessionBusy) && !errors.Is(err, ErrSessionArchived) {
		t.Fatalf("StartSessionRun during ArchiveSession err=%v, want ErrSessionBusy or ErrSessionArchived", err)
	}

	releaseOSS()
	if err := <-archDone; err != nil {
		t.Fatalf("ArchiveSession failed: %v", err)
	}
	rec, err := env.store.GetSession(ctx, "app1", "u1", sess.SessionID)
	if err != nil || rec.Status != storage.SessionStatusArchived {
		t.Fatalf("expected archived session, got %+v err=%v", rec, err)
	}
}

type blockingOffloadService struct {
	base     storage.OffloadService
	onDelete func()
}

func (b *blockingOffloadService) ForSession(appID, sessionID string) session.OffloadStore {
	return b.base.ForSession(appID, sessionID)
}

func (b *blockingOffloadService) DeleteSession(ctx context.Context, appID, sessionID string) error {
	if b.onDelete != nil {
		b.onDelete()
	}
	return b.base.DeleteSession(ctx, appID, sessionID)
}
