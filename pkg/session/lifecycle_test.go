package session

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
)

func TestLifecycle_ValidTransitions(t *testing.T) {
	ctx := t.Context()
	l := newLifecycle()

	if l.Phase() != phaseIdle || !l.IsIdle() {
		t.Fatalf("initial phase = %v, want idle", l.Phase())
	}

	// idle -> changing -> idle
	finishChange, err := l.TryBeginChange(ctx)
	if err != nil {
		t.Fatalf("TryBeginChange: %v", err)
	}
	if l.Phase() != phaseChanging || l.IsIdle() {
		t.Fatalf("phase = %v, want changing", l.Phase())
	}
	finishChange()
	if l.Phase() != phaseIdle {
		t.Fatalf("phase after finishChange = %v, want idle", l.Phase())
	}

	// idle -> running -> suspended -> running -> finishing -> idle
	var startedHook bool
	r, err := l.TryStartRun(ctx, nil, func() { startedHook = true })
	if err != nil {
		t.Fatalf("TryStartRun: %v", err)
	}
	if !startedHook || l.Phase() != phaseRunning {
		t.Fatalf("startedHook=%v phase=%v", startedHook, l.Phase())
	}
	if err := l.Suspend("hitl-1"); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	if l.Phase() != phaseSuspended {
		t.Fatalf("phase = %v, want suspended", l.Phase())
	}
	if err := l.Resume("hitl-1"); err != nil {
		t.Fatalf("Resume: %v", err)
	}
	if l.Phase() != phaseRunning {
		t.Fatalf("phase = %v, want running", l.Phase())
	}
	l.MarkFinishing(r, nil)
	if l.Phase() != phaseFinishing {
		t.Fatalf("phase = %v, want finishing", l.Phase())
	}

	var compactTriggered bool
	r.compact = &CompactOptions{CustomInstructions: "custom"}
	l.FinishRun(r, nil, func(opts CompactOptions, fin func()) {
		compactTriggered = opts.CustomInstructions == "custom"
		if l.Phase() != phaseChanging {
			t.Fatalf("phase during pending compact = %v, want changing", l.Phase())
		}
		fin()
	})
	if !compactTriggered || l.Phase() != phaseIdle {
		t.Fatalf("compactTriggered=%v phase=%v", compactTriggered, l.Phase())
	}

	// idle -> closed
	wait, already, done := l.BeginClose(nil, nil)
	if already || wait != nil {
		t.Fatalf("unexpected BeginClose result: wait=%v already=%v", wait, already)
	}
	l.CompleteClose(nil)
	<-done
	if l.Phase() != phaseClosed {
		t.Fatalf("phase = %v, want closed", l.Phase())
	}
}

func TestLifecycle_IllegalTransitions(t *testing.T) {
	ctx := t.Context()
	l := newLifecycle()
	q := &inputQueue{}

	// idle 时不能入队、取消、挂起、恢复
	if _, _, err := l.EnqueueAtomically(ctx, q, true, Input{Text: "hi"}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("EnqueueAtomically while idle = %v, want ErrNotRunning", err)
	}
	if _, err := l.RequestAbort(nil); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("RequestAbort while idle = %v, want ErrNotRunning", err)
	}
	if err := l.Suspend("x"); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("Suspend while idle = %v, want ErrInvalidState", err)
	}
	if err := l.Resume("x"); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("Resume while idle = %v, want ErrInvalidState", err)
	}

	// changing 时拒绝 Run / Change
	finishChange, err := l.TryBeginChange(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.TryStartRun(ctx, nil, nil); !errors.Is(err, ErrBusy) {
		t.Fatalf("TryStartRun while changing = %v, want ErrBusy", err)
	}
	if _, err := l.TryBeginChange(ctx); !errors.Is(err, ErrBusy) {
		t.Fatalf("TryBeginChange while changing = %v, want ErrBusy", err)
	}
	finishChange()

	// running 时拒绝 Change / Resume，允许 Suspend
	r, err := l.TryStartRun(ctx, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.TryBeginChange(ctx); !errors.Is(err, ErrBusy) {
		t.Fatalf("TryBeginChange while running = %v, want ErrBusy", err)
	}
	if err := l.Resume("x"); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("Resume while running = %v, want ErrInvalidState", err)
	}

	// suspended 时拒绝新 Run / Change / Enqueue / 错误 ID 的 Resume / 二次 Suspend，允许 RequestAbort
	if err := l.Suspend("gate-1"); err != nil {
		t.Fatal(err)
	}
	if err := l.Suspend("gate-2"); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("double Suspend = %v, want ErrInvalidState", err)
	}
	if err := l.Resume("wrong-id"); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("Resume wrong id = %v, want ErrInvalidState", err)
	}
	if _, err := l.TryBeginChange(ctx); !errors.Is(err, ErrBusy) {
		t.Fatalf("TryBeginChange while suspended = %v, want ErrBusy", err)
	}
	if _, _, err := l.EnqueueAtomically(ctx, q, true, Input{Text: "hi"}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("EnqueueAtomically while suspended = %v, want ErrNotRunning", err)
	}
	if _, err := l.RequestAbort(nil); err != nil {
		t.Fatalf("RequestAbort while suspended = %v, want nil", err)
	}
	l.FinishRun(r, &RunError{Kind: RunErrorAborted}, nil)

	// finishing 时拒绝入队，允许 RequestAbort 等待收尾
	r2, err := l.TryStartRun(ctx, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	l.MarkFinishing(r2, nil)
	if l.Phase() != phaseFinishing {
		t.Fatalf("phase = %v, want finishing", l.Phase())
	}
	if _, _, err := l.EnqueueAtomically(ctx, q, true, Input{Text: "hi"}); !errors.Is(err, ErrNotRunning) {
		t.Fatalf("EnqueueAtomically while finishing = %v, want ErrNotRunning", err)
	}
	if _, err := l.RequestAbort(nil); err != nil {
		t.Fatalf("RequestAbort while finishing = %v, want nil", err)
	}
	l.FinishRun(r2, nil, nil)

	// closed 时所有操作返回 ErrClosed，二次 BeginClose 幂等
	_, _, done := l.BeginClose(nil, nil)
	l.CompleteClose(nil)
	<-done

	_, already, _ := l.BeginClose(nil, nil)
	if !already {
		t.Fatal("expected second BeginClose to report alreadyClosed=true")
	}
	if _, err := l.TryStartRun(ctx, nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("TryStartRun while closed = %v, want ErrClosed", err)
	}
	if _, err := l.TryBeginChange(ctx); !errors.Is(err, ErrClosed) {
		t.Fatalf("TryBeginChange while closed = %v, want ErrClosed", err)
	}
	if _, _, err := l.EnqueueAtomically(ctx, q, true, Input{Text: "hi"}); !errors.Is(err, ErrClosed) {
		t.Fatalf("EnqueueAtomically while closed = %v, want ErrClosed", err)
	}
	if _, err := l.RequestAbort(nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("RequestAbort while closed = %v, want ErrClosed", err)
	}
}

func TestLifecycle_EnqueueVsSettleRace(t *testing.T) {
	ctx := t.Context()
	for range 20 {
		l := newLifecycle()
		q := &inputQueue{}
		r, err := l.TryStartRun(ctx, nil, nil)
		if err != nil {
			t.Fatal(err)
		}

		var accepted atomic.Int32
		var drained atomic.Int32
		var wg sync.WaitGroup

		for range 6 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for range 20 {
					if _, _, err := l.EnqueueAtomically(ctx, q, true, Input{Text: "m"}); err == nil {
						accepted.Add(1)
					}
				}
			}()
		}

		// 模拟 settle 循环与并发入队同时排空，直到 TryDequeueForSettle 迁入 phaseFinishing。
		for {
			_, _, ok := l.TryDequeueForSettle(r, q)
			if !ok {
				break
			}
			drained.Add(1)
		}

		wg.Wait()
		l.FinishRun(r, nil, nil)

		if accepted.Load() != drained.Load() {
			t.Fatalf("accepted=%d != drained=%d (lost or leaked queued message)", accepted.Load(), drained.Load())
		}
		if q.HasPending() {
			t.Fatal("expected queue to be empty after finishing")
		}
	}
}

func TestLifecycle_BeginCloseAndWaitForIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		l := newLifecycle()
		q := &inputQueue{}
		r, err := l.TryStartRun(ctx, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		_, _, _ = l.EnqueueAtomically(ctx, q, false, Input{Text: "pending"})

		waitErrCh := make(chan error, 1)
		go func() {
			waitErrCh <- l.WaitForIdle(ctx)
		}()
		// 等待 WaitForIdle 稳定阻塞在 <-r.done 上，消除与 BeginClose 之间的调度竞态。
		synctest.Wait()

		var closedCallback bool
		wait, already, done := l.BeginClose(q.Clear, func() { closedCallback = true })
		if already || wait != r.done || !closedCallback || !r.clearedQueue {
			t.Fatalf("unexpected BeginClose state: already=%v closedCallback=%v cleared=%v", already, closedCallback, r.clearedQueue)
		}

		wantErr := &RunError{Kind: RunErrorAborted}
		l.MarkFinishing(r, wantErr)
		l.FinishRun(r, wantErr, nil)
		l.CompleteClose(nil)
		<-done

		waitErr := <-waitErrCh
		var runErr *RunError
		if !errors.As(waitErr, &runErr) || runErr.Kind != RunErrorAborted {
			t.Fatalf("WaitForIdle = %v, want RunErrorAborted", waitErr)
		}
	})
}

func TestSuspensionGate_SuspendWaitResumeAndCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		l := newLifecycle()
		gate := newSuspensionGate(l)

		r, err := l.TryStartRun(ctx, nil, nil)
		if err != nil {
			t.Fatal(err)
		}

		if err := gate.Suspend("approval-1"); err != nil {
			t.Fatalf("Suspend: %v", err)
		}
		if l.Phase() != phaseSuspended {
			t.Fatalf("phase = %v, want suspended", l.Phase())
		}

		waitErrCh := make(chan error, 1)
		go func() {
			waitErrCh <- gate.Wait(ctx, "approval-1")
		}()
		// 确保 Wait 协程已真正阻塞在等待通道上再恢复。
		synctest.Wait()
		select {
		case err := <-waitErrCh:
			t.Fatalf("Wait returned early before Resume: %v", err)
		default:
		}

		if err := gate.Resume("approval-1"); err != nil {
			t.Fatalf("Resume: %v", err)
		}
		if err := <-waitErrCh; err != nil {
			t.Fatalf("Wait after Resume: %v", err)
		}
		if l.Phase() != phaseRunning {
			t.Fatalf("phase = %v, want running", l.Phase())
		}

		// 二次挂起后通过 CancelAll 唤醒等待者（模拟 Abort/Close 场景）。
		if err := gate.Suspend("approval-2"); err != nil {
			t.Fatalf("Suspend 2: %v", err)
		}
		waitErrCh2 := make(chan error, 1)
		go func() {
			waitErrCh2 <- gate.Wait(context.Background(), "approval-2")
		}()
		synctest.Wait()
		select {
		case err := <-waitErrCh2:
			t.Fatalf("Wait returned early before CancelAll: %v", err)
		default:
		}

		gate.CancelAll()
		if err := <-waitErrCh2; err != nil {
			t.Fatalf("Wait after CancelAll: %v", err)
		}
		l.FinishRun(r, nil, nil)
	})
}
