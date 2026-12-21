package session

import (
	"context"
	"sync"
)

// suspensionGate 为后续 HITL 交互挂起提供内部接缝：协调挂起等待通道与生命周期状态迁移。
type suspensionGate struct {
	life *lifecycle

	mu      sync.Mutex
	waiters map[string]chan struct{}
}

func newSuspensionGate(life *lifecycle) *suspensionGate {
	return &suspensionGate{
		life:    life,
		waiters: make(map[string]chan struct{}),
	}
}

// Suspend 将运行态迁至 phaseSuspended，并登记本次交互等待通道。
func (g *suspensionGate) Suspend(id string) error {
	if err := g.life.Suspend(id); err != nil {
		return err
	}
	g.mu.Lock()
	g.waiters[id] = make(chan struct{})
	g.mu.Unlock()
	return nil
}

// Wait 阻塞等待指定挂起交互恢复、取消或上下文超时。
func (g *suspensionGate) Wait(ctx context.Context, id string) error {
	g.mu.Lock()
	ch, ok := g.waiters[id]
	g.mu.Unlock()
	if !ok {
		return ErrInvalidState
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Resume 校验挂起凭证并将运行态恢复至 phaseRunning，同时唤醒等待协程。
func (g *suspensionGate) Resume(id string) error {
	if err := g.life.Resume(id); err != nil {
		return err
	}
	g.mu.Lock()
	if ch, ok := g.waiters[id]; ok {
		delete(g.waiters, id)
		close(ch)
	}
	g.mu.Unlock()
	return nil
}

// CancelAll 在中止或关闭会话时唤醒所有尚未恢复的挂起等待者。
func (g *suspensionGate) CancelAll() {
	g.mu.Lock()
	for id, ch := range g.waiters {
		delete(g.waiters, id)
		close(ch)
	}
	g.mu.Unlock()
}
