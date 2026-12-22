package session

import (
	"context"
	"slices"
	"sync"
)

type sessionPhase uint8

const (
	phaseIdle sessionPhase = iota
	phaseRunning
	phaseFinishing
	phaseChanging
	phaseSuspended
	phaseClosed
)

type sessionRun struct {
	ctx          context.Context
	cancel       context.CancelFunc
	agentStarted bool
	clearedQueue bool
	queueSeq     uint64
	compact      *CompactOptions
	done         chan struct{}
	err          *RunError
}

type queueNotice struct {
	seq      uint64
	steering int
	followUp int
}

func cloneInput(in Input) Input {
	in.Images = slices.Clone(in.Images)
	for i := range in.Images {
		in.Images[i] = in.Images[i].Clone()
	}
	return in
}

// inputQueue 管理运行中的引导（steering）与追问（follow-up）消息队列。
type inputQueue struct {
	mu       sync.Mutex
	steering []Input
	followUp []Input
}

func (q *inputQueue) Enqueue(steering bool, in Input) (int, int) {
	in = cloneInput(in)
	q.mu.Lock()
	defer q.mu.Unlock()
	if steering {
		q.steering = append(q.steering, in)
	} else {
		q.followUp = append(q.followUp, in)
	}
	return len(q.steering), len(q.followUp)
}

func (q *inputQueue) Dequeue(steering bool) (Input, bool, int, int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	target := &q.followUp
	if steering {
		target = &q.steering
	}
	if len(*target) == 0 {
		return Input{}, false, len(q.steering), len(q.followUp)
	}
	msg := (*target)[0]
	(*target)[0] = Input{}
	*target = (*target)[1:]
	return msg, true, len(q.steering), len(q.followUp)
}

func (q *inputQueue) DequeueNext() (Input, bool, int, int) {
	q.mu.Lock()
	defer q.mu.Unlock()
	target := &q.steering
	if len(*target) == 0 {
		target = &q.followUp
	}
	if len(*target) == 0 {
		return Input{}, false, 0, 0
	}
	msg := (*target)[0]
	(*target)[0] = Input{}
	*target = (*target)[1:]
	return msg, true, len(q.steering), len(q.followUp)
}

func (q *inputQueue) HasPending() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.steering)+len(q.followUp) > 0
}

func (q *inputQueue) Clear() bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.steering)+len(q.followUp) == 0 {
		return false
	}
	q.steering, q.followUp = nil, nil
	return true
}

// lifecycle 集中维护 Session 的显式运行状态机与并发迁移校验。
type lifecycle struct {
	mu               sync.Mutex
	phase            sessionPhase
	run              *sessionRun
	suspendedID      string
	changingDone     chan struct{}
	lastErr          *RunError
	pendingTools     *[]Tool
	applyTools       func([]Tool) []string
	emitToolsChanged func([]string)
	closeDone        chan struct{}
	closeErr         error
}

func newLifecycle() *lifecycle {
	return &lifecycle{phase: phaseIdle}
}

func (l *lifecycle) Phase() sessionPhase {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.phase
}

func (l *lifecycle) IsIdle() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.phase == phaseIdle
}

func (l *lifecycle) IdleError(ctx context.Context) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.idleErrorLocked(ctx)
}

func (l *lifecycle) idleErrorLocked(ctx context.Context) error {
	if l.phase == phaseClosed {
		return ErrClosed
	}
	if l.phase != phaseIdle {
		return ErrBusy
	}
	return ctx.Err()
}

func (l *lifecycle) HistoryReadError(ctx context.Context, extension bool) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if extension && l.phase != phaseClosed {
		return ctx.Err()
	}
	return l.idleErrorLocked(ctx)
}

func (l *lifecycle) flushPendingToolsLocked() []string {
	if l.phase == phaseClosed || l.pendingTools == nil {
		return nil
	}
	tools := *l.pendingTools
	l.pendingTools = nil
	if l.applyTools != nil {
		return l.applyTools(tools)
	}
	return nil
}

func (l *lifecycle) enterChangingLocked() func() {
	ch := make(chan struct{})
	l.phase = phaseChanging
	l.changingDone = ch
	var once sync.Once
	return func() {
		once.Do(func() {
			var flushed []string
			l.mu.Lock()
			if l.changingDone == ch {
				flushed = l.flushPendingToolsLocked()
				close(ch)
				l.changingDone = nil
				if l.phase == phaseChanging {
					l.phase = phaseIdle
				}
			}
			l.mu.Unlock()
			if flushed != nil && l.emitToolsChanged != nil {
				l.emitToolsChanged(flushed)
			}
		})
	}
}

func (l *lifecycle) TryBeginChange(ctx context.Context) (func(), error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.idleErrorLocked(ctx); err != nil {
		return nil, err
	}
	return l.enterChangingLocked(), nil
}

// TryStartRun 在单次锁内完成空闲检查、前置校验与状态切换，并同步执行初始化回调。
func (l *lifecycle) TryStartRun(ctx context.Context, validate func() error, onStarted func()) (*sessionRun, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.idleErrorLocked(ctx); err != nil {
		return nil, err
	}
	if validate != nil {
		if err := validate(); err != nil {
			return nil, err
		}
	}
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r := &sessionRun{ctx: runCtx, cancel: cancel, done: make(chan struct{})}
	l.phase = phaseRunning
	l.run = r
	l.lastErr = nil
	if onStarted != nil {
		onStarted()
	}
	return r, nil
}

func (l *lifecycle) canEnqueueLocked(ctx context.Context) error {
	if l.phase == phaseClosed {
		return ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if l.phase != phaseRunning || l.run == nil || l.run.ctx.Err() != nil {
		return ErrNotRunning
	}
	return nil
}

// EnqueueAtomically 在持锁下完成状态校验、输入校验与入队，返回单调序号防止锁外乱序。
func (l *lifecycle) EnqueueAtomically(ctx context.Context, queue *inputQueue, steering bool, in Input) (context.Context, queueNotice, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := l.canEnqueueLocked(ctx); err != nil {
		return nil, queueNotice{}, err
	}
	if !validInput(in) {
		return nil, queueNotice{}, ErrInvalidInput
	}
	sc, fc := queue.Enqueue(steering, in)
	l.run.queueSeq++
	return l.run.ctx, queueNotice{seq: l.run.queueSeq, steering: sc, followUp: fc}, nil
}

// TryDequeueForSettle 在结算末尾原子检查队列并决定是否继续排空或进入 phaseFinishing。
func (l *lifecycle) TryDequeueForSettle(r *sessionRun, queue *inputQueue) (Input, queueNotice, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r.ctx.Err() != nil {
		if l.phase == phaseRunning {
			l.phase = phaseFinishing
		}
		return Input{}, queueNotice{}, false
	}
	msg, ok, sc, fc := queue.DequeueNext()
	if !ok {
		if l.phase == phaseRunning {
			l.phase = phaseFinishing
		}
		return Input{}, queueNotice{}, false
	}
	r.queueSeq++
	return msg, queueNotice{seq: r.queueSeq, steering: sc, followUp: fc}, true
}

func (l *lifecycle) DequeueForPoll(r *sessionRun, queue *inputQueue, steering bool) (Input, queueNotice, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.run != r || l.phase != phaseRunning || r.ctx.Err() != nil {
		return Input{}, queueNotice{}, false
	}
	msg, ok, sc, fc := queue.Dequeue(steering)
	if !ok {
		return Input{}, queueNotice{}, false
	}
	r.queueSeq++
	return msg, queueNotice{seq: r.queueSeq, steering: sc, followUp: fc}, true
}

func (l *lifecycle) Suspend(id string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.phase == phaseClosed {
		return ErrClosed
	}
	if l.phase != phaseRunning || l.run == nil || id == "" {
		return ErrInvalidState
	}
	l.phase = phaseSuspended
	l.suspendedID = id
	return nil
}

func (l *lifecycle) Resume(id string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.phase == phaseClosed {
		return ErrClosed
	}
	if l.phase != phaseSuspended || l.run == nil || id == "" || l.suspendedID != id {
		return ErrInvalidState
	}
	l.phase = phaseRunning
	l.suspendedID = ""
	return nil
}

// RequestAbort 取消在途运行；onAbort 在持锁期间执行且仅允许操作叶锁（如 inputQueue.Clear）。
func (l *lifecycle) RequestAbort(onAbort func() bool) (*sessionRun, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.phase == phaseClosed {
		return nil, ErrClosed
	}
	if (l.phase != phaseRunning && l.phase != phaseSuspended && l.phase != phaseFinishing) || l.run == nil {
		return nil, ErrNotRunning
	}
	r := l.run
	r.cancel()
	if onAbort != nil && onAbort() {
		r.clearedQueue = true
	}
	return r, nil
}

func (l *lifecycle) MarkFinishing(r *sessionRun, err *RunError) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.phase == phaseRunning || l.phase == phaseSuspended {
		l.phase = phaseFinishing
	}
	r.err = err
	return r.clearedQueue
}

func (l *lifecycle) FinishRun(r *sessionRun, err *RunError, onPendingCompact func(CompactOptions, func())) {
	l.mu.Lock()
	l.lastErr = err
	if l.run == r {
		l.run = nil
	}
	l.suspendedID = ""
	flushed := l.flushPendingToolsLocked()
	var pending *CompactOptions
	var finishCompact func()
	if l.phase != phaseClosed {
		if err == nil && r.compact != nil && onPendingCompact != nil {
			opts := *r.compact
			pending = &opts
			finishCompact = l.enterChangingLocked()
		} else {
			l.phase = phaseIdle
		}
	}
	close(r.done)
	l.mu.Unlock()

	if flushed != nil && l.emitToolsChanged != nil {
		l.emitToolsChanged(flushed)
	}
	if pending != nil && onPendingCompact != nil {
		onPendingCompact(*pending, finishCompact)
	}
}

func (l *lifecycle) TakeManualCompact(r *sessionRun) *CompactOptions {
	l.mu.Lock()
	defer l.mu.Unlock()
	if r.compact == nil {
		return nil
	}
	opts := *r.compact
	r.compact = nil
	return &opts
}

// ScheduleCompact 在运行中挂载延迟压缩；若当前空闲则直接抢占变更锁。
func (l *lifecycle) ScheduleCompact(opts CompactOptions) (finish func(), startIdle bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if (l.phase == phaseRunning || l.phase == phaseSuspended || l.phase == phaseFinishing) && l.run != nil {
		if l.run.ctx.Err() == nil {
			copyOpts := opts
			l.run.compact = &copyOpts
		}
		return nil, false
	}
	if l.phase != phaseIdle {
		return nil, false
	}
	return l.enterChangingLocked(), true
}

// ScheduleTools 在空闲时抢占变更锁并立即应用；在运行或变更中时记录挂起工具集。
func (l *lifecycle) ScheduleTools(ctx context.Context, tools []Tool) (startImmediate bool, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.phase == phaseClosed {
		return false, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if l.phase == phaseIdle {
		l.pendingTools = nil
		ch := make(chan struct{})
		l.phase = phaseChanging
		l.changingDone = ch
		return true, nil
	}
	copied := slices.Clone(tools)
	if copied == nil {
		copied = []Tool{}
	}
	l.pendingTools = &copied
	return false, nil
}

// TakePendingTools 原子取出挂起的工具集；若无挂起更新返回 nil, false。
func (l *lifecycle) TakePendingTools() ([]Tool, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.pendingTools == nil {
		return nil, false
	}
	tools := *l.pendingTools
	l.pendingTools = nil
	return tools, true
}

// FinishToolChangeOrTakePending 在变更结束时原子检查是否有新挂起工具：
// 若有则继续保持 phaseChanging 并返回下一批工具；否则关闭 changingDone 并回到 phaseIdle。
func (l *lifecycle) FinishToolChangeOrTakePending() ([]Tool, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.phase != phaseClosed && l.pendingTools != nil {
		tools := *l.pendingTools
		l.pendingTools = nil
		return tools, true
	}
	if l.changingDone != nil {
		close(l.changingDone)
		l.changingDone = nil
		if l.phase == phaseChanging {
			l.phase = phaseIdle
		}
	}
	return nil, false
}

func (l *lifecycle) WaitForIdle(ctx context.Context) error {
	l.mu.Lock()
	if l.phase == phaseClosed {
		l.mu.Unlock()
		return ErrClosed
	}
	r, err := l.run, l.lastErr
	l.mu.Unlock()
	if r != nil {
		select {
		case <-r.done:
			err = r.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if err != nil {
		v := *err
		return &v
	}
	return nil
}

// BeginClose 原子切换到关闭态；onAbort/onClose 在持锁期间执行且仅允许操作叶锁。
func (l *lifecycle) BeginClose(onAbort func() bool, onClose func()) (<-chan struct{}, bool, <-chan struct{}) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.phase == phaseClosed {
		return nil, true, l.closeDone
	}
	l.phase = phaseClosed
	l.suspendedID = ""
	l.closeDone = make(chan struct{})
	if onClose != nil {
		onClose()
	}
	var wait <-chan struct{}
	if l.changingDone != nil {
		wait = l.changingDone
	}
	if r := l.run; r != nil {
		r.cancel()
		if onAbort != nil && onAbort() {
			r.clearedQueue = true
		}
		wait = r.done
	}
	return wait, false, l.closeDone
}

func (l *lifecycle) CompleteClose(err error) {
	l.mu.Lock()
	l.closeErr = err
	done := l.closeDone
	l.mu.Unlock()
	if done != nil {
		close(done)
	}
}

func (l *lifecycle) CloseErr() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closeErr
}
