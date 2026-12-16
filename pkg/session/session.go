// Package session 作为 SDK 默认入口，负责会话生命周期、持久化、上下文组装、压缩、扩展与审批。
package session

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"sync"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/extensions"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

type sessionRun struct {
	ctx          context.Context
	cancel       context.CancelFunc
	finishing    bool
	clearedQueue bool
	agentStarted bool
	compact      *CompactOptions
	done         chan struct{}
	err          *RunError
}

type sessionSubscriber struct {
	id uint64
	fn func(context.Context, Event)
}

// Session 是一次会话的唯一对外并发安全门面。
// 外部只能通过 State / Entries / Tree 读取快照，变更必须走公开方法。
type Session struct {
	mu sync.Mutex

	opts         Options
	ext          *extensions.Registry
	extCtx       extensions.ExtensionContext
	extEvents    []func(ExtensionContext, Event)
	roles        messageRoles
	runAgent     func(context.Context, agent.RunRequest) (agent.RunResult, error)
	systemPrompt string

	// 运行时配置与排队队列（由 Session 唯一持有，不再依赖下层状态）
	model         *ai.Model
	thinkingLevel ThinkingLevel
	tools         []Tool
	steering      []Input
	followUp      []Input

	header                store.SessionHeader
	entries               []store.Entry
	leafID                store.EntryID
	uncommitted           []store.Entry
	hasCommittedAssistant bool

	settling *sessionRun
	state    State
	lastErr  *RunError

	nextSubID   uint64
	subs        []sessionSubscriber
	coalescer   updateCoalescer
	dispatching bool
	deliveries  []delivery

	changing  chan struct{}
	closeDone chan struct{}

	closed   bool
	closeErr error
}

// newSession 完成会话配置和扩展注册，存储读取与历史恢复由 Open 负责。
// 此时 extCtx 尚未绑定，Open 必须在首次派发扩展回调前完成初始化。
func newSession(opts Options) (*Session, error) {
	opts, err := normalizeOptions(opts)
	if err != nil {
		return nil, err
	}
	roles, err := newMessageRoles(opts.MessageRoles)
	if err != nil {
		return nil, err
	}
	var r registrar
	for _, register := range opts.Extensions {
		if register != nil {
			register(&r)
		}
	}
	// 将回调列表移交会话，扩展保留的注册器不再引用这些列表。
	registered := r
	r = registrar{}
	opts.Extensions, opts.MessageRoles = nil, nil
	return &Session{
		opts:          opts,
		runAgent:      agent.Run,
		ext:           &registered.Registry,
		extEvents:     registered.events,
		roles:         roles,
		model:         opts.Model,
		thinkingLevel: opts.ThinkingLevel,
		tools:         opts.Tools,
	}, nil
}

// Open 从 Store 恢复激活分支，模型与思考级别以转录中的最后一次变更为准。
func Open(ctx context.Context, opts Options) (*Session, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s, err := newSession(opts)
	if err != nil {
		return nil, err
	}
	if err := s.restore(ctx); err != nil {
		return nil, err
	}
	s.state.Tools, err = toolNames(s.tools)
	if err != nil {
		return nil, err
	}
	s.extCtx = extensionContext{s: s}
	return s, nil
}

// Close 取消在途运行并等待回调结束。调用方超时只停止本次等待。
func (s *Session) Close(ctx context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.closeDone = make(chan struct{})
		wait := s.changing
		if r := s.settling; r != nil {
			s.cancelRun(r)
			wait = r.done
		}
		go func() {
			if wait != nil {
				<-wait
			}
			s.closeErr = s.opts.Store.Close()
			close(s.closeDone)
		}()
	}
	done := s.closeDone
	s.mu.Unlock()
	select {
	case <-done:
		return s.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Session) idleError(ctx context.Context) error {
	if s.closed {
		return ErrClosed
	}
	if s.settling != nil || s.changing != nil {
		return ErrBusy
	}
	return ctx.Err()
}

// Prompt 接受用户输入并异步启动一次运行。
func (s *Session) Prompt(ctx context.Context, in Input) (Disposition, error) {
	return s.start(ctx, &in)
}

// Continue 从激活分支继续执行，不重复投递历史输入。
func (s *Session) Continue(ctx context.Context) (Disposition, error) {
	return s.start(ctx, nil)
}

func (s *Session) start(ctx context.Context, in *Input) (Disposition, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.idleError(ctx); err != nil {
		return "", err
	}
	if in == nil {
		if len(s.steering)+len(s.followUp) == 0 && !s.canContinue() {
			return "", ErrInvalidState
		}
	} else {
		if !validInput(*in) {
			return "", ErrInvalidInput
		}
		in.Images = slices.Clone(in.Images)
		for i := range in.Images {
			in.Images[i] = in.Images[i].Clone()
		}
	}
	runCtx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	r := &sessionRun{ctx: runCtx, cancel: cancel, done: make(chan struct{})}
	// 上一次存储失败留下的后缀不参与新请求，已写入的前缀由转录重放。
	s.uncommitted = nil
	s.settling, s.lastErr = r, nil
	s.state.IsStreaming, s.state.ErrorMessage = true, ""
	s.systemPrompt = ""
	go s.execute(r, in)
	return DispositionStarted, nil
}

func validInput(in Input) bool {
	return strings.TrimSpace(in.Text) != "" || len(in.Images) > 0
}

// Steer 在下一轮开始前插入引导消息。
func (s *Session) Steer(ctx context.Context, in Input) (Disposition, error) {
	return s.enqueue(ctx, in, &s.steering)
}

// FollowUp 在当前任务即将结束时追加消息。
func (s *Session) FollowUp(ctx context.Context, in Input) (Disposition, error) {
	return s.enqueue(ctx, in, &s.followUp)
}

func (s *Session) enqueue(ctx context.Context, in Input, queue *[]Input) (Disposition, error) {
	s.mu.Lock()
	switch {
	case s.closed:
		s.mu.Unlock()
		return "", ErrClosed
	case ctx.Err() != nil:
		s.mu.Unlock()
		return "", ctx.Err()
	case s.settling == nil || s.settling.finishing || s.settling.ctx.Err() != nil:
		s.mu.Unlock()
		return "", ErrNotRunning
	case !validInput(in):
		s.mu.Unlock()
		return "", ErrInvalidInput
	}
	in.Images = slices.Clone(in.Images)
	for i := range in.Images {
		in.Images[i] = in.Images[i].Clone()
	}
	*queue = append(*queue, in)
	s.queueChanged()
	return DispositionQueued, nil
}

// transformQueuedInput 在锁外执行扩展 OnInput，保证队列消息与首条输入语义一致。
func (s *Session) transformQueuedInput(r *sessionRun, in Input) (agent.AgentMessage, bool) {
	ev := s.ext.Input(r.ctx, s.extCtx, InputEvent(in))
	if !validInput(Input(ev)) {
		return nil, false
	}
	return inputMessage(Input(ev)), true
}

func (s *Session) poll(r *sessionRun, queue *[]Input) []agent.AgentMessage {
	for {
		s.mu.Lock()
		if s.settling != r || r.ctx.Err() != nil || len(*queue) == 0 {
			s.mu.Unlock()
			return nil
		}
		in := s.dequeueLocked(queue)
		if msg, ok := s.transformQueuedInput(r, in); ok {
			return []agent.AgentMessage{msg}
		}
		// 扩展将排队消息转换成空输入时记录警告并继续尝试下一条，避免阻塞后续合法消息。
		slog.Warn("session: dropped empty queued input after OnInput transform")
	}
}

// dequeueLocked 移除队首后广播队列长度，queueChanged 负责释放锁。
func (s *Session) dequeueLocked(queue *[]Input) Input {
	msg := (*queue)[0]
	(*queue)[0] = Input{}
	*queue = (*queue)[1:]
	s.queueChanged()
	return msg
}

// Abort 清空队列并等待本次结算，运行结果由 WaitForIdle 返回。
func (s *Session) Abort(ctx context.Context) error {
	r, err := s.requestAbort()
	if err != nil {
		return err
	}
	select {
	case <-r.done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Session) requestAbort() (*sessionRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, ErrClosed
	}
	r := s.settling
	if r == nil {
		return nil, ErrNotRunning
	}
	s.cancelRun(r)
	return r, nil
}

// cancelRun 在持锁时清空队列，通知由运行协程在结算前发出。
func (s *Session) cancelRun(r *sessionRun) {
	r.cancel()
	if len(s.steering)+len(s.followUp) > 0 {
		s.steering, s.followUp = nil, nil
		r.clearedQueue = true
	}
}

// WaitForIdle 等待 AgentSettled 广播完成，后续运行不会覆盖本次等待结果。
func (s *Session) WaitForIdle(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ErrClosed
	}
	r, err := s.settling, s.lastErr
	s.mu.Unlock()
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

// State 返回独立的当前状态快照，允许在订阅回调中调用。
func (s *Session) State() State {
	s.mu.Lock()
	defer s.mu.Unlock()
	v := s.state
	v.SessionID, v.LeafID = s.header.ID, s.leafID
	v.Model, v.ThinkingLevel = cloneModel(s.model), s.thinkingLevel
	v.Tools = slices.Clone(v.Tools)
	v.PendingToolCalls = slices.Clone(v.PendingToolCalls)
	if v.StreamingMessage != nil {
		v.StreamingMessage = ai.CloneMessage(v.StreamingMessage).(*ai.AssistantMessage)
	}
	return v
}
