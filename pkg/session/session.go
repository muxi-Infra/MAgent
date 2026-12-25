// Package session 作为 SDK 默认入口，负责会话生命周期、持久化、上下文组装、压缩、扩展与审批。
package session

import (
	"context"
	"log/slog"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/session/extensions"
)

// Session 是一次会话的唯一对外并发安全门面。
// 外部只能通过 State / Entries / Tree 读取快照，变更必须走公开方法。
type Session struct {
	opts      Options
	ext       *extensions.Registry
	extCtx    extensions.ExtensionContext
	extEvents []func(ExtensionContext, Event)
	runAgent  func(context.Context, agent.RunRequest) (agent.RunResult, error)

	life      *lifecycle
	queue     *inputQueue
	suspend   *suspensionGate
	history   *historyStore
	events    *eventDispatcher
	compactor *compactor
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
	life := newLifecycle()
	s := &Session{
		opts:      opts,
		runAgent:  agent.Run,
		ext:       &registered.Registry,
		extEvents: registered.events,
		life:      life,
		queue:     &inputQueue{},
		suspend:   newSuspensionGate(life),
		history:   newHistoryStore(opts.Store, opts.Models, opts.Model, opts.ThinkingLevel, opts.Tools, roles),
	}
	s.history.overrideModel = opts.OverrideRestoredModel
	s.events = newEventDispatcher(s.notifyExtensions)
	s.compactor = newCompactor(opts, s.history, s.events)
	life.applyTools = func(tools []Tool) []string {
		names, setErr := s.history.SetTools(tools)
		if setErr != nil {
			return nil
		}
		return names
	}
	life.emitToolsChanged = func(names []string) {
		s.emit(context.Background(), ToolsChanged{Tools: names})
	}
	return s, nil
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
	if err := s.history.Restore(ctx); err != nil {
		return nil, err
	}
	if err := s.history.InitTools(); err != nil {
		return nil, err
	}
	s.extCtx = extensionContext{s: s}
	return s, nil
}

// Close 取消在途运行并等待回调结束。调用方超时只停止本次等待。
func (s *Session) Close(ctx context.Context) error {
	wait, alreadyClosed, done := s.life.BeginClose(s.abortCallbacks(), s.events.Close)
	if !alreadyClosed {
		go func() {
			if wait != nil {
				<-wait
			}
			s.life.CompleteClose(s.opts.Store.Close())
		}()
	}
	select {
	case <-done:
		return s.life.CloseErr()
	case <-ctx.Done():
		return ctx.Err()
	}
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
	var validate func() error
	if in == nil {
		validate = func() error {
			if !s.history.CanContinue() {
				return ErrInvalidState
			}
			return nil
		}
	} else {
		if !validInput(*in) {
			validate = func() error { return ErrInvalidInput }
		} else {
			cloned := cloneInput(*in)
			in = &cloned
		}
	}
	r, err := s.life.TryStartRun(ctx, validate, func() {
		// 上一次存储失败留下的后缀不参与新请求，已写入的前缀由转录重放。
		s.history.ClearUncommitted()
		s.history.SetSystemPrompt("")
		s.events.BeginRun()
	})
	if err != nil {
		return "", err
	}
	go s.execute(r, in)
	return DispositionStarted, nil
}

func validInput(in Input) bool {
	return strings.TrimSpace(in.Text) != "" || len(in.Images) > 0
}

// Steer 在下一轮开始前插入引导消息。
func (s *Session) Steer(ctx context.Context, in Input) (Disposition, error) {
	return s.enqueue(ctx, in, true)
}

// FollowUp 在当前任务即将结束时追加消息。
func (s *Session) FollowUp(ctx context.Context, in Input) (Disposition, error) {
	return s.enqueue(ctx, in, false)
}

func (s *Session) enqueue(ctx context.Context, in Input, steering bool) (Disposition, error) {
	runCtx, notice, err := s.life.EnqueueAtomically(ctx, s.queue, steering, in)
	if err != nil {
		return "", err
	}
	s.events.EmitQueueUpdate(runCtx, notice)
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

func (s *Session) poll(r *sessionRun, steering bool) []agent.AgentMessage {
	for {
		in, notice, ok := s.life.DequeueForPoll(r, s.queue, steering)
		if !ok {
			return nil
		}
		s.events.EmitQueueUpdate(r.ctx, notice)
		if msg, ok := s.transformQueuedInput(r, in); ok {
			return []agent.AgentMessage{msg}
		}
		// 扩展将排队消息转换成空输入时记录警告并继续尝试下一条，避免阻塞后续合法消息。
		slog.Warn("session: dropped empty queued input after OnInput transform")
	}
}

func (s *Session) abortCallbacks() func() bool {
	return func() bool {
		s.suspend.CancelAll()
		return s.queue.Clear()
	}
}

// Abort 清空队列并等待本次结算，运行结果由 WaitForIdle 返回。
func (s *Session) Abort(ctx context.Context) error {
	r, err := s.life.RequestAbort(s.abortCallbacks())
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

// WaitForIdle 等待 AgentSettled 广播完成，后续运行不会覆盖本次等待结果。
func (s *Session) WaitForIdle(ctx context.Context) error {
	return s.life.WaitForIdle(ctx)
}

// Subscribe 按注册顺序同步通知。回调可读取状态或入队，不能等待本次结算。
func (s *Session) Subscribe(fn func(context.Context, Event)) func() {
	return s.events.Subscribe(fn)
}

func (s *Session) emit(ctx context.Context, event Event) {
	s.events.Emit(ctx, event)
}

// State 返回独立的当前状态快照，允许在订阅回调中调用。
func (s *Session) State() State {
	obs := s.events.SnapshotObservation()
	hs := s.history.Snapshot()
	return State{
		SessionID:        hs.SessionID,
		LeafID:           hs.LeafID,
		Model:            hs.Model,
		ThinkingLevel:    hs.ThinkingLevel,
		Tools:            hs.Tools,
		IsStreaming:      obs.IsStreaming,
		StreamingMessage: obs.StreamingMessage,
		PendingToolCalls: obs.PendingToolCalls,
		ErrorMessage:     obs.ErrorMessage,
	}
}
