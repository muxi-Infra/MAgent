package service

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	settleBarrierTimeout = 500 * time.Millisecond
	backgroundOpTimeout  = 5 * time.Second
	settleOpTimeout      = 10 * time.Second
)

type activeRun struct {
	runID     string
	sessionID string
	appID     string
	userID    string
	agentID   string
	ephemeral bool
	sandbox   bool
	traceID   string

	sess        *session.Session
	broadcaster *runBroadcaster
	releaseOnce sync.Once
	releaseRT   func()

	settling       atomic.Bool
	settledBarrier chan struct{}
	quotaExceeded  atomic.Bool

	usageMu             sync.Mutex
	usage               storage.TokenUsage
	lastStopReason      ai.StopReason
	lastAssistantText   string
	turnStartedAt       time.Time
	compactionStartedAt time.Time

	traceSpan trace.Span

	// 暂存新会话首轮尚未提交落盘的内存消息，供断线恢复期 ListMessages 合并展示。
	uncommittedMu sync.Mutex
	uncommitted   []MessageItem

	// 在线高风险工具审批挂起表（key: tool_call_id）。
	approvalMu sync.Mutex
	approvals  map[string]*approvalEntry
}

func (r *activeRun) releaseRuntime() {
	r.releaseOnce.Do(func() {
		if r.releaseRT != nil {
			r.releaseRT()
		}
	})
}

func (r *activeRun) recordUncommitted(item MessageItem) {
	r.uncommittedMu.Lock()
	r.uncommitted = append(r.uncommitted, item)
	r.uncommittedMu.Unlock()
}

func (r *activeRun) clearUncommitted() {
	r.uncommittedMu.Lock()
	r.uncommitted = nil
	r.uncommittedMu.Unlock()
}

func (r *activeRun) snapshotUncommitted() []MessageItem {
	r.uncommittedMu.Lock()
	defer r.uncommittedMu.Unlock()
	if len(r.uncommitted) == 0 {
		return nil
	}
	out := make([]MessageItem, len(r.uncommitted))
	copy(out, r.uncommitted)
	return out
}

func (s *SessionService) lookupActiveRun(sessionID string) *activeRun {
	s.mu.RLock()
	run := s.activeRuns[sessionID]
	s.mu.RUnlock()
	return run
}

// SubscribeEvents 按游标断线续接订阅正在运行的事件流。
func (s *SessionService) SubscribeEvents(ctx context.Context, appID, userID, sessionID, runID string, afterEventID int64) (*RunStream, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	runID = strings.TrimSpace(runID)
	if appID == "" || userID == "" || sessionID == "" {
		return nil, fmt.Errorf("%w: app_id, user_id and session_id are required", ErrInvalidArgument)
	}
	if afterEventID < 0 {
		return nil, fmt.Errorf("%w: after_event_id must be non-negative", ErrInvalidArgument)
	}

	if run := s.lookupActiveRun(sessionID); run != nil {
		if run.appID != appID || run.userID != userID {
			return nil, ErrForbidden
		}
		if runID != "" && run.runID != runID {
			return nil, ErrRunNotActive
		}
		return run.broadcaster.Subscribe(afterEventID)
	}

	if s.deps.Store == nil {
		return nil, ErrNotImplemented
	}
	if _, err := s.deps.Store.GetSession(ctx, appID, userID, sessionID); err != nil {
		return nil, mapStorageError(err)
	}
	return nil, ErrRunNotActive
}

// Steer 向当前活跃 Run 注入高优先级纠偏输入。
func (s *SessionService) Steer(ctx context.Context, appID, userID, sessionID string, input UserInput) (SteerResult, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	if appID == "" || userID == "" || sessionID == "" {
		return SteerResult{}, fmt.Errorf("%w: app_id, user_id and session_id are required", ErrInvalidArgument)
	}
	sdkInput, err := parseUserInput(input)
	if err != nil {
		return SteerResult{}, err
	}

	run := s.lookupActiveRun(sessionID)
	if run == nil {
		if s.deps.Store == nil {
			return SteerResult{}, ErrNotImplemented
		}
		if _, err := s.deps.Store.GetSession(ctx, appID, userID, sessionID); err != nil {
			return SteerResult{}, mapStorageError(err)
		}
		return SteerResult{}, ErrRunNotActive
	}
	if run.appID != appID || run.userID != userID {
		return SteerResult{}, ErrForbidden
	}

	disp, err := run.sess.Steer(ctx, sdkInput)
	if err != nil {
		if errors.Is(err, session.ErrNotRunning) || errors.Is(err, session.ErrClosed) {
			return SteerResult{}, ErrRunNotActive
		}
		return SteerResult{}, err
	}
	return SteerResult{
		SessionID:   sessionID,
		RunID:       run.runID,
		Disposition: string(disp),
	}, nil
}

// Abort 中止当前活跃 Run 及任何挂起中的审批等待。
func (s *SessionService) Abort(ctx context.Context, appID, userID, sessionID string) (AbortResult, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	if appID == "" || userID == "" || sessionID == "" {
		return AbortResult{}, fmt.Errorf("%w: app_id, user_id and session_id are required", ErrInvalidArgument)
	}

	run := s.lookupActiveRun(sessionID)
	if run == nil {
		if s.deps.Store == nil {
			return AbortResult{}, ErrNotImplemented
		}
		if _, err := s.deps.Store.GetSession(ctx, appID, userID, sessionID); err != nil {
			return AbortResult{}, mapStorageError(err)
		}
		return AbortResult{}, ErrRunNotActive
	}
	if run.appID != appID || run.userID != userID {
		return AbortResult{}, ErrForbidden
	}

	if err := run.sess.Abort(ctx); err != nil {
		if errors.Is(err, session.ErrNotRunning) || errors.Is(err, session.ErrClosed) {
			return AbortResult{}, ErrRunNotActive
		}
		return AbortResult{}, err
	}
	return AbortResult{
		SessionID: sessionID,
		RunID:     run.runID,
		Aborted:   true,
	}, nil
}

type runMetaKey struct{}

type runMeta struct {
	runID     string
	sessionID string
	appID     string
	userID    string
}

func withRunMeta(ctx context.Context, m runMeta) context.Context {
	return context.WithValue(ctx, runMetaKey{}, m)
}

func runMetaFromContext(ctx context.Context) (runMeta, bool) {
	if ctx == nil {
		return runMeta{}, false
	}
	m, ok := ctx.Value(runMetaKey{}).(runMeta)
	return m, ok
}

// StartRun 一步创建会话并启动首轮流式推理。
func (s *SessionService) StartRun(ctx context.Context, appID, userID string, req StartRunRequest) (*RunStream, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	agentID := strings.TrimSpace(req.AgentID)
	if appID == "" || userID == "" || agentID == "" {
		return nil, fmt.Errorf("%w: app_id, user_id and agent_id are required", ErrInvalidArgument)
	}
	if utf8.RuneCountInString(req.Title) > 255 {
		return nil, fmt.Errorf("%w: title exceeds 255 characters", ErrInvalidArgument)
	}
	sdkInput, err := parseUserInput(req.Input)
	if err != nil {
		return nil, err
	}
	if s.isDraining() {
		return nil, ErrServiceDraining
	}
	if err := s.checkDepsReady(); err != nil {
		return nil, err
	}

	rt, profile, release, err := s.resolveReadyProfile(ctx, appID, agentID, ErrNotFound)
	if err != nil {
		return nil, err
	}
	if err := s.admitRun(ctx, appID, userID, profile); err != nil {
		release()
		return nil, err
	}

	var sessionID string
	if req.Ephemeral {
		sessionID = s.newID("sess")
	} else {
		view, err := s.CreateSession(ctx, appID, userID, agentID, req.Title)
		if err != nil {
			s.limiter.release(appID, userID, profile.Sandbox)
			release()
			return nil, err
		}
		sessionID = view.SessionID
	}

	return s.launchRun(ctx, launchParams{
		appID:     appID,
		userID:    userID,
		sessionID: sessionID,
		agentID:   agentID,
		ephemeral: req.Ephemeral,
		sandbox:   profile.Sandbox,
		rt:        rt,
		releaseRT: release,
		input:     sdkInput,
	})
}

// StartSessionRun 在已有会话上装载并启动新一轮流式推理。
func (s *SessionService) StartSessionRun(ctx context.Context, appID, userID, sessionID string, input UserInput) (*RunStream, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	if appID == "" || userID == "" || sessionID == "" {
		return nil, fmt.Errorf("%w: app_id, user_id and session_id are required", ErrInvalidArgument)
	}
	sdkInput, err := parseUserInput(input)
	if err != nil {
		return nil, err
	}
	if s.isDraining() {
		return nil, ErrServiceDraining
	}
	if err := s.checkDepsReady(); err != nil {
		return nil, err
	}

	rec, err := s.deps.Store.GetSession(ctx, appID, userID, sessionID)
	if err != nil {
		return nil, mapStorageError(err)
	}
	if rec.Status == storage.SessionStatusArchived {
		return nil, fmt.Errorf("%w: session %q is archived", ErrSessionArchived, sessionID)
	}

	// 若上一轮正处于毫秒级收尾窗口，短暂等待其摘除 activeRuns 后再检查，避免前端收到 run_settled 立即续聊误触 409。
	if err := s.waitIfSettling(ctx, sessionID); err != nil {
		return nil, err
	}

	rt, profile, release, err := s.resolveReadyProfile(ctx, appID, rec.AgentID, ErrProfileUnavailable)
	if err != nil {
		return nil, err
	}
	if s.isSessionBusy(sessionID) {
		release()
		return nil, fmt.Errorf("%w: session %q is busy", ErrSessionBusy, sessionID)
	}
	if err := s.admitRun(ctx, appID, userID, profile); err != nil {
		release()
		return nil, err
	}

	return s.launchRun(ctx, launchParams{
		appID:     appID,
		userID:    userID,
		sessionID: sessionID,
		agentID:   rec.AgentID,
		ephemeral: false,
		sandbox:   profile.Sandbox,
		rt:        rt,
		releaseRT: release,
		input:     sdkInput,
	})
}

type launchParams struct {
	appID     string
	userID    string
	sessionID string
	agentID   string
	ephemeral bool
	sandbox   bool
	rt        *runtime.Runtime
	releaseRT func()
	input     session.Input
}

func (s *SessionService) launchRun(ctx context.Context, p launchParams) (*RunStream, error) {
	now := s.now().UTC()
	runID := s.newID("run")
	traceID := ""
	if pr, ok := auth.PrincipalFromContext(ctx); ok {
		traceID = pr.TraceID
	}

	// 先在 starting 中占位并登记 runWG，避免未完成 OpenSession/Prompt 的半成品暴露到 activeRuns。
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		s.limiter.release(p.appID, p.userID, p.sandbox)
		if p.releaseRT != nil {
			p.releaseRT()
		}
		return nil, ErrServiceDraining
	}
	if _, busy := s.activeRuns[p.sessionID]; busy {
		s.mu.Unlock()
		s.limiter.release(p.appID, p.userID, p.sandbox)
		if p.releaseRT != nil {
			p.releaseRT()
		}
		return nil, fmt.Errorf("%w: session %q already has an active run", ErrSessionBusy, p.sessionID)
	}
	if _, starting := s.starting[p.sessionID]; starting {
		s.mu.Unlock()
		s.limiter.release(p.appID, p.userID, p.sandbox)
		if p.releaseRT != nil {
			p.releaseRT()
		}
		return nil, fmt.Errorf("%w: session %q is already starting a run", ErrSessionBusy, p.sessionID)
	}
	if _, archiving := s.archiving[p.sessionID]; archiving {
		s.mu.Unlock()
		s.limiter.release(p.appID, p.userID, p.sandbox)
		if p.releaseRT != nil {
			p.releaseRT()
		}
		return nil, fmt.Errorf("%w: session %q is archiving", ErrSessionBusy, p.sessionID)
	}
	s.starting[p.sessionID] = struct{}{}
	s.runWG.Add(1)
	s.mu.Unlock()

	run := &activeRun{
		runID:          runID,
		sessionID:      p.sessionID,
		appID:          p.appID,
		userID:         p.userID,
		agentID:        p.agentID,
		ephemeral:      p.ephemeral,
		sandbox:        p.sandbox,
		traceID:        traceID,
		broadcaster:    newRunBroadcaster(p.sessionID, runID, s.deps.Config.Limits.RunEventBufferSize, s.newID),
		releaseRT:      p.releaseRT,
		settledBarrier: make(chan struct{}),
	}

	runRecordCreated := false
	cleanupOnFail := func(failErr error) {
		if run.traceSpan != nil {
			run.traceSpan.RecordError(failErr)
			run.traceSpan.SetStatus(codes.Error, failErr.Error())
			run.traceSpan.End()
			run.traceSpan = nil
		}
		if runRecordCreated {
			fctx, cancel := context.WithTimeout(context.Background(), backgroundOpTimeout)
			if ferr := s.deps.Store.FinishRun(fctx, runID, storage.RunFinish{
				Status:       storage.RunStatusError,
				StopReason:   "error",
				ErrorMessage: failErr.Error(),
				SettledAt:    s.now().UTC(),
			}); ferr != nil {
				slog.ErrorContext(fctx, "service: finish failed run record failed",
					"run_id", runID, "session_id", p.sessionID, "app_id", p.appID, "error", ferr)
			}
			cancel()
		}
		s.mu.Lock()
		delete(s.starting, p.sessionID)
		if s.activeRuns[p.sessionID] == run {
			delete(s.activeRuns, p.sessionID)
		}
		s.mu.Unlock()
		s.limiter.release(p.appID, p.userID, p.sandbox)
		run.releaseRuntime()
		close(run.settledBarrier)
		run.broadcaster.Drain()
		s.runWG.Done()
	}

	// 准备底层会话存储句柄（ephemeral 使用纯内存 Factory，持久化复用 MySQL Factory）。
	factory := s.deps.SessionStore.ForRun(p.ephemeral)
	var (
		st  store.Store
		err error
	)
	if p.ephemeral {
		st, err = factory.Create(ctx, store.SessionHeader{
			Version:   store.CurrentVersion,
			ID:        p.sessionID,
			CreatedAt: now,
			Profile:   p.agentID,
		})
	} else {
		st, err = factory.Open(ctx, p.sessionID)
	}
	if err != nil {
		mapped := mapStorageError(err)
		cleanupOnFail(mapped)
		return nil, mapped
	}

	// 与 HTTP 请求生命周期解耦的后台 Run 上下文，同时透传租户用户、链路标识与 W3C SpanContext。
	runCtx := s.deps.RootCtx
	if parentSC := trace.SpanContextFromContext(ctx); parentSC.IsValid() {
		runCtx = trace.ContextWithSpanContext(runCtx, parentSC)
	}
	if pr, ok := auth.PrincipalFromContext(ctx); ok {
		runCtx = auth.WithPrincipal(runCtx, pr)
	} else {
		runCtx = auth.WithPrincipal(runCtx, auth.Principal{AppID: p.appID, UserID: p.userID, TraceID: traceID})
	}
	runCtx = runtime.WithWorkspaceUser(runCtx, p.userID)
	runCtx = withRunMeta(runCtx, runMeta{
		runID:     runID,
		sessionID: p.sessionID,
		appID:     p.appID,
		userID:    p.userID,
	})

	traceCfg := agent.TraceConfig{
		ContentCapture:    s.deps.Config.Telemetry.EffectiveContentCapture(),
		MaxAttributeBytes: s.deps.Config.Telemetry.EffectiveMaxAttributeBytes(),
	}
	captureContent, maxAttrBytes := traceCfg.ShouldCaptureContent()

	runAttrs := []attribute.KeyValue{
		attribute.String("cozeloop.span_type", "agent"),
		attribute.String("gen_ai.operation.name", "invoke_agent"),
		attribute.String("gen_ai.agent.id", p.agentID),
		attribute.String("gen_ai.agent.name", p.agentID),
		attribute.String("gen_ai.conversation.id", p.sessionID),
		attribute.String("gen_ai.session.id", p.sessionID),
		attribute.String("session_id", p.sessionID),
		attribute.String("gen_ai.user.id", p.userID),
		attribute.String("user_id", p.userID),
		attribute.String("enduser.id", p.userID),
		attribute.String("magent.app_id", p.appID),
		attribute.String("magent.run_id", runID),
		attribute.String("magent.trace_id", traceID),
		attribute.Bool("magent.ephemeral", p.ephemeral),
		attribute.Bool("magent.sandbox.enabled", p.sandbox),
	}
	if captureContent {
		if promptText := extractInputTextForTrace(p.input); promptText != "" {
			clipped := agent.ClipTraceText(promptText, maxAttrBytes)
			runAttrs = append(runAttrs,
				attribute.String("cozeloop.input", clipped),
				attribute.String("gen_ai.prompt", clipped),
			)
		}
	}
	runCtx, rootSpan := otel.Tracer("github.com/muxi-Infra/MAgent/internal/service").Start(
		runCtx,
		"invoke_agent "+p.agentID,
		trace.WithSpanKind(trace.SpanKindServer),
		trace.WithAttributes(runAttrs...),
	)
	run.traceSpan = rootSpan
	if sc := rootSpan.SpanContext(); sc.IsValid() {
		slog.Debug("service: agent trace started", "run_id", runID, "session_id", p.sessionID, "otel_trace_id", sc.TraceID().String(), "span_id", sc.SpanID().String())
	}

	overrides := []runtime.OpenOption{
		func(o *session.Options) {
			o.OverrideRestoredModel = true
			o.TraceConfig = traceCfg
			o.BeforeNextTurn = func(turnCtx context.Context, _ agent.TurnSnapshot) error {
				return s.checkMidRunQuota(turnCtx, run)
			}
			if s.deps.Offload != nil {
				scoped := s.deps.Offload.ForSession(p.appID, p.sessionID)
				if o.Context == nil {
					o.Context = &session.ContextPolicy{OffloadStore: scoped}
				} else {
					cp := *o.Context
					cp.OffloadStore = scoped
					o.Context = &cp
				}
			}
		},
	}

	sess, err := p.rt.OpenSession(runCtx, st, p.agentID, overrides...)
	if err != nil {
		_ = st.Close()
		cleanupOnFail(err)
		return nil, err
	}
	run.sess = sess

	// 在写 platform_runs 前先核对停机状态，避免停机期间徒增启动记录。
	if s.isDraining() {
		_ = sess.Close(context.Background())
		cleanupOnFail(ErrServiceDraining)
		return nil, ErrServiceDraining
	}

	// 登记 platform_runs（running）。
	if err := s.deps.Store.CreateRun(ctx, storage.RunRecord{
		RunID:     runID,
		AppID:     p.appID,
		UserID:    p.userID,
		SessionID: p.sessionID,
		AgentID:   p.agentID,
		Ephemeral: p.ephemeral,
		Status:    storage.RunStatusRunning,
		StartedAt: now,
	}); err != nil {
		_ = sess.Close(context.Background())
		cleanupOnFail(err)
		return nil, err
	}
	runRecordCreated = true

	stream, err := run.broadcaster.Subscribe(0)
	if err != nil {
		_ = sess.Close(context.Background())
		cleanupOnFail(err)
		return nil, err
	}

	settledCh := make(chan *session.RunError, 1)
	unsub := sess.Subscribe(func(_ context.Context, ev session.Event) {
		s.onSessionEvent(run, ev, settledCh)
	})

	// 持 s.mu 原子校验 draining、调用内存态 sess.Prompt 并将完整初始化的 run 发布进 activeRuns，
	// 消除半成品 nil sess 暴露、Data Race 及停机逃逸窗口。
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		unsub()
		stream.Close()
		_ = sess.Close(context.Background())
		cleanupOnFail(ErrServiceDraining)
		return nil, ErrServiceDraining
	}
	if _, err := sess.Prompt(runCtx, p.input); err != nil {
		s.mu.Unlock()
		unsub()
		stream.Close()
		_ = sess.Close(context.Background())
		cleanupOnFail(err)
		return nil, err
	}
	delete(s.starting, p.sessionID)
	s.activeRuns[p.sessionID] = run
	s.mu.Unlock()

	go s.awaitAndSettle(run, unsub, settledCh)
	return stream, nil
}

func (s *SessionService) isSessionBusy(sessionID string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, ok := s.activeRuns[sessionID]; ok {
		return true
	}
	if _, ok := s.starting[sessionID]; ok {
		return true
	}
	_, ok := s.archiving[sessionID]
	return ok
}

func (s *SessionService) onSessionEvent(run *activeRun, ev session.Event, settledCh chan<- *session.RunError) {
	switch e := ev.(type) {
	case session.TurnStart:
		run.usageMu.Lock()
		run.turnStartedAt = s.now().UTC()
		run.usageMu.Unlock()
	case session.CompactionStart:
		run.usageMu.Lock()
		run.compactionStartedAt = s.now().UTC()
		run.usageMu.Unlock()
	case session.MessageEnd:
		// 同步落账单次模型推理用量，确保 BeforeNextTurn 配额检查读到最新日用量。
		if am := extractAssistantMessage(e.Message); am != nil {
			s.recordInferenceUsage(run, am)
			if am.StopReason != ai.StopReasonError && am.StopReason != ai.StopReasonAborted {
				run.clearUncommitted()
			}
		} else if run.sess != nil && run.sess.State().LeafID == "" {
			if role, content := encodeAgentMessageForEvent(e.Message); role != "" {
				run.recordUncommitted(MessageItem{
					EntryID:   s.newID("pending"),
					Role:      role,
					Content:   content,
					CreatedAt: s.now().UTC(),
				})
			}
		}
	case session.CompactionEnd:
		s.recordCompactionUsage(run, e)
	case session.AgentSettled:
		run.settling.Store(true)
		select {
		case settledCh <- e.Err:
		default:
		}
		return
	}
	run.broadcaster.Enqueue(ev)
}

func (s *SessionService) awaitAndSettle(run *activeRun, unsub func(), settledCh <-chan *session.RunError) {
	defer s.runWG.Done()
	runErr := <-settledCh
	unsub()

	// 先排空广播器消费队列，确保所有 delta/tool/message_end 已发出。
	run.broadcaster.Drain()

	settleCtx, cancelSettle := context.WithTimeout(context.Background(), settleOpTimeout)
	defer cancelSettle()
	now := s.now().UTC()
	leafID := string(run.sess.State().LeafID)

	run.usageMu.Lock()
	totalUsage := run.usage
	lastStop := run.lastStopReason
	finalAnswer := run.lastAssistantText
	run.usageMu.Unlock()

	status, stopReason, errDetail := classifySettlement(runErr, lastStop, run.quotaExceeded.Load())
	errMsg := ""
	if errDetail != nil {
		errMsg = errDetail.Message
	}

	if run.traceSpan != nil {
		settleAttrs := []attribute.KeyValue{
			attribute.String("magent.status", string(status)),
			attribute.String("magent.stop_reason", stopReason),
			attribute.Int("gen_ai.usage.input_tokens", totalUsage.InputTokens),
			attribute.Int("gen_ai.usage.output_tokens", totalUsage.OutputTokens),
			attribute.Int("gen_ai.usage.total_tokens", totalUsage.InputTokens+totalUsage.OutputTokens),
			attribute.Int("gen_ai.usage.cache_read.input_tokens", totalUsage.CacheReadTokens),
			attribute.Int("gen_ai.usage.cache_creation.input_tokens", totalUsage.CacheWriteTokens),
		}
		traceCfg := agent.TraceConfig{
			ContentCapture:    s.deps.Config.Telemetry.EffectiveContentCapture(),
			MaxAttributeBytes: s.deps.Config.Telemetry.EffectiveMaxAttributeBytes(),
		}
		if captureContent, maxAttrBytes := traceCfg.ShouldCaptureContent(); captureContent && finalAnswer != "" {
			clipped := agent.ClipTraceText(finalAnswer, maxAttrBytes)
			settleAttrs = append(settleAttrs,
				attribute.String("cozeloop.output", clipped),
				attribute.String("gen_ai.completion", clipped),
			)
		}
		run.traceSpan.SetAttributes(settleAttrs...)
		if status == storage.RunStatusError {
			if runErr != nil {
				run.traceSpan.RecordError(runErr)
			}
			run.traceSpan.SetStatus(codes.Error, errMsg)
		} else {
			run.traceSpan.SetStatus(codes.Ok, "")
		}
		run.traceSpan.End()
		run.traceSpan = nil
	}

	// 收尾第 1 步：落账计费（更新 platform_runs 与持久化会话更新时间）。
	if err := s.deps.Store.FinishRun(settleCtx, run.runID, storage.RunFinish{
		Status:       status,
		StopReason:   stopReason,
		ErrorMessage: errMsg,
		TokenUsage:   totalUsage,
		SettledAt:    now,
	}); err != nil {
		slog.ErrorContext(settleCtx, "service: finish run billing failed",
			"run_id", run.runID, "session_id", run.sessionID, "app_id", run.appID, "error", err)
	}
	if !run.ephemeral {
		if err := s.deps.Store.TouchSession(settleCtx, run.sessionID, now); err != nil {
			slog.ErrorContext(settleCtx, "service: touch session failed",
				"run_id", run.runID, "session_id", run.sessionID, "app_id", run.appID, "error", err)
		}
	}

	// 收尾第 2~3 步：关闭 Session（内部通过 trackedStore.onClose 触发 Workspace.Close() 全量清空沙箱 /workspace）；
	// ephemeral 无痕会话无归档入口，需在结算时一并清理其 OSS 上下文卸载对象避免孤儿文件泄漏。
	if err := run.sess.Close(settleCtx); err != nil {
		slog.ErrorContext(settleCtx, "service: close session failed",
			"run_id", run.runID, "session_id", run.sessionID, "app_id", run.appID, "error", err)
	}
	if run.ephemeral && s.deps.Offload != nil {
		if err := s.deps.Offload.DeleteSession(settleCtx, run.appID, run.sessionID); err != nil {
			slog.ErrorContext(settleCtx, "service: cleanup ephemeral offload failed",
				"run_id", run.runID, "session_id", run.sessionID, "app_id", run.appID, "error", err)
		}
	}

	// 收尾第 4 步：摘除 activeRuns、释放四级并发槽位与 Runtime 租约，并唤醒等待收尾屏障的续轮请求。
	s.mu.Lock()
	if s.activeRuns[run.sessionID] == run {
		delete(s.activeRuns, run.sessionID)
	}
	s.mu.Unlock()
	s.limiter.release(run.appID, run.userID, run.sandbox)
	run.releaseRuntime()
	close(run.settledBarrier)

	// 收尾第 5 步：发射最终 run_settled 并关闭全部 SSE 订阅者通道。
	run.broadcaster.PublishSettled(RunSettledEvent{
		RunID:      run.runID,
		SessionID:  run.sessionID,
		Status:     string(status),
		StopReason: stopReason,
		LeafID:     leafID,
		Usage:      totalUsage,
		Error:      errDetail,
	})
}

func (s *SessionService) recordInferenceUsage(run *activeRun, am *ai.AssistantMessage) {
	now := s.now().UTC()
	run.usageMu.Lock()
	run.lastStopReason = am.StopReason
	if txt := extractAssistantTextForTrace(am); txt != "" {
		run.lastAssistantText = txt
	}
	started := run.turnStartedAt
	run.usage.InputTokens += am.Usage.Input
	run.usage.OutputTokens += am.Usage.Output
	run.usage.CacheReadTokens += am.Usage.CacheRead
	run.usage.CacheWriteTokens += am.Usage.CacheWrite
	run.usageMu.Unlock()

	tokens := usageTotalTokens(am.Usage)
	if tokens == 0 && am.Usage.Input == 0 && am.Usage.Output == 0 && am.Usage.CacheRead == 0 && am.Usage.CacheWrite == 0 {
		return
	}
	var durMS int64
	if !started.IsZero() && now.After(started) {
		durMS = now.Sub(started).Milliseconds()
	}
	status := "ok"
	switch am.StopReason {
	case ai.StopReasonError:
		status = "error"
	case ai.StopReasonAborted:
		status = "aborted"
	}

	s.persistUsage(run, storage.UsageTypeInference, string(am.Provider), string(am.Model), am.Usage, durMS, status, now)
}

func (s *SessionService) recordCompactionUsage(run *activeRun, ev session.CompactionEnd) {
	if ev.Usage == nil {
		return
	}
	now := s.now().UTC()
	run.usageMu.Lock()
	started := run.compactionStartedAt
	run.usage.InputTokens += ev.Usage.Input
	run.usage.OutputTokens += ev.Usage.Output
	run.usage.CacheReadTokens += ev.Usage.CacheRead
	run.usage.CacheWriteTokens += ev.Usage.CacheWrite
	run.usageMu.Unlock()

	var durMS int64
	if !started.IsZero() && now.After(started) {
		durMS = now.Sub(started).Milliseconds()
	}
	status := "ok"
	if ev.Error != "" {
		status = "error"
	}
	s.persistUsage(run, storage.UsageTypeCompaction, string(ev.Provider), string(ev.ModelID), *ev.Usage, durMS, status, now)
}

func (s *SessionService) persistUsage(run *activeRun, usageType storage.UsageType, provider, model string, u ai.Usage, durMS int64, status string, now time.Time) {
	opCtx, cancel := context.WithTimeout(context.Background(), backgroundOpTimeout)
	defer cancel()
	if err := s.deps.Store.AppendUsageLog(opCtx, storage.UsageLog{
		RunID:     run.runID,
		AppID:     run.appID,
		UserID:    run.userID,
		SessionID: run.sessionID,
		AgentID:   run.agentID,
		UsageType: usageType,
		Provider:  provider,
		Model:     model,
		TokenUsage: storage.TokenUsage{
			InputTokens:      u.Input,
			OutputTokens:     u.Output,
			CacheReadTokens:  u.CacheRead,
			CacheWriteTokens: u.CacheWrite,
		},
		DurationMS: durMS,
		Status:     status,
		TraceID:    run.traceID,
		CreatedAt:  now,
	}); err != nil {
		slog.ErrorContext(opCtx, "service: append usage log failed",
			"run_id", run.runID, "session_id", run.sessionID, "app_id", run.appID,
			"usage_type", usageType, "error", err)
	}
	if delta := usageTotalTokens(u); delta > 0 {
		if _, err := s.deps.Store.AddDailyUsage(opCtx, run.appID, s.statDate(now), delta, now); err != nil {
			slog.ErrorContext(opCtx, "service: add daily usage failed",
				"run_id", run.runID, "session_id", run.sessionID, "app_id", run.appID,
				"delta_tokens", delta, "error", err)
		}
	}
}

// usageTotalTokens 按 Q2 约定计算四维全口径 Token 消耗（优先取 Usage.Total，为 0 则四维求和）。
func usageTotalTokens(u ai.Usage) int64 {
	if u.Total > 0 {
		return int64(u.Total)
	}
	return int64(u.Input + u.Output + u.CacheRead + u.CacheWrite)
}

func (s *SessionService) statDate(at time.Time) string {
	return at.In(s.tz).Format("2006-01-02")
}

func classifySettlement(runErr *session.RunError, lastStop ai.StopReason, quotaHit bool) (storage.RunStatus, string, *RunSettledError) {
	if quotaHit || (runErr != nil && errors.Is(runErr, ErrQuotaExceeded)) {
		return storage.RunStatusError, "quota_exceeded", &RunSettledError{
			Code:    "quota_exceeded",
			Message: "daily token limit reached",
		}
	}
	if runErr == nil {
		stopReason := "end_turn"
		if lastStop == ai.StopReasonLength {
			stopReason = "max_tokens"
		}
		return storage.RunStatusSettled, stopReason, nil
	}
	if runErr.Kind == session.RunErrorAborted {
		return storage.RunStatusAborted, "aborted", nil
	}
	if runErr.Kind == session.RunErrorLimit {
		stopReason := "max_turns"
		msg := strings.ToLower(runErr.Error())
		switch {
		case strings.Contains(msg, "tool calls"):
			stopReason = "max_tool_calls"
		case strings.Contains(msg, "repeated"):
			stopReason = "repeated_tool_call"
		}
		return storage.RunStatusError, stopReason, &RunSettledError{
			Code:    "limit_exceeded",
			Message: runErr.Error(),
		}
	}
	return storage.RunStatusError, "error", &RunSettledError{
		Code:    "run_failed",
		Message: runErr.Error(),
	}
}

func extractAssistantMessage(msg agent.AgentMessage) *ai.AssistantMessage {
	switch m := msg.(type) {
	case agent.StandardMessage:
		if am, ok := m.Message.(*ai.AssistantMessage); ok {
			return am
		}
	case *agent.StandardMessage:
		if m != nil {
			if am, ok := m.Message.(*ai.AssistantMessage); ok {
				return am
			}
		}
	}
	return nil
}

func (s *SessionService) checkDepsReady() error {
	if s.deps.Store == nil || s.deps.SessionStore == nil || (s.deps.GetRuntime == nil && s.deps.AcquireRuntime == nil) {
		return ErrNotImplemented
	}
	return nil
}

func (s *SessionService) acquireRuntime(appID string) (*runtime.Runtime, func(), error) {
	if s.deps.AcquireRuntime != nil {
		rt, rel, err := s.deps.AcquireRuntime(appID)
		if err != nil {
			return nil, nil, err
		}
		var once sync.Once
		return rt, func() {
			once.Do(func() {
				if rel != nil {
					rel()
				}
			})
		}, nil
	}
	if s.deps.GetRuntime == nil {
		return nil, nil, ErrNotImplemented
	}
	rt, err := s.deps.GetRuntime(appID)
	return rt, func() {}, err
}

// admitRun 在入口执行业务启用态、allowed_models 白名单、日配额前置核验与四级速率/并发准入。
func (s *SessionService) admitRun(ctx context.Context, appID, userID string, profile *runtime.AgentProfile) error {
	app, err := s.deps.Store.GetApp(ctx, appID)
	if err != nil {
		return mapStorageError(err)
	}
	if app.Status == storage.AppStatusDisabled {
		return fmt.Errorf("%w: app %q is disabled", ErrForbidden, appID)
	}
	if len(app.AllowedModels) > 0 && profile != nil {
		fullModel := fmt.Sprintf("%s/%s", profile.Provider, profile.Model)
		if !slices.Contains(app.AllowedModels, fullModel) {
			return fmt.Errorf("%w: model %q is not in allowed_models", ErrForbidden, fullModel)
		}
	}
	now := s.now().UTC()
	if app.DailyTokenLimit > 0 {
		used, err := s.deps.Store.GetDailyUsage(ctx, appID, s.statDate(now))
		if err != nil {
			return err
		}
		if used >= app.DailyTokenLimit {
			return fmt.Errorf("%w: app %q daily usage %d >= limit %d", ErrQuotaExceeded, appID, used, app.DailyTokenLimit)
		}
	}
	sandbox := profile != nil && profile.Sandbox
	return s.limiter.acquire(
		now,
		appID,
		userID,
		sandbox,
		app.AppPolicy,
		s.deps.Config.Limits.DefaultUserConcurrentRuns,
		s.deps.Config.Limits.UserSandboxConcurrentRuns,
	)
}

func (s *SessionService) checkMidRunQuota(ctx context.Context, run *activeRun) error {
	app, err := s.deps.Store.GetApp(ctx, run.appID)
	if err != nil {
		slog.ErrorContext(ctx, "service: check mid-run quota get app failed",
			"run_id", run.runID, "app_id", run.appID, "error", err)
		return nil
	}
	if app.DailyTokenLimit <= 0 {
		return nil
	}
	used, err := s.deps.Store.GetDailyUsage(ctx, run.appID, s.statDate(s.now().UTC()))
	if err != nil {
		slog.ErrorContext(ctx, "service: check mid-run quota get daily usage failed",
			"run_id", run.runID, "app_id", run.appID, "error", err)
		return nil
	}
	if used >= app.DailyTokenLimit {
		run.quotaExceeded.Store(true)
		return fmt.Errorf("%w: app %q daily usage %d >= limit %d", ErrQuotaExceeded, run.appID, used, app.DailyTokenLimit)
	}
	return nil
}

func (s *SessionService) resolveReadyProfile(ctx context.Context, appID, agentID string, missingErr error) (*runtime.Runtime, *runtime.AgentProfile, func(), error) {
	if s.deps.CheckAgentReady != nil {
		if err := s.deps.CheckAgentReady(ctx, appID, agentID); err != nil {
			if errors.Is(err, ErrProfileUnavailable) && missingErr != nil && !errors.Is(missingErr, ErrProfileUnavailable) {
				return nil, nil, nil, fmt.Errorf("%w: agent %q", missingErr, agentID)
			}
			return nil, nil, nil, err
		}
	}
	rt, releaseRT, err := s.acquireRuntime(appID)
	if err != nil {
		return nil, nil, nil, err
	}
	profile, ok := rt.Profile(agentID)
	if !ok {
		if releaseRT != nil {
			releaseRT()
		}
		return nil, nil, nil, fmt.Errorf("%w: agent %q", missingErr, agentID)
	}
	return rt, profile, releaseRT, nil
}

func (s *SessionService) waitIfSettling(ctx context.Context, sessionID string) error {
	s.mu.RLock()
	run := s.activeRuns[sessionID]
	s.mu.RUnlock()
	if run == nil || !run.settling.Load() {
		return nil
	}
	timer := time.NewTimer(settleBarrierTimeout)
	defer timer.Stop()
	select {
	case <-run.settledBarrier:
		return nil
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func parseUserInput(in UserInput) (session.Input, error) {
	if strings.TrimSpace(in.Text) == "" && len(in.Images) == 0 {
		return session.Input{}, fmt.Errorf("%w: text and images cannot both be empty", ErrInvalidArgument)
	}
	out := session.Input{Text: in.Text}
	if len(in.Images) > 0 {
		out.Images = make([]ai.ImageContent, 0, len(in.Images))
		for i, img := range in.Images {
			mime := strings.TrimSpace(img.MimeType)
			if mime == "" || strings.TrimSpace(img.Data) == "" {
				return session.Input{}, fmt.Errorf("%w: images[%d] mime_type and data are required", ErrInvalidArgument, i)
			}
			raw, err := base64.StdEncoding.DecodeString(img.Data)
			if err != nil {
				return session.Input{}, fmt.Errorf("%w: images[%d] invalid base64: %v", ErrInvalidArgument, i, err)
			}
			out.Images = append(out.Images, ai.ImageContent{
				MIMEType: mime,
				Data:     raw,
			})
		}
	}
	return out, nil
}
