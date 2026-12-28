// Package service 编排无驻留按 Run 会话装载、四级限流、日配额熔断、RunBroadcaster 断线续接、在线审批与优雅停机。
//
// 时序与结算不变量：
//   - Run 结束严格按 "落账计费 -> Close Session（触发沙箱工作区全量清场）-> 摘除 activeRuns -> 发射 run_settled" 执行；
//   - 会话刚结算后紧接到达的续轮请求通过短屏障等待前次收尾完成，避免误触发 ErrSessionBusy。
package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

var (
	ErrNotImplemented          = errors.New("service: not implemented")
	ErrInvalidArgument         = errors.New("service: invalid argument")
	ErrNotFound                = errors.New("service: not found")
	ErrForbidden               = errors.New("service: forbidden")
	ErrSessionBusy             = errors.New("service: session busy")
	ErrSessionArchived         = errors.New("service: session archived")
	ErrProfileUnavailable      = errors.New("service: agent profile unavailable")
	ErrRunNotActive            = errors.New("service: run not active")
	ErrApprovalExpired         = errors.New("service: approval expired")
	ErrApprovalAlreadyResolved = errors.New("service: approval already resolved")
	ErrCursorExpired           = errors.New("service: cursor expired")
	ErrRateLimited             = errors.New("service: rate limit exceeded")
	ErrConcurrencyLimited      = errors.New("service: concurrency limit exceeded")
	ErrSandboxConcurrency      = errors.New("service: sandbox concurrency exceeded")
	ErrQuotaExceeded           = errors.New("service: quota exceeded")
	ErrMCPUnavailable          = errors.New("service: mcp unavailable")
	ErrServiceDraining         = errors.New("service: service draining")
)

// RuntimeProvider 按 app_id 提供当前生效的 Runtime，避免 service 与 registry 构造时循环依赖。
type RuntimeProvider func(appID string) (*runtime.Runtime, error)

// RuntimeLeaseProvider 按 app_id 借出当前生效的 Runtime 与归还回调，保障热切换时精确排空在途 Run。
type RuntimeLeaseProvider func(appID string) (*runtime.Runtime, func(), error)

// AgentReadyChecker 校验目标 AgentProfile 可用性（Profile 存在、模型在白名单且 optional: false MCP 就绪）。
type AgentReadyChecker func(ctx context.Context, appID, agentID string) error

// AppProvider 按 app_id 提供声明式业务策略与启停状态（不查数据库）。
type AppProvider func(appID string) (storage.App, bool)

// ServiceDependencies 汇聚构造 SessionService 所需的注入依赖。
type ServiceDependencies struct {
	RootCtx         context.Context
	Config          config.Config
	Store           storage.PlatformStore
	SessionStore    storage.SessionStoreProvider
	Offload         storage.OffloadService
	GetRuntime      RuntimeProvider
	AcquireRuntime  RuntimeLeaseProvider
	CheckAgentReady AgentReadyChecker
	GetApp          AppProvider
}

// ImageInput 表示对话输入中的单张 Base64 图片。
type ImageInput struct {
	MimeType string `json:"mime_type"`
	Data     string `json:"data"`
}

// UserInput 表示 Phase 1 对话输入载荷（text 与 images 不可同时为空）。
type UserInput struct {
	Text   string       `json:"text"`
	Images []ImageInput `json:"images,omitempty"`
}

// StartRunRequest 描述 POST /v1/runs 单轮直达请求参数。
type StartRunRequest struct {
	AgentID   string    `json:"agent_id"`
	Title     string    `json:"title,omitempty"`
	Ephemeral bool      `json:"ephemeral,omitempty"`
	Input     UserInput `json:"input"`
}

// StreamFrame 表示已编排完毕的单帧 SSE 业务事件。
type StreamFrame struct {
	ID    int64
	Event string
	Data  json.RawMessage
}

// ToolCallDelta 描述 message_delta 中的流式工具调用参数增量。
type ToolCallDelta struct {
	ID             string `json:"id"`
	Name           string `json:"name,omitempty"`
	ArgumentsDelta string `json:"arguments_delta"`
}

// MessageDeltaEvent 对应冻结 v1 SSE 事件 message_delta 载荷（server-api.md 7.3.1）。
type MessageDeltaEvent struct {
	RunID       string         `json:"run_id"`
	MessageID   string         `json:"message_id"`
	TurnIndex   int            `json:"turn_index"`
	BlockIndex  int            `json:"block_index"`
	ContentType string         `json:"content_type"`
	Delta       string         `json:"delta"`
	Thinking    string         `json:"thinking"`
	ToolCall    *ToolCallDelta `json:"tool_call"`
}

// MessageEndEvent 对应冻结 v1 SSE 事件 message_end 载荷（server-api.md 7.3.2）。
type MessageEndEvent struct {
	RunID     string          `json:"run_id"`
	MessageID string          `json:"message_id"`
	TurnIndex int             `json:"turn_index"`
	Role      string          `json:"role"`
	Content   json.RawMessage `json:"content"`
}

// ApprovalRequiredEvent 对应冻结 v1 SSE 事件 approval_required 载荷（server-api.md 7.3.3）。
type ApprovalRequiredEvent struct {
	RunID          string          `json:"run_id"`
	SessionID      string          `json:"session_id"`
	ToolCallID     string          `json:"tool_call_id"`
	ToolName       string          `json:"tool_name"`
	Arguments      json.RawMessage `json:"arguments"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	ExpiresAt      time.Time       `json:"expires_at"`
}

// ToolStartEvent 对应冻结 v1 SSE 事件 tool_start 载荷（server-api.md 7.3.4）。
type ToolStartEvent struct {
	RunID      string          `json:"run_id"`
	ToolCallID string          `json:"tool_call_id"`
	ToolName   string          `json:"tool_name"`
	Arguments  json.RawMessage `json:"arguments"`
}

// ToolEndEvent 对应冻结 v1 SSE 事件 tool_end 载荷（server-api.md 7.3.5）。
type ToolEndEvent struct {
	RunID      string          `json:"run_id"`
	ToolCallID string          `json:"tool_call_id"`
	ToolName   string          `json:"tool_name"`
	IsError    bool            `json:"is_error"`
	Result     json.RawMessage `json:"result"`
}

// RunSettledError 描述 run_settled 终态事件里的结构化错误字段。
type RunSettledError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// RunSettledEvent 对应冻结 v1 SSE 事件 run_settled 载荷（server-api.md 7.3.6）。
type RunSettledEvent struct {
	RunID      string             `json:"run_id"`
	SessionID  string             `json:"session_id"`
	Status     string             `json:"status"`
	StopReason string             `json:"stop_reason"`
	LeafID     string             `json:"leaf_id"`
	Usage      storage.TokenUsage `json:"usage"`
	Error      *RunSettledError   `json:"error"`
}

// RunStream 表示一次流式订阅会话，调用方在 HTTP 响应结束后必须调用 Close()。
type RunStream struct {
	SessionID string
	RunID     string
	Events    <-chan StreamFrame
	closeFn   func()
}

// NewRunStream 构造带安全释放回调的流式订阅句柄。
func NewRunStream(sessionID, runID string, events <-chan StreamFrame, closeFn func()) *RunStream {
	return &RunStream{
		SessionID: sessionID,
		RunID:     runID,
		Events:    events,
		closeFn:   closeFn,
	}
}

// Close 安全取消当前订阅（nil 接收者或空关闭回调不触发 panic）。
func (s *RunStream) Close() {
	if s != nil && s.closeFn != nil {
		s.closeFn()
	}
}

// PendingApproval 描述挂起等待前端确认的工具审批项。
type PendingApproval struct {
	RunID          string          `json:"run_id"`
	ToolCallID     string          `json:"tool_call_id"`
	ToolName       string          `json:"tool_name"`
	Arguments      json.RawMessage `json:"arguments"`
	TimeoutSeconds int             `json:"timeout_seconds"`
	ExpiresAt      time.Time       `json:"expires_at"`
}

// SessionSnapshot 描述单会话实时运行态快照（用于刷新与 410 恢复对齐）。
type SessionSnapshot struct {
	SessionID        string            `json:"session_id"`
	AgentID          string            `json:"agent_id"`
	Provider         string            `json:"provider"`
	Model            string            `json:"model"`
	ThinkingLevel    string            `json:"thinking_level"`
	Tools            []string          `json:"tools"`
	LeafID           string            `json:"leaf_id"`
	IsStreaming      bool              `json:"is_streaming"`
	ActiveRunID      string            `json:"active_run_id"`
	LastEventID      int64             `json:"last_event_id"`
	StreamingMessage json.RawMessage   `json:"streaming_message"`
	PendingToolCalls []string          `json:"pending_tool_calls"`
	PendingApprovals []PendingApproval `json:"pending_approvals"`
	ErrorMessage     string            `json:"error_message"`
}

// MessageItem 描述主分支原始历史消息条目。
type MessageItem struct {
	EntryID   string          `json:"entry_id"`
	Role      string          `json:"role"`
	Content   json.RawMessage `json:"content"`
	CreatedAt time.Time       `json:"created_at"`
}

// MessagePage 描述分页查询会话历史消息的返回体（时间正序）。
type MessagePage struct {
	SessionID    string        `json:"session_id"`
	ActiveRunID  string        `json:"active_run_id,omitempty"`
	AfterEventID *int64        `json:"after_event_id,omitempty"`
	HasMore      bool          `json:"has_more"`
	Messages     []MessageItem `json:"messages"`
}

// ApprovalInput 描述人工提交工具审批决定的入参。
type ApprovalInput struct {
	Allow  bool   `json:"allow"`
	Reason string `json:"reason,omitempty"`
}

// ApprovalResult 描述工具审批提交后的响应结果。
type ApprovalResult struct {
	RunID      string    `json:"run_id"`
	ToolCallID string    `json:"tool_call_id"`
	Allow      bool      `json:"allow"`
	DecidedAt  time.Time `json:"decided_at"`
}

// SteerResult 描述运行中插话纠偏响应。
type SteerResult struct {
	SessionID   string `json:"session_id"`
	RunID       string `json:"run_id"`
	Disposition string `json:"disposition"`
}

// AbortResult 描述中止运行响应。
type AbortResult struct {
	SessionID string `json:"session_id"`
	RunID     string `json:"run_id"`
	Aborted   bool   `json:"aborted"`
}

// SessionService 管理多业务活跃 Run 池、事件广播器、配额限流与审批桥接。
type SessionService struct {
	deps ServiceDependencies

	tz      *time.Location
	nowFn   func() time.Time
	idSeq   atomic.Uint64
	limiter *runLimiter

	mu         sync.RWMutex
	draining   bool
	activeRuns map[string]*activeRun // key: session_id（仅存放已完成 OpenSession 与 Prompt 的活跃 Run）
	starting   map[string]struct{}   // key: session_id（正在 OpenSession/CreateRun 装配中的会话占位）
	archiving  map[string]struct{}   // key: session_id（正在清理 OSS 与归档落库的会话占位）
	runWG      sync.WaitGroup
}

// NewSessionService 创建会话编排服务。
func NewSessionService(deps ServiceDependencies) *SessionService {
	if deps.RootCtx == nil {
		deps.RootCtx = context.Background()
	}
	deps.Config.ApplyDefaults()
	if deps.GetApp == nil {
		declared := BuildDeclaredAppIndex(deps.Config.Apps)
		deps.GetApp = func(appID string) (storage.App, bool) {
			app, ok := declared[appID]
			return app, ok
		}
	}
	loc, err := time.LoadLocation(deps.Config.Server.Timezone)
	if err != nil {
		loc = time.UTC
	}
	return &SessionService{
		deps:       deps,
		tz:         loc,
		nowFn:      time.Now,
		limiter:    newRunLimiter(),
		activeRuns: make(map[string]*activeRun),
		starting:   make(map[string]struct{}),
		archiving:  make(map[string]struct{}),
	}
}

func (s *SessionService) isDraining() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.draining
}

func (s *SessionService) now() time.Time {
	if s.nowFn != nil {
		return s.nowFn()
	}
	return time.Now()
}

func (s *SessionService) newID(prefix string) string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err == nil {
		return prefix + "_" + hex.EncodeToString(raw[:])
	}
	return fmt.Sprintf("%s_%016x", prefix, s.idSeq.Add(1))
}

// BuildDeclaredAppIndex 将配置中的 apps 列表索引为内存 App 映射（供单测或无 Registry 注入时兜底）。
func BuildDeclaredAppIndex(apps []config.DeclaredAppConfig) map[string]storage.App {
	out := make(map[string]storage.App, len(apps))
	for _, a := range apps {
		maxConc := a.MaxConcurrentRuns
		if maxConc == 0 {
			maxConc = storage.DefaultAppMaxConcurrentRuns
		}
		maxUserConc := a.MaxUserConcurrentRuns
		if maxUserConc == 0 {
			maxUserConc = storage.DefaultAppMaxUserConcurrentRuns
		}
		out[a.AppID] = storage.App{
			AppID: a.AppID,
			Name:  a.Name,
			AppPolicy: storage.AppPolicy{
				AllowedModels:         a.AllowedModels,
				AllowedNacosGroups:    a.AllowedNacosGroups,
				MaxQPS:                a.MaxQPS,
				MaxConcurrentRuns:     maxConc,
				MaxUserConcurrentRuns: maxUserConc,
				DailyTokenLimit:       a.DailyTokenLimit,
			},
			Status: storage.AppStatusActive,
		}
	}
	return out
}

func mapStorageError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, storage.ErrNotFound):
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	case errors.Is(err, storage.ErrForbidden):
		return fmt.Errorf("%w: %w", ErrForbidden, err)
	case errors.Is(err, storage.ErrInvalidInput):
		return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	default:
		return err
	}
}

// CreateSession 校验 Profile 存在并原子创建持久化会话（不提前打开沙箱）。
func (s *SessionService) CreateSession(ctx context.Context, appID, userID, agentID, title string) (storage.SessionView, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	agentID = strings.TrimSpace(agentID)
	if appID == "" || userID == "" || agentID == "" {
		return storage.SessionView{}, fmt.Errorf("%w: app_id, user_id and agent_id are required", ErrInvalidArgument)
	}
	if utf8.RuneCountInString(title) > 255 {
		return storage.SessionView{}, fmt.Errorf("%w: title exceeds 255 characters", ErrInvalidArgument)
	}
	if s.deps.Store == nil || (s.deps.GetRuntime == nil && s.deps.AcquireRuntime == nil) {
		return storage.SessionView{}, ErrNotImplemented
	}
	rt, releaseRT, err := s.acquireRuntime(appID)
	if err != nil {
		return storage.SessionView{}, err
	}
	if releaseRT != nil {
		defer releaseRT()
	}
	if _, ok := rt.Profile(agentID); !ok {
		return storage.SessionView{}, fmt.Errorf("%w: agent %q", ErrNotFound, agentID)
	}

	now := s.now().UTC()
	sessionID := s.newID("sess")
	rec := storage.SessionRecord{
		SessionID: sessionID,
		AppID:     appID,
		UserID:    userID,
		AgentID:   agentID,
		Title:     title,
		Status:    storage.SessionStatusActive,
		CreatedAt: now,
		UpdatedAt: now,
	}
	header := store.SessionHeader{
		Version:   store.CurrentVersion,
		ID:        sessionID,
		CreatedAt: now,
		Profile:   agentID,
	}
	view, err := s.deps.Store.CreatePersistentSession(ctx, rec, header)
	if err != nil {
		return storage.SessionView{}, mapStorageError(err)
	}
	return view, nil
}

// ListSessions 分页查询当前用户的持久化会话列表。
func (s *SessionService) ListSessions(ctx context.Context, appID, userID string, status storage.SessionStatus, page, pageSize int) ([]storage.SessionView, int, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	if appID == "" || userID == "" {
		return nil, 0, fmt.Errorf("%w: app_id and user_id are required", ErrInvalidArgument)
	}
	if status == "" {
		status = storage.SessionStatusActive
	}
	if status != storage.SessionStatusActive && status != storage.SessionStatusArchived {
		return nil, 0, fmt.Errorf("%w: invalid session status %q", ErrInvalidArgument, status)
	}
	if page == 0 {
		page = 1
	}
	if pageSize == 0 {
		pageSize = 20
	}
	if page < 1 || pageSize < 1 || pageSize > 100 {
		return nil, 0, fmt.Errorf("%w: invalid pagination page=%d page_size=%d", ErrInvalidArgument, page, pageSize)
	}
	if s.deps.Store == nil {
		return nil, 0, ErrNotImplemented
	}
	items, total, err := s.deps.Store.ListSessions(ctx, appID, userID, status, page, pageSize)
	if err != nil {
		return nil, 0, mapStorageError(err)
	}
	if items == nil {
		items = []storage.SessionView{}
	}
	return items, total, nil
}

// ArchiveSession 归档会话并清理对应的 OSS 上下文卸载对象。
func (s *SessionService) ArchiveSession(ctx context.Context, appID, userID, sessionID string) (storage.SessionView, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	if appID == "" || userID == "" || sessionID == "" {
		return storage.SessionView{}, fmt.Errorf("%w: app_id, user_id and session_id are required", ErrInvalidArgument)
	}
	if s.deps.Store == nil {
		return storage.SessionView{}, ErrNotImplemented
	}
	if _, err := s.deps.Store.GetSession(ctx, appID, userID, sessionID); err != nil {
		return storage.SessionView{}, mapStorageError(err)
	}

	// 原子占位 archiving，阻止归档清理 OSS 期间同会话并发启动新 Run。
	s.mu.Lock()
	if _, busy := s.activeRuns[sessionID]; busy {
		s.mu.Unlock()
		return storage.SessionView{}, fmt.Errorf("%w: session %q has an active run", ErrSessionBusy, sessionID)
	}
	if _, starting := s.starting[sessionID]; starting {
		s.mu.Unlock()
		return storage.SessionView{}, fmt.Errorf("%w: session %q is starting a run", ErrSessionBusy, sessionID)
	}
	if _, archiving := s.archiving[sessionID]; archiving {
		s.mu.Unlock()
		return storage.SessionView{}, fmt.Errorf("%w: session %q is already archiving", ErrSessionBusy, sessionID)
	}
	s.archiving[sessionID] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.archiving, sessionID)
		s.mu.Unlock()
	}()

	if s.deps.Offload != nil {
		if err := s.deps.Offload.DeleteSession(ctx, appID, sessionID); err != nil {
			return storage.SessionView{}, err
		}
	}
	view, err := s.deps.Store.ArchiveSession(ctx, appID, userID, sessionID, s.now().UTC())
	if err != nil {
		return storage.SessionView{}, mapStorageError(err)
	}
	return view, nil
}

// Drain 停机排空：停接新流量，立即 Abort 审批挂起会话，在 ctx 宽限窗口后强停剩余在途 Run 并等待落账与沙箱清场。
func (s *SessionService) Drain(ctx context.Context) error {
	s.mu.Lock()
	s.draining = true
	approvalRuns := make([]*activeRun, 0, len(s.activeRuns))
	for _, run := range s.activeRuns {
		if run.hasPendingApprovals() {
			approvalRuns = append(approvalRuns, run)
		}
	}
	s.mu.Unlock()

	// 阶段 1：立即中止所有挂起在在线审批上的会话，避免 120s 审批拖死停机窗口。
	s.abortRunsAsync(approvalRuns)

	allDone := make(chan struct{})
	go func() {
		s.runWG.Wait()
		close(allDone)
	}()

	// 阶段 2：在宽限窗口内等待正常在途 Run 自然收尾。
	select {
	case <-allDone:
		return nil
	case <-ctx.Done():
	}

	// 阶段 3：宽限窗口到期，强停全部仍在途的 Run 并等待其完成落账、Session.Close 与 /workspace 清场。
	s.mu.RLock()
	remaining := make([]*activeRun, 0, len(s.activeRuns))
	for _, run := range s.activeRuns {
		remaining = append(remaining, run)
	}
	s.mu.RUnlock()
	s.abortRunsAsync(remaining)

	// 预留短兜底等待，让被强停的 Run 完成落账与沙箱清场。
	cleanupTimer := time.NewTimer(4 * time.Second)
	defer cleanupTimer.Stop()
	select {
	case <-allDone:
		return nil
	case <-cleanupTimer.C:
		return ctx.Err()
	}
}

func (s *SessionService) abortRunsAsync(runs []*activeRun) {
	for _, run := range runs {
		if run == nil || run.sess == nil {
			continue
		}
		go func(r *activeRun) {
			abortCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = r.sess.Abort(abortCtx)
		}(run)
	}
}

// Ready 检查核心依赖就绪状态（停机排空期返回 ErrServiceDraining，使 /readyz 立即返回 503 摘除流量）。
func (s *SessionService) Ready(ctx context.Context) error {
	if s.isDraining() {
		return ErrServiceDraining
	}
	if s.deps.Store != nil {
		return s.deps.Store.Ping(ctx)
	}
	return nil
}
