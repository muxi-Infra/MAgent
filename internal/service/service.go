// Package service 编排无驻留按 Run 会话装载、四级限流、日配额熔断、RunBroadcaster 断线续接、在线审批与优雅停机。
//
// 时序与结算不变量：
//   - Run 结束严格按 "落账计费 -> Close Session（触发沙箱工作区全量清场）-> 摘除 activeRuns -> 发射 run_settled" 执行；
//   - 会话刚结算后紧接到达的续轮请求通过短屏障等待前次收尾完成，避免误触发 ErrSessionBusy。
package service

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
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

// AgentReadyChecker 校验目标 AgentProfile 可用性（Profile 存在、模型在白名单且 optional: false MCP 就绪）。
type AgentReadyChecker func(ctx context.Context, appID, agentID string) error

// ServiceDependencies 汇聚构造 SessionService 所需的注入依赖。
type ServiceDependencies struct {
	RootCtx         context.Context
	Config          config.Config
	Store           storage.PlatformStore
	SessionStore    storage.SessionStoreProvider
	Offload         storage.OffloadService
	GetRuntime      RuntimeProvider
	CheckAgentReady AgentReadyChecker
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
}

// NewSessionService 创建会话编排服务。
func NewSessionService(deps ServiceDependencies) *SessionService {
	if deps.RootCtx == nil {
		deps.RootCtx = context.Background()
	}
	return &SessionService{deps: deps}
}

// PromptHandler 返回供 runtime.Config 注册的统一在线审批回调。
func (s *SessionService) PromptHandler() runtime.ApprovalPromptHandler {
	return func(_ context.Context, _ session.ApprovalRequest) (session.Approval, error) {
		return session.Approval{Allow: false, Reason: "not implemented"}, ErrNotImplemented
	}
}

// CreateSession 校验 Profile 存在并原子创建持久化会话（不提前打开沙箱）。
func (s *SessionService) CreateSession(_ context.Context, _, _, _, _ string) (storage.SessionView, error) {
	return storage.SessionView{}, ErrNotImplemented
}

// ListSessions 分页查询当前用户的持久化会话列表。
func (s *SessionService) ListSessions(_ context.Context, _, _ string, _ storage.SessionStatus, _, _ int) ([]storage.SessionView, int, error) {
	return nil, 0, ErrNotImplemented
}

// GetSessionSnapshot 查询单会话实时运行态与待决审批快照。
func (s *SessionService) GetSessionSnapshot(_ context.Context, _, _, _ string) (SessionSnapshot, error) {
	return SessionSnapshot{}, ErrNotImplemented
}

// ListMessages 分页读取主分支原始消息并对齐活跃 Run 游标。
func (s *SessionService) ListMessages(_ context.Context, _, _, _, _ string, _ int) (MessagePage, error) {
	return MessagePage{}, ErrNotImplemented
}

// ArchiveSession 归档会话并清理对应的 OSS 上下文卸载对象。
func (s *SessionService) ArchiveSession(_ context.Context, _, _, _ string) (storage.SessionView, error) {
	return storage.SessionView{}, ErrNotImplemented
}

// StartRun 一步创建会话并启动首轮流式推理。
func (s *SessionService) StartRun(_ context.Context, _, _ string, _ StartRunRequest) (*RunStream, error) {
	return nil, ErrNotImplemented
}

// StartSessionRun 在已有会话上装载并启动新一轮流式推理。
func (s *SessionService) StartSessionRun(_ context.Context, _, _, _ string, _ UserInput) (*RunStream, error) {
	return nil, ErrNotImplemented
}

// SubscribeEvents 按游标断线续接订阅正在运行的事件流。
func (s *SessionService) SubscribeEvents(_ context.Context, _, _, _, _ string, _ int64) (*RunStream, error) {
	return nil, ErrNotImplemented
}

// Steer 向当前活跃 Run 注入高优先级纠偏输入。
func (s *SessionService) Steer(_ context.Context, _, _, _ string, _ UserInput) (SteerResult, error) {
	return SteerResult{}, ErrNotImplemented
}

// Abort 中止当前活跃 Run 及任何挂起中的审批等待。
func (s *SessionService) Abort(_ context.Context, _, _, _ string) (AbortResult, error) {
	return AbortResult{}, ErrNotImplemented
}

// SubmitApproval 提交高风险工具审批决定并落库审计。
func (s *SessionService) SubmitApproval(_ context.Context, _, _, _, _, _ string, _ ApprovalInput) (ApprovalResult, error) {
	return ApprovalResult{}, ErrNotImplemented
}

// Drain 停机排空：停接新流量，立即 Abort 审批挂起会话，并等待在途 Run 在超时窗口内完成收尾。
func (s *SessionService) Drain(ctx context.Context) error {
	return ctx.Err()
}

// Ready 检查核心依赖就绪状态。
func (s *SessionService) Ready(ctx context.Context) error {
	if s.deps.Store != nil {
		return s.deps.Store.Ping(ctx)
	}
	return nil
}
