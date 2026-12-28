// Package httpapi 基于 Gin 提供 MAgent Agent 中台的 REST 与 SSE HTTP 路由层。
// 本包作为外层传输适配器，集中承担参数绑定、SSE 帧写出、15s 心跳与领域错误到 HTTP 状态码/错误码的翻译。
package httpapi

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/service"
	"github.com/muxi-Infra/MAgent/internal/storage"
)

// ControlPlane 定义 httpapi 向控制面（internal/registry）消费的窄接口。
type ControlPlane interface {
	CreateApp(ctx context.Context, in registry.CreateAppInput) (registry.CreateAppResult, error)
	ListApps(ctx context.Context, filter storage.AppFilter) ([]storage.AppView, int, error)
	PatchApp(ctx context.Context, appID string, in registry.PatchAppInput) (storage.AppView, error)
	RotateAppToken(ctx context.Context, appID string) (registry.RotateTokenResult, error)

	ListConfigs(ctx context.Context, appID string, page, pageSize int) ([]storage.AppConfigSummary, *int64, int, error)
	CreateConfig(ctx context.Context, appID string, in registry.CreateConfigInput) (registry.ConfigCreateResult, error)
	ActivateConfig(ctx context.Context, appID string, configID int64) (registry.ActivateConfigResult, error)
	ValidateConfig(ctx context.Context, appID string, in registry.ValidateConfigInput) (registry.ValidateConfigResult, error)
	RuntimeStatus(ctx context.Context, appID string) (registry.RuntimeStatus, error)

	ListAgents(ctx context.Context, appID string) ([]registry.AgentSummary, error)
	ListSkills(ctx context.Context, appID string) ([]registry.SkillSummary, error)
	ListTools(ctx context.Context, appID string) ([]registry.ToolSummary, error)

	Ready(ctx context.Context) error
}

// SessionRunner 定义 httpapi 向会话执行面（internal/service）消费的窄接口。
type SessionRunner interface {
	CreateSession(ctx context.Context, appID, userID, agentID, title string) (storage.SessionView, error)
	ListSessions(ctx context.Context, appID, userID string, status storage.SessionStatus, page, pageSize int) ([]storage.SessionView, int, error)
	GetSessionSnapshot(ctx context.Context, appID, userID, sessionID string) (service.SessionSnapshot, error)
	ListMessages(ctx context.Context, appID, userID, sessionID string, beforeID string, limit int) (service.MessagePage, error)
	ArchiveSession(ctx context.Context, appID, userID, sessionID string) (storage.SessionView, error)

	StartRun(ctx context.Context, appID, userID string, req service.StartRunRequest) (*service.RunStream, error)
	StartSessionRun(ctx context.Context, appID, userID, sessionID string, input service.UserInput) (*service.RunStream, error)
	SubscribeEvents(ctx context.Context, appID, userID, sessionID, runID string, afterEventID int64) (*service.RunStream, error)
	Steer(ctx context.Context, appID, userID, sessionID string, input service.UserInput) (service.SteerResult, error)
	Abort(ctx context.Context, appID, userID, sessionID string) (service.AbortResult, error)
	SubmitApproval(ctx context.Context, appID, userID, sessionID, runID, toolCallID string, in service.ApprovalInput) (service.ApprovalResult, error)

	Ready(ctx context.Context) error
}

// Dependencies 汇聚构建中台 HTTP 处理器所需的鉴权、控制面与执行面依赖。
type Dependencies struct {
	Control              ControlPlane
	Sessions             SessionRunner
	AdminToken           string
	AppLookup            auth.AppLookupFunc
	SSEHeartbeatInterval time.Duration
}

type server struct {
	deps Dependencies
}

// NewHandler 构建基于 Gin 的中台 HTTP 路由处理器（按 server-api.md 分组挂接双层鉴权中间件）。
func NewHandler(deps Dependencies) http.Handler {
	if deps.SSEHeartbeatInterval <= 0 {
		deps.SSEHeartbeatInterval = 15 * time.Second
	}
	s := &server{deps: deps}

	r := gin.New()
	r.Use(gin.Recovery(), auth.TraceMiddleware())

	r.GET("/healthz", s.handleHealthz)
	r.GET("/readyz", s.handleReadyz)

	admin := r.Group("/admin/v1", auth.AdminMiddleware(deps.AdminToken))
	{
		admin.POST("/apps", s.notImplemented)
		admin.GET("/apps", s.notImplemented)
		admin.PATCH("/apps/:app_id", s.notImplemented)
		admin.POST("/apps/:app_id/rotate-token", s.notImplemented)
	}

	appReadOnly := r.Group("/v1", auth.AppMiddleware(deps.AppLookup, false))
	{
		appReadOnly.GET("/configs", s.notImplemented)
		appReadOnly.POST("/configs", s.notImplemented)
		appReadOnly.POST("/configs/:id/activate", s.notImplemented)
		appReadOnly.POST("/configs/validate", s.notImplemented)
		appReadOnly.GET("/runtime/status", s.notImplemented)
		appReadOnly.GET("/agents", s.notImplemented)
		appReadOnly.GET("/skills", s.notImplemented)
		appReadOnly.GET("/tools", s.notImplemented)
	}

	appUser := r.Group("/v1", auth.AppMiddleware(deps.AppLookup, true))
	{
		appUser.POST("/sessions", s.notImplemented)
		appUser.GET("/sessions", s.notImplemented)
		appUser.GET("/sessions/:id", s.notImplemented)
		appUser.GET("/sessions/:id/messages", s.notImplemented)
		appUser.DELETE("/sessions/:id", s.notImplemented)
		appUser.POST("/runs", s.notImplemented)
		appUser.POST("/sessions/:id/runs", s.notImplemented)
		appUser.GET("/sessions/:id/events", s.notImplemented)
		appUser.POST("/sessions/:id/steer", s.notImplemented)
		appUser.POST("/sessions/:id/abort", s.notImplemented)
		appUser.POST("/sessions/:id/runs/:run_id/approvals/:tool_call_id", s.notImplemented)
	}

	return r
}

func (s *server) handleHealthz(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (s *server) handleReadyz(c *gin.Context) {
	ctx := c.Request.Context()
	if s.deps.Control != nil {
		if err := s.deps.Control.Ready(ctx); err != nil {
			writeErrorJSON(c, http.StatusServiceUnavailable, "service_unavailable", "service unavailable")
			return
		}
	}
	if s.deps.Sessions != nil {
		if err := s.deps.Sessions.Ready(ctx); err != nil {
			writeErrorJSON(c, http.StatusServiceUnavailable, "service_unavailable", "service unavailable")
			return
		}
	}
	c.JSON(http.StatusOK, gin.H{"status": "ready"})
}

func (s *server) notImplemented(c *gin.Context) {
	writeErrorJSON(c, http.StatusNotImplemented, "not_implemented", "endpoint not implemented")
}

type mappedError struct {
	target error
	status int
	code   string
}

var domainErrorTable = []mappedError{
	{target: auth.ErrUnauthorized, status: http.StatusUnauthorized, code: "unauthorized"},
	{target: auth.ErrForbidden, status: http.StatusForbidden, code: "forbidden"},
	{target: auth.ErrInvalidEndpointURL, status: http.StatusUnprocessableEntity, code: "invalid_endpoint_url"},
	{target: registry.ErrInvalidArgument, status: http.StatusBadRequest, code: "invalid_argument"},
	{target: registry.ErrForbidden, status: http.StatusForbidden, code: "forbidden"},
	{target: registry.ErrNotFound, status: http.StatusNotFound, code: "not_found"},
	{target: registry.ErrConfigValidation, status: http.StatusUnprocessableEntity, code: "config_validation_failed"},
	{target: registry.ErrInvalidEndpointURL, status: http.StatusUnprocessableEntity, code: "invalid_endpoint_url"},
	{target: registry.ErrProfileUnavailable, status: http.StatusConflict, code: "agent_profile_unavailable"},
	{target: registry.ErrMCPUnavailable, status: http.StatusServiceUnavailable, code: "mcp_unavailable"},
	{target: registry.ErrNotReady, status: http.StatusServiceUnavailable, code: "service_unavailable"},
	{target: service.ErrInvalidArgument, status: http.StatusBadRequest, code: "invalid_argument"},
	{target: service.ErrForbidden, status: http.StatusForbidden, code: "forbidden"},
	{target: service.ErrNotFound, status: http.StatusNotFound, code: "not_found"},
	{target: service.ErrSessionBusy, status: http.StatusConflict, code: "session_busy"},
	{target: service.ErrSessionArchived, status: http.StatusConflict, code: "conflict"},
	{target: service.ErrProfileUnavailable, status: http.StatusConflict, code: "agent_profile_unavailable"},
	{target: service.ErrRunNotActive, status: http.StatusConflict, code: "run_not_active"},
	{target: service.ErrApprovalExpired, status: http.StatusConflict, code: "approval_expired"},
	{target: service.ErrApprovalAlreadyResolved, status: http.StatusConflict, code: "approval_already_resolved"},
	{target: service.ErrCursorExpired, status: http.StatusGone, code: "cursor_expired"},
	{target: service.ErrRateLimited, status: http.StatusTooManyRequests, code: "rate_limit_exceeded"},
	{target: service.ErrConcurrencyLimited, status: http.StatusTooManyRequests, code: "concurrency_limit_exceeded"},
	{target: service.ErrSandboxConcurrency, status: http.StatusTooManyRequests, code: "sandbox_concurrency_exceeded"},
	{target: service.ErrQuotaExceeded, status: http.StatusTooManyRequests, code: "quota_exceeded"},
	{target: service.ErrMCPUnavailable, status: http.StatusServiceUnavailable, code: "mcp_unavailable"},
	{target: service.ErrServiceDraining, status: http.StatusServiceUnavailable, code: "service_unavailable"},
	{target: storage.ErrNotFound, status: http.StatusNotFound, code: "not_found"},
	{target: storage.ErrForbidden, status: http.StatusForbidden, code: "forbidden"},
	{target: storage.ErrAlreadyExists, status: http.StatusConflict, code: "conflict"},
	{target: storage.ErrInvalidInput, status: http.StatusBadRequest, code: "invalid_argument"},
}

// WriteDomainError 将领域哨兵错误统一映射为 server-api.md 第 1.2 节的 HTTP 状态码与 JSON 错误体。
// 对 nil 错误安全返回；对未分类的 500 内部错误屏蔽原始明细，避免泄露内部拓扑。
func WriteDomainError(c *gin.Context, err error) {
	if err == nil {
		return
	}
	status, code, msg := http.StatusInternalServerError, "internal_error", "internal server error"
	for _, entry := range domainErrorTable {
		if errors.Is(err, entry.target) {
			status, code, msg = entry.status, entry.code, err.Error()
			break
		}
	}
	writeErrorJSON(c, status, code, msg)
}

func writeErrorJSON(c *gin.Context, status int, code, message string) {
	c.AbortWithStatusJSON(status, gin.H{
		"error": gin.H{
			"code":     code,
			"message":  message,
			"trace_id": auth.TraceIDFromContext(c.Request.Context(), c.Writer.Header()),
		},
	})
}
