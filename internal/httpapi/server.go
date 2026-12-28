// Package httpapi 基于 Gin 提供 MAgent Agent 中台的 REST 与 SSE HTTP 路由层。
// 本包作为外层传输适配器，集中承担参数绑定、SSE 帧写出、15s 心跳与领域错误到 HTTP 状态码/错误码的翻译。
package httpapi

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/service"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

const (
	defaultMaxRequestBodyBytes int64 = 16 << 20 // 16 MiB
	defaultPage                      = 1
	defaultPageSize                  = 20
	maxPageSize                      = 100
	defaultMessageLimit              = 50
	maxMessageLimit                  = 200
)

// 冻结的 HTTP JSON 错误码常量（对齐 docs/server-api.md §1.2）。
const (
	errCodeInvalidArgument         = "invalid_argument"
	errCodeUnauthorized            = "unauthorized"
	errCodeForbidden               = "forbidden"
	errCodeNotFound                = "not_found"
	errCodeMethodNotAllowed        = "method_not_allowed"
	errCodeConflict                = "conflict"
	errCodeSessionBusy             = "session_busy"
	errCodeAgentProfileUnavailable = "agent_profile_unavailable"
	errCodeRunNotActive            = "run_not_active"
	errCodeApprovalExpired         = "approval_expired"
	errCodeApprovalAlreadyResolved = "approval_already_resolved"
	errCodeCursorExpired           = "cursor_expired"
	errCodeConfigValidationFailed  = "config_validation_failed"
	errCodeInvalidEndpointURL      = "invalid_endpoint_url"
	errCodeRateLimitExceeded       = "rate_limit_exceeded"
	errCodeConcurrencyExceeded     = "concurrency_limit_exceeded"
	errCodeSandboxConcurrency      = "sandbox_concurrency_exceeded"
	errCodeQuotaExceeded           = "quota_exceeded"
	errCodeInternalError           = "internal_error"
	errCodeNotImplemented          = "not_implemented"
	errCodeMCPUnavailable          = "mcp_unavailable"
	errCodeServiceUnavailable      = "service_unavailable"
)

// ControlPlane 定义 httpapi 向控制面（internal/registry）消费的窄接口。
type ControlPlane interface {
	CreateApp(ctx context.Context, in registry.CreateAppInput) (registry.CreateAppResult, error)
	ListApps(ctx context.Context, filter storage.AppFilter) ([]storage.AppView, int, error)
	PatchApp(ctx context.Context, appID string, in registry.PatchAppInput) (storage.AppView, error)
	RotateAppToken(ctx context.Context, appID string) (registry.RotateTokenResult, error)
	SyncModels(ctx context.Context) (registry.ModelSyncResult, error)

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
	MaxRequestBodyBytes  int64
	Logger               *slog.Logger
}

type server struct {
	deps         Dependencies
	maxBodyBytes int64
}

// NewHandler 构建基于 Gin 的中台 HTTP 路由处理器（按 server-api.md 分组挂接双层鉴权中间件）。
func NewHandler(deps Dependencies) http.Handler {
	if deps.SSEHeartbeatInterval <= 0 {
		deps.SSEHeartbeatInterval = 15 * time.Second
	}
	maxBody := deps.MaxRequestBodyBytes
	if maxBody <= 0 {
		maxBody = defaultMaxRequestBodyBytes
	}
	s := &server{
		deps:         deps,
		maxBodyBytes: maxBody,
	}

	r := gin.New()
	r.HandleMethodNotAllowed = true
	// 中间件顺序：先注入 X-Trace-Id 与提取 W3C traceparent，再记录访问日志，最内层接管 panic 并返回统一 JSON 500。
	r.Use(auth.TraceMiddleware(), s.traceMiddleware(), s.accessLogMiddleware(), s.recoveryMiddleware())

	r.NoRoute(func(c *gin.Context) {
		writeErrorJSON(c, http.StatusNotFound, errCodeNotFound, "route not found")
	})
	r.NoMethod(func(c *gin.Context) {
		writeErrorJSON(c, http.StatusMethodNotAllowed, errCodeMethodNotAllowed, "method not allowed")
	})

	r.GET("/healthz", s.handleHealthz)
	r.GET("/readyz", s.handleReadyz)

	admin := r.Group("/admin/v1", auth.AdminMiddleware(deps.AdminToken))
	{
		admin.POST("/apps", s.handleCreateApp)
		admin.GET("/apps", s.handleListApps)
		admin.PATCH("/apps/:app_id", s.handlePatchApp)
		admin.POST("/apps/:app_id/rotate-token", s.handleRotateAppToken)
		admin.POST("/models/sync", s.handleSyncModels)
	}

	appReadOnly := r.Group("/v1", auth.AppMiddleware(deps.AppLookup, false))
	{
		appReadOnly.GET("/configs", s.handleListConfigs)
		appReadOnly.POST("/configs", s.handleCreateConfig)
		appReadOnly.POST("/configs/:id/activate", s.handleActivateConfig)
		appReadOnly.POST("/configs/validate", s.handleValidateConfig)
		appReadOnly.GET("/runtime/status", s.handleRuntimeStatus)
		appReadOnly.GET("/agents", s.handleListAgents)
		appReadOnly.GET("/skills", s.handleListSkills)
		appReadOnly.GET("/tools", s.handleListTools)
	}

	appUser := r.Group("/v1", auth.AppMiddleware(deps.AppLookup, true))
	{
		appUser.POST("/sessions", s.handleCreateSession)
		appUser.GET("/sessions", s.handleListSessions)
		appUser.GET("/sessions/:id", s.handleGetSession)
		appUser.GET("/sessions/:id/messages", s.handleListMessages)
		appUser.DELETE("/sessions/:id", s.handleArchiveSession)
		appUser.POST("/runs", s.handleStartRun)
		appUser.POST("/sessions/:id/runs", s.handleStartSessionRun)
		appUser.GET("/sessions/:id/events", s.handleSubscribeEvents)
		appUser.POST("/sessions/:id/steer", s.handleSteer)
		appUser.POST("/sessions/:id/abort", s.handleAbort)
		appUser.POST("/sessions/:id/runs/:run_id/approvals/:tool_call_id", s.handleSubmitApproval)
	}

	return r
}

func (s *server) logger() *slog.Logger {
	if s.deps.Logger != nil {
		return s.deps.Logger
	}
	return slog.Default()
}

func (s *server) traceMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		tracedCtx := otel.GetTextMapPropagator().Extract(c.Request.Context(), propagation.HeaderCarrier(c.Request.Header))
		c.Request = c.Request.WithContext(tracedCtx)
		c.Next()
	}
}

func (s *server) accessLogMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		if s.deps.Logger == nil {
			c.Next()
			return
		}
		start := time.Now()
		c.Next()

		route := c.FullPath()
		if route == "" {
			route = c.Request.URL.Path
		}
		p, _ := auth.PrincipalFromContext(c.Request.Context())
		traceID := auth.TraceIDFromContext(c.Request.Context(), c.Writer.Header())

		attrs := []any{
			"method", c.Request.Method,
			"route", route,
			"status", c.Writer.Status(),
			"latency_ms", time.Since(start).Milliseconds(),
			"trace_id", traceID,
		}
		if p.AppID != "" {
			attrs = append(attrs, "app_id", p.AppID)
		}
		if p.UserID != "" {
			attrs = append(attrs, "user_id", p.UserID)
		}
		s.deps.Logger.InfoContext(c.Request.Context(), "http request", attrs...)
	}
}

func (s *server) recoveryMiddleware() gin.HandlerFunc {
	return gin.CustomRecoveryWithWriter(io.Discard, func(c *gin.Context, recovered any) {
		s.logger().ErrorContext(c.Request.Context(), "httpapi: panic recovered",
			"trace_id", auth.TraceIDFromContext(c.Request.Context(), c.Writer.Header()),
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"panic", fmt.Sprint(recovered),
			"stack", string(debug.Stack()),
		)
		// 已进入 SSE 200 流式写出阶段时不再篡改响应体。
		if !c.Writer.Written() {
			writeErrorJSON(c, http.StatusInternalServerError, errCodeInternalError, "internal server error")
		} else {
			c.Abort()
		}
	})
}

func (s *server) handleHealthz(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (s *server) handleReadyz(c *gin.Context) {
	ctx := c.Request.Context()
	if s.deps.Control != nil {
		if err := s.deps.Control.Ready(ctx); err != nil {
			s.logger().WarnContext(ctx, "httpapi: readyz control plane check failed",
				"trace_id", auth.TraceIDFromContext(ctx, c.Writer.Header()),
				"error", err,
			)
			writeErrorJSON(c, http.StatusServiceUnavailable, errCodeServiceUnavailable, "service unavailable")
			return
		}
	}
	if s.deps.Sessions != nil {
		if err := s.deps.Sessions.Ready(ctx); err != nil {
			s.logger().WarnContext(ctx, "httpapi: readyz session service check failed",
				"trace_id", auth.TraceIDFromContext(ctx, c.Writer.Header()),
				"error", err,
			)
			writeErrorJSON(c, http.StatusServiceUnavailable, errCodeServiceUnavailable, "service unavailable")
			return
		}
	}
	c.JSON(http.StatusOK, gin.H{"status": "ready"})
}

func (s *server) requireControl(c *gin.Context) bool {
	if s.deps.Control == nil {
		writeErrorJSON(c, http.StatusNotImplemented, errCodeNotImplemented, "control plane not configured")
		return false
	}
	return true
}

func (s *server) requireSessions(c *gin.Context) bool {
	if s.deps.Sessions == nil {
		writeErrorJSON(c, http.StatusNotImplemented, errCodeNotImplemented, "session service not configured")
		return false
	}
	return true
}

func (s *server) requireAppControl(c *gin.Context) (auth.Principal, bool) {
	if !s.requireControl(c) {
		return auth.Principal{}, false
	}
	return requirePrincipal(c, false)
}

func (s *server) requireUserSession(c *gin.Context) (auth.Principal, string, bool) {
	if !s.requireSessions(c) {
		return auth.Principal{}, "", false
	}
	p, ok := requirePrincipal(c, true)
	if !ok {
		return auth.Principal{}, "", false
	}
	sessionID := strings.TrimSpace(c.Param("id"))
	if sessionID == "" {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "session id is required")
		return auth.Principal{}, "", false
	}
	return p, sessionID, true
}

func requirePrincipal(c *gin.Context, requireUser bool) (auth.Principal, bool) {
	p, ok := auth.PrincipalFromContext(c.Request.Context())
	if !ok || p.AppID == "" {
		writeErrorJSON(c, http.StatusUnauthorized, errCodeUnauthorized, "missing app principal")
		return auth.Principal{}, false
	}
	if requireUser && p.UserID == "" {
		writeErrorJSON(c, http.StatusUnauthorized, errCodeUnauthorized, "missing X-User-Id")
		return auth.Principal{}, false
	}
	return p, true
}

// decodeJSONBody 按严格模式解析 JSON 对象请求体：限体积、要求顶层为对象（拒绝 null/数组/标量）、禁止未知字段并拒绝尾随多余数据。
func (s *server) decodeJSONBody(c *gin.Context, dst any) bool {
	if c.Request.Body == nil {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "request body is required")
		return false
	}
	limited := http.MaxBytesReader(c.Writer, c.Request.Body, s.maxBodyBytes)
	c.Request.Body = limited

	br := bufio.NewReader(limited)
	first, err := readFirstNonSpaceByte(br)
	if err != nil {
		var maxErr *http.MaxBytesError
		switch {
		case errors.As(err, &maxErr):
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "request body exceeds maximum allowed size")
		case errors.Is(err, io.EOF):
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "request body is empty")
		default:
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, fmt.Sprintf("invalid json body: %v", err))
		}
		return false
	}
	// 防止 Go json.Decoder 将顶层 null 视为 no-op 导致 PATCH 静默成功。
	if first != '{' {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "request body must be a JSON object")
		return false
	}
	if err := br.UnreadByte(); err != nil {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "invalid json body")
		return false
	}

	dec := json.NewDecoder(br)
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		switch {
		case errors.As(err, &maxErr):
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "request body exceeds maximum allowed size")
		case errors.Is(err, io.EOF):
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "request body is empty")
		default:
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, fmt.Sprintf("invalid json body: %v", err))
		}
		return false
	}
	// 拒绝首个 JSON 对象后残留的额外 token（如 "{}{}"）。
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "request body exceeds maximum allowed size")
			return false
		}
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "request body must contain a single JSON value")
		return false
	}
	return true
}

func readFirstNonSpaceByte(br *bufio.Reader) (byte, error) {
	for {
		b, err := br.ReadByte()
		if err != nil {
			return 0, err
		}
		switch b {
		case ' ', '\t', '\r', '\n':
			continue
		default:
			return b, nil
		}
	}
}

func singleQueryParam(c *gin.Context, key string) (val string, present bool, ok bool) {
	vals, exists := c.Request.URL.Query()[key]
	if !exists {
		return "", false, true
	}
	if len(vals) != 1 {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, fmt.Sprintf("duplicate query parameter %q", key))
		return "", true, false
	}
	return vals[0], true, true
}

func parsePagination(c *gin.Context) (page, pageSize int, ok bool) {
	page = defaultPage
	pageSize = defaultPageSize

	if raw, present, valid := singleQueryParam(c, "page"); !valid {
		return 0, 0, false
	} else if present {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 {
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "page must be an integer >= 1")
			return 0, 0, false
		}
		page = v
	}

	if raw, present, valid := singleQueryParam(c, "page_size"); !valid {
		return 0, 0, false
	} else if present {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > maxPageSize {
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, fmt.Sprintf("page_size must be an integer in 1..%d", maxPageSize))
			return 0, 0, false
		}
		pageSize = v
	}
	return page, pageSize, true
}

func parsePositiveInt64Param(c *gin.Context, name string) (int64, bool) {
	raw := strings.TrimSpace(c.Param(name))
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v <= 0 {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, fmt.Sprintf("invalid path parameter %q", name))
		return 0, false
	}
	return v, true
}

func nonNilSlice[T any](in []T) []T {
	if in == nil {
		return []T{}
	}
	return in
}

type mappedError struct {
	target error
	status int
	code   string
}

var domainErrorTable = []mappedError{
	{target: auth.ErrUnauthorized, status: http.StatusUnauthorized, code: errCodeUnauthorized},
	{target: auth.ErrForbidden, status: http.StatusForbidden, code: errCodeForbidden},
	{target: auth.ErrInvalidEndpointURL, status: http.StatusUnprocessableEntity, code: errCodeInvalidEndpointURL},
	{target: registry.ErrNotImplemented, status: http.StatusNotImplemented, code: errCodeNotImplemented},
	{target: registry.ErrInvalidArgument, status: http.StatusBadRequest, code: errCodeInvalidArgument},
	{target: registry.ErrForbidden, status: http.StatusForbidden, code: errCodeForbidden},
	{target: registry.ErrNotFound, status: http.StatusNotFound, code: errCodeNotFound},
	{target: registry.ErrConfigValidation, status: http.StatusUnprocessableEntity, code: errCodeConfigValidationFailed},
	{target: registry.ErrInvalidEndpointURL, status: http.StatusUnprocessableEntity, code: errCodeInvalidEndpointURL},
	{target: registry.ErrProfileUnavailable, status: http.StatusConflict, code: errCodeAgentProfileUnavailable},
	{target: registry.ErrMCPUnavailable, status: http.StatusServiceUnavailable, code: errCodeMCPUnavailable},
	{target: registry.ErrNotReady, status: http.StatusServiceUnavailable, code: errCodeServiceUnavailable},
	{target: registry.ErrModelSyncFailed, status: http.StatusInternalServerError, code: errCodeInternalError},
	{target: service.ErrNotImplemented, status: http.StatusNotImplemented, code: errCodeNotImplemented},
	{target: service.ErrInvalidArgument, status: http.StatusBadRequest, code: errCodeInvalidArgument},
	{target: service.ErrForbidden, status: http.StatusForbidden, code: errCodeForbidden},
	{target: service.ErrNotFound, status: http.StatusNotFound, code: errCodeNotFound},
	{target: service.ErrSessionBusy, status: http.StatusConflict, code: errCodeSessionBusy},
	{target: service.ErrSessionArchived, status: http.StatusConflict, code: errCodeConflict},
	{target: service.ErrProfileUnavailable, status: http.StatusConflict, code: errCodeAgentProfileUnavailable},
	{target: service.ErrRunNotActive, status: http.StatusConflict, code: errCodeRunNotActive},
	{target: service.ErrApprovalExpired, status: http.StatusConflict, code: errCodeApprovalExpired},
	{target: service.ErrApprovalAlreadyResolved, status: http.StatusConflict, code: errCodeApprovalAlreadyResolved},
	{target: service.ErrCursorExpired, status: http.StatusGone, code: errCodeCursorExpired},
	{target: service.ErrRateLimited, status: http.StatusTooManyRequests, code: errCodeRateLimitExceeded},
	{target: service.ErrConcurrencyLimited, status: http.StatusTooManyRequests, code: errCodeConcurrencyExceeded},
	{target: service.ErrSandboxConcurrency, status: http.StatusTooManyRequests, code: errCodeSandboxConcurrency},
	{target: service.ErrQuotaExceeded, status: http.StatusTooManyRequests, code: errCodeQuotaExceeded},
	{target: service.ErrMCPUnavailable, status: http.StatusServiceUnavailable, code: errCodeMCPUnavailable},
	{target: service.ErrServiceDraining, status: http.StatusServiceUnavailable, code: errCodeServiceUnavailable},
	{target: storage.ErrNotImplemented, status: http.StatusNotImplemented, code: errCodeNotImplemented},
	{target: storage.ErrNotFound, status: http.StatusNotFound, code: errCodeNotFound},
	{target: storage.ErrForbidden, status: http.StatusForbidden, code: errCodeForbidden},
	{target: storage.ErrAlreadyExists, status: http.StatusConflict, code: errCodeConflict},
	{target: storage.ErrInvalidInput, status: http.StatusBadRequest, code: errCodeInvalidArgument},
}

func (s *server) writeDomainError(c *gin.Context, err error) {
	writeDomainErrorWithLogger(c, err, s.logger())
}

// WriteDomainError 将领域哨兵错误统一映射为 server-api.md 第 1.2 节的 HTTP 状态码与 JSON 错误体。
// 对 nil 错误安全返回；对未分类的 500 内部错误记录服务端日志并对外屏蔽原始明细，避免泄露内部拓扑。
func WriteDomainError(c *gin.Context, err error) {
	writeDomainErrorWithLogger(c, err, slog.Default())
}

func writeDomainErrorWithLogger(c *gin.Context, err error, logger *slog.Logger) {
	if err == nil {
		return
	}
	status, code, msg := http.StatusInternalServerError, errCodeInternalError, "internal server error"
	matched := false
	for _, entry := range domainErrorTable {
		if errors.Is(err, entry.target) {
			status, code, msg = entry.status, entry.code, err.Error()
			matched = true
			break
		}
	}
	if !matched && logger != nil {
		logger.ErrorContext(c.Request.Context(), "httpapi: unclassified internal error",
			"trace_id", auth.TraceIDFromContext(c.Request.Context(), c.Writer.Header()),
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
			"error", err,
		)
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
