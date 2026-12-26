// Package auth 提供请求身份上下文定义、双层鉴权中间件与出站 SSRF 防护。
package auth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/config"
)

const (
	HeaderAuthorization = "Authorization"
	HeaderUserID        = "X-User-Id"
	HeaderTraceID       = "X-Trace-Id"
	HeaderAdminToken    = "X-Admin-Token"
)

var (
	ErrNotImplemented     = errors.New("auth: not implemented")
	ErrUnauthorized       = errors.New("auth: unauthorized")
	ErrForbidden          = errors.New("auth: forbidden")
	ErrInvalidEndpointURL = errors.New("auth: invalid endpoint url")
)

var fallbackTraceSeq atomic.Uint64

type ctxKey struct{}

// Principal 表示通过鉴权后注入 context 的调用方身份。
type Principal struct {
	AppID   string
	UserID  string
	TraceID string
}

// AppRecord 表示鉴权中间件所需的最小业务线摘要（解耦 auth 与完整存储层）。
type AppRecord struct {
	AppID  string
	Active bool
}

// AppLookupFunc 根据 app_token 的 SHA-256 哈希查询业务线激活状态。
type AppLookupFunc func(ctx context.Context, tokenHash string) (AppRecord, error)

// WithPrincipal 将调用方身份写入 context。
func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, ctxKey{}, p)
}

// PrincipalFromContext 从 context 读取调用方身份。
func PrincipalFromContext(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(ctxKey{}).(Principal)
	return p, ok
}

// TraceIDFromContext 从上下文或响应头读取已分配的追踪标识。
func TraceIDFromContext(ctx context.Context, headers http.Header) string {
	if p, ok := PrincipalFromContext(ctx); ok && p.TraceID != "" {
		return p.TraceID
	}
	if headers != nil {
		return headers.Get(HeaderTraceID)
	}
	return ""
}

func newTraceID() string {
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err == nil {
		return "tr_" + hex.EncodeToString(raw[:])
	}
	return fmt.Sprintf("tr_%016x", fallbackTraceSeq.Add(1))
}

// TraceMiddleware 提取或自动生成 X-Trace-Id，并统一写回响应头与 context。
func TraceMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		traceID := strings.TrimSpace(c.GetHeader(HeaderTraceID))
		if traceID == "" {
			traceID = newTraceID()
		}
		c.Writer.Header().Set(HeaderTraceID, traceID)
		p, _ := PrincipalFromContext(c.Request.Context())
		p.TraceID = traceID
		c.Request = c.Request.WithContext(WithPrincipal(c.Request.Context(), p))
		c.Next()
	}
}

func abortNotImplemented(c *gin.Context) {
	c.AbortWithStatusJSON(http.StatusNotImplemented, gin.H{
		"error": gin.H{
			"code":     "not_implemented",
			"message":  ErrNotImplemented.Error(),
			"trace_id": TraceIDFromContext(c.Request.Context(), c.Writer.Header()),
		},
	})
}

// AdminMiddleware 校验 /admin/v1/* 所需的 X-Admin-Token。
func AdminMiddleware(_ string) gin.HandlerFunc {
	return abortNotImplemented
}

// AppMiddleware 校验 /v1/* 所需的 Bearer app_token 与业务激活态，按 requireUserID 控制是否强校验 X-User-Id。
func AppMiddleware(_ AppLookupFunc, _ bool) gin.HandlerFunc {
	return abortNotImplemented
}

// EndpointValidator 对上游 LLM base_url 与业务 MCP url 执行出站 SSRF 校验。
type EndpointValidator struct {
	cfg config.SSRFConfig
}

// NewEndpointValidator 根据 SSRF 白名单/黑名单配置构造端点校验器。
func NewEndpointValidator(cfg config.SSRFConfig) (*EndpointValidator, error) {
	return &EndpointValidator{cfg: cfg}, nil
}

// ValidateURL 校验单个出站 URL 格式与目标网段是否合法。
func (v *EndpointValidator) ValidateURL(_ string) error {
	return ErrNotImplemented
}

type unimplementedSSRFTransport struct{}

func (unimplementedSSRFTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, ErrNotImplemented
}

// NewProtectedHTTPClient 返回带拨号期二次 IP 校验与重定向拦截的出站 HTTP 客户端。
// 在 SSRF 拨号器实现落地前采用 fail-closed 占位传输层，避免在无保护状态下放行外部请求。
func NewProtectedHTTPClient(_ config.SSRFConfig, timeout time.Duration) (*http.Client, error) {
	return &http.Client{
		Timeout:   timeout,
		Transport: unimplementedSSRFTransport{},
	}, nil
}
