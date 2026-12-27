// Package auth 提供请求身份上下文定义、双层鉴权中间件与出站 SSRF 防护。
package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"unicode"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
)

const (
	HeaderAuthorization = "Authorization"
	HeaderUserID        = "X-User-Id"
	HeaderTraceID       = "X-Trace-Id"
	HeaderAdminToken    = "X-Admin-Token"
)

var (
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
// found == false 且 err == nil 表示令牌不存在；err != nil 表示底层存储异常。
type AppLookupFunc func(ctx context.Context, tokenHash string) (rec AppRecord, found bool, err error)

// HashAppToken 计算明文业务令牌的 SHA-256 摘要（64 位小写十六进制），供鉴权与令牌管理统一使用。
func HashAppToken(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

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

// validSafeID 与存储层租户/追踪字段安全约束对齐，防止路径穿越、日志注入与列长度溢出。
func validSafeID(value string, maxRunes int) bool {
	if value == "" || value == "." || strings.Contains(value, "..") || strings.ContainsAny(value, "/\\") ||
		!utf8.ValidString(value) || utf8.RuneCountInString(value) > maxRunes {
		return false
	}
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// TraceMiddleware 提取或自动生成 X-Trace-Id，并统一写回响应头与 context。
// 仅裁剪 HTTP OWS（空格与水平制表符），避免把首尾控制字符（如 \r\n、\v）静默吞掉；非法值一律丢弃并重新生成。
func TraceMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		traceID := strings.Trim(c.GetHeader(HeaderTraceID), " \t")
		if !validSafeID(traceID, 128) {
			traceID = newTraceID()
		}
		c.Writer.Header().Set(HeaderTraceID, traceID)
		p, _ := PrincipalFromContext(c.Request.Context())
		p.TraceID = traceID
		c.Request = c.Request.WithContext(WithPrincipal(c.Request.Context(), p))
		c.Next()
	}
}

func abortAuthError(c *gin.Context, status int, code, message string) {
	c.AbortWithStatusJSON(status, gin.H{
		"error": gin.H{
			"code":     code,
			"message":  message,
			"trace_id": TraceIDFromContext(c.Request.Context(), c.Writer.Header()),
		},
	})
}

// AdminMiddleware 校验 /admin/v1/* 所需的 X-Admin-Token。
// 服务端未配置有效管理令牌时 fail-closed 拒绝全部请求；校验使用定长哈希常量时间比较消除长度时序泄露。
func AdminMiddleware(adminToken string) gin.HandlerFunc {
	enabled := strings.TrimSpace(adminToken) != ""
	expectedHash := sha256.Sum256([]byte(adminToken))
	return func(c *gin.Context) {
		if !enabled {
			abortAuthError(c, http.StatusUnauthorized, "unauthorized", "invalid admin token")
			return
		}
		got := c.GetHeader(HeaderAdminToken)
		if got == "" {
			abortAuthError(c, http.StatusUnauthorized, "unauthorized", "missing admin token")
			return
		}
		gotHash := sha256.Sum256([]byte(got))
		if subtle.ConstantTimeCompare(expectedHash[:], gotHash[:]) != 1 {
			abortAuthError(c, http.StatusUnauthorized, "unauthorized", "invalid admin token")
			return
		}
		c.Next()
	}
}

func parseBearerToken(header string) (string, bool) {
	const prefix = "Bearer "
	if !strings.HasPrefix(header, prefix) {
		return "", false
	}
	token := header[len(prefix):]
	if token == "" || strings.IndexFunc(token, func(r rune) bool {
		return unicode.IsSpace(r) || unicode.IsControl(r)
	}) >= 0 {
		return "", false
	}
	return token, true
}

// AppMiddleware 校验 /v1/* 所需的 Bearer app_token 与业务激活态，按 requireUserID 控制是否强校验 X-User-Id。
func AppMiddleware(lookup AppLookupFunc, requireUserID bool) gin.HandlerFunc {
	return func(c *gin.Context) {
		token, ok := parseBearerToken(c.GetHeader(HeaderAuthorization))
		if !ok || lookup == nil {
			abortAuthError(c, http.StatusUnauthorized, "unauthorized", "invalid app token")
			return
		}
		rec, found, err := lookup(c.Request.Context(), HashAppToken(token))
		if err != nil {
			slog.ErrorContext(c.Request.Context(), "auth: lookup app by token hash failed",
				"trace_id", TraceIDFromContext(c.Request.Context(), c.Writer.Header()),
				"path", c.Request.URL.Path,
				"error", err,
			)
			abortAuthError(c, http.StatusInternalServerError, "internal_error", "internal server error")
			return
		}
		if !found {
			abortAuthError(c, http.StatusUnauthorized, "unauthorized", "invalid app token")
			return
		}
		if !rec.Active {
			abortAuthError(c, http.StatusForbidden, "forbidden", "app is disabled")
			return
		}
		if rec.AppID == "" {
			slog.ErrorContext(c.Request.Context(), "auth: lookup returned active app with empty app_id",
				"trace_id", TraceIDFromContext(c.Request.Context(), c.Writer.Header()),
				"path", c.Request.URL.Path,
			)
			abortAuthError(c, http.StatusInternalServerError, "internal_error", "internal server error")
			return
		}

		var userID string
		if requireUserID {
			rawUserID := c.GetHeader(HeaderUserID)
			if strings.TrimSpace(rawUserID) == "" {
				abortAuthError(c, http.StatusUnauthorized, "unauthorized", "missing X-User-Id")
				return
			}
			if !validSafeID(rawUserID, 128) {
				abortAuthError(c, http.StatusBadRequest, "invalid_argument", "invalid X-User-Id")
				return
			}
			userID = rawUserID
		}

		p, _ := PrincipalFromContext(c.Request.Context())
		p.AppID = rec.AppID
		p.UserID = userID
		c.Request = c.Request.WithContext(WithPrincipal(c.Request.Context(), p))
		c.Next()
	}
}
