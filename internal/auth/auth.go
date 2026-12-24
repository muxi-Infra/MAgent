// Package auth 提供请求身份上下文定义与双层鉴权边界。
package auth

import "context"

const (
	HeaderAuthorization = "Authorization"
	HeaderUserID        = "X-User-Id"
	HeaderTraceID       = "X-Trace-Id"
	HeaderAdminToken    = "X-Admin-Token"
)

type ctxKey struct{}

// Principal 表示通过鉴权后注入 context 的调用方身份。
type Principal struct {
	AppID   string
	UserID  string
	TraceID string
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
