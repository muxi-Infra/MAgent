package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/service"
)

func TestHealthAndReadyEndpoints(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewHandler(Dependencies{
		Control:  &mockControl{},
		Sessions: &mockSessions{},
	})

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Header().Get(auth.HeaderTraceID) == "" {
		t.Fatalf("/healthz status=%d trace=%q", rec.Code, rec.Header().Get(auth.HeaderTraceID))
	}

	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/readyz status = %d, want 200", rec.Code)
	}

	unready := NewHandler(Dependencies{
		Control:  &mockControl{readyErr: errors.New("mysql://secret:dsn@10.0.0.1")},
		Sessions: &mockSessions{},
	})
	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	req.Header.Set(auth.HeaderTraceID, "tr_ready_err")
	rec = httptest.NewRecorder()
	unready.ServeHTTP(rec, req)
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unready /readyz status = %d, want 503", rec.Code)
	}
	var errBody struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			TraceID string `json:"trace_id"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &errBody); err != nil {
		t.Fatalf("decode /readyz error body failed: %v", err)
	}
	if errBody.Error.Code != "service_unavailable" || errBody.Error.TraceID != "tr_ready_err" {
		t.Fatalf("unexpected /readyz error body: %+v", errBody)
	}
	if errBody.Error.Message == "mysql://secret:dsn@10.0.0.1" {
		t.Fatalf("/readyz 不得泄露底层连接错误明细")
	}
}

func TestWriteDomainError(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cases := []struct {
		err        error
		wantStatus int
		wantCode   string
		wantSecret bool
	}{
		{err: fmt.Errorf("wrap: %w", auth.ErrUnauthorized), wantStatus: http.StatusUnauthorized, wantCode: "unauthorized"},
		{err: registry.ErrConfigValidation, wantStatus: http.StatusUnprocessableEntity, wantCode: "config_validation_failed"},
		{err: registry.ErrProfileUnavailable, wantStatus: http.StatusConflict, wantCode: "agent_profile_unavailable"},
		{err: registry.ErrMCPUnavailable, wantStatus: http.StatusServiceUnavailable, wantCode: "mcp_unavailable"},
		{err: service.ErrSessionBusy, wantStatus: http.StatusConflict, wantCode: "session_busy"},
		{err: service.ErrCursorExpired, wantStatus: http.StatusGone, wantCode: "cursor_expired"},
		{err: service.ErrSandboxConcurrency, wantStatus: http.StatusTooManyRequests, wantCode: "sandbox_concurrency_exceeded"},
		{err: service.ErrMCPUnavailable, wantStatus: http.StatusServiceUnavailable, wantCode: "mcp_unavailable"},
		{err: errors.New("secret internal panic details"), wantStatus: http.StatusInternalServerError, wantCode: "internal_error", wantSecret: true},
	}

	for _, tc := range cases {
		r := gin.New()
		r.GET("/test", func(c *gin.Context) {
			c.Writer.Header().Set(auth.HeaderTraceID, "tr_header_fallback")
			// Principal 存在但 TraceID 为空时应回退到响应头。
			c.Request = c.Request.WithContext(auth.WithPrincipal(c.Request.Context(), auth.Principal{AppID: "app1"}))
			WriteDomainError(c, tc.err)
		})

		req := httptest.NewRequest(http.MethodGet, "/test", nil)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != tc.wantStatus {
			t.Fatalf("err=%v status=%d, want %d", tc.err, rec.Code, tc.wantStatus)
		}

		var body struct {
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
				TraceID string `json:"trace_id"`
			} `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode error json failed: %v", err)
		}
		if body.Error.Code != tc.wantCode || body.Error.TraceID != "tr_header_fallback" {
			t.Fatalf("got body=%+v, want code=%q trace_id=tr_header_fallback", body, tc.wantCode)
		}
		if tc.wantSecret && body.Error.Message == tc.err.Error() {
			t.Fatalf("500 internal_error 不应直接返回原始内部错误: %q", body.Error.Message)
		}
	}

	// nil 错误不应 panic。
	r := gin.New()
	r.GET("/nil", func(c *gin.Context) {
		WriteDomainError(c, nil)
		c.Status(http.StatusNoContent)
	})
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/nil", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("WriteDomainError(nil) status=%d, want 204", rec.Code)
	}
}
