package httpapi

import (
	"context"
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
	"github.com/muxi-Infra/MAgent/internal/storage"
)

type stubControl struct {
	readyErr error
}

func (s *stubControl) CreateApp(context.Context, registry.CreateAppInput) (registry.CreateAppResult, error) {
	return registry.CreateAppResult{}, registry.ErrNotImplemented
}
func (s *stubControl) ListApps(context.Context, storage.AppFilter) ([]storage.AppView, int, error) {
	return nil, 0, registry.ErrNotImplemented
}
func (s *stubControl) PatchApp(context.Context, string, registry.PatchAppInput) (storage.AppView, error) {
	return storage.AppView{}, registry.ErrNotImplemented
}
func (s *stubControl) RotateAppToken(context.Context, string) (registry.RotateTokenResult, error) {
	return registry.RotateTokenResult{}, registry.ErrNotImplemented
}
func (s *stubControl) ListConfigs(context.Context, string, int, int) ([]storage.AppConfigSummary, *int64, int, error) {
	return nil, nil, 0, registry.ErrNotImplemented
}
func (s *stubControl) CreateConfig(context.Context, string, registry.CreateConfigInput) (registry.ConfigCreateResult, error) {
	return registry.ConfigCreateResult{}, registry.ErrNotImplemented
}
func (s *stubControl) ActivateConfig(context.Context, string, int64) (registry.ActivateConfigResult, error) {
	return registry.ActivateConfigResult{}, registry.ErrNotImplemented
}
func (s *stubControl) ValidateConfig(context.Context, string, registry.ValidateConfigInput) (registry.ValidateConfigResult, error) {
	return registry.ValidateConfigResult{}, registry.ErrNotImplemented
}
func (s *stubControl) RuntimeStatus(context.Context, string) (registry.RuntimeStatus, error) {
	return registry.RuntimeStatus{}, registry.ErrNotImplemented
}
func (s *stubControl) ListAgents(context.Context, string) ([]registry.AgentSummary, error) {
	return nil, registry.ErrNotImplemented
}
func (s *stubControl) ListSkills(context.Context, string) ([]registry.SkillSummary, error) {
	return nil, registry.ErrNotImplemented
}
func (s *stubControl) ListTools(context.Context, string) ([]registry.ToolSummary, error) {
	return nil, registry.ErrNotImplemented
}
func (s *stubControl) Ready(context.Context) error { return s.readyErr }

type stubSessions struct {
	readyErr error
}

func (s *stubSessions) CreateSession(context.Context, string, string, string, string) (storage.SessionView, error) {
	return storage.SessionView{}, service.ErrNotImplemented
}
func (s *stubSessions) ListSessions(context.Context, string, string, storage.SessionStatus, int, int) ([]storage.SessionView, int, error) {
	return nil, 0, service.ErrNotImplemented
}
func (s *stubSessions) GetSessionSnapshot(context.Context, string, string, string) (service.SessionSnapshot, error) {
	return service.SessionSnapshot{}, service.ErrNotImplemented
}
func (s *stubSessions) ListMessages(context.Context, string, string, string, string, int) (service.MessagePage, error) {
	return service.MessagePage{}, service.ErrNotImplemented
}
func (s *stubSessions) ArchiveSession(context.Context, string, string, string) (storage.SessionView, error) {
	return storage.SessionView{}, service.ErrNotImplemented
}
func (s *stubSessions) StartRun(context.Context, string, string, service.StartRunRequest) (*service.RunStream, error) {
	return nil, service.ErrNotImplemented
}
func (s *stubSessions) StartSessionRun(context.Context, string, string, string, service.UserInput) (*service.RunStream, error) {
	return nil, service.ErrNotImplemented
}
func (s *stubSessions) SubscribeEvents(context.Context, string, string, string, string, int64) (*service.RunStream, error) {
	return nil, service.ErrNotImplemented
}
func (s *stubSessions) Steer(context.Context, string, string, string, service.UserInput) (service.SteerResult, error) {
	return service.SteerResult{}, service.ErrNotImplemented
}
func (s *stubSessions) Abort(context.Context, string, string, string) (service.AbortResult, error) {
	return service.AbortResult{}, service.ErrNotImplemented
}
func (s *stubSessions) SubmitApproval(context.Context, string, string, string, string, string, service.ApprovalInput) (service.ApprovalResult, error) {
	return service.ApprovalResult{}, service.ErrNotImplemented
}
func (s *stubSessions) Ready(context.Context) error { return s.readyErr }

func TestHealthAndReadyEndpoints(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewHandler(Dependencies{
		Control:  &stubControl{},
		Sessions: &stubSessions{},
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
		Control:  &stubControl{readyErr: errors.New("mysql://secret:dsn@10.0.0.1")},
		Sessions: &stubSessions{},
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

func TestRegisteredRouteGroupsHitAuthStubs(t *testing.T) {
	gin.SetMode(gin.TestMode)

	h := NewHandler(Dependencies{
		Control:    &stubControl{},
		Sessions:   &stubSessions{},
		AdminToken: "admin-secret",
	})
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/admin/v1/apps"},
		{http.MethodGet, "/v1/configs"},
		{http.MethodGet, "/v1/agents"},
		{http.MethodPost, "/v1/sessions"},
		{http.MethodPost, "/v1/runs"},
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))
		if rec.Code != http.StatusNotImplemented {
			t.Fatalf("%s %s status=%d, want 501 stub", tc.method, tc.path, rec.Code)
		}
	}
}
