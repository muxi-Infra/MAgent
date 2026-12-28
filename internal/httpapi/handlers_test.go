package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/service"
	"github.com/muxi-Infra/MAgent/internal/storage"
)

type mockControl struct {
	createAppFn      func(context.Context, registry.CreateAppInput) (registry.CreateAppResult, error)
	listAppsFn       func(context.Context, storage.AppFilter) ([]storage.AppView, int, error)
	patchAppFn       func(context.Context, string, registry.PatchAppInput) (storage.AppView, error)
	rotateAppTokenFn func(context.Context, string) (registry.RotateTokenResult, error)
	syncModelsFn     func(context.Context) (registry.ModelSyncResult, error)
	listConfigsFn    func(context.Context, string, int, int) ([]storage.AppConfigSummary, *int64, int, error)
	createConfigFn   func(context.Context, string, registry.CreateConfigInput) (registry.ConfigCreateResult, error)
	activateConfigFn func(context.Context, string, int64) (registry.ActivateConfigResult, error)
	validateConfigFn func(context.Context, string, registry.ValidateConfigInput) (registry.ValidateConfigResult, error)
	runtimeStatusFn  func(context.Context, string) (registry.RuntimeStatus, error)
	listAgentsFn     func(context.Context, string) ([]registry.AgentSummary, error)
	listSkillsFn     func(context.Context, string) ([]registry.SkillSummary, error)
	listToolsFn      func(context.Context, string) ([]registry.ToolSummary, error)
	readyErr         error
}

func (m *mockControl) CreateApp(ctx context.Context, in registry.CreateAppInput) (registry.CreateAppResult, error) {
	if m.createAppFn == nil {
		return registry.CreateAppResult{}, registry.ErrNotImplemented
	}
	return m.createAppFn(ctx, in)
}
func (m *mockControl) ListApps(ctx context.Context, filter storage.AppFilter) ([]storage.AppView, int, error) {
	if m.listAppsFn == nil {
		return nil, 0, registry.ErrNotImplemented
	}
	return m.listAppsFn(ctx, filter)
}
func (m *mockControl) PatchApp(ctx context.Context, appID string, in registry.PatchAppInput) (storage.AppView, error) {
	if m.patchAppFn == nil {
		return storage.AppView{}, registry.ErrNotImplemented
	}
	return m.patchAppFn(ctx, appID, in)
}
func (m *mockControl) RotateAppToken(ctx context.Context, appID string) (registry.RotateTokenResult, error) {
	if m.rotateAppTokenFn == nil {
		return registry.RotateTokenResult{}, registry.ErrNotImplemented
	}
	return m.rotateAppTokenFn(ctx, appID)
}

func (m *mockControl) SyncModels(ctx context.Context) (registry.ModelSyncResult, error) {
	if m.syncModelsFn == nil {
		return registry.ModelSyncResult{}, registry.ErrNotImplemented
	}
	return m.syncModelsFn(ctx)
}
func (m *mockControl) ListConfigs(ctx context.Context, appID string, page, pageSize int) ([]storage.AppConfigSummary, *int64, int, error) {
	if m.listConfigsFn == nil {
		return nil, nil, 0, registry.ErrNotImplemented
	}
	return m.listConfigsFn(ctx, appID, page, pageSize)
}
func (m *mockControl) CreateConfig(ctx context.Context, appID string, in registry.CreateConfigInput) (registry.ConfigCreateResult, error) {
	if m.createConfigFn == nil {
		return registry.ConfigCreateResult{}, registry.ErrNotImplemented
	}
	return m.createConfigFn(ctx, appID, in)
}
func (m *mockControl) ActivateConfig(ctx context.Context, appID string, configID int64) (registry.ActivateConfigResult, error) {
	if m.activateConfigFn == nil {
		return registry.ActivateConfigResult{}, registry.ErrNotImplemented
	}
	return m.activateConfigFn(ctx, appID, configID)
}
func (m *mockControl) ValidateConfig(ctx context.Context, appID string, in registry.ValidateConfigInput) (registry.ValidateConfigResult, error) {
	if m.validateConfigFn == nil {
		return registry.ValidateConfigResult{}, registry.ErrNotImplemented
	}
	return m.validateConfigFn(ctx, appID, in)
}
func (m *mockControl) RuntimeStatus(ctx context.Context, appID string) (registry.RuntimeStatus, error) {
	if m.runtimeStatusFn == nil {
		return registry.RuntimeStatus{}, registry.ErrNotImplemented
	}
	return m.runtimeStatusFn(ctx, appID)
}
func (m *mockControl) ListAgents(ctx context.Context, appID string) ([]registry.AgentSummary, error) {
	if m.listAgentsFn == nil {
		return nil, registry.ErrNotImplemented
	}
	return m.listAgentsFn(ctx, appID)
}
func (m *mockControl) ListSkills(ctx context.Context, appID string) ([]registry.SkillSummary, error) {
	if m.listSkillsFn == nil {
		return nil, registry.ErrNotImplemented
	}
	return m.listSkillsFn(ctx, appID)
}
func (m *mockControl) ListTools(ctx context.Context, appID string) ([]registry.ToolSummary, error) {
	if m.listToolsFn == nil {
		return nil, registry.ErrNotImplemented
	}
	return m.listToolsFn(ctx, appID)
}
func (m *mockControl) Ready(context.Context) error { return m.readyErr }

type mockSessions struct {
	createSessionFn   func(context.Context, string, string, string, string) (storage.SessionView, error)
	listSessionsFn    func(context.Context, string, string, storage.SessionStatus, int, int) ([]storage.SessionView, int, error)
	getSnapshotFn     func(context.Context, string, string, string) (service.SessionSnapshot, error)
	listMessagesFn    func(context.Context, string, string, string, string, int) (service.MessagePage, error)
	archiveSessionFn  func(context.Context, string, string, string) (storage.SessionView, error)
	startRunFn        func(context.Context, string, string, service.StartRunRequest) (*service.RunStream, error)
	startSessionRunFn func(context.Context, string, string, string, service.UserInput) (*service.RunStream, error)
	subscribeEventsFn func(context.Context, string, string, string, string, int64) (*service.RunStream, error)
	steerFn           func(context.Context, string, string, string, service.UserInput) (service.SteerResult, error)
	abortFn           func(context.Context, string, string, string) (service.AbortResult, error)
	submitApprovalFn  func(context.Context, string, string, string, string, string, service.ApprovalInput) (service.ApprovalResult, error)
	readyErr          error
}

func (m *mockSessions) CreateSession(ctx context.Context, appID, userID, agentID, title string) (storage.SessionView, error) {
	if m.createSessionFn == nil {
		return storage.SessionView{}, service.ErrNotImplemented
	}
	return m.createSessionFn(ctx, appID, userID, agentID, title)
}
func (m *mockSessions) ListSessions(ctx context.Context, appID, userID string, status storage.SessionStatus, page, pageSize int) ([]storage.SessionView, int, error) {
	if m.listSessionsFn == nil {
		return nil, 0, service.ErrNotImplemented
	}
	return m.listSessionsFn(ctx, appID, userID, status, page, pageSize)
}
func (m *mockSessions) GetSessionSnapshot(ctx context.Context, appID, userID, sessionID string) (service.SessionSnapshot, error) {
	if m.getSnapshotFn == nil {
		return service.SessionSnapshot{}, service.ErrNotImplemented
	}
	return m.getSnapshotFn(ctx, appID, userID, sessionID)
}
func (m *mockSessions) ListMessages(ctx context.Context, appID, userID, sessionID, beforeID string, limit int) (service.MessagePage, error) {
	if m.listMessagesFn == nil {
		return service.MessagePage{}, service.ErrNotImplemented
	}
	return m.listMessagesFn(ctx, appID, userID, sessionID, beforeID, limit)
}
func (m *mockSessions) ArchiveSession(ctx context.Context, appID, userID, sessionID string) (storage.SessionView, error) {
	if m.archiveSessionFn == nil {
		return storage.SessionView{}, service.ErrNotImplemented
	}
	return m.archiveSessionFn(ctx, appID, userID, sessionID)
}
func (m *mockSessions) StartRun(ctx context.Context, appID, userID string, req service.StartRunRequest) (*service.RunStream, error) {
	if m.startRunFn == nil {
		return nil, service.ErrNotImplemented
	}
	return m.startRunFn(ctx, appID, userID, req)
}
func (m *mockSessions) StartSessionRun(ctx context.Context, appID, userID, sessionID string, input service.UserInput) (*service.RunStream, error) {
	if m.startSessionRunFn == nil {
		return nil, service.ErrNotImplemented
	}
	return m.startSessionRunFn(ctx, appID, userID, sessionID, input)
}
func (m *mockSessions) SubscribeEvents(ctx context.Context, appID, userID, sessionID, runID string, afterEventID int64) (*service.RunStream, error) {
	if m.subscribeEventsFn == nil {
		return nil, service.ErrNotImplemented
	}
	return m.subscribeEventsFn(ctx, appID, userID, sessionID, runID, afterEventID)
}
func (m *mockSessions) Steer(ctx context.Context, appID, userID, sessionID string, input service.UserInput) (service.SteerResult, error) {
	if m.steerFn == nil {
		return service.SteerResult{}, service.ErrNotImplemented
	}
	return m.steerFn(ctx, appID, userID, sessionID, input)
}
func (m *mockSessions) Abort(ctx context.Context, appID, userID, sessionID string) (service.AbortResult, error) {
	if m.abortFn == nil {
		return service.AbortResult{}, service.ErrNotImplemented
	}
	return m.abortFn(ctx, appID, userID, sessionID)
}
func (m *mockSessions) SubmitApproval(ctx context.Context, appID, userID, sessionID, runID, toolCallID string, in service.ApprovalInput) (service.ApprovalResult, error) {
	if m.submitApprovalFn == nil {
		return service.ApprovalResult{}, service.ErrNotImplemented
	}
	return m.submitApprovalFn(ctx, appID, userID, sessionID, runID, toolCallID, in)
}
func (m *mockSessions) Ready(context.Context) error { return m.readyErr }

const (
	testAdminToken = "admin-secret-test"
	testAppToken   = "magent_app_test_token"
)

func newTestHandler(ctrl ControlPlane, sess SessionRunner, opts ...func(*Dependencies)) http.Handler {
	gin.SetMode(gin.TestMode)
	deps := Dependencies{
		Control:    ctrl,
		Sessions:   sess,
		AdminToken: testAdminToken,
		AppLookup: func(_ context.Context, hash string) (auth.AppRecord, bool, error) {
			if hash == auth.HashAppToken(testAppToken) {
				return auth.AppRecord{AppID: "app-1", Active: true}, true, nil
			}
			return auth.AppRecord{}, false, nil
		},
		SSEHeartbeatInterval: 50 * time.Millisecond,
	}
	for _, opt := range opts {
		opt(&deps)
	}
	return NewHandler(deps)
}

func doJSONReq(h http.Handler, method, path, body string, headers map[string]string) *httptest.ResponseRecorder {
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req := httptest.NewRequest(method, path, r)
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func adminHeaders() map[string]string {
	return map[string]string{auth.HeaderAdminToken: testAdminToken}
}

func appHeaders() map[string]string {
	return map[string]string{auth.HeaderAuthorization: "Bearer " + testAppToken}
}

func userHeaders() map[string]string {
	return map[string]string{
		auth.HeaderAuthorization: "Bearer " + testAppToken,
		auth.HeaderUserID:        "user-1",
	}
}

func decodeErrorCode(t *testing.T, rec *httptest.ResponseRecorder) (code, traceID string) {
	t.Helper()
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			TraceID string `json:"trace_id"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error JSON failed (body=%q): %v", rec.Body.String(), err)
	}
	return body.Error.Code, body.Error.TraceID
}

func TestAdminEndpoints(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 0, 0, 0, time.UTC)
	var gotFilter storage.AppFilter
	var gotPatchID string
	var gotPatch registry.PatchAppInput

	ctrl := &mockControl{
		createAppFn: func(_ context.Context, in registry.CreateAppInput) (registry.CreateAppResult, error) {
			if in.AppID != "after-sales" || in.MaxQPS != 50 {
				t.Fatalf("unexpected CreateAppInput: %+v", in)
			}
			return registry.CreateAppResult{
				AppID:     in.AppID,
				Name:      in.Name,
				AppToken:  "magent_app_once",
				Status:    storage.AppStatusActive,
				CreatedAt: now,
			}, nil
		},
		listAppsFn: func(_ context.Context, f storage.AppFilter) ([]storage.AppView, int, error) {
			gotFilter = f
			return nil, 0, nil
		},
		patchAppFn: func(_ context.Context, appID string, in registry.PatchAppInput) (storage.AppView, error) {
			gotPatchID = appID
			gotPatch = in
			return storage.AppView{
				AppID:     appID,
				Name:      "售后",
				Status:    storage.AppStatusDisabled,
				UpdatedAt: now,
			}, nil
		},
		rotateAppTokenFn: func(_ context.Context, appID string) (registry.RotateTokenResult, error) {
			return registry.RotateTokenResult{
				AppID:     appID,
				AppToken:  "magent_app_new",
				RotatedAt: now,
			}, nil
		},
	}
	h := newTestHandler(ctrl, &mockSessions{})

	// POST /admin/v1/apps -> 201 Created
	rec := doJSONReq(h, http.MethodPost, "/admin/v1/apps", `{"app_id":"after-sales","name":"售后","max_qps":50}`, adminHeaders())
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /admin/v1/apps status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 已移除的 provider_configs 字段在 Create/Patch 均因未知字段被 400 invalid_argument 拒绝
	for _, tc := range []struct{ method, path, body string }{
		{http.MethodPost, "/admin/v1/apps", `{"app_id":"x","name":"x","provider_configs":{"mu-xi":{"api_key":"sk"}}}`},
		{http.MethodPatch, "/admin/v1/apps/after-sales", `{"provider_configs":{"mu-xi":{"api_key":"sk"}}}`},
	} {
		rec = doJSONReq(h, tc.method, tc.path, tc.body, adminHeaders())
		if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusBadRequest || code != "invalid_argument" {
			t.Fatalf("%s %s with provider_configs => status=%d code=%q, want 400 invalid_argument", tc.method, tc.path, rec.Code, code)
		}
	}

	// GET /admin/v1/apps 空列表恒为 [] 且透传筛选与分页
	rec = doJSONReq(h, http.MethodGet, "/admin/v1/apps?status=active&page=2&page_size=10", "", adminHeaders())
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /admin/v1/apps status=%d body=%s", rec.Code, rec.Body.String())
	}
	if gotFilter.Status == nil || *gotFilter.Status != storage.AppStatusActive || gotFilter.Page != 2 || gotFilter.PageSize != 10 {
		t.Fatalf("unexpected filter: %+v", gotFilter)
	}
	if !strings.Contains(rec.Body.String(), `"items":[]`) {
		t.Fatalf("expected non-null empty items array, got %s", rec.Body.String())
	}

	// 非法 status / 分页参数返回 400 invalid_argument
	for _, bad := range []string{
		"/admin/v1/apps?status=deleted",
		"/admin/v1/apps?status=",
		"/admin/v1/apps?page=0",
		"/admin/v1/apps?page=abc",
		"/admin/v1/apps?page_size=101",
		"/admin/v1/apps?page_size=0",
		"/admin/v1/apps?page=1&page=2",
	} {
		rec = doJSONReq(h, http.MethodGet, bad, "", adminHeaders())
		if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusBadRequest || code != "invalid_argument" {
			t.Fatalf("GET %s => status=%d code=%q, want 400 invalid_argument", bad, rec.Code, code)
		}
	}

	// PATCH /admin/v1/apps/:app_id 拒绝顶层 JSON null（防止静默按空更新返回 200）
	rec = doJSONReq(h, http.MethodPatch, "/admin/v1/apps/after-sales", `null`, adminHeaders())
	if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusBadRequest || code != "invalid_argument" {
		t.Fatalf("PATCH null body => status=%d code=%q, want 400 invalid_argument", rec.Code, code)
	}

	// PATCH /admin/v1/apps/:app_id
	rec = doJSONReq(h, http.MethodPatch, "/admin/v1/apps/after-sales", `{"status":"disabled","max_qps":80}`, adminHeaders())
	if rec.Code != http.StatusOK {
		t.Fatalf("PATCH /admin/v1/apps status=%d body=%s", rec.Code, rec.Body.String())
	}
	if gotPatchID != "after-sales" || gotPatch.Status == nil || *gotPatch.Status != storage.AppStatusDisabled {
		t.Fatalf("unexpected patch: id=%q in=%+v", gotPatchID, gotPatch)
	}

	// POST /admin/v1/apps/:app_id/rotate-token 无请求体通过
	rec = doJSONReq(h, http.MethodPost, "/admin/v1/apps/after-sales/rotate-token", "", adminHeaders())
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"magent_app_new"`) {
		t.Fatalf("rotate-token status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestConfigAndCapabilityEndpoints(t *testing.T) {
	var activeID *int64
	ctrl := &mockControl{
		listConfigsFn: func(_ context.Context, appID string, page, pageSize int) ([]storage.AppConfigSummary, *int64, int, error) {
			if appID != "app-1" || page != 1 || pageSize != 20 {
				t.Fatalf("unexpected ListConfigs args: %s %d %d", appID, page, pageSize)
			}
			return nil, activeID, 0, nil
		},
		createConfigFn: func(_ context.Context, appID string, in registry.CreateConfigInput) (registry.ConfigCreateResult, error) {
			id := int64(102)
			return registry.ConfigCreateResult{
				ID:             id,
				Name:           in.Name,
				ConfigMode:     in.ConfigMode,
				Activated:      in.Activate,
				ActiveConfigID: &id,
			}, nil
		},
		activateConfigFn: func(_ context.Context, _ string, configID int64) (registry.ActivateConfigResult, error) {
			return registry.ActivateConfigResult{ActiveConfigID: configID}, nil
		},
		validateConfigFn: func(_ context.Context, _ string, _ registry.ValidateConfigInput) (registry.ValidateConfigResult, error) {
			return registry.ValidateConfigResult{Valid: true}, nil
		},
		runtimeStatusFn: func(_ context.Context, _ string) (registry.RuntimeStatus, error) {
			return registry.RuntimeStatus{ActiveConfigID: 102, ConfigSource: "live"}, nil
		},
		listAgentsFn: func(_ context.Context, _ string) ([]registry.AgentSummary, error) {
			return []registry.AgentSummary{{AgentID: "a1"}}, nil
		},
		listSkillsFn: func(_ context.Context, _ string) ([]registry.SkillSummary, error) { return nil, nil },
		listToolsFn:  func(_ context.Context, _ string) ([]registry.ToolSummary, error) { return nil, nil },
	}
	h := newTestHandler(ctrl, &mockSessions{})

	// GET /v1/configs 无生效配置时顶层显式返回 "active_config_id":null 与 "items":[]
	rec := doJSONReq(h, http.MethodGet, "/v1/configs", "", appHeaders())
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /v1/configs status=%d body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"active_config_id":null`) || !strings.Contains(rec.Body.String(), `"items":[]`) {
		t.Fatalf("unexpected GET /v1/configs body: %s", rec.Body.String())
	}

	// POST /v1/configs -> 201 Created 且空切片归一化为 []
	rec = doJSONReq(h, http.MethodPost, "/v1/configs", `{"name":"v1","config_mode":"inline","config_yaml":"profiles: {}","activate":true}`, appHeaders())
	if rec.Code != http.StatusCreated || !strings.Contains(rec.Body.String(), `"agents":[]`) || !strings.Contains(rec.Body.String(), `"tools":[]`) {
		t.Fatalf("POST /v1/configs status=%d body=%s", rec.Code, rec.Body.String())
	}

	// POST /v1/configs/:id/activate 合法与非法路径 ID
	rec = doJSONReq(h, http.MethodPost, "/v1/configs/102/activate", "", appHeaders())
	if rec.Code != http.StatusOK {
		t.Fatalf("activate status=%d body=%s", rec.Code, rec.Body.String())
	}
	for _, bad := range []string{"/v1/configs/0/activate", "/v1/configs/-3/activate", "/v1/configs/abc/activate"} {
		rec = doJSONReq(h, http.MethodPost, bad, "", appHeaders())
		if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusBadRequest || code != "invalid_argument" {
			t.Fatalf("POST %s => status=%d code=%q", bad, rec.Code, code)
		}
	}

	// POST /v1/configs/validate 二选一互斥校验
	for _, badBody := range []string{
		`{}`,
		`{"config_id":1,"config_yaml":"profiles: {}"}`,
		`{"config_id":1,"config_yaml":""}`,
		`{"config_id":1,"config_yaml":"   "}`,
		`{"config_id":0}`,
		`{"config_yaml":"   "}`,
	} {
		rec = doJSONReq(h, http.MethodPost, "/v1/configs/validate", badBody, appHeaders())
		if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusBadRequest || code != "invalid_argument" {
			t.Fatalf("validate body=%s => status=%d code=%q", badBody, rec.Code, code)
		}
	}
	rec = doJSONReq(h, http.MethodPost, "/v1/configs/validate", `{"config_yaml":"profiles: {}"}`, appHeaders())
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"errors":[]`) {
		t.Fatalf("validate valid status=%d body=%s", rec.Code, rec.Body.String())
	}

	// GET /v1/runtime/status、/v1/agents、/v1/skills、/v1/tools
	rec = doJSONReq(h, http.MethodGet, "/v1/runtime/status", "", appHeaders())
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"mcp_servers":[]`) {
		t.Fatalf("runtime status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec = doJSONReq(h, http.MethodGet, "/v1/agents", "", appHeaders())
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"tools":[]`) || !strings.Contains(rec.Body.String(), `"skills":[]`) {
		t.Fatalf("/v1/agents status=%d body=%s", rec.Code, rec.Body.String())
	}
	for _, p := range []string{"/v1/skills", "/v1/tools"} {
		rec = doJSONReq(h, http.MethodGet, p, "", appHeaders())
		if rec.Code != http.StatusOK || rec.Body.String() != `{"items":[]}` {
			t.Fatalf("%s status=%d body=%s", p, rec.Code, rec.Body.String())
		}
	}
}

func TestSessionEndpointsAndStrictValidation(t *testing.T) {
	now := time.Date(2026, 12, 25, 10, 30, 0, 0, time.UTC)
	updated := now.Add(time.Minute)
	var gotApproval service.ApprovalInput
	var gotListStatus storage.SessionStatus
	var gotMsgLimit int

	sess := &mockSessions{
		createSessionFn: func(_ context.Context, _, _, agentID, title string) (storage.SessionView, error) {
			return storage.SessionView{
				SessionID: "sess_1",
				AgentID:   agentID,
				Title:     title,
				Status:    storage.SessionStatusActive,
				CreatedAt: now,
				UpdatedAt: &updated,
			}, nil
		},
		listSessionsFn: func(_ context.Context, _, _ string, status storage.SessionStatus, _, _ int) ([]storage.SessionView, int, error) {
			gotListStatus = status
			return nil, 0, nil
		},
		getSnapshotFn: func(_ context.Context, _, _, sessionID string) (service.SessionSnapshot, error) {
			return service.SessionSnapshot{SessionID: sessionID, AgentID: "a1"}, nil
		},
		listMessagesFn: func(_ context.Context, _, _, sessionID, _ string, limit int) (service.MessagePage, error) {
			gotMsgLimit = limit
			return service.MessagePage{SessionID: sessionID}, nil
		},
		archiveSessionFn: func(_ context.Context, _, _, sessionID string) (storage.SessionView, error) {
			return storage.SessionView{
				SessionID: sessionID,
				AgentID:   "a1",
				Title:     "ignored-in-delete",
				Status:    storage.SessionStatusArchived,
				CreatedAt: now,
				UpdatedAt: &updated,
			}, nil
		},
		steerFn: func(_ context.Context, _, _, sessionID string, _ service.UserInput) (service.SteerResult, error) {
			return service.SteerResult{SessionID: sessionID, RunID: "run_1", Disposition: "queued"}, nil
		},
		abortFn: func(_ context.Context, _, _, sessionID string) (service.AbortResult, error) {
			return service.AbortResult{SessionID: sessionID, RunID: "run_1", Aborted: true}, nil
		},
		submitApprovalFn: func(_ context.Context, _, _, _, runID, callID string, in service.ApprovalInput) (service.ApprovalResult, error) {
			gotApproval = in
			return service.ApprovalResult{RunID: runID, ToolCallID: callID, Allow: in.Allow, DecidedAt: now}, nil
		},
	}
	h := newTestHandler(&mockControl{}, sess, func(d *Dependencies) {
		d.MaxRequestBodyBytes = 128
	})

	// POST /v1/sessions -> 201 Created 且裁剪掉 updated_at
	rec := doJSONReq(h, http.MethodPost, "/v1/sessions", `{"agent_id":"a1","title":"hello"}`, userHeaders())
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST /v1/sessions status=%d body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "updated_at") {
		t.Fatalf("POST /v1/sessions must omit updated_at per server-api.md 5.4, got %s", rec.Body.String())
	}

	// GET /v1/sessions 默认 status=active
	rec = doJSONReq(h, http.MethodGet, "/v1/sessions", "", userHeaders())
	if rec.Code != http.StatusOK || gotListStatus != storage.SessionStatusActive {
		t.Fatalf("GET /v1/sessions status=%d listStatus=%q", rec.Code, gotListStatus)
	}
	rec = doJSONReq(h, http.MethodGet, "/v1/sessions?status=invalid", "", userHeaders())
	if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusBadRequest || code != "invalid_argument" {
		t.Fatalf("invalid status => status=%d code=%q", rec.Code, code)
	}

	// GET /v1/sessions/:id 空数组归一化与 streaming_message:null
	rec = doJSONReq(h, http.MethodGet, "/v1/sessions/sess_1", "", userHeaders())
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"streaming_message":null`) || !strings.Contains(rec.Body.String(), `"pending_approvals":[]`) {
		t.Fatalf("GET /v1/sessions/sess_1 status=%d body=%s", rec.Code, rec.Body.String())
	}

	// GET /v1/sessions/:id/messages limit 校验
	rec = doJSONReq(h, http.MethodGet, "/v1/sessions/sess_1/messages", "", userHeaders())
	if rec.Code != http.StatusOK || gotMsgLimit != 50 {
		t.Fatalf("messages default limit=%d status=%d", gotMsgLimit, rec.Code)
	}
	for _, bad := range []string{"/v1/sessions/sess_1/messages?limit=0", "/v1/sessions/sess_1/messages?limit=201", "/v1/sessions/sess_1/messages?limit=abc"} {
		rec = doJSONReq(h, http.MethodGet, bad, "", userHeaders())
		if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusBadRequest || code != "invalid_argument" {
			t.Fatalf("GET %s => status=%d code=%q", bad, rec.Code, code)
		}
	}

	// DELETE /v1/sessions/:id 严格裁剪为 {"session_id","status"}
	rec = doJSONReq(h, http.MethodDelete, "/v1/sessions/sess_1", "", userHeaders())
	if rec.Code != http.StatusOK {
		t.Fatalf("DELETE status=%d body=%s", rec.Code, rec.Body.String())
	}
	var delBody map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &delBody); err != nil {
		t.Fatal(err)
	}
	if len(delBody) != 2 || delBody["session_id"] != "sess_1" || delBody["status"] != "archived" {
		t.Fatalf("DELETE response must be trimmed to session_id+status, got %v", delBody)
	}

	// POST /v1/sessions/:id/steer 缺 input 返回 400
	rec = doJSONReq(h, http.MethodPost, "/v1/sessions/sess_1/steer", `{}`, userHeaders())
	if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusBadRequest || code != "invalid_argument" {
		t.Fatalf("steer missing input => status=%d code=%q", rec.Code, code)
	}
	rec = doJSONReq(h, http.MethodPost, "/v1/sessions/sess_1/steer", `{"input":{"text":"stop"}}`, userHeaders())
	if rec.Code != http.StatusOK {
		t.Fatalf("steer valid status=%d body=%s", rec.Code, rec.Body.String())
	}

	// POST /v1/sessions/:id/abort 无需 Body
	rec = doJSONReq(h, http.MethodPost, "/v1/sessions/sess_1/abort", "", userHeaders())
	if rec.Code != http.StatusOK {
		t.Fatalf("abort status=%d body=%s", rec.Code, rec.Body.String())
	}

	// POST approvals: 缺 allow 必须 400（禁止按 false 静默放行/拒绝），显式 false / true 均通过
	rec = doJSONReq(h, http.MethodPost, "/v1/sessions/sess_1/runs/run_1/approvals/call_1", `{"reason":"missing allow"}`, userHeaders())
	if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusBadRequest || code != "invalid_argument" {
		t.Fatalf("approval missing allow => status=%d code=%q", rec.Code, code)
	}
	rec = doJSONReq(h, http.MethodPost, "/v1/sessions/sess_1/runs/run_1/approvals/call_1", `{"allow":false,"reason":"nope"}`, userHeaders())
	if rec.Code != http.StatusOK || gotApproval.Allow || gotApproval.Reason != "nope" {
		t.Fatalf("approval explicit false => status=%d got=%+v", rec.Code, gotApproval)
	}

	// 未知字段、尾随脏数据与超过体长上限一律返回 400 invalid_argument
	for _, bad := range []string{
		`{"agent_id":"a1","extra_field":1}`,
		`{"agent_id":"a1"}{"agent_id":"a2"}`,
		`{"agent_id":"` + strings.Repeat("x", 200) + `"}`,
	} {
		rec = doJSONReq(h, http.MethodPost, "/v1/sessions", bad, userHeaders())
		if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusBadRequest || code != "invalid_argument" {
			t.Fatalf("body=%q => status=%d code=%q, want 400 invalid_argument", bad, rec.Code, code)
		}
	}
}

func TestGinErrorEnvelopesRecoveryAndAccessLog(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))

	ctrl := &mockControl{
		listAgentsFn: func(context.Context, string) ([]registry.AgentSummary, error) {
			panic("secret database password leaked in panic")
		},
	}
	h := newTestHandler(ctrl, &mockSessions{}, func(d *Dependencies) {
		d.Logger = logger
	})

	// 未知路由 -> 统一 JSON 404 not_found
	rec := doJSONReq(h, http.MethodGet, "/v1/does-not-exist", "", map[string]string{auth.HeaderTraceID: "tr_404"})
	if code, traceID := decodeErrorCode(t, rec); rec.Code != http.StatusNotFound || code != "not_found" || traceID != "tr_404" {
		t.Fatalf("404 envelope => status=%d code=%q trace=%q", rec.Code, code, traceID)
	}

	// 错误方法 -> 统一 JSON 405 method_not_allowed
	rec = doJSONReq(h, http.MethodPut, "/v1/agents", "", appHeaders())
	if code, traceID := decodeErrorCode(t, rec); rec.Code != http.StatusMethodNotAllowed || code != "method_not_allowed" || traceID == "" {
		t.Fatalf("405 envelope => status=%d code=%q trace=%q", rec.Code, code, traceID)
	}

	// Panic 恢复 -> 统一 JSON 500 internal_error 且不泄露 panic 明细
	rec = doJSONReq(h, http.MethodGet, "/v1/agents", "", appHeaders())
	if code, traceID := decodeErrorCode(t, rec); rec.Code != http.StatusInternalServerError || code != "internal_error" || traceID == "" {
		t.Fatalf("panic envelope => status=%d code=%q trace=%q", rec.Code, code, traceID)
	}
	if strings.Contains(rec.Body.String(), "secret database password") {
		t.Fatalf("500 response leaked panic payload: %s", rec.Body.String())
	}

	// 访问日志包含 route/status/trace_id/app_id 且绝不包含明文令牌
	logged := logBuf.String()
	if !strings.Contains(logged, `"route":"/v1/agents"`) || !strings.Contains(logged, `"app_id":"app-1"`) {
		t.Fatalf("expected structured access log fields, got: %s", logged)
	}
	if strings.Contains(logged, testAppToken) || strings.Contains(logged, testAdminToken) {
		t.Fatalf("access log leaked auth token: %s", logged)
	}

	// 验证 domainErrorTable 中未分类错误不泄露明细，但服务端 slog 必须记录原始错误根因与 trace_id。
	ctrl.listSkillsFn = func(context.Context, string) ([]registry.SkillSummary, error) {
		return nil, errors.New("raw sql error")
	}
	rec = doJSONReq(h, http.MethodGet, "/v1/skills", "", appHeaders())
	if rec.Code != http.StatusInternalServerError || strings.Contains(rec.Body.String(), "raw sql error") {
		t.Fatalf("500 leaked raw error: %s", rec.Body.String())
	}
	if !strings.Contains(logBuf.String(), "raw sql error") {
		t.Fatalf("expected server logger to record unclassified 500 error, got: %s", logBuf.String())
	}
}
