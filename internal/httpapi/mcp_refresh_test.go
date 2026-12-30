package httpapi

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/muxi-Infra/MAgent/internal/registry"
)

type mockControlWithRefresh struct {
	*mockControl
	refreshFn func(ctx context.Context, appID string) (registry.MCPRefreshResult, error)
}

func (m *mockControlWithRefresh) RefreshMCPServers(ctx context.Context, appID string) (registry.MCPRefreshResult, error) {
	return m.refreshFn(ctx, appID)
}

func TestAdminRefreshMCP(t *testing.T) {
	var gotAppID string
	ctrl := &mockControlWithRefresh{
		mockControl: &mockControl{},
		refreshFn: func(_ context.Context, appID string) (registry.MCPRefreshResult, error) {
			gotAppID = appID
			if appID == "missing" {
				return registry.MCPRefreshResult{}, registry.ErrNotFound
			}
			return registry.MCPRefreshResult{RefreshedApps: []string{"mall"}}, nil
		},
	}
	h := newTestHandler(ctrl, &mockSessions{})

	// 1. 未带 Admin Token 拒绝。
	resp := doJSONReq(h, http.MethodPost, "/admin/v1/mcp/refresh", "", nil)
	if resp.Code != http.StatusUnauthorized {
		t.Fatalf("unauthed status = %d, want 401", resp.Code)
	}

	// 2. 空请求体刷新全部。
	resp = doJSONReq(h, http.MethodPost, "/admin/v1/mcp/refresh", "", adminHeaders())
	if resp.Code != http.StatusOK || gotAppID != "" {
		t.Fatalf("empty body status=%d appID=%q body=%s", resp.Code, gotAppID, resp.Body.String())
	}

	// 3. 指定 app_id 刷新。
	resp = doJSONReq(h, http.MethodPost, "/admin/v1/mcp/refresh", `{"app_id":"mall"}`, adminHeaders())
	if resp.Code != http.StatusOK || gotAppID != "mall" {
		t.Fatalf("scoped status=%d appID=%q body=%s", resp.Code, gotAppID, resp.Body.String())
	}
	var body registry.MCPRefreshResult
	if err := json.Unmarshal(resp.Body.Bytes(), &body); err != nil || len(body.RefreshedApps) != 1 || body.RefreshedApps[0] != "mall" {
		t.Fatalf("unexpected body: %s", resp.Body.String())
	}

	// 4. 领域错误正确映射为 404。
	resp = doJSONReq(h, http.MethodPost, "/admin/v1/mcp/refresh", `{"app_id":"missing"}`, adminHeaders())
	if resp.Code != http.StatusNotFound {
		t.Fatalf("missing app status = %d, want 404", resp.Code)
	}
}
