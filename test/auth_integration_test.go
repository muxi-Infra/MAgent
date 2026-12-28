package arch_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/httpapi"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers/openai"
)

type fakeAuthStore struct {
	storage.PlatformStore
}

// TestHTTPAPIDualLayerAuthAndRegistryLookupIntegration 验证 httpapi 路由分组、auth 双层中间件与 registry.LookupAppByTokenHash 的端到端衔接。
func TestHTTPAPIDualLayerAuthAndRegistryLookupIntegration(t *testing.T) {
	gin.SetMode(gin.TestMode)

	const (
		adminSecret   = "admin-secret-e2e"
		activeToken   = "magent_app_live_token"
		disabledToken = "magent_app_disabled_token"
	)

	modelsFile := filepath.Join(t.TempDir(), "models.yaml")
	if err := os.WriteFile(modelsFile, []byte("models:\n  - provider: openai\n    id: gpt-4o-mini\n    api: openai-completions\n    contextWindow: 128000\n    maxTokens: 16384\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	appFile := filepath.Join(t.TempDir(), "after-sales.yaml")
	if err := os.WriteFile(appFile, []byte("profiles:\n  cs:\n    provider: openai\n    model: gpt-4o-mini\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.Default()
	cfg.ModelsFile = modelsFile
	cfg.Providers = map[string]config.ProviderConfig{
		"openai": {API: "openai-completions", BaseURL: "https://api.openai.com/v1", APIKey: "sk-test", DefaultContextWindow: 128000, DefaultMaxTokens: 16384},
	}
	cfg.Apps = []config.DeclaredAppConfig{{
		AppID: "after-sales", Name: "售后", Token: activeToken,
		Config: config.DeclaredAppSourceConfig{Mode: "file", File: appFile},
	}}
	reg := registry.NewAppRegistry(registry.RegistryDependencies{Config: cfg, Store: &fakeAuthStore{}})
	if err := reg.Start(context.Background()); err != nil {
		t.Fatalf("reg.Start: %v", err)
	}
	t.Cleanup(func() { reg.CloseAll(context.Background()) })

	var lookupErr atomic.Value
	handler := httpapi.NewHandler(httpapi.Dependencies{
		Control:    reg,
		AdminToken: adminSecret,
		AppLookup: func(ctx context.Context, tokenHash string) (auth.AppRecord, bool, error) {
			if errVal := lookupErr.Load(); errVal != nil {
				return auth.AppRecord{}, false, errVal.(error)
			}
			if tokenHash == auth.HashAppToken(disabledToken) {
				return auth.AppRecord{AppID: "frozen-app", Active: false}, true, nil
			}
			return reg.LookupAppByTokenHash(ctx, tokenHash)
		},
	})

	do := func(method, path string, headers map[string]string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, nil)
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}

	// 健康探针免鉴权并始终回传 X-Trace-Id。
	if rec := do(http.MethodGet, "/healthz", nil); rec.Code != http.StatusOK || rec.Header().Get(auth.HeaderTraceID) == "" {
		t.Fatalf("/healthz status=%d trace=%q", rec.Code, rec.Header().Get(auth.HeaderTraceID))
	}

	// 管理端路由受 X-Admin-Token 保护。
	if rec := do(http.MethodPost, "/admin/v1/models/sync", nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("missing admin token status=%d, want 401", rec.Code)
	}
	if rec := do(http.MethodPost, "/admin/v1/models/sync", map[string]string{auth.HeaderAdminToken: adminSecret}); rec.Code != http.StatusOK {
		t.Fatalf("valid admin token status=%d, want 200 (passed auth middleware)", rec.Code)
	}

	// 配置与能力只读路由豁免 X-User-Id；通过后由真实 AppRegistry 返回 200。
	for _, path := range []string{"/v1/runtime/status", "/v1/agents", "/v1/skills", "/v1/tools"} {
		rec := do(http.MethodGet, path, map[string]string{
			auth.HeaderAuthorization: "Bearer " + activeToken,
		})
		if rec.Code != http.StatusOK {
			t.Fatalf("exempt route %s status=%d, want 200 (passed auth middleware)", path, rec.Code)
		}
	}

	// 会话与执行类路由强校验 X-User-Id。
	for _, target := range [][2]string{{http.MethodPost, "/v1/runs"}, {http.MethodGet, "/v1/sessions"}} {
		if rec := do(target[0], target[1], map[string]string{
			auth.HeaderAuthorization: "Bearer " + activeToken,
		}); rec.Code != http.StatusUnauthorized {
			t.Fatalf("%s %s missing X-User-Id status=%d, want 401", target[0], target[1], rec.Code)
		}
		if rec := do(target[0], target[1], map[string]string{
			auth.HeaderAuthorization: "Bearer " + activeToken,
			auth.HeaderUserID:        "../escape",
		}); rec.Code != http.StatusBadRequest {
			t.Fatalf("%s %s invalid X-User-Id status=%d, want 400", target[0], target[1], rec.Code)
		}
		if rec := do(target[0], target[1], map[string]string{
			auth.HeaderAuthorization: "Bearer " + activeToken,
			auth.HeaderUserID:        "user-42",
		}); rec.Code != http.StatusNotImplemented {
			t.Fatalf("%s %s valid auth status=%d, want 501 (passed auth middleware)", target[0], target[1], rec.Code)
		}
	}

	// 未知令牌返回 401；禁用业务返 403；底层故障返脱敏 500。
	if rec := do(http.MethodGet, "/v1/agents", map[string]string{
		auth.HeaderAuthorization: "Bearer unknown_token",
	}); rec.Code != http.StatusUnauthorized {
		t.Fatalf("unknown token status=%d, want 401", rec.Code)
	}
	if rec := do(http.MethodGet, "/v1/agents", map[string]string{
		auth.HeaderAuthorization: "Bearer " + disabledToken,
	}); rec.Code != http.StatusForbidden {
		t.Fatalf("disabled app status=%d, want 403", rec.Code)
	}

	lookupErr.Store(errors.New("dial tcp 10.0.0.10:3306: secret failure"))
	rec := do(http.MethodGet, "/v1/agents", map[string]string{
		auth.HeaderAuthorization: "Bearer " + activeToken,
	})
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("store error status=%d, want 500", rec.Code)
	}
	var errResp struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatal(err)
	}
	if errResp.Error.Code != "internal_error" || strings.Contains(errResp.Error.Message, "secret") {
		t.Fatalf("unexpected 500 error body: %+v", errResp)
	}
}

type staticIPResolver struct {
	ips   []net.IPAddr
	calls *atomic.Int32
}

func (r staticIPResolver) LookupIPAddr(_ context.Context, _ string) ([]net.IPAddr, error) {
	if r.calls != nil {
		r.calls.Add(1)
	}
	return r.ips, nil
}

// TestProtectedHTTPClientWithOpenAIProviderAndEffectiveSSRFIntegration 验证 EffectiveSSRF + 受保护客户端接入真实 OpenAI Provider 后，
// 对中台基础设施 IP 与 DNS Rebinding 至内网/元数据 IP 的请求均在传输层被直接阻断，且不触发无意义传输重试。
func TestProtectedHTTPClientWithOpenAIProviderAndEffectiveSSRFIntegration(t *testing.T) {
	cfg := config.Default()
	cfg.SSRF.AllowedDomains = []string{"llm.example.com"}
	cfg.SSRF.AllowedCIDRs = []string{"10.20.0.0/16"}
	cfg.MySQL.DSN = "root:pass@tcp(10.20.0.10:3306)/magent"

	var lookups atomic.Int32
	effective := cfg.EffectiveSSRF()
	client, err := auth.NewProtectedHTTPClient(
		effective,
		0,
		auth.WithResolver(staticIPResolver{
			ips:   []net.IPAddr{{IP: net.ParseIP("10.20.0.10")}},
			calls: &lookups,
		}),
	)
	if err != nil {
		t.Fatal(err)
	}

	provider := openai.New(openai.WithHTTPClient(client))
	model := &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       "deepseek-chat",
			Provider: "openai",
			API:      ai.APIOpenAICompletions,
			BaseURL:  "http://llm.example.com/v1",
		},
	}

	// 使用默认 streamutil 重试配置：确定性 SSRF 拦截在 streamutil 层不会叠加额外退避重试（仅保留 openai-go SDK 自身默认尝试）。
	stream := provider.Stream(model, ai.RequestContext{
		Messages: []ai.Message{ai.NewUserText("hi")},
	}, ai.StreamOptions{
		Ctx:    context.Background(),
		APIKey: "sk-test",
	})
	_, err = stream.Result()
	if err == nil || !errors.Is(err, auth.ErrInvalidEndpointURL) {
		t.Fatalf("expected OpenAI provider call to blocked infra IP to fail with ErrInvalidEndpointURL, got %v", err)
	}
	if got := lookups.Load(); got > 3 {
		t.Fatalf("expected streamutil not to multiply retries on SSRF rejection (lookups=%d, want <= 3)", got)
	}
}
