package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/config"
)

func TestTraceMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)

	t.Run("generates trace id when header missing", func(t *testing.T) {
		r := gin.New()
		r.Use(TraceMiddleware())
		r.GET("/ping", func(c *gin.Context) {
			p, ok := PrincipalFromContext(c.Request.Context())
			c.JSON(http.StatusOK, gin.H{
				"has_principal": ok,
				"principal_tid": p.TraceID,
				"ctx_tid":       TraceIDFromContext(c.Request.Context(), c.Writer.Header()),
			})
		})

		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/ping", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d, want 200", rec.Code)
		}
		var body struct {
			HasPrincipal bool   `json:"has_principal"`
			PrincipalTID string `json:"principal_tid"`
			CtxTID       string `json:"ctx_tid"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		respTID := rec.Header().Get(HeaderTraceID)
		if !strings.HasPrefix(respTID, "tr_") || len(respTID) <= 3 {
			t.Fatalf("generated trace_id=%q, want non-empty tr_* prefix", respTID)
		}
		if !body.HasPrincipal || body.PrincipalTID != respTID || body.CtxTID != respTID {
			t.Fatalf("context trace_id mismatch: header=%q body=%+v", respTID, body)
		}
	})

	t.Run("trims and preserves provided trace id and existing principal", func(t *testing.T) {
		r := gin.New()
		r.Use(func(c *gin.Context) {
			ctx := WithPrincipal(c.Request.Context(), Principal{AppID: "app_1", UserID: "user_1"})
			c.Request = c.Request.WithContext(ctx)
			c.Next()
		})
		r.Use(TraceMiddleware())
		r.GET("/ping", func(c *gin.Context) {
			p, ok := PrincipalFromContext(c.Request.Context())
			c.JSON(http.StatusOK, gin.H{
				"has_principal": ok,
				"app_id":        p.AppID,
				"user_id":       p.UserID,
				"trace_id":      p.TraceID,
			})
		})

		req := httptest.NewRequest(http.MethodGet, "/ping", nil)
		req.Header.Set(HeaderTraceID, "  tr_client_42 \t ")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d, want 200", rec.Code)
		}
		if got := rec.Header().Get(HeaderTraceID); got != "tr_client_42" {
			t.Fatalf("response header %s=%q, want tr_client_42", HeaderTraceID, got)
		}
		var body struct {
			HasPrincipal bool   `json:"has_principal"`
			AppID        string `json:"app_id"`
			UserID       string `json:"user_id"`
			TraceID      string `json:"trace_id"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if !body.HasPrincipal || body.AppID != "app_1" || body.UserID != "user_1" || body.TraceID != "tr_client_42" {
			t.Fatalf("unexpected principal after TraceMiddleware: %+v", body)
		}
	})

	t.Run("rejects unsafe trace id and regenerates", func(t *testing.T) {
		badIDs := []string{
			strings.Repeat("a", 129),
			"trace/slash",
			`trace\backslash`,
			"trace..dot",
			".",
			"trace with space",
			"trace\r\ninjected",
			"tr_ok\r\n",
			"\vtr_ok",
			"\ftr_ok",
		}
		for _, bad := range badIDs {
			r := gin.New()
			r.Use(TraceMiddleware())
			r.GET("/ping", func(c *gin.Context) {
				p, _ := PrincipalFromContext(c.Request.Context())
				c.JSON(http.StatusOK, gin.H{"trace_id": p.TraceID})
			})

			req := httptest.NewRequest(http.MethodGet, "/ping", nil)
			req.Header.Set(HeaderTraceID, bad)
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("bad=%q status=%d, want 200", bad, rec.Code)
			}
			got := rec.Header().Get(HeaderTraceID)
			if got == bad || !strings.HasPrefix(got, "tr_") || len(got) <= 3 {
				t.Fatalf("bad=%q regenerated trace_id=%q, want fresh tr_*", bad, got)
			}
		}
	})

	t.Run("principal and trace helpers fallback behavior", func(t *testing.T) {
		if _, ok := PrincipalFromContext(context.Background()); ok {
			t.Fatal("expected empty context to have no Principal")
		}
		if got := TraceIDFromContext(context.Background(), nil); got != "" {
			t.Fatalf("TraceIDFromContext(empty, nil)=%q, want empty", got)
		}
		headers := make(http.Header)
		headers.Set(HeaderTraceID, "tr_from_header")
		ctxNoTrace := WithPrincipal(context.Background(), Principal{AppID: "app_1"})
		if got := TraceIDFromContext(ctxNoTrace, headers); got != "tr_from_header" {
			t.Fatalf("TraceIDFromContext fallback=%q, want tr_from_header", got)
		}
		ctxWithTrace := WithPrincipal(context.Background(), Principal{AppID: "app_1", TraceID: "tr_from_ctx"})
		if got := TraceIDFromContext(ctxWithTrace, headers); got != "tr_from_ctx" {
			t.Fatalf("TraceIDFromContext ctx priority=%q, want tr_from_ctx", got)
		}
	})
}

func TestHashAppToken(t *testing.T) {
	// SHA-256("hello") 已知标准十六进制摘要
	const want = "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
	if got := HashAppToken("hello"); got != want {
		t.Fatalf("HashAppToken(\"hello\") = %q, want %q", got, want)
	}
}

type authErrorBody struct {
	Error struct {
		Code    string `json:"code"`
		Message string `json:"message"`
		TraceID string `json:"trace_id"`
	} `json:"error"`
}

func decodeAuthError(t *testing.T, rec *httptest.ResponseRecorder) authErrorBody {
	t.Helper()
	var body authErrorBody
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode error json failed: %v, raw=%s", err, rec.Body.String())
	}
	return body
}

func TestAdminMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)

	newRouter := func(secret string) *gin.Engine {
		r := gin.New()
		r.Use(TraceMiddleware())
		r.GET("/admin/v1/apps", AdminMiddleware(secret), func(c *gin.Context) {
			c.JSON(http.StatusOK, gin.H{"ok": true})
		})
		return r
	}

	t.Run("allows matching admin token", func(t *testing.T) {
		r := newRouter("super-secret-admin")
		req := httptest.NewRequest(http.MethodGet, "/admin/v1/apps", nil)
		req.Header.Set(HeaderAdminToken, "super-secret-admin")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d, want 200, body=%s", rec.Code, rec.Body.String())
		}
	})

	t.Run("rejects missing, mismatched, or whitespace-padded tokens", func(t *testing.T) {
		r := newRouter("super-secret-admin")
		for _, tok := range []string{"", "wrong", "super-secret-admi", " super-secret-admin "} {
			req := httptest.NewRequest(http.MethodGet, "/admin/v1/apps", nil)
			req.Header.Set(HeaderTraceID, "tr_admin_bad")
			if tok != "" {
				req.Header.Set(HeaderAdminToken, tok)
			}
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("tok=%q status=%d, want 401", tok, rec.Code)
			}
			body := decodeAuthError(t, rec)
			if body.Error.Code != "unauthorized" || body.Error.TraceID != "tr_admin_bad" {
				t.Fatalf("tok=%q unexpected body=%+v", tok, body)
			}
		}
	})

	t.Run("empty configured admin token fails closed", func(t *testing.T) {
		for _, cfgToken := range []string{"", "   "} {
			r := newRouter(cfgToken)
			req := httptest.NewRequest(http.MethodGet, "/admin/v1/apps", nil)
			if cfgToken != "" {
				req.Header.Set(HeaderAdminToken, cfgToken)
			}
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("cfgToken=%q status=%d, want 401", cfgToken, rec.Code)
			}
		}
	})
}

func TestAppMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)

	activeToken := "magent_app_active_v1"
	rotatedToken := "magent_app_active_v2"
	disabledToken := "magent_app_disabled"

	tokens := map[string]AppRecord{
		HashAppToken(activeToken):   {AppID: "after-sales", Active: true},
		HashAppToken(disabledToken): {AppID: "legacy-app", Active: false},
	}
	var lookupErr error
	lookup := func(_ context.Context, tokenHash string) (AppRecord, bool, error) {
		if lookupErr != nil {
			return AppRecord{}, false, lookupErr
		}
		rec, ok := tokens[tokenHash]
		return rec, ok, nil
	}

	newRouter := func(fn AppLookupFunc) *gin.Engine {
		r := gin.New()
		r.Use(TraceMiddleware())
		r.GET("/v1/agents", AppMiddleware(fn, false), func(c *gin.Context) {
			p, ok := PrincipalFromContext(c.Request.Context())
			c.JSON(http.StatusOK, gin.H{"ok": ok, "app_id": p.AppID, "user_id": p.UserID, "trace_id": p.TraceID})
		})
		r.POST("/v1/runs", AppMiddleware(fn, true), func(c *gin.Context) {
			p, ok := PrincipalFromContext(c.Request.Context())
			c.JSON(http.StatusOK, gin.H{"ok": ok, "app_id": p.AppID, "user_id": p.UserID, "trace_id": p.TraceID})
		})
		return r
	}

	t.Run("active app with user id injects principal and preserves trace id", func(t *testing.T) {
		r := newRouter(lookup)
		req := httptest.NewRequest(http.MethodPost, "/v1/runs", nil)
		req.Header.Set(HeaderAuthorization, "Bearer "+activeToken)
		req.Header.Set(HeaderUserID, "user_1001")
		req.Header.Set(HeaderTraceID, "tr_run_1")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d, want 200, body=%s", rec.Code, rec.Body.String())
		}
		var body struct {
			OK      bool   `json:"ok"`
			AppID   string `json:"app_id"`
			UserID  string `json:"user_id"`
			TraceID string `json:"trace_id"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if !body.OK || body.AppID != "after-sales" || body.UserID != "user_1001" || body.TraceID != "tr_run_1" {
			t.Fatalf("unexpected principal: %+v", body)
		}
	})

	t.Run("read-only endpoint exempts and ignores X-User-Id", func(t *testing.T) {
		r := newRouter(lookup)
		req := httptest.NewRequest(http.MethodGet, "/v1/agents", nil)
		req.Header.Set(HeaderAuthorization, "Bearer "+activeToken)
		req.Header.Set(HeaderUserID, "../should-be-ignored")
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%d, want 200, body=%s", rec.Code, rec.Body.String())
		}
		var body struct {
			AppID  string `json:"app_id"`
			UserID string `json:"user_id"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		if body.AppID != "after-sales" || body.UserID != "" {
			t.Fatalf("expected empty UserID on exempt route, got %+v", body)
		}
	})

	t.Run("disabled app returns 403 forbidden", func(t *testing.T) {
		r := newRouter(lookup)
		req := httptest.NewRequest(http.MethodGet, "/v1/agents", nil)
		req.Header.Set(HeaderAuthorization, "Bearer "+disabledToken)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("status=%d, want 403", rec.Code)
		}
		body := decodeAuthError(t, rec)
		if body.Error.Code != "forbidden" {
			t.Fatalf("code=%q, want forbidden", body.Error.Code)
		}
	})

	t.Run("rotated token invalidates old token immediately", func(t *testing.T) {
		r := newRouter(lookup)
		delete(tokens, HashAppToken(activeToken))
		tokens[HashAppToken(rotatedToken)] = AppRecord{AppID: "after-sales", Active: true}
		defer func() {
			delete(tokens, HashAppToken(rotatedToken))
			tokens[HashAppToken(activeToken)] = AppRecord{AppID: "after-sales", Active: true}
		}()

		oldReq := httptest.NewRequest(http.MethodGet, "/v1/agents", nil)
		oldReq.Header.Set(HeaderAuthorization, "Bearer "+activeToken)
		oldRec := httptest.NewRecorder()
		r.ServeHTTP(oldRec, oldReq)
		if oldRec.Code != http.StatusUnauthorized {
			t.Fatalf("old token status=%d, want 401", oldRec.Code)
		}

		newReq := httptest.NewRequest(http.MethodGet, "/v1/agents", nil)
		newReq.Header.Set(HeaderAuthorization, "Bearer "+rotatedToken)
		newRec := httptest.NewRecorder()
		r.ServeHTTP(newRec, newReq)
		if newRec.Code != http.StatusOK {
			t.Fatalf("rotated token status=%d, want 200", newRec.Code)
		}
	})

	t.Run("invalid bearer header or nil lookup returns 401", func(t *testing.T) {
		r := newRouter(lookup)
		for _, hdr := range []string{"", "Basic abc", "Bearer", "Bearer ", "Bearer a b", "bearer " + activeToken} {
			req := httptest.NewRequest(http.MethodGet, "/v1/agents", nil)
			if hdr != "" {
				req.Header.Set(HeaderAuthorization, hdr)
			}
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("hdr=%q status=%d, want 401", hdr, rec.Code)
			}
		}

		nilRouter := newRouter(nil)
		req := httptest.NewRequest(http.MethodGet, "/v1/agents", nil)
		req.Header.Set(HeaderAuthorization, "Bearer "+activeToken)
		rec := httptest.NewRecorder()
		nilRouter.ServeHTTP(rec, req)
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("nil lookup status=%d, want 401", rec.Code)
		}
	})

	t.Run("storage error returns sanitized 500", func(t *testing.T) {
		lookupErr = errors.New("mysql://root:secret@10.0.0.9/magent connection refused")
		defer func() { lookupErr = nil }()

		r := newRouter(lookup)
		req := httptest.NewRequest(http.MethodGet, "/v1/agents", nil)
		req.Header.Set(HeaderAuthorization, "Bearer "+activeToken)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if rec.Code != http.StatusInternalServerError {
			t.Fatalf("status=%d, want 500", rec.Code)
		}
		body := decodeAuthError(t, rec)
		if body.Error.Code != "internal_error" || strings.Contains(body.Error.Message, "secret") {
			t.Fatalf("unexpected or unsanitized 500 body: %+v", body)
		}
	})

	t.Run("missing X-User-Id returns 401 and malformed X-User-Id returns 400", func(t *testing.T) {
		r := newRouter(lookup)
		for _, missing := range []string{"", "   "} {
			req := httptest.NewRequest(http.MethodPost, "/v1/runs", nil)
			req.Header.Set(HeaderAuthorization, "Bearer "+activeToken)
			if missing != "" {
				req.Header.Set(HeaderUserID, missing)
			}
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("missing=%q status=%d, want 401", missing, rec.Code)
			}
			if code := decodeAuthError(t, rec).Error.Code; code != "unauthorized" {
				t.Fatalf("missing=%q code=%q, want unauthorized", missing, code)
			}
		}

		badUsers := []string{
			strings.Repeat("u", 129),
			"user/1",
			`user\1`,
			"a..b",
			".",
			" user_1",
			"user 1",
			"user\x001",
		}
		for _, bad := range badUsers {
			req := httptest.NewRequest(http.MethodPost, "/v1/runs", nil)
			req.Header.Set(HeaderAuthorization, "Bearer "+activeToken)
			req.Header.Set(HeaderUserID, bad)
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != http.StatusBadRequest {
				t.Fatalf("bad=%q status=%d, want 400", bad, rec.Code)
			}
			if code := decodeAuthError(t, rec).Error.Code; code != "invalid_argument" {
				t.Fatalf("bad=%q code=%q, want invalid_argument", bad, code)
			}
		}
	})
}

func TestProtectedHTTPClientFailClosed(t *testing.T) {
	client, err := NewProtectedHTTPClient(config.SSRFConfig{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Get("http://127.0.0.1:8080/healthz"); !errors.Is(err, ErrInvalidEndpointURL) {
		t.Fatalf("expected empty-allowlist protected client to fail closed with ErrInvalidEndpointURL, got %v", err)
	}
}
