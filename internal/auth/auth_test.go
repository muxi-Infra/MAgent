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

func TestProtectedHTTPClientFailClosed(t *testing.T) {
	client, err := NewProtectedHTTPClient(config.SSRFConfig{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Get("http://127.0.0.1:8080/healthz"); !errors.Is(err, ErrNotImplemented) {
		t.Fatalf("expected stub protected client to fail closed with ErrNotImplemented, got %v", err)
	}
}
