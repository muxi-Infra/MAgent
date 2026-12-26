package auth

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/config"
)

func TestTraceMiddlewareAndProtectedClientFailClosed(t *testing.T) {
	gin.SetMode(gin.TestMode)

	r := gin.New()
	r.Use(TraceMiddleware())
	r.GET("/admin", AdminMiddleware("secret"))

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin", nil))
	if rec.Code != http.StatusNotImplemented {
		t.Fatalf("status=%d, want 501", rec.Code)
	}
	var body struct {
		Error struct {
			Code    string `json:"code"`
			TraceID string `json:"trace_id"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Error.TraceID == "" || rec.Header().Get(HeaderTraceID) != body.Error.TraceID {
		t.Fatalf("expected trace_id in header and body, got header=%q body=%+v", rec.Header().Get(HeaderTraceID), body)
	}

	client, err := NewProtectedHTTPClient(config.SSRFConfig{}, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Get("http://127.0.0.1:8080/healthz"); !errors.Is(err, ErrNotImplemented) {
		t.Fatalf("expected stub protected client to fail closed with ErrNotImplemented, got %v", err)
	}
}
