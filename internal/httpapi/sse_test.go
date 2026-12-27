package httpapi

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/service"
)

func TestSSEStartRunAndStartSessionRun(t *testing.T) {
	var closedStartRun atomic.Bool
	var closedSessionRun atomic.Bool

	sess := &mockSessions{
		startRunFn: func(_ context.Context, _, _ string, req service.StartRunRequest) (*service.RunStream, error) {
			if req.AgentID != "after-sales" || !req.Ephemeral {
				t.Fatalf("unexpected StartRunRequest: %+v", req)
			}
			ch := make(chan service.StreamFrame, 2)
			// 刻意传入含换行的格式化 JSON，验证 writeSSEFrame 会压缩成单行。
			ch <- service.StreamFrame{
				ID:    1,
				Event: "message_delta",
				Data:  json.RawMessage("{\n  \"delta\": \"hi\"\n}"),
			}
			ch <- service.StreamFrame{
				ID:    2,
				Event: "run_settled",
				Data:  json.RawMessage(`{"status":"settled"}`),
			}
			close(ch)
			return service.NewRunStream("sess_abc", "run_xyz", ch, func() { closedStartRun.Store(true) }), nil
		},
		startSessionRunFn: func(_ context.Context, _, _, sessionID string, input service.UserInput) (*service.RunStream, error) {
			if sessionID != "sess_1" || input.Text != "next turn" {
				t.Fatalf("unexpected StartSessionRun args: %s %+v", sessionID, input)
			}
			ch := make(chan service.StreamFrame, 1)
			ch <- service.StreamFrame{ID: 1, Event: "run_settled", Data: json.RawMessage(`{"status":"settled"}`)}
			close(ch)
			return service.NewRunStream(sessionID, "run_2", ch, func() { closedSessionRun.Store(true) }), nil
		},
	}
	h := newTestHandler(&mockControl{}, sess)

	// POST /v1/runs 必返 X-Session-Id、X-Run-Id、X-Trace-Id 及标准 SSE 头
	rec := doJSONReq(h, http.MethodPost, "/v1/runs", `{"agent_id":"after-sales","ephemeral":true,"input":{"text":"hello"}}`, userHeaders())
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /v1/runs status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get(HeaderSessionID) != "sess_abc" || rec.Header().Get(HeaderRunID) != "run_xyz" || rec.Header().Get(auth.HeaderTraceID) == "" {
		t.Fatalf("missing required SSE headers: %+v", rec.Header())
	}
	if ct := rec.Header().Get("Content-Type"); ct != "text/event-stream; charset=utf-8" {
		t.Fatalf("Content-Type=%q", ct)
	}
	if rec.Header().Get("Cache-Control") != "no-cache" || rec.Header().Get("X-Accel-Buffering") != "no" {
		t.Fatalf("unexpected cache/buffering headers: %+v", rec.Header())
	}
	wantBody := "id: 1\nevent: message_delta\ndata: {\"delta\":\"hi\"}\n\nid: 2\nevent: run_settled\ndata: {\"status\":\"settled\"}\n\n"
	if rec.Body.String() != wantBody {
		t.Fatalf("SSE body mismatch:\ngot:\n%q\nwant:\n%q", rec.Body.String(), wantBody)
	}
	if !closedStartRun.Load() {
		t.Fatalf("expected RunStream.Close() to be called")
	}

	// POST /v1/sessions/:id/runs 必返 X-Run-Id、X-Trace-Id
	rec = doJSONReq(h, http.MethodPost, "/v1/sessions/sess_1/runs", `{"input":{"text":"next turn"}}`, userHeaders())
	if rec.Code != http.StatusOK || rec.Header().Get(HeaderRunID) != "run_2" || rec.Header().Get(auth.HeaderTraceID) == "" {
		t.Fatalf("POST /v1/sessions/:id/runs status=%d headers=%+v", rec.Code, rec.Header())
	}
	if !closedSessionRun.Load() {
		t.Fatalf("expected session run stream closed")
	}
}

func TestSSESubscribeCursorAndErrors(t *testing.T) {
	var gotRunID string
	var gotAfter int64
	var subscribeErr error

	sess := &mockSessions{
		subscribeEventsFn: func(_ context.Context, _, _, sessionID, runID string, after int64) (*service.RunStream, error) {
			gotRunID = runID
			gotAfter = after
			if subscribeErr != nil {
				return nil, subscribeErr
			}
			ch := make(chan service.StreamFrame, 1)
			ch <- service.StreamFrame{ID: after + 1, Event: "run_settled", Data: json.RawMessage(`{"status":"settled"}`)}
			close(ch)
			return service.NewRunStream(sessionID, "run_active", ch, nil), nil
		},
	}
	h := newTestHandler(&mockControl{}, sess)

	// after_event_id 优先于 Last-Event-ID
	headers := userHeaders()
	headers[HeaderLastEventID] = "5"
	rec := doJSONReq(h, http.MethodGet, "/v1/sessions/sess_1/events?run_id=run_active&after_event_id=12", "", headers)
	if rec.Code != http.StatusOK || gotRunID != "run_active" || gotAfter != 12 {
		t.Fatalf("status=%d runID=%q after=%d", rec.Code, gotRunID, gotAfter)
	}
	if rec.Header().Get(HeaderRunID) != "run_active" {
		t.Fatalf("expected X-Run-Id on /events response, got %q", rec.Header().Get(HeaderRunID))
	}

	// 未传 after_event_id 时回退 Last-Event-ID
	rec = doJSONReq(h, http.MethodGet, "/v1/sessions/sess_1/events", "", headers)
	if rec.Code != http.StatusOK || gotAfter != 5 {
		t.Fatalf("fallback header status=%d after=%d", rec.Code, gotAfter)
	}

	// 非法游标全部返回 400 invalid_argument
	for _, bad := range []struct {
		path    string
		lastEvt string
	}{
		{path: "/v1/sessions/sess_1/events?after_event_id="},
		{path: "/v1/sessions/sess_1/events?after_event_id=-1"},
		{path: "/v1/sessions/sess_1/events?after_event_id=abc"},
		{path: "/v1/sessions/sess_1/events?after_event_id=1&after_event_id=2"},
		{path: "/v1/sessions/sess_1/events", lastEvt: "-5"},
		{path: "/v1/sessions/sess_1/events", lastEvt: "not-an-int"},
	} {
		hdr := userHeaders()
		if bad.lastEvt != "" {
			hdr[HeaderLastEventID] = bad.lastEvt
		}
		rec = doJSONReq(h, http.MethodGet, bad.path, "", hdr)
		if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusBadRequest || code != "invalid_argument" {
			t.Fatalf("path=%s Last-Event-ID=%q => status=%d code=%q", bad.path, bad.lastEvt, rec.Code, code)
		}
	}

	// 410 cursor_expired 保持 application/json 错误体而非 text/event-stream
	subscribeErr = service.ErrCursorExpired
	rec = doJSONReq(h, http.MethodGet, "/v1/sessions/sess_1/events?after_event_id=1", "", userHeaders())
	if code, _ := decodeErrorCode(t, rec); rec.Code != http.StatusGone || code != "cursor_expired" {
		t.Fatalf("410 cursor_expired => status=%d code=%q", rec.Code, code)
	}
	if strings.Contains(rec.Header().Get("Content-Type"), "text/event-stream") {
		t.Fatalf("pre-stream error must not set text/event-stream")
	}
}

func TestSSEHeartbeatAndClientDisconnect(t *testing.T) {
	closedCh := make(chan struct{})
	frameCh := make(chan service.StreamFrame, 1)

	sess := &mockSessions{
		subscribeEventsFn: func(_ context.Context, _, _, sessionID, _ string, _ int64) (*service.RunStream, error) {
			return service.NewRunStream(sessionID, "run_hb", frameCh, func() {
				close(closedCh)
			}), nil
		},
	}
	h := newTestHandler(&mockControl{}, sess, func(d *Dependencies) {
		d.SSEHeartbeatInterval = 30 * time.Millisecond
	})

	ts := httptest.NewServer(h)
	defer ts.Close()

	reqCtx, cancelReq := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, ts.URL+"/v1/sessions/sess_1/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range userHeaders() {
		req.Header.Set(k, v)
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}

	// 等待收到至少一帧 ": ping" 心跳注释，验证立即 Flush 与空闲保活生效。
	reader := bufio.NewReader(resp.Body)
	line, err := reader.ReadString('\n')
	if err != nil {
		t.Fatalf("read heartbeat failed: %v", err)
	}
	if line != ": ping\n" {
		t.Fatalf("expected heartbeat ': ping\\n', got %q", line)
	}

	// 主动断开客户端连接，服务端应立即退出并触发 stream.Close()。
	cancelReq()
	_ = resp.Body.Close()

	select {
	case <-closedCh:
	case <-time.After(2 * time.Second):
		t.Fatal("expected stream.Close() after client disconnect")
	}
}
