package httpapi

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/service"
)

const (
	HeaderSessionID   = "X-Session-Id"
	HeaderRunID       = "X-Run-Id"
	HeaderLastEventID = "Last-Event-ID"
)

var (
	sseEventSanitizer    = strings.NewReplacer("\r", "", "\n", "")
	sseFallbackSanitizer = strings.NewReplacer("\r", " ", "\n", " ")
)

func (s *server) handleStartRun(c *gin.Context) {
	if !s.requireSessions(c) {
		return
	}
	p, ok := requirePrincipal(c, true)
	if !ok {
		return
	}
	var req service.StartRunRequest
	if !s.decodeJSONBody(c, &req) {
		return
	}
	stream, err := s.deps.Sessions.StartRun(c.Request.Context(), p.AppID, p.UserID, req)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	s.serveSSE(c, stream, true)
}

func (s *server) handleStartSessionRun(c *gin.Context) {
	p, sessionID, ok := s.requireUserSession(c)
	if !ok {
		return
	}
	var req inputRequest
	if !s.decodeJSONBody(c, &req) {
		return
	}
	if req.Input == nil {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "input is required")
		return
	}
	stream, err := s.deps.Sessions.StartSessionRun(c.Request.Context(), p.AppID, p.UserID, sessionID, *req.Input)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	s.serveSSE(c, stream, false)
}

func (s *server) handleSubscribeEvents(c *gin.Context) {
	p, sessionID, ok := s.requireUserSession(c)
	if !ok {
		return
	}
	runID, _, valid := singleQueryParam(c, "run_id")
	if !valid {
		return
	}
	afterEventID, ok := parseEventCursor(c)
	if !ok {
		return
	}
	stream, err := s.deps.Sessions.SubscribeEvents(c.Request.Context(), p.AppID, p.UserID, sessionID, strings.TrimSpace(runID), afterEventID)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	s.serveSSE(c, stream, false)
}

// parseEventCursor 按契约严格解析游标：查询参数 after_event_id 优先，未传时回退请求头 Last-Event-ID。
func parseEventCursor(c *gin.Context) (int64, bool) {
	if raw, present, valid := singleQueryParam(c, "after_event_id"); !valid {
		return 0, false
	} else if present {
		v, err := parseNonNegativeInt64(raw)
		if err != nil {
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "after_event_id must be a non-negative integer")
			return 0, false
		}
		return v, true
	}

	rawHeader := strings.TrimSpace(c.GetHeader(HeaderLastEventID))
	if rawHeader == "" {
		return 0, true
	}
	v, err := parseNonNegativeInt64(rawHeader)
	if err != nil {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "Last-Event-ID must be a non-negative integer")
		return 0, false
	}
	return v, true
}

func parseNonNegativeInt64(raw string) (int64, error) {
	if raw == "" {
		return 0, fmt.Errorf("empty integer")
	}
	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("negative or invalid integer")
	}
	return v, nil
}

func (s *server) serveSSE(c *gin.Context, stream *service.RunStream, includeSessionHeader bool) {
	if stream == nil {
		s.logger().ErrorContext(c.Request.Context(), "httpapi: session runner returned nil stream",
			"trace_id", auth.TraceIDFromContext(c.Request.Context(), c.Writer.Header()),
			"method", c.Request.Method,
			"path", c.Request.URL.Path,
		)
		writeErrorJSON(c, http.StatusInternalServerError, errCodeInternalError, "internal server error")
		return
	}
	defer stream.Close()

	if includeSessionHeader && stream.SessionID != "" {
		c.Header(HeaderSessionID, stream.SessionID)
	}
	if stream.RunID != "" {
		c.Header(HeaderRunID, stream.RunID)
	}
	c.Header("Content-Type", "text/event-stream; charset=utf-8")
	c.Header("Cache-Control", "no-cache")
	c.Header("X-Accel-Buffering", "no")
	c.Status(http.StatusOK)
	c.Writer.WriteHeaderNow()
	c.Writer.Flush()

	heartbeat := s.deps.SSEHeartbeatInterval
	timer := time.NewTimer(heartbeat)
	defer timer.Stop()

	ctx := c.Request.Context()
	for {
		select {
		case <-ctx.Done():
			return
		case frame, ok := <-stream.Events:
			if !ok {
				return
			}
			if err := writeSSEFrame(c.Writer, frame); err != nil {
				return
			}
			c.Writer.Flush()
			resetTimer(timer, heartbeat)
		case <-timer.C:
			if _, err := c.Writer.WriteString(": ping\n\n"); err != nil {
				return
			}
			c.Writer.Flush()
			timer.Reset(heartbeat)
		}
	}
}

func resetTimer(t *time.Timer, d time.Duration) {
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	t.Reset(d)
}

func writeSSEFrame(w gin.ResponseWriter, frame service.StreamFrame) error {
	// 去除事件名中的换行防止帧注入，并将 data 压缩为单行紧凑 JSON 保障 SSE 帧边界完整。
	eventName := sseEventSanitizer.Replace(frame.Event)
	data := compactJSONLine(frame.Data)
	_, err := fmt.Fprintf(w, "id: %d\nevent: %s\ndata: %s\n\n", frame.ID, eventName, data)
	return err
}

func compactJSONLine(raw json.RawMessage) string {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return "{}"
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, trimmed); err == nil {
		return buf.String()
	}
	// 非 JSON 兜底移除换行，防止破坏 SSE 单行 data 协议。
	return sseFallbackSanitizer.Replace(string(trimmed))
}
