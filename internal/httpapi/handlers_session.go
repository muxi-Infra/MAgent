package httpapi

import (
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/service"
	"github.com/muxi-Infra/MAgent/internal/storage"
)

type createSessionRequest struct {
	AgentID string `json:"agent_id"`
	Title   string `json:"title,omitempty"`
}

// createSessionResponse 严格对齐 server-api.md 5.4（不包含 updated_at）。
type createSessionResponse struct {
	SessionID string                `json:"session_id"`
	AgentID   string                `json:"agent_id"`
	Title     string                `json:"title"`
	Status    storage.SessionStatus `json:"status"`
	CreatedAt time.Time             `json:"created_at"`
}

type listSessionsResponse struct {
	Items []storage.SessionView `json:"items"`
	Total int                   `json:"total"`
}

// archiveSessionResponse 严格对齐 server-api.md 5.8 裁剪为 {"session_id", "status"}。
type archiveSessionResponse struct {
	SessionID string                `json:"session_id"`
	Status    storage.SessionStatus `json:"status"`
}

type inputRequest struct {
	Input *service.UserInput `json:"input"`
}

type approvalRequest struct {
	Allow  *bool  `json:"allow"`
	Reason string `json:"reason,omitempty"`
}

func (s *server) handleCreateSession(c *gin.Context) {
	if !s.requireSessions(c) {
		return
	}
	p, ok := requirePrincipal(c, true)
	if !ok {
		return
	}
	var req createSessionRequest
	if !s.decodeJSONBody(c, &req) {
		return
	}
	view, err := s.deps.Sessions.CreateSession(c.Request.Context(), p.AppID, p.UserID, req.AgentID, req.Title)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusCreated, createSessionResponse{
		SessionID: view.SessionID,
		AgentID:   view.AgentID,
		Title:     view.Title,
		Status:    view.Status,
		CreatedAt: view.CreatedAt,
	})
}

func (s *server) handleListSessions(c *gin.Context) {
	if !s.requireSessions(c) {
		return
	}
	p, ok := requirePrincipal(c, true)
	if !ok {
		return
	}
	page, pageSize, ok := parsePagination(c)
	if !ok {
		return
	}
	status := storage.SessionStatusActive
	if raw, present, valid := singleQueryParam(c, "status"); !valid {
		return
	} else if present {
		st := storage.SessionStatus(raw)
		if st != storage.SessionStatusActive && st != storage.SessionStatusArchived {
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "status must be active or archived")
			return
		}
		status = st
	}

	items, total, err := s.deps.Sessions.ListSessions(c.Request.Context(), p.AppID, p.UserID, status, page, pageSize)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, listSessionsResponse{
		Items: nonNilSlice(items),
		Total: total,
	})
}

func (s *server) handleGetSession(c *gin.Context) {
	p, sessionID, ok := s.requireUserSession(c)
	if !ok {
		return
	}
	snap, err := s.deps.Sessions.GetSessionSnapshot(c.Request.Context(), p.AppID, p.UserID, sessionID)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	snap.Tools = nonNilSlice(snap.Tools)
	snap.PendingToolCalls = nonNilSlice(snap.PendingToolCalls)
	snap.PendingApprovals = nonNilSlice(snap.PendingApprovals)
	c.JSON(http.StatusOK, snap)
}

func (s *server) handleListMessages(c *gin.Context) {
	p, sessionID, ok := s.requireUserSession(c)
	if !ok {
		return
	}

	beforeID, _, valid := singleQueryParam(c, "before_id")
	if !valid {
		return
	}
	limit := defaultMessageLimit
	if raw, present, valid := singleQueryParam(c, "limit"); !valid {
		return
	} else if present {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 1 || v > maxMessageLimit {
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, fmt.Sprintf("limit must be an integer in 1..%d", maxMessageLimit))
			return
		}
		limit = v
	}

	page, err := s.deps.Sessions.ListMessages(c.Request.Context(), p.AppID, p.UserID, sessionID, beforeID, limit)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	page.Messages = nonNilSlice(page.Messages)
	c.JSON(http.StatusOK, page)
}

func (s *server) handleArchiveSession(c *gin.Context) {
	p, sessionID, ok := s.requireUserSession(c)
	if !ok {
		return
	}
	view, err := s.deps.Sessions.ArchiveSession(c.Request.Context(), p.AppID, p.UserID, sessionID)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, archiveSessionResponse{
		SessionID: view.SessionID,
		Status:    view.Status,
	})
}

func (s *server) handleSteer(c *gin.Context) {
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
	res, err := s.deps.Sessions.Steer(c.Request.Context(), p.AppID, p.UserID, sessionID, *req.Input)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, res)
}

func (s *server) handleAbort(c *gin.Context) {
	p, sessionID, ok := s.requireUserSession(c)
	if !ok {
		return
	}
	res, err := s.deps.Sessions.Abort(c.Request.Context(), p.AppID, p.UserID, sessionID)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, res)
}

func (s *server) handleSubmitApproval(c *gin.Context) {
	p, sessionID, ok := s.requireUserSession(c)
	if !ok {
		return
	}
	runID := strings.TrimSpace(c.Param("run_id"))
	toolCallID := strings.TrimSpace(c.Param("tool_call_id"))
	if runID == "" || toolCallID == "" {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "run_id and tool_call_id are required")
		return
	}
	var req approvalRequest
	if !s.decodeJSONBody(c, &req) {
		return
	}
	// 强校验 allow 必填，禁止 Go bool 零值静默按 false 拒绝高风险审批。
	if req.Allow == nil {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "allow is required")
		return
	}
	res, err := s.deps.Sessions.SubmitApproval(c.Request.Context(), p.AppID, p.UserID, sessionID, runID, toolCallID, service.ApprovalInput{
		Allow:  *req.Allow,
		Reason: req.Reason,
	})
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, res)
}
