package httpapi

import (
	"context"
	"errors"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/registry"
)

type mcpRefresher interface {
	RefreshMCPServers(ctx context.Context, appID string) (registry.MCPRefreshResult, error)
}

func (s *server) handleSyncModels(c *gin.Context) {
	if !s.requireControl(c) {
		return
	}
	res, err := s.deps.Control.SyncModels(c.Request.Context())
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	if res.Providers == nil {
		res.Providers = map[string]registry.ProviderModelSyncStats{}
	}
	c.JSON(http.StatusOK, res)
}

func (s *server) handleRefreshMCP(c *gin.Context) {
	if !s.requireControl(c) {
		return
	}
	refresher, ok := s.deps.Control.(mcpRefresher)
	if !ok {
		writeErrorJSON(c, http.StatusNotImplemented, errCodeNotImplemented, "mcp refresh is not supported")
		return
	}
	var req struct {
		AppID string `json:"app_id"`
	}
	if err := c.ShouldBindJSON(&req); err != nil && !errors.Is(err, io.EOF) {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "invalid json request body")
		return
	}
	res, err := refresher.RefreshMCPServers(c.Request.Context(), req.AppID)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	if res.RefreshedApps == nil {
		res.RefreshedApps = []string{}
	}
	c.JSON(http.StatusOK, res)
}
