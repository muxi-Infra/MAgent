package httpapi

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/storage"
)

type listAppsResponse struct {
	Items []storage.AppView `json:"items"`
	Total int               `json:"total"`
}

func (s *server) handleCreateApp(c *gin.Context) {
	if !s.requireControl(c) {
		return
	}
	var in registry.CreateAppInput
	if !s.decodeJSONBody(c, &in) {
		return
	}
	res, err := s.deps.Control.CreateApp(c.Request.Context(), in)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusCreated, res)
}

func (s *server) handleListApps(c *gin.Context) {
	if !s.requireControl(c) {
		return
	}
	page, pageSize, ok := parsePagination(c)
	if !ok {
		return
	}
	var statusFilter *storage.AppStatus
	if raw, present, valid := singleQueryParam(c, "status"); !valid {
		return
	} else if present {
		st := storage.AppStatus(raw)
		if st != storage.AppStatusActive && st != storage.AppStatusDisabled {
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "status must be active or disabled")
			return
		}
		statusFilter = &st
	}

	items, total, err := s.deps.Control.ListApps(c.Request.Context(), storage.AppFilter{
		Status:   statusFilter,
		Page:     page,
		PageSize: pageSize,
	})
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, listAppsResponse{
		Items: normalizeAppViews(items),
		Total: total,
	})
}

func (s *server) handlePatchApp(c *gin.Context) {
	if !s.requireControl(c) {
		return
	}
	appID := strings.TrimSpace(c.Param("app_id"))
	if appID == "" {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "app_id is required")
		return
	}
	var in registry.PatchAppInput
	if !s.decodeJSONBody(c, &in) {
		return
	}
	view, err := s.deps.Control.PatchApp(c.Request.Context(), appID, in)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, normalizeAppView(view))
}

func (s *server) handleRotateAppToken(c *gin.Context) {
	if !s.requireControl(c) {
		return
	}
	appID := strings.TrimSpace(c.Param("app_id"))
	if appID == "" {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "app_id is required")
		return
	}
	res, err := s.deps.Control.RotateAppToken(c.Request.Context(), appID)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, res)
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

func normalizeAppViews(items []storage.AppView) []storage.AppView {
	if len(items) == 0 {
		return []storage.AppView{}
	}
	out := make([]storage.AppView, len(items))
	for i, item := range items {
		out[i] = normalizeAppView(item)
	}
	return out
}

func normalizeAppView(v storage.AppView) storage.AppView {
	v.AllowedModels = nonNilSlice(v.AllowedModels)
	v.AllowedNacosGroups = nonNilSlice(v.AllowedNacosGroups)
	if v.ProviderConfigs == nil {
		v.ProviderConfigs = map[string]storage.ProviderCredentialView{}
	}
	if v.MCPConfigs == nil {
		v.MCPConfigs = map[string]storage.MCPCredentialView{}
	}
	return v
}
