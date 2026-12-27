package httpapi

import (
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/storage"
)

type listConfigsResponse struct {
	ActiveConfigID *int64                     `json:"active_config_id"`
	Items          []storage.AppConfigSummary `json:"items"`
	Total          int                        `json:"total"`
}

type itemsResponse[T any] struct {
	Items []T `json:"items"`
}

// validateConfigRequest 使用指针字段区分“未传”与“显式传空串”，严格执行 config_id / config_yaml 二选一互斥。
type validateConfigRequest struct {
	ConfigID   *int64  `json:"config_id,omitempty"`
	ConfigYAML *string `json:"config_yaml,omitempty"`
}

func (s *server) handleListConfigs(c *gin.Context) {
	p, ok := s.requireAppControl(c)
	if !ok {
		return
	}
	page, pageSize, ok := parsePagination(c)
	if !ok {
		return
	}
	items, activeID, total, err := s.deps.Control.ListConfigs(c.Request.Context(), p.AppID, page, pageSize)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, listConfigsResponse{
		ActiveConfigID: activeID,
		Items:          nonNilSlice(items),
		Total:          total,
	})
}

func (s *server) handleCreateConfig(c *gin.Context) {
	p, ok := s.requireAppControl(c)
	if !ok {
		return
	}
	var in registry.CreateConfigInput
	if !s.decodeJSONBody(c, &in) {
		return
	}
	res, err := s.deps.Control.CreateConfig(c.Request.Context(), p.AppID, in)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	res.Agents = nonNilSlice(res.Agents)
	res.Tools = nonNilSlice(res.Tools)
	c.JSON(http.StatusCreated, res)
}

func (s *server) handleActivateConfig(c *gin.Context) {
	p, ok := s.requireAppControl(c)
	if !ok {
		return
	}
	configID, ok := parsePositiveInt64Param(c, "id")
	if !ok {
		return
	}
	res, err := s.deps.Control.ActivateConfig(c.Request.Context(), p.AppID, configID)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	res.Agents = nonNilSlice(res.Agents)
	res.Tools = nonNilSlice(res.Tools)
	c.JSON(http.StatusOK, res)
}

func (s *server) handleValidateConfig(c *gin.Context) {
	p, ok := s.requireAppControl(c)
	if !ok {
		return
	}
	var req validateConfigRequest
	if !s.decodeJSONBody(c, &req) {
		return
	}
	hasID := req.ConfigID != nil
	hasYAML := req.ConfigYAML != nil
	if hasID == hasYAML {
		writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "exactly one of config_id or config_yaml is required")
		return
	}
	in := registry.ValidateConfigInput{ConfigID: req.ConfigID}
	if hasID {
		if *req.ConfigID <= 0 {
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "config_id must be a positive integer")
			return
		}
	} else {
		if strings.TrimSpace(*req.ConfigYAML) == "" {
			writeErrorJSON(c, http.StatusBadRequest, errCodeInvalidArgument, "config_yaml must not be empty")
			return
		}
		in.ConfigYAML = *req.ConfigYAML
	}

	res, err := s.deps.Control.ValidateConfig(c.Request.Context(), p.AppID, in)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	res.Agents = nonNilSlice(res.Agents)
	res.Tools = nonNilSlice(res.Tools)
	res.Errors = nonNilSlice(res.Errors)
	c.JSON(http.StatusOK, res)
}

func (s *server) handleRuntimeStatus(c *gin.Context) {
	p, ok := s.requireAppControl(c)
	if !ok {
		return
	}
	res, err := s.deps.Control.RuntimeStatus(c.Request.Context(), p.AppID)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	res.MCPServers = nonNilSlice(res.MCPServers)
	c.JSON(http.StatusOK, res)
}

func (s *server) handleListAgents(c *gin.Context) {
	p, ok := s.requireAppControl(c)
	if !ok {
		return
	}
	items, err := s.deps.Control.ListAgents(c.Request.Context(), p.AppID)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	normalized := make([]registry.AgentSummary, len(items))
	for i, item := range items {
		item.Tools = nonNilSlice(item.Tools)
		item.Skills = nonNilSlice(item.Skills)
		normalized[i] = item
	}
	c.JSON(http.StatusOK, itemsResponse[registry.AgentSummary]{Items: normalized})
}

func (s *server) handleListSkills(c *gin.Context) {
	p, ok := s.requireAppControl(c)
	if !ok {
		return
	}
	items, err := s.deps.Control.ListSkills(c.Request.Context(), p.AppID)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, itemsResponse[registry.SkillSummary]{Items: nonNilSlice(items)})
}

func (s *server) handleListTools(c *gin.Context) {
	p, ok := s.requireAppControl(c)
	if !ok {
		return
	}
	items, err := s.deps.Control.ListTools(c.Request.Context(), p.AppID)
	if err != nil {
		s.writeDomainError(c, err)
		return
	}
	c.JSON(http.StatusOK, itemsResponse[registry.ToolSummary]{Items: nonNilSlice(items)})
}
