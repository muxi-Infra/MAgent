package httpapi

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/registry"
)

type itemsResponse[T any] struct {
	Items []T `json:"items"`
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
