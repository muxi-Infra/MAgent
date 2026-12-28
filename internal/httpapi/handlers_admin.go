package httpapi

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/registry"
)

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
