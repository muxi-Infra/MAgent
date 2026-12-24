// Package httpapi 基于 Gin 提供 MAgent Agent 中台的 REST 与 SSE HTTP 路由层。
package httpapi

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/service"
)

// NewHandler 构建基于 Gin 的中台 HTTP 路由处理器骨架。
func NewHandler(svc *service.SessionService) http.Handler {
	r := gin.New()
	r.Use(gin.Recovery())

	r.GET("/healthz", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	r.GET("/readyz", func(c *gin.Context) {
		if svc != nil {
			if err := svc.Ready(c.Request.Context()); err != nil {
				c.JSON(http.StatusServiceUnavailable, gin.H{"status": "unavailable", "error": err.Error()})
				return
			}
		}
		c.JSON(http.StatusOK, gin.H{"status": "ok"})
	})
	return r
}
