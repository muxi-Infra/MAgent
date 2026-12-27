// Command server 启动 MAgent 多业务线 Agent 中台 HTTP/SSE 服务。
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/gin-gonic/gin"

	"github.com/muxi-Infra/MAgent/internal/config"
)

func main() {
	cfgPath := flag.String("config", "", "path to server YAML config file")
	autoMigrate := flag.Bool("auto-migrate", false, "automatically run MySQL schema migrations on startup")
	flag.Parse()

	gin.SetMode(gin.ReleaseMode)
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	cfg := config.Default()
	if *cfgPath != "" {
		loaded, err := config.Load(*cfgPath)
		if err != nil {
			logger.Error("load config failed", "error", err)
			os.Exit(1)
		}
		cfg = loaded
	}

	sigCtx, stopSig := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stopSig()

	if err := runServer(sigCtx, cfg, serverDeps{
		Logger:      logger,
		AutoMigrate: *autoMigrate,
	}); err != nil {
		logger.Error("server exited with error", "error", err)
		os.Exit(1)
	}
}
