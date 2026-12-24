// Command server 启动 MAgent 多业务线 Agent 中台 HTTP/SSE 服务。
package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/httpapi"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/service"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

func main() {
	cfgPath := flag.String("config", "", "path to server YAML config file")
	flag.Parse()

	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg := config.Default()
	if *cfgPath != "" {
		loaded, err := config.Load(*cfgPath)
		if err != nil {
			logger.Error("load config failed", "error", err)
			os.Exit(1)
		}
		cfg = loaded
	}

	rootCtx, cancelRoot := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancelRoot()

	var reg *registry.AppRegistry
	svc := service.NewSessionService(rootCtx, nil, func(appID string) (*runtime.Runtime, error) {
		return reg.GetRuntime(appID)
	})
	reg = registry.NewAppRegistry(cfg, nil, svc.PromptHandler())

	srv := &http.Server{
		Addr:    cfg.Server.Addr,
		Handler: httpapi.NewHandler(svc),
	}

	go func() {
		logger.Info("magent server listening", "addr", cfg.Server.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("server exited unexpectedly", "error", err)
			os.Exit(1)
		}
	}()

	<-rootCtx.Done()
	shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), cfg.Server.ShutdownTimeout)
	defer cancelShutdown()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http server shutdown failed", "error", err)
	}
	reg.CloseAll(shutdownCtx)
}
