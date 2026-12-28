// Command server 启动 MAgent 多业务线 Agent 中台 HTTP/SSE 服务。
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/httpapi"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/sandbox"
	"github.com/muxi-Infra/MAgent/internal/service"
	"github.com/muxi-Infra/MAgent/internal/storage"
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
	if err := cfg.Validate(); err != nil {
		logger.Error("validate config failed", "error", err)
		os.Exit(1)
	}

	effectiveSSRF := cfg.EffectiveSSRF()
	validator, err := auth.NewEndpointValidator(effectiveSSRF)
	if err != nil {
		logger.Error("init endpoint validator failed", "error", err)
		os.Exit(1)
	}
	// 出站 SSRF 防护客户端仅用于外部大模型网关与业务 MCP；内部 ShellBerth 使用独立内网客户端。
	// timeout 设为 0 以免切断大模型长 SSE 流，单次请求超时交由上层 context 与 MCP ToolTimeout 控制。
	protectedClient, err := auth.NewProtectedHTTPClient(effectiveSSRF, 0)
	if err != nil {
		logger.Error("init protected http client failed", "error", err)
		os.Exit(1)
	}

	var st storage.PlatformStore
	var sessionStores storage.SessionStoreProvider
	var offload storage.OffloadService

	sandboxClient := &http.Client{Timeout: cfg.ShellBerth.Timeout}
	wsProvider, err := sandbox.NewShellBerthProvider(cfg.ShellBerth, st, sandboxClient)
	if err != nil {
		logger.Error("init sandbox provider failed", "error", err)
		os.Exit(1)
	}

	rootCtx, cancelRoot := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancelRoot()

	if st != nil {
		if _, err := st.ConvergeStaleRuns(rootCtx, "server restarted", time.Now()); err != nil {
			logger.Error("converge stale runs failed", "error", err)
			os.Exit(1)
		}
	}

	var reg *registry.AppRegistry
	svc := service.NewSessionService(service.ServiceDependencies{
		RootCtx:      rootCtx,
		Config:       cfg,
		Store:        st,
		SessionStore: sessionStores,
		Offload:      offload,
		GetRuntime: func(appID string) (*runtime.Runtime, error) {
			return reg.GetRuntime(appID)
		},
		AcquireRuntime: func(appID string) (*runtime.Runtime, func(), error) {
			return reg.AcquireRuntime(appID)
		},
		CheckAgentReady: func(ctx context.Context, appID, agentID string) error {
			return translateRegistryReadyErr(reg.CheckAgentReady(ctx, appID, agentID))
		},
	})
	reg = registry.NewAppRegistry(registry.RegistryDependencies{
		Config:            cfg,
		Store:             st,
		PromptHandler:     svc.PromptHandler(),
		EndpointValidator: validator,
		HTTPClient:        protectedClient,
		WorkspaceProvider: wsProvider,
		Offload:           offload,
	})
	if err := reg.Start(rootCtx); err != nil {
		logger.Error("start app registry failed", "error", err)
		os.Exit(1)
	}

	srv := &http.Server{
		Addr: cfg.Server.Addr,
		Handler: httpapi.NewHandler(httpapi.Dependencies{
			Control:              reg,
			Sessions:             svc,
			AdminToken:           cfg.Server.AdminToken,
			AppLookup:            reg.LookupAppByTokenHash,
			SSEHeartbeatInterval: cfg.Limits.SSEHeartbeatInterval,
		}),
	}

	listenErr := make(chan error, 1)
	go func() {
		logger.Info("magent server listening", "addr", cfg.Server.Addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			listenErr <- err
		}
		close(listenErr)
	}()

	exitCode := 0
	select {
	case <-rootCtx.Done():
	case err, ok := <-listenErr:
		if ok && err != nil {
			logger.Error("server exited unexpectedly", "error", err)
			exitCode = 1
		}
	}

	// Drain 与资源关闭使用独立超时预算，避免 Drain 用尽总超时后导致 Shutdown / Close 收到过期 context。
	drainBudget := cfg.Server.ShutdownTimeout - 5*time.Second
	if drainBudget < time.Second {
		drainBudget = time.Second
	}
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), drainBudget)
	defer cancelDrain()
	if err := svc.Drain(drainCtx); err != nil {
		logger.Error("session service drain failed", "error", err)
	}

	closeCtx, cancelClose := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelClose()
	if err := srv.Shutdown(closeCtx); err != nil {
		logger.Error("http server shutdown failed", "error", err)
	}
	reg.CloseAll(closeCtx)
	if st != nil {
		if err := st.Close(); err != nil {
			logger.Error("platform store close failed", "error", err)
		}
	}
	if exitCode != 0 {
		os.Exit(exitCode)
	}
}

func translateRegistryReadyErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, registry.ErrProfileUnavailable):
		return fmt.Errorf("%w: %v", service.ErrProfileUnavailable, err)
	case errors.Is(err, registry.ErrMCPUnavailable):
		return fmt.Errorf("%w: %v", service.ErrMCPUnavailable, err)
	case errors.Is(err, registry.ErrForbidden):
		return fmt.Errorf("%w: %v", service.ErrForbidden, err)
	case errors.Is(err, registry.ErrNotFound):
		return fmt.Errorf("%w: %v", service.ErrNotFound, err)
	default:
		return err
	}
}
