package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/httpapi"
	"github.com/muxi-Infra/MAgent/internal/registry"
	"github.com/muxi-Infra/MAgent/internal/sandbox"
	"github.com/muxi-Infra/MAgent/internal/service"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/internal/telemetry"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	mysqlstore "github.com/muxi-Infra/MAgent/pkg/session/store/mysql"
)

const (
	defaultReadHeaderTimeout      = 10 * time.Second
	defaultIdleTimeout            = 60 * time.Second
	defaultHTTPShutdownTimeout    = 5 * time.Second
	defaultRegistryCloseTimeout   = 5 * time.Second
	defaultSandboxCleanupInterval = time.Hour
	defaultSandboxCleanupTimeout  = time.Minute
	defaultStartupProbeTimeout    = 10 * time.Second
)

// dependencyPinger 抽象支持启动期连通性探活的外部依赖（如 OSS OffloadRepo、ShellBerthProvider）。
type dependencyPinger interface {
	Ping(ctx context.Context) error
}

// staleAccountCleaner 抽象沉睡沙箱账号回收能力（*sandbox.ShellBerthProvider 与测试替身共用）。
type staleAccountCleaner interface {
	CleanupStaleAccounts(ctx context.Context, inactiveBefore time.Time) (int, error)
}

// controlBundle 允许测试替换默认 AppRegistry 控制面与 Runtime 解析器。
type controlBundle struct {
	Control         httpapi.ControlPlane
	AppLookup       auth.AppLookupFunc
	GetRuntime      service.RuntimeProvider
	AcquireRuntime  service.RuntimeLeaseProvider
	CheckAgentReady service.AgentReadyChecker
	GetApp          service.AppProvider
	Start           func(ctx context.Context) error
	CloseAll        func(ctx context.Context)
}

// serverDeps 汇聚 runServer 的可注入依赖（生产环境留空字段均由默认装配填充）。
type serverDeps struct {
	Logger              *slog.Logger
	AutoMigrate         bool
	Listener            net.Listener
	OnReady             func(addr string)
	OnNacosClose        func()
	CleanupInterval     time.Duration
	HTTPShutdownTimeout time.Duration
	Now                 func() time.Time

	Store             storage.PlatformStore
	SessionStore      storage.SessionStoreProvider
	Offload           storage.OffloadService
	ConfigClient      registry.ConfigClient
	SkillClient       registry.SkillRegistryClient
	MCPClient         registry.MCPRegistryClient
	WorkspaceProvider runtime.WorkspaceProvider
	SandboxCleaner    staleAccountCleaner
	MigrateFn         func(ctx context.Context) error
	BuildControl      func(ctx context.Context, cfg config.Config, st storage.PlatformStore) (*controlBundle, error)
}

// runServer 执行完整的强校验、依赖装配、冷启收敛、HTTP/SSE 服务与优雅停机闭环。
func runServer(sigCtx context.Context, cfg config.Config, deps serverDeps) error {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	nowFn := deps.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	if err := cfg.ValidateForServe(); err != nil {
		return fmt.Errorf("validate config: %w", err)
	}
	shutdownTelemetry, err := telemetry.Init(sigCtx, cfg.Telemetry, logger)
	if err != nil {
		return fmt.Errorf("init telemetry: %w", err)
	}
	defer func() {
		flushCtx, cancelFlush := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelFlush()
		_ = shutdownTelemetry(flushCtx)
	}()
	if _, err := config.LoadModelCatalog(cfg.ModelsFile); err != nil {
		return fmt.Errorf("load model catalog: %w", err)
	}

	effectiveSSRF := cfg.EffectiveSSRF()
	validator, err := auth.NewEndpointValidator(effectiveSSRF)
	if err != nil {
		return fmt.Errorf("init endpoint validator: %w", err)
	}
	// 出站 SSRF 防护客户端仅用于外部大模型网关与业务 MCP；内部 ShellBerth 使用独立内网客户端。
	// timeout 设为 0 以免切断大模型长 SSE 流，单次请求超时交由上层 context 与 MCP ToolTimeout 控制。
	protectedClient, err := auth.NewProtectedHTTPClient(effectiveSSRF, 0)
	if err != nil {
		return fmt.Errorf("init protected http client: %w", err)
	}
	defer protectedClient.CloseIdleConnections()

	st, sessionStores, migrateFn, err := resolveStorage(sigCtx, cfg, deps)
	if err != nil {
		return err
	}
	// 统一经 defer 兜底关闭存储，保证任何启动早退分支均不泄漏连接池，且严格晚于 Registry.CloseAll。
	defer func() {
		if st != nil {
			if closeErr := st.Close(); closeErr != nil {
				logger.Error("platform store close failed", "error", closeErr)
			}
		}
	}()

	if deps.AutoMigrate {
		if migrateFn == nil {
			return errors.New("auto-migrate requested without a MySQL database handle")
		}
		if err := migrateFn(sigCtx); err != nil {
			return fmt.Errorf("auto-migrate schema: %w", err)
		}
	}

	offload, err := resolveOffload(cfg, deps)
	if err != nil {
		return err
	}
	cfgClient, skillClient, mcpClient, rawCloseNacos, err := resolveNacos(cfg, deps)
	if err != nil {
		return err
	}
	// 用 sync.Once 包装关闭回调并立即 defer，保证所有早退路径释放 Nacos gRPC 客户端；
	// 正常停机时在 closeControlPlane 之后显式调用，确保晚于 Registry.CloseAll 且早于 Store.Close。
	var closeNacosOnce sync.Once
	closeNacos := func() {
		if rawCloseNacos != nil {
			closeNacosOnce.Do(func() {
				rawCloseNacos()
				if deps.OnNacosClose != nil {
					deps.OnNacosClose()
				}
			})
		}
	}
	defer closeNacos()

	wsProvider, cleaner, err := resolveSandbox(cfg, st, deps, logger)
	if err != nil {
		return err
	}
	if err := checkStartupDependencies(sigCtx, offload, wsProvider, logger); err != nil {
		return err
	}

	if converged, err := st.ConvergeStaleRuns(sigCtx, "server restarted", nowFn().UTC()); err != nil {
		return fmt.Errorf("converge stale runs: %w", err)
	} else if converged > 0 {
		logger.Info("converged stale runs from previous instance", "count", converged)
	}

	// 拆分信号上下文（sigCtx）与后台 Run 根上下文（runRootCtx）：
	// 收到 SIGINT/SIGTERM 时不立即取消 runRootCtx，确保 svc.Drain 的 shutdownTimeout-5s 宽限窗口真实生效。
	runRootCtx, cancelRunRoot := context.WithCancel(context.Background())
	defer cancelRunRoot()

	ctrl, err := buildControlBundle(sigCtx, cfg, st, validator, protectedClient, wsProvider, offload, cfgClient, skillClient, mcpClient, deps)
	if err != nil {
		return err
	}

	getRuntime := ctrl.GetRuntime
	if getRuntime == nil {
		getRuntime = func(string) (*runtime.Runtime, error) {
			return nil, registry.ErrNotReady
		}
	}
	acquireRuntime := ctrl.AcquireRuntime
	if acquireRuntime == nil {
		acquireRuntime = func(appID string) (*runtime.Runtime, func(), error) {
			rt, err := getRuntime(appID)
			return rt, func() {}, err
		}
	}
	getApp := ctrl.GetApp
	if getApp == nil {
		declaredApps := service.BuildDeclaredAppIndex(cfg.Apps)
		getApp = func(appID string) (storage.App, bool) {
			app, ok := declaredApps[appID]
			return app, ok
		}
	}

	svc := service.NewSessionService(service.ServiceDependencies{
		RootCtx:        runRootCtx,
		Config:         cfg,
		Store:          st,
		SessionStore:   sessionStores,
		Offload:        offload,
		GetRuntime:     getRuntime,
		AcquireRuntime: acquireRuntime,
		CheckAgentReady: func(ctx context.Context, appID, agentID string) error {
			if ctrl.CheckAgentReady == nil {
				return registry.ErrNotReady
			}
			return translateRegistryReadyErr(ctrl.CheckAgentReady(ctx, appID, agentID))
		},
		GetApp: getApp,
	})

	if ctrl.Start != nil {
		if err := ctrl.Start(sigCtx); err != nil {
			closeControlPlane(ctrl)
			return fmt.Errorf("start app registry: %w", err)
		}
	}

	ln := deps.Listener
	if ln == nil {
		var listenErr error
		ln, listenErr = net.Listen("tcp", cfg.Server.Addr)
		if listenErr != nil {
			closeControlPlane(ctrl)
			return fmt.Errorf("listen %s: %w", cfg.Server.Addr, listenErr)
		}
	}

	// 禁止配置 WriteTimeout，避免在长 SSE 流输出期间截断响应连接。
	srv := &http.Server{
		Addr: cfg.Server.Addr,
		Handler: httpapi.NewHandler(httpapi.Dependencies{
			Control:              ctrl.Control,
			Sessions:             svc,
			AdminToken:           cfg.Server.AdminToken,
			AppLookup:            ctrl.AppLookup,
			SSEHeartbeatInterval: cfg.Limits.SSEHeartbeatInterval,
			Logger:               logger,
		}),
		ReadHeaderTimeout: defaultReadHeaderTimeout,
		IdleTimeout:       defaultIdleTimeout,
	}

	var bgWG sync.WaitGroup
	bgCtx, cancelBG := context.WithCancel(sigCtx)
	if cleaner != nil {
		interval := deps.CleanupInterval
		if interval <= 0 {
			interval = defaultSandboxCleanupInterval
		}
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			runSandboxCleanupLoop(bgCtx, cleaner, cfg.Sandbox.ShellBerth.IdleAccountDays, interval, nowFn, logger)
		}()
	}

	serveErrCh := make(chan error, 1)
	go func() {
		logger.Info("magent server listening", "addr", ln.Addr().String())
		if deps.OnReady != nil {
			deps.OnReady(ln.Addr().String())
		}
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serveErrCh <- err
		}
		close(serveErrCh)
	}()

	var runErr error
	select {
	case <-sigCtx.Done():
	case err, ok := <-serveErrCh:
		if ok && err != nil {
			runErr = fmt.Errorf("http server serve: %w", err)
		}
	}

	shutdownServer(cfg.Server.ShutdownTimeout, deps.HTTPShutdownTimeout, cancelBG, cancelRunRoot, svc, srv, &bgWG, ctrl, closeNacos, logger)
	return runErr
}

func buildControlBundle(
	ctx context.Context,
	cfg config.Config,
	st storage.PlatformStore,
	validator *auth.EndpointValidator,
	protectedClient *http.Client,
	wsProvider runtime.WorkspaceProvider,
	offload storage.OffloadService,
	cfgClient registry.ConfigClient,
	skillClient registry.SkillRegistryClient,
	mcpClient registry.MCPRegistryClient,
	deps serverDeps,
) (*controlBundle, error) {
	if deps.BuildControl != nil {
		ctrl, err := deps.BuildControl(ctx, cfg, st)
		if err != nil {
			return nil, fmt.Errorf("build control plane: %w", err)
		}
		return ctrl, nil
	}
	reg := registry.NewAppRegistry(registry.RegistryDependencies{
		Config:            cfg,
		Store:             st,
		EndpointValidator: validator,
		HTTPClient:        protectedClient,
		WorkspaceProvider: wsProvider,
		Offload:           offload,
		ConfigClient:      cfgClient,
		SkillClient:       skillClient,
		MCPClient:         mcpClient,
	})
	return &controlBundle{
		Control:         reg,
		AppLookup:       reg.LookupAppByTokenHash,
		GetRuntime:      reg.GetRuntime,
		AcquireRuntime:  reg.AcquireRuntime,
		CheckAgentReady: reg.CheckAgentReady,
		GetApp:          reg.GetApp,
		Start:           reg.Start,
		CloseAll:        reg.CloseAll,
	}, nil
}

// translateRegistryReadyErr 将 registry 层的就绪校验哨兵错误转换为 service 层契约错误。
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

// shutdownServer 按契约顺序执行停机链：停后台巡检 -> Drain 在途 Run -> 关 HTTP（超时强关）-> 等后台协程 -> 独立预算关 Registry -> 关 Nacos。
func shutdownServer(
	shutdownTimeout time.Duration,
	httpShutdownTimeout time.Duration,
	cancelBG context.CancelFunc,
	cancelRunRoot context.CancelFunc,
	svc *service.SessionService,
	srv *http.Server,
	bgWG *sync.WaitGroup,
	ctrl *controlBundle,
	closeNacos func(),
	logger *slog.Logger,
) {
	cancelBG()

	// Drain、HTTP Shutdown 与 Registry CloseAll 各自使用独立超时预算，避免前序阶段耗尽超时导致后续步骤收到已过期 context。
	drainBudget := shutdownTimeout - defaultHTTPShutdownTimeout
	if drainBudget < time.Second {
		drainBudget = time.Second
	}
	drainCtx, cancelDrain := context.WithTimeout(context.Background(), drainBudget)
	defer cancelDrain()
	if err := svc.Drain(drainCtx); err != nil {
		logger.Error("session service drain failed", "error", err)
	}
	cancelRunRoot()

	if httpShutdownTimeout <= 0 {
		httpShutdownTimeout = defaultHTTPShutdownTimeout
	}
	httpCtx, cancelHTTP := context.WithTimeout(context.Background(), httpShutdownTimeout)
	defer cancelHTTP()
	if err := srv.Shutdown(httpCtx); err != nil {
		logger.Error("http server shutdown failed, forcing close", "error", err)
		_ = srv.Close()
	}

	// 等待后台沙箱清理协程彻底退出后再以独立超时预算关闭 Registry 与 Nacos 客户端（存储关闭由 runServer defer 兜底）。
	bgWG.Wait()
	closeControlPlane(ctrl)
	if closeNacos != nil {
		closeNacos()
	}
}

func closeControlPlane(ctrl *controlBundle) {
	if ctrl == nil || ctrl.CloseAll == nil {
		return
	}
	regCtx, cancelReg := context.WithTimeout(context.Background(), defaultRegistryCloseTimeout)
	defer cancelReg()
	ctrl.CloseAll(regCtx)
}

func resolveStorage(ctx context.Context, cfg config.Config, deps serverDeps) (storage.PlatformStore, storage.SessionStoreProvider, func(context.Context) error, error) {
	if deps.Store != nil {
		if deps.SessionStore == nil {
			return nil, nil, nil, errors.New("custom Store requires custom SessionStore in serverDeps")
		}
		return deps.Store, deps.SessionStore, deps.MigrateFn, nil
	}

	activeVer, keys, err := cfg.Server.ResolveMasterKeys()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("resolve master keys: %w", err)
	}
	cipher, err := storage.NewKeyringCipher(activeVer, keys)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("init keyring cipher: %w", err)
	}
	mysqlPlatform, err := storage.OpenMySQLPlatformStore(ctx, cfg.MySQL.DSN, cipher)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("open mysql platform store: %w", err)
	}
	sessionStores := deps.SessionStore
	if sessionStores == nil {
		sessionStores, err = storage.NewSessionStoreProvider(mysqlPlatform.DB())
		if err != nil {
			_ = mysqlPlatform.Close()
			return nil, nil, nil, fmt.Errorf("init session store provider: %w", err)
		}
	}
	migrateFn := deps.MigrateFn
	if migrateFn == nil {
		migrateFn = func(mctx context.Context) error {
			if err := mysqlstore.EnsureSchema(mctx, mysqlPlatform.DB()); err != nil {
				return fmt.Errorf("ensure session store schema: %w", err)
			}
			if err := storage.EnsureSchema(mctx, mysqlPlatform.DB()); err != nil {
				return fmt.Errorf("ensure platform schema: %w", err)
			}
			return nil
		}
	}
	return mysqlPlatform, sessionStores, migrateFn, nil
}

func resolveOffload(cfg config.Config, deps serverDeps) (storage.OffloadService, error) {
	if deps.Offload != nil {
		return deps.Offload, nil
	}
	if strings.TrimSpace(cfg.OSS.Endpoint) != "" {
		// 传 nil 使用独立标准客户端，严禁传入 SSRF protectedClient（受控基础设施网段默认在黑名单内）。
		offload, err := storage.NewOSSOffloadRepo(cfg.OSS, nil)
		if err != nil {
			return nil, fmt.Errorf("init oss offload repo: %w", err)
		}
		return offload, nil
	}
	return nil, nil
}

func resolveNacos(cfg config.Config, deps serverDeps) (registry.ConfigClient, registry.SkillRegistryClient, registry.MCPRegistryClient, func(), error) {
	if deps.ConfigClient != nil || deps.SkillClient != nil || deps.MCPClient != nil {
		return deps.ConfigClient, deps.SkillClient, deps.MCPClient, nil, nil
	}
	if strings.TrimSpace(cfg.Nacos.ServerAddr) != "" {
		cfgClient, err := registry.NewNacosConfigClient(cfg.Nacos)
		if err != nil {
			return nil, nil, nil, nil, fmt.Errorf("init nacos config client: %w", err)
		}
		skillClient, err := registry.NewNacos3xSkillClient(cfg.Nacos, nil)
		if err != nil {
			cfgClient.Close()
			return nil, nil, nil, nil, fmt.Errorf("init nacos skill client: %w", err)
		}
		mcpClient, err := registry.NewNacos3xMCPClient(cfg.Nacos, nil)
		if err != nil {
			cfgClient.Close()
			return nil, nil, nil, nil, fmt.Errorf("init nacos mcp client: %w", err)
		}
		return cfgClient, skillClient, mcpClient, cfgClient.Close, nil
	}
	return nil, nil, nil, nil, nil
}

func resolveSandbox(cfg config.Config, st storage.PlatformStore, deps serverDeps, logger *slog.Logger) (runtime.WorkspaceProvider, staleAccountCleaner, error) {
	if deps.WorkspaceProvider != nil || deps.SandboxCleaner != nil {
		return deps.WorkspaceProvider, deps.SandboxCleaner, nil
	}
	if logger == nil {
		logger = slog.Default()
	}
	switch cfg.Sandbox.Provider {
	case config.SandboxProviderNone:
		return nil, nil, nil
	case config.SandboxProviderLocal:
		wsProvider, err := sandbox.NewLocalWorkspaceProvider(cfg.Sandbox.Local)
		if err != nil {
			return nil, nil, fmt.Errorf("init local sandbox provider: %w", err)
		}
		logger.Warn(
			"local sandbox enabled without container isolation; intended for development and testing only",
			"root_dir", wsProvider.RootDir(),
		)
		return wsProvider, nil, nil
	case config.SandboxProviderShellBerth:
		// 传 nil 交由 NewShellBerthProvider 构造带余量的独立内网 HTTP 客户端（高于 30s 命令上限），避免截断 ShellBerth 结构化超时响应。
		overrides := make(map[string]sandbox.AppOverride)
		for _, app := range cfg.Apps {
			sbID := strings.TrimSpace(app.SandboxAppID)
			sbKey := strings.TrimSpace(app.SandboxAppKey)
			if sbID != "" || sbKey != "" {
				overrides[strings.TrimSpace(app.AppID)] = sandbox.AppOverride{
					SandboxAppID:  sbID,
					SandboxAppKey: sbKey,
				}
			}
		}
		wsProvider, err := sandbox.NewShellBerthProvider(
			cfg.Sandbox.ShellBerth,
			st,
			nil,
			sandbox.WithAppOverrides(overrides),
			sandbox.WithLogger(logger),
		)
		if err != nil {
			return nil, nil, fmt.Errorf("init sandbox provider: %w", err)
		}
		return wsProvider, wsProvider, nil
	default:
		return nil, nil, fmt.Errorf("unsupported sandbox provider %q", cfg.Sandbox.Provider)
	}
}

// checkStartupDependencies 在服务监听前对已启用且支持探活的外部依赖（OSS、ShellBerth）执行 fail-fast 连通性校验。
func checkStartupDependencies(ctx context.Context, offload storage.OffloadService, wsProvider runtime.WorkspaceProvider, logger *slog.Logger) error {
	if logger == nil {
		logger = slog.Default()
	}
	probe := func(name string, target any) error {
		pinger, ok := target.(dependencyPinger)
		if !ok || pinger == nil {
			return nil
		}
		probeCtx, cancel := context.WithTimeout(ctx, defaultStartupProbeTimeout)
		defer cancel()
		if err := pinger.Ping(probeCtx); err != nil {
			return fmt.Errorf("startup dependency check (%s): %w", name, err)
		}
		logger.Info("startup dependency check passed", "dependency", name)
		return nil
	}
	if err := probe("oss", offload); err != nil {
		return err
	}
	if err := probe("shellberth", wsProvider); err != nil {
		return err
	}
	return nil
}

func runSandboxCleanupLoop(ctx context.Context, cleaner staleAccountCleaner, idleDays int, interval time.Duration, nowFn func() time.Time, logger *slog.Logger) {
	if idleDays <= 0 || interval <= 0 {
		return
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			tickCtx, cancel := context.WithTimeout(ctx, defaultSandboxCleanupTimeout)
			inactiveBefore := nowFn().UTC().AddDate(0, 0, -idleDays)
			removed, err := cleaner.CleanupStaleAccounts(tickCtx, inactiveBefore)
			cancel()
			if err != nil {
				if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
					return
				}
				logger.Warn("cleanup stale sandbox accounts failed", "error", err)
				continue
			}
			if removed > 0 {
				logger.Info("cleaned up stale sandbox accounts", "removed", removed)
			}
		}
	}
}
