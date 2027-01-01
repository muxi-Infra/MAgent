// Package registry 统一收口业务线档案管理、配置热更新、Skill TTL 缓存、冷启动容灾与 per-app Runtime 隔离池。
// 所有修改 app 凭据、配置与激活态的入口集中在本模块，保证校验、SSRF 防护、加密落库与锁内原子切换的一致性。
package registry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/runtime/tools"
)

var (
	ErrNotImplemented     = errors.New("registry: not implemented")
	ErrInvalidArgument    = errors.New("registry: invalid argument")
	ErrNotFound           = errors.New("registry: not found")
	ErrForbidden          = errors.New("registry: forbidden")
	ErrConfigValidation   = errors.New("registry: config validation failed")
	ErrInvalidEndpointURL = errors.New("registry: invalid endpoint url")
	ErrProfileUnavailable = errors.New("registry: agent profile unavailable")
	ErrMCPUnavailable     = errors.New("registry: mcp unavailable")
	ErrNotReady           = errors.New("registry: not ready")
	ErrModelSyncFailed    = errors.New("registry: model sync failed")
)

const (
	configSourceLive = "live"
	configSourceNone = "none"

	capabilityScopePublic    = "public"
	capabilityScopePrivate   = "private"
	capabilitySourcePlatform = "platform"
	capabilitySourceNacos    = "nacos"
	capabilitySourceBuiltin  = "builtin"
	capabilitySourceMCP      = "mcp"
	capabilitySourceSandbox  = "sandbox"
)

// ConfigClient 抽象对接 Nacos Config 中心的配置拉取与热推监听（生产 Nacos SDK 与测试 fake 共用）。
type ConfigClient interface {
	GetConfig(ctx context.Context, namespace, group, dataID string) (string, error)
	ListenConfig(ctx context.Context, namespace, group, dataID string, onChange func(content string)) error
	CancelListenConfig(ctx context.Context, namespace, group, dataID string) error
}

// SkillRegistryClient 抽象对接 Nacos 3.x Skill 仓库的外部客户端（生产 Nacos SDK 与测试 fake 共用）。
type SkillRegistryClient interface {
	ResolveVersion(ctx context.Context, namespace, group, skillName string) (versionHash string, err error)
	DownloadSkill(ctx context.Context, namespace, group, skillName, versionHash, destDir string) error
}

// RegistryDependencies 汇聚构造 AppRegistry 所需的外部注入依赖。
type RegistryDependencies struct {
	Config            config.Config
	Store             storage.PlatformStore
	EndpointValidator *auth.EndpointValidator
	HTTPClient        *http.Client
	WorkspaceProvider runtime.WorkspaceProvider
	Offload           storage.OffloadService
	PublicSkills      runtime.SkillRegistry
	PublicSkillMounts []runtime.WorkspaceMount
	PlatformTools     []agent.Tool
	ConfigClient      ConfigClient
	SkillClient       SkillRegistryClient
	MCPClient         MCPRegistryClient
	MCPHTTPClient     *http.Client
}

// MCPServerStatus 描述单个业务 MCP 服务的实时探针与熔断状态。
type MCPServerStatus struct {
	Name                string `json:"name"`
	Optional            bool   `json:"optional"`
	Ready               bool   `json:"ready"`
	ToolCount           int    `json:"tool_count"`
	CircuitState        string `json:"circuit_state"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
}

// MCPRefreshResult 描述 POST /admin/v1/mcp/refresh 的刷新结果摘要。
type MCPRefreshResult struct {
	RefreshedApps []string          `json:"refreshed_apps"`
	Errors        map[string]string `json:"errors,omitempty"`
}

// RuntimeStatus 描述业务当前配置的运行与降级健康状态。
type RuntimeStatus struct {
	Degraded        bool              `json:"degraded"`
	ConfigSource    string            `json:"config_source"`
	MCPServers      []MCPServerStatus `json:"mcp_servers"`
	LastReloadError string            `json:"last_reload_error"`
	PromptSyncError string            `json:"prompt_sync_error"`
	SchemaSyncError string            `json:"schema_sync_error"`
	SkillSyncError  string            `json:"skill_sync_error"`
}

// AgentSummary 描述 GET /v1/agents 的单个 Profile 能力摘要。
type AgentSummary struct {
	AgentID     string   `json:"agent_id"`
	Description string   `json:"description"`
	Provider    string   `json:"provider"`
	Model       string   `json:"model"`
	Sandbox     bool     `json:"sandbox"`
	Ready       bool     `json:"ready"`
	Tools       []string `json:"tools"`
	Skills      []string `json:"skills"`
}

// CapabilitySummary 描述 Skill 与 Tool 目录条目的公共结构（对齐 server-api.md 5.2/5.3）。
type CapabilitySummary struct {
	Name        string `json:"name"`
	Description string `json:"description"`
	Scope       string `json:"scope"`
	Source      string `json:"source"`
}

// SkillSummary 描述 GET /v1/skills 的技能目录条目。
type SkillSummary = CapabilitySummary

// ToolSummary 描述 GET /v1/tools 的工具目录条目。
type ToolSummary = CapabilitySummary

// AppRegistry 维护 app_id -> *runtime.Runtime 隔离池与全部配置/业务治理逻辑。
type AppRegistry struct {
	deps RegistryDependencies

	catalogMu    sync.RWMutex
	catalog      *config.ModelCatalog
	syncedModels map[string][]config.ModelDefinition
	syncMu       sync.Mutex

	skillCache   *skillCache
	ownsCacheDir bool
	cacheDir     string
	hub          *listenHub
	mcpValidator *auth.EndpointValidator
	mcpHTTP      *http.Client

	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup

	mu         sync.RWMutex
	started    bool
	closed     bool
	apps       map[string]*appSlot
	tokenIndex map[string]storage.App
	retired    map[*runtimeEntry]struct{}

	nowFn func() time.Time
}

// NewAppRegistry 创建多业务隔离注册池与控制面模块。
func NewAppRegistry(deps RegistryDependencies) *AppRegistry {
	deps.Config.ApplyDefaults()
	bgCtx, bgCancel := context.WithCancel(context.Background())

	cacheDir := strings.TrimSpace(deps.Config.Nacos.CacheDir)
	ownsCacheDir := false
	if cacheDir == "" {
		if tmp, err := os.MkdirTemp("", "magent-registry-cache-*"); err == nil {
			cacheDir, ownsCacheDir = tmp, true
		}
	}
	var (
		mcpValidator *auth.EndpointValidator
		mcpHTTP      = deps.MCPHTTPClient
	)
	if deps.EndpointValidator != nil {
		mcpValidator = deps.EndpointValidator.WithTrustedPrivateNetwork()
		if mcpHTTP == nil {
			// timeout 传 0 避免切断 mcp-sse 长连接，单次调用超时由 pkg/runtime/mcp 的 ToolTimeout 控制。
			mcpHTTP = mcpValidator.NewProtectedHTTPClient(0)
		}
	} else if mcpHTTP == nil {
		mcpHTTP = deps.HTTPClient
	}
	return &AppRegistry{
		deps:         deps,
		skillCache:   newSkillCache(cacheDir, deps.SkillClient),
		ownsCacheDir: ownsCacheDir,
		cacheDir:     cacheDir,
		hub:          newListenHub(deps.ConfigClient),
		mcpValidator: mcpValidator,
		mcpHTTP:      mcpHTTP,
		bgCtx:        bgCtx,
		bgCancel:     bgCancel,
		syncedModels: make(map[string][]config.ModelDefinition),
		apps:         make(map[string]*appSlot),
		tokenIndex:   make(map[string]storage.App),
		retired:      make(map[*runtimeEntry]struct{}),
		nowFn:        time.Now,
	}
}

func (r *AppRegistry) now() time.Time {
	if r.nowFn != nil {
		return r.nowFn()
	}
	return time.Now()
}

func (r *AppRegistry) isClosed() bool {
	r.mu.RLock()
	closed := r.closed
	r.mu.RUnlock()
	return closed
}

func (r *AppRegistry) ensureCatalog() (*config.ModelCatalog, error) {
	r.catalogMu.RLock()
	cat := r.catalog
	r.catalogMu.RUnlock()
	if cat != nil {
		return cat, nil
	}
	r.catalogMu.Lock()
	defer r.catalogMu.Unlock()
	if r.catalog != nil {
		return r.catalog, nil
	}
	loaded, err := config.LoadModelCatalog(r.deps.Config.ModelsFile)
	if err != nil {
		return nil, fmt.Errorf("registry: load model catalog: %w", err)
	}
	r.catalog = loaded
	return loaded, nil
}

// Start 从 server.yaml 的 apps 声明加载并编译所有业务 Runtime（支持 file / nacos 双模式）。
func (r *AppRegistry) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := r.ensureCatalog(); err != nil {
		return err
	}
	r.loadModelCatalogCache(ctx)
	r.coldSyncModels(ctx)
	for _, appCfg := range r.deps.Config.Apps {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := r.loadDeclaredApp(ctx, appCfg); err != nil {
			return err
		}
	}
	r.mu.Lock()
	r.started = true
	r.mu.Unlock()
	return nil
}

func (r *AppRegistry) loadDeclaredApp(ctx context.Context, appCfg config.DeclaredAppConfig) error {
	app, cfgRecord, err := buildDeclaredAppAndConfig(appCfg)
	if err != nil {
		return err
	}
	if err := validateMCPCredentials(app.MCPConfigs); err != nil {
		return fmt.Errorf("app %q: %w", app.AppID, err)
	}
	if err := validateAppPolicy(app.AppPolicy, true); err != nil {
		return fmt.Errorf("app %q: %w", app.AppID, err)
	}

	slot := r.getOrCreateSlot(app.AppID)
	slot.opMu.Lock()
	defer slot.opMu.Unlock()

	slot.stateMu.Lock()
	slot.app = app
	slot.cfg = cfgRecord
	slot.hasCfg = true
	slot.stateMu.Unlock()

	r.mu.Lock()
	r.tokenIndex[app.TokenHash] = app
	r.mu.Unlock()

	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		enforceAllowedModels: true,
		probeRequiredMCPs:    true,
		allowSkillFetch:      true,
		viewID:               slot.nextViewID(),
		configSource:         configSourceLive,
	})
	if err != nil {
		return fmt.Errorf("load app %q: %w", app.AppID, err)
	}
	_, err = r.commitBuiltRuntimeLocked(ctx, slot, app.AppID, built, commitOptions{
		syncListeners: true,
	})
	return err
}

// RuntimeStatus 查询当前业务运行态健康度与同步报错。
func (r *AppRegistry) RuntimeStatus(_ context.Context, appID string) (RuntimeStatus, error) {
	appID, err := requireAppID(appID)
	if err != nil {
		return RuntimeStatus{}, err
	}
	slot := r.getSlot(appID)
	if slot == nil {
		return RuntimeStatus{ConfigSource: configSourceNone, MCPServers: []MCPServerStatus{}}, nil
	}

	slot.stateMu.RLock()
	entry, syncErrs := slot.active, slot.syncErrors
	slot.stateMu.RUnlock()

	status := RuntimeStatus{
		ConfigSource:    configSourceNone,
		MCPServers:      []MCPServerStatus{},
		LastReloadError: syncErrs[watchKindMain],
		PromptSyncError: syncErrs[watchKindPrompt],
		SchemaSyncError: syncErrs[watchKindSchema],
		SkillSyncError:  syncErrs[watchKindSkill],
	}
	if entry == nil {
		status.Degraded = status.LastReloadError != ""
		return status, nil
	}

	rtStatus := entry.rt.Status()
	status.ConfigSource = entry.configSource
	status.MCPServers = make([]MCPServerStatus, 0, len(rtStatus.MCPServers))
	for _, srv := range rtStatus.MCPServers {
		opt := entry.mcpOptional[srv.Name]
		if !opt && !srv.Ready {
			status.Degraded = true
		}
		status.MCPServers = append(status.MCPServers, MCPServerStatus{
			Name:                srv.Name,
			Optional:            opt,
			Ready:               srv.Ready,
			ToolCount:           srv.ToolCount,
			CircuitState:        srv.CircuitState,
			ConsecutiveFailures: srv.ConsecutiveFailures,
		})
	}
	return status, nil
}

// RefreshMCPServers 立即从 Nacos MCP Registry 强制拉取并重建指定业务（或全部活跃业务）的 Runtime。
func (r *AppRegistry) RefreshMCPServers(ctx context.Context, appID string) (MCPRefreshResult, error) {
	if r.deps.MCPClient == nil {
		return MCPRefreshResult{}, fmt.Errorf("%w: nacos mcp registry client is not configured", ErrNotReady)
	}
	var targets []string
	if trimmed := strings.TrimSpace(appID); trimmed != "" {
		if r.getSlot(trimmed) == nil {
			return MCPRefreshResult{}, fmt.Errorf("%w: app %q", ErrNotFound, trimmed)
		}
		targets = []string{trimmed}
	} else {
		r.mu.RLock()
		for id := range r.apps {
			targets = append(targets, id)
		}
		r.mu.RUnlock()
		slices.Sort(targets)
	}

	singleTarget := strings.TrimSpace(appID) != ""
	res := MCPRefreshResult{
		RefreshedApps: make([]string, 0, len(targets)),
		Errors:        make(map[string]string),
	}
	for _, id := range targets {
		if err := r.refreshAppMCPNow(ctx, id); err != nil {
			if singleTarget {
				return MCPRefreshResult{}, err
			}
			res.Errors[id] = err.Error()
			continue
		}
		res.RefreshedApps = append(res.RefreshedApps, id)
	}
	if len(res.Errors) == 0 {
		res.Errors = nil
	}
	return res, nil
}

// ListAgents 列出当前业务激活配置下可用 Agent Profile 摘要。
func (r *AppRegistry) ListAgents(ctx context.Context, appID string) ([]AgentSummary, error) {
	appID, err := requireAppID(appID)
	if err != nil {
		return nil, err
	}
	entry, release, err := r.acquireEntry(appID)
	if err != nil {
		if errors.Is(err, ErrNotReady) {
			return []AgentSummary{}, nil
		}
		return nil, err
	}
	defer release()

	var allowedModels []string
	if slot := r.getSlot(appID); slot != nil {
		slot.stateMu.RLock()
		allowedModels = slices.Clone(slot.app.AllowedModels)
		slot.stateMu.RUnlock()
	}

	mcpReady := mcpReadyMap(entry.rt.Status())
	profiles := entry.rt.Profiles()
	out := make([]AgentSummary, 0, len(profiles))
	for _, p := range profiles {
		if p == nil {
			continue
		}
		toolNames := []string{}
		if ptools, ok := entry.rt.ProfileTools(p.Name); ok {
			toolNames = make([]string, 0, len(ptools))
			for _, t := range ptools {
				if t != nil {
					toolNames = append(toolNames, t.Declaration().Name)
				}
			}
		}
		skills := slices.Clone(p.Skills)
		if skills == nil {
			skills = []string{}
		}
		out = append(out, AgentSummary{
			AgentID:     p.Name,
			Description: p.Description,
			Provider:    string(p.Provider),
			Model:       string(p.Model),
			Sandbox:     p.Sandbox,
			Ready:       checkProfileReady(p, allowedModels, entry.profileMCPs[p.Name], mcpReady) == nil,
			Tools:       toolNames,
			Skills:      skills,
		})
	}
	return out, nil
}

// ListSkills 列出当前业务可用 Skill 目录。
func (r *AppRegistry) ListSkills(ctx context.Context, appID string) ([]SkillSummary, error) {
	appID, err := requireAppID(appID)
	if err != nil {
		return nil, err
	}
	r.maybeTriggerSkillTTL(appID)
	r.maybeTriggerMCPTTL(appID)

	out := []SkillSummary{}
	publicNames := make(map[string]struct{})
	if r.deps.PublicSkills != nil {
		metas, err := r.deps.PublicSkills.List(ctx)
		if err != nil {
			return nil, err
		}
		for _, m := range metas {
			publicNames[m.Name] = struct{}{}
			out = append(out, SkillSummary{Name: m.Name, Description: m.Description, Scope: capabilityScopePublic, Source: capabilitySourcePlatform})
		}
	}

	entry, release, err := r.acquireEntry(appID)
	if err != nil {
		if errors.Is(err, ErrNotReady) {
			return out, nil
		}
		return nil, err
	}
	defer release()

	sourceByName := make(map[string]string, len(entry.skillRefs))
	for _, ref := range entry.skillRefs {
		if ref.Source != "" {
			sourceByName[ref.Name] = ref.Source
		}
	}
	for _, m := range entry.rt.Skills(ctx) {
		if _, isPublic := publicNames[m.Name]; !isPublic {
			src := sourceByName[m.Name]
			if src == "" {
				src = capabilitySourceNacos
			}
			out = append(out, SkillSummary{Name: m.Name, Description: m.Description, Scope: capabilityScopePrivate, Source: src})
		}
	}
	return out, nil
}

// ListTools 列出当前业务可用 Tool 目录。
func (r *AppRegistry) ListTools(_ context.Context, appID string) ([]ToolSummary, error) {
	appID, err := requireAppID(appID)
	if err != nil {
		return nil, err
	}
	entry, release, err := r.acquireEntry(appID)
	if err != nil {
		if errors.Is(err, ErrNotReady) {
			return r.defaultToolsSummary(appID), nil
		}
		return nil, err
	}
	defer release()

	infos, _ := entry.rt.ToolInfos("")
	out := make([]ToolSummary, 0, len(infos))
	for _, info := range infos {
		out = append(out, mapToolInfoToSummary(info))
	}
	return out, nil
}

func (r *AppRegistry) defaultToolsSummary(appID string) []ToolSummary {
	out := []ToolSummary{}
	for _, t := range r.deps.PlatformTools {
		if t != nil {
			decl := t.Declaration()
			out = append(out, ToolSummary{Name: decl.Name, Description: decl.Description, Scope: capabilityScopePublic, Source: capabilitySourcePlatform})
		}
	}
	if r.deps.Offload != nil {
		if scoped := r.deps.Offload.ForSession(appID, ""); scoped != nil {
			readDecl := tools.NewReadOffloadTool(scoped).Declaration()
			out = append(out, ToolSummary{Name: readDecl.Name, Description: readDecl.Description, Scope: capabilityScopePublic, Source: capabilitySourceBuiltin})
			if searcher, ok := scoped.(tools.OffloadSearcher); ok {
				grepDecl := tools.NewGrepOffloadTool(searcher).Declaration()
				out = append(out, ToolSummary{Name: grepDecl.Name, Description: grepDecl.Description, Scope: capabilityScopePublic, Source: capabilitySourceBuiltin})
			}
		}
	}
	return out
}

func mapToolInfoToSummary(info runtime.ToolInfo) ToolSummary {
	scope, source := capabilityScopePublic, capabilitySourcePlatform
	switch {
	case info.Scope == runtime.ToolScopeMCP:
		scope, source = capabilityScopePrivate, capabilitySourceMCP
	case info.Scope == runtime.ToolScopeSandbox:
		source = capabilitySourceSandbox
	case info.Source == string(runtime.ToolSourceBuiltin):
		source = capabilitySourceBuiltin
	}
	return ToolSummary{Name: info.Declaration.Name, Description: info.Declaration.Description, Scope: scope, Source: source}
}

// CheckAgentReady 校验指定 Profile 存在、模型仍在 allowed_models 白名单，且其依赖的 optional: false MCP 已就绪。
// 供 service 在 /runs 入口判定 agent_profile_unavailable / forbidden / 503 mcp_unavailable。
func (r *AppRegistry) CheckAgentReady(ctx context.Context, appID, agentID string) error {
	appID, err := requireAppID(appID)
	agentID = strings.TrimSpace(agentID)
	if err != nil || agentID == "" {
		return fmt.Errorf("%w: app_id and agent_id are required", ErrInvalidArgument)
	}
	r.maybeTriggerSkillTTL(appID)
	r.maybeTriggerMCPTTL(appID)

	entry, release, err := r.acquireEntry(appID)
	if err != nil {
		if errors.Is(err, ErrNotReady) {
			return fmt.Errorf("%w: app %q has no active runtime", ErrProfileUnavailable, appID)
		}
		return err
	}
	defer release()

	profile, ok := entry.rt.Profile(agentID)
	if !ok || profile == nil {
		return fmt.Errorf("%w: agent %q", ErrProfileUnavailable, agentID)
	}

	var allowedModels []string
	if slot := r.getSlot(appID); slot != nil {
		slot.stateMu.RLock()
		if slot.app.Status == storage.AppStatusDisabled {
			slot.stateMu.RUnlock()
			return fmt.Errorf("%w: app %q is disabled", ErrForbidden, appID)
		}
		allowedModels = slices.Clone(slot.app.AllowedModels)
		slot.stateMu.RUnlock()
	}
	return checkProfileReady(profile, allowedModels, entry.profileMCPs[agentID], mcpReadyMap(entry.rt.Status()))
}

// checkProfileReady 是 ListAgents 与 CheckAgentReady 共用的单一就绪裁决函数，避免两处语义漂移。
func checkProfileReady(profile *runtime.AgentProfile, allowedModels, requiredMCPs []string, mcpReady map[string]bool) error {
	if len(allowedModels) > 0 {
		fullModel := fmt.Sprintf("%s/%s", profile.Provider, profile.Model)
		if !slices.Contains(allowedModels, fullModel) {
			return fmt.Errorf("%w: model %q is not in allowed_models", ErrForbidden, fullModel)
		}
	}
	for _, reqMCP := range requiredMCPs {
		if !mcpReady[reqMCP] {
			return fmt.Errorf("%w: required mcp server %q is not ready", ErrMCPUnavailable, reqMCP)
		}
	}
	return nil
}

// GetRuntime 返回业务当前生效的只读 Runtime 指针。
func (r *AppRegistry) GetRuntime(appID string) (*runtime.Runtime, error) {
	appID, err := requireAppID(appID)
	if err != nil {
		return nil, err
	}
	r.maybeTriggerSkillTTL(appID)
	r.maybeTriggerMCPTTL(appID)

	slot := r.getSlot(appID)
	if slot == nil {
		return nil, fmt.Errorf("%w: app %q has no active runtime", ErrNotReady, appID)
	}
	slot.stateMu.RLock()
	entry := slot.active
	slot.stateMu.RUnlock()
	if entry == nil || entry.rt == nil {
		return nil, fmt.Errorf("%w: app %q has no active runtime", ErrNotReady, appID)
	}
	return entry.rt, nil
}

// AcquireRuntime 借出业务当前生效的 Runtime 及归还回调，确保热切换淘汰旧实例时精准排空在途 Run。
func (r *AppRegistry) AcquireRuntime(appID string) (*runtime.Runtime, func(), error) {
	appID, err := requireAppID(appID)
	if err != nil {
		return nil, nil, err
	}
	r.maybeTriggerSkillTTL(appID)
	r.maybeTriggerMCPTTL(appID)

	entry, release, err := r.acquireEntry(appID)
	if err != nil {
		return nil, nil, err
	}
	return entry.rt, release, nil
}

// GetApp 按 app_id 返回内存中的声明式业务档案。
func (r *AppRegistry) GetApp(appID string) (storage.App, bool) {
	slot := r.getSlot(appID)
	if slot == nil {
		return storage.App{}, false
	}
	slot.stateMu.RLock()
	app, ok := slot.app, slot.hasCfg
	slot.stateMu.RUnlock()
	return app, ok
}

// LookupAppByTokenHash 供鉴权中间件按令牌哈希查询已声明的业务线激活态（纯内存查表）。
func (r *AppRegistry) LookupAppByTokenHash(_ context.Context, tokenHash string) (auth.AppRecord, bool, error) {
	r.mu.RLock()
	app, ok := r.tokenIndex[tokenHash]
	r.mu.RUnlock()
	if !ok {
		return auth.AppRecord{}, false, nil
	}
	return auth.AppRecord{AppID: app.AppID, Active: app.Status == storage.AppStatusActive}, true, nil
}

// Ready 检查控制面核心配置池是否完成冷启动初始化。
func (r *AppRegistry) Ready(ctx context.Context) error {
	r.mu.RLock()
	ready := r.started && !r.closed
	r.mu.RUnlock()
	if !ready {
		return ErrNotReady
	}
	if r.deps.Store != nil {
		return r.deps.Store.Ping(ctx)
	}
	return nil
}

// CloseAll 优雅排空并关闭所有活跃及淘汰中的 Runtime 实例、后台协程与 Nacos 监听。
func (r *AppRegistry) CloseAll(ctx context.Context) {
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	slots := make([]*appSlot, 0, len(r.apps))
	for _, s := range r.apps {
		slots = append(slots, s)
	}
	r.mu.Unlock()

	r.bgCancel()
	r.hub.closeAll()

	// 等待后台 TTL 检查与热推重载协程收尾，避免 Close 后仍写盘或新建 Runtime。
	bgDone := make(chan struct{})
	go func() {
		r.bgWG.Wait()
		close(bgDone)
	}()
	select {
	case <-bgDone:
	case <-ctx.Done():
	}

	var allEntries []*runtimeEntry
	for _, slot := range slots {
		slot.stateMu.Lock()
		if slot.active != nil {
			allEntries = append(allEntries, slot.active)
			slot.active = nil
		}
		slot.stateMu.Unlock()
	}
	r.mu.Lock()
	for entry := range r.retired {
		allEntries = append(allEntries, entry)
	}
	clear(r.retired)
	r.mu.Unlock()

	for _, entry := range allEntries {
		r.forceCloseEntry(ctx, entry)
	}
	if closer, ok := r.deps.ConfigClient.(interface{ Close() }); ok {
		closer.Close()
	}
	if r.ownsCacheDir && r.cacheDir != "" {
		_ = removeReadOnlyPath(r.cacheDir)
	}
}

func mcpReadyMap(st runtime.RuntimeStatus) map[string]bool {
	out := make(map[string]bool, len(st.MCPServers))
	for _, srv := range st.MCPServers {
		out[srv.Name] = srv.Ready
	}
	return out
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
