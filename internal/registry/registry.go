// Package registry 统一收口业务线档案管理、配置热更新、Skill TTL 缓存、冷启动容灾与 per-app Runtime 隔离池。
// 所有修改 app 凭据、配置与激活态的入口集中在本模块，保证校验、SSRF 防护、加密落库与锁内原子切换的一致性。
package registry

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
)

const (
	configSourceLive     = "live"
	configSourceSnapshot = "snapshot"
	configSourceNone     = "none"

	capabilityScopePublic  = "public"
	capabilityScopePrivate = "private"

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
	PromptHandler     runtime.ApprovalPromptHandler
	EndpointValidator *auth.EndpointValidator
	HTTPClient        *http.Client
	WorkspaceProvider runtime.WorkspaceProvider
	Offload           storage.OffloadService
	PublicSkills      runtime.SkillRegistry
	PublicSkillMounts []runtime.WorkspaceMount
	PlatformTools     []agent.Tool
	ConfigClient      ConfigClient
	SkillClient       SkillRegistryClient
}

// CreateAppInput 描述开通业务线请求的领域入参。
type CreateAppInput struct {
	AppID           string                                `json:"app_id"`
	Name            string                                `json:"name"`
	ProviderConfigs map[string]storage.ProviderCredential `json:"provider_configs"`
	MCPConfigs      map[string]storage.MCPCredential      `json:"mcp_configs"`
	storage.AppPolicy
}

// CreateAppResult 描述开通业务线成功返回（含一次性明文 app_token）。
type CreateAppResult struct {
	AppID     string            `json:"app_id"`
	Name      string            `json:"name"`
	AppToken  string            `json:"app_token"`
	Status    storage.AppStatus `json:"status"`
	CreatedAt time.Time         `json:"created_at"`
}

// PatchAppInput 描述局部修改业务配置与配额的领域入参。
type PatchAppInput struct {
	AllowedModels         *[]string                              `json:"allowed_models,omitempty"`
	ProviderConfigs       *map[string]storage.ProviderCredential `json:"provider_configs,omitempty"`
	MCPConfigs            *map[string]storage.MCPCredential      `json:"mcp_configs,omitempty"`
	AllowedNacosGroups    *[]string                              `json:"allowed_nacos_groups,omitempty"`
	MaxQPS                *int                                   `json:"max_qps,omitempty"`
	MaxConcurrentRuns     *int                                   `json:"max_concurrent_runs,omitempty"`
	MaxUserConcurrentRuns *int                                   `json:"max_user_concurrent_runs,omitempty"`
	DailyTokenLimit       *int64                                 `json:"daily_token_limit,omitempty"`
	Status                *storage.AppStatus                     `json:"status,omitempty"`
}

// RotateTokenResult 描述令牌轮换后一次性返回的新明文令牌。
type RotateTokenResult struct {
	AppID     string    `json:"app_id"`
	AppToken  string    `json:"app_token"`
	RotatedAt time.Time `json:"rotated_at"`
}

// CreateConfigInput 描述创建 inline 或 nacos 配置版本的领域入参。
type CreateConfigInput struct {
	Name           string             `json:"name"`
	ConfigMode     storage.ConfigMode `json:"config_mode"`
	ConfigYAML     string             `json:"config_yaml,omitempty"`
	NacosNamespace string             `json:"nacos_namespace,omitempty"`
	NacosGroup     string             `json:"nacos_group,omitempty"`
	NacosDataID    string             `json:"nacos_data_id,omitempty"`
	Activate       bool               `json:"activate"`
}

// ConfigCreateResult 描述创建配置后的结果摘要。
type ConfigCreateResult struct {
	ID             int64              `json:"id"`
	Name           string             `json:"name"`
	ConfigMode     storage.ConfigMode `json:"config_mode"`
	Activated      bool               `json:"activated"`
	ActiveConfigID *int64             `json:"active_config_id,omitempty"`
	Agents         []string           `json:"agents"`
	Tools          []string           `json:"tools"`
}

// ActivateConfigResult 描述激活/回滚/强刷配置后的结果摘要。
type ActivateConfigResult struct {
	ActiveConfigID int64    `json:"active_config_id"`
	Agents         []string `json:"agents"`
	Tools          []string `json:"tools"`
}

// ValidateConfigInput 描述干跑预检请求的领域入参（ConfigID 与 ConfigYAML 二选一）。
type ValidateConfigInput struct {
	ConfigID   *int64 `json:"config_id,omitempty"`
	ConfigYAML string `json:"config_yaml,omitempty"`
}

// ValidateConfigResult 描述干跑预检的结构化输出。
type ValidateConfigResult struct {
	Valid  bool     `json:"valid"`
	Agents []string `json:"agents"`
	Tools  []string `json:"tools"`
	Errors []string `json:"errors"`
}

// MCPServerStatus 描述单个业务 MCP 服务的实时探针状态。
type MCPServerStatus struct {
	Name      string `json:"name"`
	Optional  bool   `json:"optional"`
	Ready     bool   `json:"ready"`
	ToolCount int    `json:"tool_count"`
}

// RuntimeStatus 描述业务当前激活配置的运行与降级健康状态。
type RuntimeStatus struct {
	ActiveConfigID  int64             `json:"active_config_id"`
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

	catalogMu sync.RWMutex
	catalog   *config.ModelCatalog

	skillCache   *skillCache
	ownsCacheDir bool
	cacheDir     string
	hub          *listenHub

	bgCtx    context.Context
	bgCancel context.CancelFunc
	bgWG     sync.WaitGroup

	mu      sync.RWMutex
	started bool
	closed  bool
	apps    map[string]*appSlot
	retired map[*runtimeEntry]struct{}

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
			cacheDir = tmp
			ownsCacheDir = true
		}
	}

	return &AppRegistry{
		deps:         deps,
		skillCache:   newSkillCache(cacheDir, deps.SkillClient),
		ownsCacheDir: ownsCacheDir,
		cacheDir:     cacheDir,
		hub:          newListenHub(deps.ConfigClient),
		bgCtx:        bgCtx,
		bgCancel:     bgCancel,
		apps:         make(map[string]*appSlot),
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

// Start 执行冷启动全量装配（配置容灾回退 snapshots，必填 MCP 不可达时降级拉起并后台重连）。
// 仅全局基础设施（模型目录加载、MySQL 查询）失败时返回致命错误；单业务故障隔离不阻断进程启动。
func (r *AppRegistry) Start(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if _, err := r.ensureCatalog(); err != nil {
		return err
	}
	if r.deps.Store == nil {
		r.mu.Lock()
		r.started = true
		r.mu.Unlock()
		return nil
	}

	apps, err := r.deps.Store.ListActiveApps(ctx)
	if err != nil {
		return fmt.Errorf("registry: list active apps on cold start: %w", err)
	}

	for _, app := range apps {
		if err := ctx.Err(); err != nil {
			return err
		}
		if app.ActiveConfigID == nil {
			continue
		}
		r.coldStartApp(ctx, app)
	}

	r.mu.Lock()
	r.started = true
	r.mu.Unlock()
	return nil
}

// coldStartApp 执行单个业务线的冷启动分级容灾装配。
func (r *AppRegistry) coldStartApp(ctx context.Context, app storage.App) {
	slot := r.getOrCreateSlot(app.AppID)
	slot.opMu.Lock()
	defer slot.opMu.Unlock()

	if app.ActiveConfigID == nil {
		return
	}
	configID := *app.ActiveConfigID

	cfgRecord, err := r.deps.Store.GetConfig(ctx, app.AppID, configID)
	if err != nil {
		r.coldStartFromSnapshot(ctx, slot, app, configID, fmt.Errorf("load active config %d: %w", configID, err))
		return
	}

	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		enforceAllowedModels: false,
		probeRequiredMCPs:    false,
		allowSkillFetch:      true,
		forceSkillRefresh:    false,
		viewID:               slot.nextViewID(),
		configSource:         configSourceLive,
	})
	if err != nil {
		r.coldStartFromSnapshot(ctx, slot, app, configID, err)
		return
	}

	// 冷启动统一并行探测全部 MCP：既识别 optional: false 离线降级态，又触发 pkg/runtime/mcp 后台退避重连 watchLoop。
	_ = built.entry.rt.ProbeMCPServers(ctx)

	_, _ = r.commitBuiltRuntimeLocked(ctx, slot, app.AppID, built, commitOptions{
		persistSnapshot: true,
		syncListeners:   true,
	})
}

func (r *AppRegistry) coldStartFromSnapshot(ctx context.Context, slot *appSlot, app storage.App, configID int64, liveErr error) {
	slog.WarnContext(ctx, "registry: live cold start failed, attempting snapshot fallback",
		"app_id", app.AppID, "config_id", configID, "error", liveErr)

	snap, snapErr := r.deps.Store.GetSnapshot(ctx, app.AppID)
	if snapErr != nil {
		slot.setReloadFailure(configID, fmt.Sprintf("live load failed (%v); snapshot unavailable (%v)", liveErr, snapErr))
		slog.ErrorContext(ctx, "registry: cold start failed with no usable snapshot",
			"app_id", app.AppID, "config_id", configID, "live_error", liveErr, "snapshot_error", snapErr)
		return
	}

	built, err := r.buildRuntimeFromSnapshot(ctx, app, snap, slot.nextViewID())
	if err != nil {
		slot.setReloadFailure(configID, fmt.Sprintf("live load failed (%v); snapshot load failed (%v)", liveErr, err))
		slog.ErrorContext(ctx, "registry: cold start snapshot build failed",
			"app_id", app.AppID, "config_id", snap.ConfigID, "live_error", liveErr, "snapshot_error", err)
		return
	}

	_ = built.entry.rt.ProbeMCPServers(ctx)
	committed, _ := r.commitBuiltRuntimeLocked(ctx, slot, app.AppID, built, commitOptions{
		persistSnapshot: false,
		syncListeners:   false,
	})
	if !committed {
		return
	}
	slot.setLastReloadError(liveErr.Error())

	// 降级至快照时，同时为 Nacos 主配置或 inline 配置中引用的 Nacos 提示词/Schema 挂接恢复监听，待 Nacos 恢复自动自愈。
	if cfgRecord, cfgErr := r.deps.Store.GetConfig(ctx, app.AppID, configID); cfgErr == nil {
		if recoveryKeys := r.extractRecoveryWatchKeys(app, cfgRecord); len(recoveryKeys) > 0 {
			r.syncListenersForSlot(app.AppID, slot, recoveryKeys)
		}
	}
}

// RuntimeStatus 查询当前业务运行态健康度与同步报错。
func (r *AppRegistry) RuntimeStatus(_ context.Context, appID string) (RuntimeStatus, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return RuntimeStatus{}, fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
	}
	slot := r.getSlot(appID)
	if slot == nil {
		return RuntimeStatus{
			ConfigSource: configSourceNone,
			MCPServers:   []MCPServerStatus{},
		}, nil
	}

	slot.stateMu.RLock()
	entry := slot.active
	activeConfigID := slot.activeConfigID
	lastErr := slot.lastReloadError
	promptErr := slot.promptSyncError
	schemaErr := slot.schemaSyncError
	skillErr := slot.skillSyncError
	slot.stateMu.RUnlock()

	if entry == nil {
		return RuntimeStatus{
			ActiveConfigID:  activeConfigID,
			Degraded:        activeConfigID > 0 && lastErr != "",
			ConfigSource:    configSourceNone,
			MCPServers:      []MCPServerStatus{},
			LastReloadError: lastErr,
			PromptSyncError: promptErr,
			SchemaSyncError: schemaErr,
			SkillSyncError:  skillErr,
		}, nil
	}

	rtStatus := entry.rt.Status()
	mcpList := make([]MCPServerStatus, 0, len(rtStatus.MCPServers))
	degraded := entry.configSource == configSourceSnapshot
	for _, srv := range rtStatus.MCPServers {
		opt := entry.mcpOptional[srv.Name]
		if !opt && !srv.Ready {
			degraded = true
		}
		mcpList = append(mcpList, MCPServerStatus{
			Name:      srv.Name,
			Optional:  opt,
			Ready:     srv.Ready,
			ToolCount: srv.ToolCount,
		})
	}

	return RuntimeStatus{
		ActiveConfigID:  entry.configID,
		Degraded:        degraded,
		ConfigSource:    entry.configSource,
		MCPServers:      mcpList,
		LastReloadError: lastErr,
		PromptSyncError: promptErr,
		SchemaSyncError: schemaErr,
		SkillSyncError:  skillErr,
	}, nil
}

// ListAgents 列出当前业务激活配置下可用 Agent Profile 摘要。
func (r *AppRegistry) ListAgents(ctx context.Context, appID string) ([]AgentSummary, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return nil, fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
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
	if r.deps.Store != nil {
		app, err := r.deps.Store.GetApp(ctx, appID)
		if err != nil {
			return nil, mapStorageError(err)
		}
		allowedModels = app.AllowedModels
	}

	mcpReady := mcpReadyMap(entry.rt.Status())
	profiles := entry.rt.Profiles()
	out := make([]AgentSummary, 0, len(profiles))
	for _, p := range profiles {
		if p == nil {
			continue
		}
		ready := true
		if len(allowedModels) > 0 {
			fullModel := fmt.Sprintf("%s/%s", p.Provider, p.Model)
			if !slices.Contains(allowedModels, fullModel) {
				ready = false
			}
		}
		if ready {
			for _, reqMCP := range entry.profileMCPs[p.Name] {
				if !mcpReady[reqMCP] {
					ready = false
					break
				}
			}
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
			Ready:       ready,
			Tools:       toolNames,
			Skills:      skills,
		})
	}
	return out, nil
}

// ListSkills 列出当前业务可用 Skill 目录。
func (r *AppRegistry) ListSkills(ctx context.Context, appID string) ([]SkillSummary, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return nil, fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
	}
	r.maybeTriggerSkillTTL(appID)

	out := []SkillSummary{}
	publicNames := make(map[string]struct{})
	if r.deps.PublicSkills != nil {
		metas, err := r.deps.PublicSkills.List(ctx)
		if err != nil {
			return nil, err
		}
		for _, m := range metas {
			publicNames[m.Name] = struct{}{}
			out = append(out, SkillSummary{
				Name:        m.Name,
				Description: m.Description,
				Scope:       capabilityScopePublic,
				Source:      capabilitySourcePlatform,
			})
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

	for _, m := range entry.rt.Skills(ctx) {
		if _, isPublic := publicNames[m.Name]; isPublic {
			continue
		}
		out = append(out, SkillSummary{
			Name:        m.Name,
			Description: m.Description,
			Scope:       capabilityScopePrivate,
			Source:      capabilitySourceNacos,
		})
	}
	return out, nil
}

// ListTools 列出当前业务可用 Tool 目录。
func (r *AppRegistry) ListTools(_ context.Context, appID string) ([]ToolSummary, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return nil, fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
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
		if t == nil {
			continue
		}
		decl := t.Declaration()
		out = append(out, ToolSummary{
			Name:        decl.Name,
			Description: decl.Description,
			Scope:       capabilityScopePublic,
			Source:      capabilitySourcePlatform,
		})
	}
	if r.deps.Offload != nil {
		scoped := r.deps.Offload.ForSession(appID, "")
		if scoped != nil {
			readDecl := tools.NewReadOffloadTool(scoped).Declaration()
			out = append(out, ToolSummary{
				Name:        readDecl.Name,
				Description: readDecl.Description,
				Scope:       capabilityScopePublic,
				Source:      capabilitySourceBuiltin,
			})
			if searcher, ok := scoped.(tools.OffloadSearcher); ok {
				grepDecl := tools.NewGrepOffloadTool(searcher).Declaration()
				out = append(out, ToolSummary{
					Name:        grepDecl.Name,
					Description: grepDecl.Description,
					Scope:       capabilityScopePublic,
					Source:      capabilitySourceBuiltin,
				})
			}
		}
	}
	return out
}

func mapToolInfoToSummary(info runtime.ToolInfo) ToolSummary {
	summary := ToolSummary{
		Name:        info.Declaration.Name,
		Description: info.Declaration.Description,
	}
	switch info.Scope {
	case runtime.ToolScopeMCP:
		summary.Scope = capabilityScopePrivate
		summary.Source = capabilitySourceMCP
	case runtime.ToolScopeSandbox:
		summary.Scope = capabilityScopePublic
		summary.Source = capabilitySourceSandbox
	default:
		summary.Scope = capabilityScopePublic
		if info.Source == string(runtime.ToolSourceBuiltin) {
			summary.Source = capabilitySourceBuiltin
		} else {
			summary.Source = capabilitySourcePlatform
		}
	}
	return summary
}

// CheckAgentReady 校验指定 Profile 存在、模型仍在 allowed_models 白名单，且其依赖的 optional: false MCP 已就绪。
// 供 service 在 /runs 入口判定 agent_profile_unavailable / forbidden / 503 mcp_unavailable。
func (r *AppRegistry) CheckAgentReady(ctx context.Context, appID, agentID string) error {
	appID = strings.TrimSpace(appID)
	agentID = strings.TrimSpace(agentID)
	if appID == "" || agentID == "" {
		return fmt.Errorf("%w: app_id and agent_id are required", ErrInvalidArgument)
	}
	r.maybeTriggerSkillTTL(appID)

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

	if r.deps.Store != nil {
		app, err := r.deps.Store.GetApp(ctx, appID)
		if err != nil {
			return mapStorageError(err)
		}
		if app.Status == storage.AppStatusDisabled {
			return fmt.Errorf("%w: app %q is disabled", ErrForbidden, appID)
		}
		if len(app.AllowedModels) > 0 {
			fullModel := fmt.Sprintf("%s/%s", profile.Provider, profile.Model)
			if !slices.Contains(app.AllowedModels, fullModel) {
				return fmt.Errorf("%w: model %q is not in allowed_models", ErrForbidden, fullModel)
			}
		}
	}

	mcpReady := mcpReadyMap(entry.rt.Status())
	for _, reqMCP := range entry.profileMCPs[agentID] {
		if !mcpReady[reqMCP] {
			return fmt.Errorf("%w: required mcp server %q is not ready", ErrMCPUnavailable, reqMCP)
		}
	}
	return nil
}

// GetRuntime 返回业务当前生效的只读 Runtime 指针。
func (r *AppRegistry) GetRuntime(appID string) (*runtime.Runtime, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return nil, fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
	}
	r.maybeTriggerSkillTTL(appID)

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
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return nil, nil, fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
	}
	r.maybeTriggerSkillTTL(appID)

	entry, release, err := r.acquireEntry(appID)
	if err != nil {
		return nil, nil, err
	}
	return entry.rt, release, nil
}

// LookupAppByTokenHash 供鉴权中间件按令牌哈希查询激活态。
func (r *AppRegistry) LookupAppByTokenHash(ctx context.Context, tokenHash string) (auth.AppRecord, bool, error) {
	if r.deps.Store == nil {
		return auth.AppRecord{}, false, ErrNotImplemented
	}
	app, err := r.deps.Store.GetAppByTokenHash(ctx, tokenHash)
	if err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return auth.AppRecord{}, false, nil
		}
		return auth.AppRecord{}, false, err
	}
	return auth.AppRecord{
		AppID:  app.AppID,
		Active: app.Status == storage.AppStatusActive,
	}, true, nil
}

// Ready 检查控制面核心配置池是否完成冷启动初始化。
func (r *AppRegistry) Ready(ctx context.Context) error {
	r.mu.RLock()
	started := r.started
	closed := r.closed
	r.mu.RUnlock()
	if closed || !started {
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

func mapStorageError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, storage.ErrNotFound):
		return fmt.Errorf("%w: %w", ErrNotFound, err)
	case errors.Is(err, storage.ErrForbidden):
		return fmt.Errorf("%w: %w", ErrForbidden, err)
	case errors.Is(err, storage.ErrInvalidInput):
		return fmt.Errorf("%w: %w", ErrInvalidArgument, err)
	default:
		return err
	}
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}
