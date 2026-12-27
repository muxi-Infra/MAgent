// Package registry 统一收口业务线档案管理、配置热更新、Skill TTL 缓存、冷启动容灾与 per-app Runtime 隔离池。
// 所有修改 app 凭据、配置与激活态的入口集中在本模块，保证校验、SSRF 防护、加密落库与锁内原子切换的一致性。
package registry

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

var (
	ErrNotImplemented     = errors.New("registry: not implemented")
	ErrInvalidArgument    = errors.New("registry: invalid argument")
	ErrNotFound           = errors.New("registry: not found")
	ErrForbidden          = errors.New("registry: forbidden")
	ErrConfigValidation   = errors.New("registry: config validation failed")
	ErrInvalidEndpointURL = errors.New("registry: invalid endpoint url")
	ErrNotReady           = errors.New("registry: not ready")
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
}

// NewAppRegistry 创建多业务隔离注册池与控制面模块。
func NewAppRegistry(deps RegistryDependencies) *AppRegistry {
	return &AppRegistry{deps: deps}
}

// Start 执行冷启动全量装配（配置容灾回退 snapshots，必填 MCP 不可达时降级拉起并后台重连）。
func (r *AppRegistry) Start(ctx context.Context) error {
	return ctx.Err()
}

// CreateApp 开通业务线，验证 SSRF 并加密落库。
func (r *AppRegistry) CreateApp(_ context.Context, _ CreateAppInput) (CreateAppResult, error) {
	return CreateAppResult{}, ErrNotImplemented
}

// ListApps 分页查询已入驻业务脱敏档案。
func (r *AppRegistry) ListApps(_ context.Context, _ storage.AppFilter) ([]storage.AppView, int, error) {
	return nil, 0, ErrNotImplemented
}

// PatchApp 局部更新业务配置、配额或启停状态；变更凭据或分组时加锁原子重建 Runtime。
func (r *AppRegistry) PatchApp(_ context.Context, _ string, _ PatchAppInput) (storage.AppView, error) {
	return storage.AppView{}, ErrNotImplemented
}

// RotateAppToken 轮换 app_token，立即作废旧令牌。
func (r *AppRegistry) RotateAppToken(_ context.Context, _ string) (RotateTokenResult, error) {
	return RotateTokenResult{}, ErrNotImplemented
}

// ListConfigs 分页查询业务线配置历史版本。
func (r *AppRegistry) ListConfigs(_ context.Context, _ string, _, _ int) ([]storage.AppConfigSummary, *int64, int, error) {
	return nil, nil, 0, ErrNotImplemented
}

// CreateConfig 预检并创建新配置版本，可选立即激活。
func (r *AppRegistry) CreateConfig(_ context.Context, _ string, _ CreateConfigInput) (ConfigCreateResult, error) {
	return ConfigCreateResult{}, ErrNotImplemented
}

// ActivateConfig 激活指定配置版本（对已生效版本重入调用触发强制刷新）。
func (r *AppRegistry) ActivateConfig(_ context.Context, _ string, _ int64) (ActivateConfigResult, error) {
	return ActivateConfigResult{}, ErrNotImplemented
}

// ValidateConfig 执行干跑预检与 MCP 连通性探针，不修改线上激活配置。
func (r *AppRegistry) ValidateConfig(_ context.Context, _ string, _ ValidateConfigInput) (ValidateConfigResult, error) {
	return ValidateConfigResult{}, ErrNotImplemented
}

// RuntimeStatus 查询当前业务运行态健康度与同步报错。
func (r *AppRegistry) RuntimeStatus(_ context.Context, _ string) (RuntimeStatus, error) {
	return RuntimeStatus{}, ErrNotImplemented
}

// ListAgents 列出当前业务激活配置下可用 Agent Profile 摘要。
func (r *AppRegistry) ListAgents(_ context.Context, _ string) ([]AgentSummary, error) {
	return nil, ErrNotImplemented
}

// ListSkills 列出当前业务可用 Skill 目录。
func (r *AppRegistry) ListSkills(_ context.Context, _ string) ([]SkillSummary, error) {
	return nil, ErrNotImplemented
}

// ListTools 列出当前业务可用 Tool 目录。
func (r *AppRegistry) ListTools(_ context.Context, _ string) ([]ToolSummary, error) {
	return nil, ErrNotImplemented
}

// CheckAgentReady 校验指定 Profile 存在、模型仍在 allowed_models 白名单，且其依赖的 optional: false MCP 已就绪。
// 供 service 在 /runs 入口判定 agent_profile_unavailable / forbidden / 503 mcp_unavailable。
func (r *AppRegistry) CheckAgentReady(_ context.Context, _, _ string) error {
	return ErrNotImplemented
}

// GetRuntime 返回业务当前生效的只读 Runtime 指针。
func (r *AppRegistry) GetRuntime(_ string) (*runtime.Runtime, error) {
	return nil, ErrNotImplemented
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
	if r.deps.Store != nil {
		return r.deps.Store.Ping(ctx)
	}
	return nil
}

// CloseAll 优雅排空并关闭所有活跃及淘汰中的 Runtime 实例。
func (r *AppRegistry) CloseAll(_ context.Context) {}
