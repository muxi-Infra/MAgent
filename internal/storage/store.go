// Package storage 定义中台 9 张平台治理表的领域模型、加解密隔离与持久层契约。
// 秘钥加解密完全收口在本包内部：调用方读写 App / SandboxAccount 仅接触明文或脱敏视图，不感知密文格式。
package storage

import (
	"context"
	_ "embed"
	"errors"
	"sort"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

//go:embed schema.sql
var PlatformSchemaSQL string

var (
	ErrNotImplemented = errors.New("storage: not implemented")
	ErrNotFound       = errors.New("storage: not found")
	ErrForbidden      = errors.New("storage: forbidden")
	ErrAlreadyExists  = errors.New("storage: already exists")
	ErrInvalidInput   = errors.New("storage: invalid input")
)

// AppStatus 表示业务线启用状态。
type AppStatus string

const (
	AppStatusActive   AppStatus = "active"
	AppStatusDisabled AppStatus = "disabled"
)

// ConfigMode 表示业务配置存储模式。
type ConfigMode string

const (
	ConfigModeInline ConfigMode = "inline"
	ConfigModeNacos  ConfigMode = "nacos"
)

// SessionStatus 表示业务会话归档状态。
type SessionStatus string

const (
	SessionStatusActive   SessionStatus = "active"
	SessionStatusArchived SessionStatus = "archived"
)

// RunStatus 表示单次 Run 的生命周期状态。
type RunStatus string

const (
	RunStatusRunning RunStatus = "running"
	RunStatusSettled RunStatus = "settled"
	RunStatusAborted RunStatus = "aborted"
	RunStatusError   RunStatus = "error"
)

// UsageType 表示用量记录口径（模型对话推理或 L2 上下文摘要压缩）。
type UsageType string

const (
	UsageTypeInference  UsageType = "inference"
	UsageTypeCompaction UsageType = "compaction"
)

// ApprovalDecision 表示高风险工具在线审批终态。
type ApprovalDecision string

const (
	ApprovalDecisionApproved ApprovalDecision = "approved"
	ApprovalDecisionRejected ApprovalDecision = "rejected"
	ApprovalDecisionTimeout  ApprovalDecision = "timeout"
	ApprovalDecisionAborted  ApprovalDecision = "aborted"
)

// ProviderCredential 保存业务线大模型供应商的明文凭据与接入端点（由 storage 在落库边界透明加密）。
type ProviderCredential struct {
	APIKey  string `json:"api_key,omitempty"`
	BaseURL string `json:"base_url,omitempty"`
}

// MCPCredential 保存业务线托管的下游 MCP 服务间认证凭据（由 storage 在落库边界透明加密）。
type MCPCredential struct {
	BearerToken string            `json:"bearer_token,omitempty"`
	Headers     map[string]string `json:"headers,omitempty"`
}

// ProviderCredentialView 为列表与响应使用的脱敏模型供应商视图，仅暴露密钥存在性。
type ProviderCredentialView struct {
	HasAPIKey bool   `json:"has_api_key"`
	BaseURL   string `json:"base_url,omitempty"`
}

// MCPCredentialView 为列表与响应使用的脱敏 MCP 凭据视图，仅暴露 Bearer 存在性与非敏感 Header 键名。
type MCPCredentialView struct {
	HasBearerToken bool     `json:"has_bearer_token"`
	HeaderKeys     []string `json:"header_keys,omitempty"`
}

// AppPolicy 描述跨 App / AppView / Registry 复用的白名单与限流配额配置组。
type AppPolicy struct {
	AllowedModels         []string `json:"allowed_models"`
	AllowedNacosGroups    []string `json:"allowed_nacos_groups"`
	MaxQPS                int      `json:"max_qps"`
	MaxConcurrentRuns     int      `json:"max_concurrent_runs"`
	MaxUserConcurrentRuns int      `json:"max_user_concurrent_runs"`
	DailyTokenLimit       int64    `json:"daily_token_limit"`
}

// TokenUsage 描述单次调用或汇总的多维 Token 消耗明细。
type TokenUsage struct {
	InputTokens      int `json:"input_tokens"`
	OutputTokens     int `json:"output_tokens"`
	CacheReadTokens  int `json:"cache_read_tokens"`
	CacheWriteTokens int `json:"cache_write_tokens"`
}

// App 对应 platform_apps 表完整领域实体（供内部 Registry/Service 使用，已自动完成凭据加解密）。
type App struct {
	AppID           string
	Name            string
	TokenHash       string
	ProviderConfigs map[string]ProviderCredential
	MCPConfigs      map[string]MCPCredential
	AppPolicy
	ActiveConfigID *int64
	Status         AppStatus
	CreatedAt      time.Time
	UpdatedAt      time.Time
}

// AppView 对应向管理接口 GET/PATCH 返回的脱敏业务档案（对齐 server-api.md 3.2/3.3）。
type AppView struct {
	AppID           string                            `json:"app_id"`
	Name            string                            `json:"name"`
	ProviderConfigs map[string]ProviderCredentialView `json:"provider_configs"`
	MCPConfigs      map[string]MCPCredentialView      `json:"mcp_configs"`
	AppPolicy
	ActiveConfigID *int64    `json:"active_config_id,omitempty"`
	Status         AppStatus `json:"status"`
	UpdatedAt      time.Time `json:"updated_at"`
}

// View 将含明文凭据的 App 转换为脱敏 AppView（仅暴露密钥存在性与非敏感 Header 键名）。
func (a App) View() AppView {
	providers := make(map[string]ProviderCredentialView, len(a.ProviderConfigs))
	for name, cfg := range a.ProviderConfigs {
		providers[name] = ProviderCredentialView{
			HasAPIKey: cfg.APIKey != "",
			BaseURL:   cfg.BaseURL,
		}
	}
	mcps := make(map[string]MCPCredentialView, len(a.MCPConfigs))
	for name, cfg := range a.MCPConfigs {
		var keys []string
		if len(cfg.Headers) > 0 {
			keys = make([]string, 0, len(cfg.Headers))
			for k := range cfg.Headers {
				keys = append(keys, k)
			}
			sort.Strings(keys)
		}
		mcps[name] = MCPCredentialView{
			HasBearerToken: cfg.BearerToken != "",
			HeaderKeys:     keys,
		}
	}
	policy := a.AppPolicy
	if policy.AllowedModels == nil {
		policy.AllowedModels = []string{}
	} else {
		policy.AllowedModels = append([]string(nil), policy.AllowedModels...)
	}
	if policy.AllowedNacosGroups == nil {
		policy.AllowedNacosGroups = []string{}
	} else {
		policy.AllowedNacosGroups = append([]string(nil), policy.AllowedNacosGroups...)
	}
	var activeID *int64
	if a.ActiveConfigID != nil {
		v := *a.ActiveConfigID
		activeID = &v
	}
	return AppView{
		AppID:           a.AppID,
		Name:            a.Name,
		ProviderConfigs: providers,
		MCPConfigs:      mcps,
		AppPolicy:       policy,
		ActiveConfigID:  activeID,
		Status:          a.Status,
		UpdatedAt:       a.UpdatedAt,
	}
}

// AppFilter 描述分页查询业务列表的条件。
type AppFilter struct {
	Status   *AppStatus
	Page     int
	PageSize int
}

// AppPatch 描述对业务档案的局部更新，nil 字段保持原值。
type AppPatch struct {
	AllowedModels         *[]string
	ProviderConfigs       *map[string]ProviderCredential
	MCPConfigs            *map[string]MCPCredential
	AllowedNacosGroups    *[]string
	MaxQPS                *int
	MaxConcurrentRuns     *int
	MaxUserConcurrentRuns *int
	DailyTokenLimit       *int64
	Status                *AppStatus
	UpdatedAt             time.Time
}

// AppConfig 对应 platform_app_configs 表完整存储实体。
type AppConfig struct {
	ID             int64
	AppID          string
	Name           string
	ConfigMode     ConfigMode
	ConfigYAML     *string
	NacosNamespace *string
	NacosGroup     *string
	NacosDataID    *string
	CreatedAt      time.Time
}

// AppConfigSummary 对应 GET /v1/configs 返回的裁剪配置条目（不含 app_id 与完整 config_yaml）。
type AppConfigSummary struct {
	ID             int64      `json:"id"`
	Name           string     `json:"name"`
	ConfigMode     ConfigMode `json:"config_mode"`
	NacosNamespace *string    `json:"nacos_namespace,omitempty"`
	NacosGroup     *string    `json:"nacos_group,omitempty"`
	NacosDataID    *string    `json:"nacos_data_id,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
}

// AppSnapshot 对应 platform_app_snapshots 表（冷启动 last_known_good 容灾快照）。
type AppSnapshot struct {
	AppID         string
	ConfigID      int64
	ResolvedYAML  string
	SkillManifest string
	UpdatedAt     time.Time
}

// SandboxAccount 对应 platform_sandbox_accounts 表，APIKey 为解密后的明文。
type SandboxAccount struct {
	AccountID string
	AppID     string
	UserID    string
	APIKey    string
	UpdatedAt time.Time
}

// SessionRecord 对应 platform_sessions 表完整存储实体。
type SessionRecord struct {
	SessionID string
	AppID     string
	UserID    string
	AgentID   string
	Title     string
	Status    SessionStatus
	CreatedAt time.Time
	UpdatedAt time.Time
}

// SessionView 对应会话创建/列表/归档接口返回视图（不暴露 app_id/user_id）。
type SessionView struct {
	SessionID string        `json:"session_id"`
	AgentID   string        `json:"agent_id"`
	Title     string        `json:"title"`
	Status    SessionStatus `json:"status"`
	CreatedAt time.Time     `json:"created_at"`
	UpdatedAt *time.Time    `json:"updated_at,omitempty"`
}

// RunRecord 对应 platform_runs 表。
type RunRecord struct {
	RunID        string
	AppID        string
	UserID       string
	SessionID    string
	AgentID      string
	Ephemeral    bool
	InstanceID   string
	Status       RunStatus
	StopReason   string
	ErrorMessage string
	TokenUsage
	StartedAt time.Time
	SettledAt *time.Time
}

// RunFinish 描述 Run 结束写入 platform_runs 的终态与汇总用量。
type RunFinish struct {
	Status       RunStatus
	StopReason   string
	ErrorMessage string
	TokenUsage
	SettledAt time.Time
}

// UsageLog 对应 platform_usage_logs 表。
type UsageLog struct {
	ID        int64
	RunID     string
	AppID     string
	UserID    string
	SessionID string
	AgentID   string
	UsageType UsageType
	Provider  string
	Model     string
	TokenUsage
	DurationMS int64
	Status     string
	TraceID    string
	CreatedAt  time.Time
}

// ApprovalLog 对应 platform_approval_logs 表（只追加审计日志）。
type ApprovalLog struct {
	ID         int64
	RunID      string
	AppID      string
	UserID     string
	SessionID  string
	ToolCallID string
	ToolName   string
	Arguments  string
	Decision   ApprovalDecision
	Reason     string
	CreatedAt  time.Time
	DecidedAt  time.Time
}

// PlatformStore 定义中台 9 张平台表的统一存储接缝。
// 实现层（MySQL）在边界处负责主密钥加解密、事务一致性（含 sessions 与 platform_sessions 同库事务双写）与固定平台时区按日计数。
type PlatformStore interface {
	Ping(ctx context.Context) error
	Close() error

	// 业务档案（platform_apps）
	CreateApp(ctx context.Context, app App) (AppView, error)
	GetApp(ctx context.Context, appID string) (App, error)
	GetAppByTokenHash(ctx context.Context, tokenHash string) (App, error)
	ListActiveApps(ctx context.Context) ([]App, error)
	ListApps(ctx context.Context, filter AppFilter) ([]AppView, int, error)
	PatchApp(ctx context.Context, appID string, patch AppPatch) (AppView, error)
	RotateAppToken(ctx context.Context, appID, newTokenHash string, rotatedAt time.Time) error

	// 配置与冷启动快照（platform_app_configs / platform_app_snapshots）
	CreateConfig(ctx context.Context, cfg AppConfig) (AppConfigSummary, error)
	GetConfig(ctx context.Context, appID string, configID int64) (AppConfig, error)
	ListConfigs(ctx context.Context, appID string, page, pageSize int) ([]AppConfigSummary, int, error)
	SetActiveConfig(ctx context.Context, appID string, configID int64) error
	GetSnapshot(ctx context.Context, appID string) (AppSnapshot, error)
	UpsertSnapshot(ctx context.Context, snap AppSnapshot) error

	// 沙箱账号映射（platform_sandbox_accounts）
	GetOrCreateSandboxAccount(ctx context.Context, appID, userID string, initFn func(ctx context.Context) (SandboxAccount, error)) (SandboxAccount, error)
	TouchSandboxAccount(ctx context.Context, accountID string, at time.Time) error
	ListStaleSandboxAccounts(ctx context.Context, inactiveBefore time.Time) ([]SandboxAccount, error)
	DeleteSandboxAccount(ctx context.Context, accountID string) error

	// 会话归属与 Run 生命周期（sessions + platform_sessions / platform_runs）
	// CreatePersistentSession 在同一个数据库事务内原子插入 SDK sessions 与平台 platform_sessions。
	CreatePersistentSession(ctx context.Context, rec SessionRecord, header store.SessionHeader) (SessionView, error)
	GetSession(ctx context.Context, appID, userID, sessionID string) (SessionRecord, error)
	ListSessions(ctx context.Context, appID, userID string, status SessionStatus, page, pageSize int) ([]SessionView, int, error)
	ArchiveSession(ctx context.Context, appID, userID, sessionID string, at time.Time) (SessionView, error)
	TouchSession(ctx context.Context, sessionID string, at time.Time) error
	CreateRun(ctx context.Context, run RunRecord) error
	FinishRun(ctx context.Context, runID string, finish RunFinish) error
	ConvergeStaleRuns(ctx context.Context, errMessage string, at time.Time) (int64, error)

	// 日配额计数与审计流水（platform_daily_usage / platform_usage_logs / platform_approval_logs）
	GetDailyUsage(ctx context.Context, appID, statDate string) (int64, error)
	AddDailyUsage(ctx context.Context, appID, statDate string, deltaTokens int64, at time.Time) (int64, error)
	AppendUsageLog(ctx context.Context, log UsageLog) error
	AppendApprovalLog(ctx context.Context, log ApprovalLog) error
}

// SessionStoreProvider 按 ephemeral 模式返回底层会话转录存储工厂（MySQL 或内存实现）。
type SessionStoreProvider interface {
	ForRun(ephemeral bool) store.Factory
}
