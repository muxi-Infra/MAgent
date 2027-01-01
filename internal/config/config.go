// Package config 加载 Agent 中台服务的基础配置。
package config

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"fmt"
	"io"
	"maps"
	"net"
	"net/netip"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	mysqldriver "github.com/go-sql-driver/mysql"
	"go.yaml.in/yaml/v4"
)

const (
	defaultListenAddr             = ":8080"
	defaultShutdownTimeout        = 30 * time.Second
	defaultTimezone               = "Asia/Shanghai"
	defaultApprovalTimeout        = 120 * time.Second
	defaultSSEHeartbeatInterval   = 15 * time.Second
	defaultMCPToolTimeout         = 30 * time.Second
	defaultMaxMCPToolTimeout      = 60 * time.Second
	defaultMaxMCPResponseBytes    = 5 * 1024 * 1024
	defaultRunEventBufferSize     = 256
	defaultUserMaxConcurrentRuns  = 3
	defaultUserMaxSandboxRuns     = 1
	defaultSkillTTL               = 5 * time.Minute
	defaultMCPTTL                 = 1 * time.Minute
	defaultMCPCircuitThreshold    = 5
	defaultMCPCircuitCooldown     = 30 * time.Second
	defaultModelsFile             = "configs/models.yaml"
	defaultOSSRegion              = "us-east-1"
	defaultOSSTimeout             = 30 * time.Second
	defaultShellBerthTimeout      = 30 * time.Second
	defaultShellBerthOfficialDir  = "/official"
	defaultLocalSandboxTimeout    = 30 * time.Second
	defaultSandboxIdleAccountDays = 30
	defaultTelemetryServiceName   = "magent-platform"
	defaultTelemetryContentMode   = "redacted"
	defaultTelemetryMaxAttrBytes  = 32768
	defaultTelemetryExportTimeout = 5 * time.Second
	defaultTelemetryMaxQueueSize  = 2048
	defaultProviderContextWindow  = 128000
	defaultProviderMaxTokens      = 16384
)

const (
	SandboxProviderNone       = ""
	SandboxProviderShellBerth = "shellberth"
	SandboxProviderLocal      = "local"
)

// ServerConfig 描述 HTTP 服务监听、停机窗口、管理令牌、主密钥与统一计日时区配置。
type ServerConfig struct {
	Addr             string            `yaml:"addr"`
	ShutdownTimeout  time.Duration     `yaml:"shutdownTimeout"`
	AdminToken       string            `yaml:"adminToken" json:"-"`
	MasterKey        string            `yaml:"masterKey" json:"-"`
	ActiveKeyVersion string            `yaml:"activeKeyVersion"`
	MasterKeys       map[string]string `yaml:"masterKeys" json:"-"`
	Timezone         string            `yaml:"timezone"`
}

// MySQLConfig 描述 MySQL 持久层连接配置。
type MySQLConfig struct {
	DSN string `yaml:"dsn" json:"-"`
}

// NacosConfig 描述 Nacos 配置与 Skill 仓库客户端配置。
type NacosConfig struct {
	ServerAddr    string        `yaml:"serverAddr"`
	Namespace     string        `yaml:"namespace"`
	Username      string        `yaml:"username"`
	Password      string        `yaml:"password" json:"-"`
	AccessKey     string        `yaml:"accessKey" json:"-"`
	SecretKey     string        `yaml:"secretKey" json:"-"`
	IdentityKey   string        `yaml:"identityKey" json:"-"`
	IdentityValue string        `yaml:"identityValue" json:"-"`
	CacheDir      string        `yaml:"cacheDir"`
	SkillTTL      time.Duration `yaml:"skillTTL"`
	MCPTTL        time.Duration `yaml:"mcpTTL"`
}

// OSSConfig 描述对象存储 OffloadStore 连接配置（支持 S3 兼容协议，如七牛云 Kodo、MinIO、阿里云 OSS、AWS S3）。
type OSSConfig struct {
	Endpoint        string        `yaml:"endpoint"`
	Bucket          string        `yaml:"bucket"`
	Region          string        `yaml:"region"`
	AccessKeyID     string        `yaml:"accessKeyId" json:"-"`
	AccessKeySecret string        `yaml:"accessKeySecret" json:"-"`
	Prefix          string        `yaml:"prefix"`
	ForcePathStyle  *bool         `yaml:"forcePathStyle"`
	Timeout         time.Duration `yaml:"timeout"`
}

// UsePathStyle 返回是否启用 Path-Style 寻址（未显式配置时默认 true，适配七牛云 Kodo 与本地 MinIO）。
func (c OSSConfig) UsePathStyle() bool {
	if c.ForcePathStyle == nil {
		return true
	}
	return *c.ForcePathStyle
}

// HasAny 返回对象存储配置是否设置了任意必填凭据或端点字段。
func (c OSSConfig) HasAny() bool {
	return strings.TrimSpace(c.Endpoint) != "" ||
		strings.TrimSpace(c.Bucket) != "" ||
		strings.TrimSpace(c.AccessKeyID) != "" ||
		strings.TrimSpace(c.AccessKeySecret) != ""
}

func (c OSSConfig) validate(prefix string) error {
	if c.Timeout <= 0 {
		return fmt.Errorf("config: %s.timeout must be positive", prefix)
	}
	if c.Endpoint != "" && !validHTTPURL(c.Endpoint) {
		return fmt.Errorf("config: invalid %s.endpoint", prefix)
	}
	if c.Region != "" && (strings.IndexFunc(c.Region, unicode.IsSpace) >= 0 || strings.IndexFunc(c.Region, unicode.IsControl) >= 0) {
		return fmt.Errorf("config: invalid %s.region", prefix)
	}
	if !paired(c.AccessKeyID, c.AccessKeySecret) {
		return fmt.Errorf("config: %s.accessKeyId and accessKeySecret must be configured together", prefix)
	}
	return nil
}

func (c OSSConfig) validateRequired(prefix string) error {
	if !c.HasAny() {
		return nil
	}
	if strings.TrimSpace(c.Endpoint) == "" || strings.TrimSpace(c.Bucket) == "" ||
		strings.TrimSpace(c.AccessKeyID) == "" || strings.TrimSpace(c.AccessKeySecret) == "" {
		return fmt.Errorf("config: %s requires endpoint, bucket, accessKeyId and accessKeySecret when enabled", prefix)
	}
	if !validHTTPURL(c.Endpoint) {
		return fmt.Errorf("config: invalid %s.endpoint", prefix)
	}
	return nil
}

// EffectiveRegion 返回最终用于 SigV4 签名的 Region（未配置或环境变量展开为空时回退默认 us-east-1）。
func (c OSSConfig) EffectiveRegion() string {
	if strings.TrimSpace(c.Region) == "" {
		return defaultOSSRegion
	}
	return c.Region
}

var shellBerthAppIDRegexp = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,30}$`)

// ValidShellBerthAppID 校验标识是否符合 ShellBerth 应用标识规则（小写字母开头，1–31 位小写字母/数字/下划线/连字符）。
func ValidShellBerthAppID(id string) bool {
	return shellBerthAppIDRegexp.MatchString(id)
}

// ShellBerthConfig 描述云端沙箱网关接入配置。
type ShellBerthConfig struct {
	BaseURL         string        `yaml:"baseUrl"`
	AdminKey        string        `yaml:"adminKey" json:"-"`
	OfficialDir     string        `yaml:"officialDir"`
	AppsS3          OSSConfig     `yaml:"appsS3"`
	Timeout         time.Duration `yaml:"timeout"`
	IdleAccountDays int           `yaml:"idleAccountDays"`
}

// EffectiveOfficialDir 返回沙箱内只读 Skill 挂载根目录（未显式配置时默认 /official）。
func (c ShellBerthConfig) EffectiveOfficialDir() string {
	if s := strings.TrimSpace(c.OfficialDir); s != "" {
		return path.Clean(s)
	}
	return defaultShellBerthOfficialDir
}

// HasAppsS3 返回是否配置了用于同步 /official 只读技能目录的独立 S3 桶。
func (c ShellBerthConfig) HasAppsS3() bool {
	return c.AppsS3.HasAny()
}

// LocalSandboxConfig 描述本地开发与测试使用的隔离目录沙箱配置。
type LocalSandboxConfig struct {
	RootDir string        `yaml:"rootDir"`
	Timeout time.Duration `yaml:"timeout"`
}

// SandboxConfig 描述统一沙箱配置，按 provider 路由至云端 ShellBerth 或本地开发沙箱。
type SandboxConfig struct {
	Provider   string             `yaml:"provider"`
	ShellBerth ShellBerthConfig   `yaml:"shellBerth"`
	Local      LocalSandboxConfig `yaml:"local"`
}

// SSRFConfig 描述出站请求允许与禁止的域名及网段规则。
type SSRFConfig struct {
	AllowedDomains []string `yaml:"allowedDomains"`
	AllowedCIDRs   []string `yaml:"allowedCidrs"`
	BlockedCIDRs   []string `yaml:"blockedCidrs"`
}

// LimitsConfig 描述全局运行期并发、超时与缓冲硬限配置。
type LimitsConfig struct {
	MaxTurns                   int           `yaml:"maxTurns"`
	MaxToolCalls               int           `yaml:"maxToolCalls"`
	ApprovalTimeout            time.Duration `yaml:"approvalTimeout"`
	SSEHeartbeatInterval       time.Duration `yaml:"sseHeartbeatInterval"`
	MCPToolTimeout             time.Duration `yaml:"mcpToolTimeout"`
	MaxMCPToolTimeout          time.Duration `yaml:"maxMcpToolTimeout"`
	MaxMCPResponseBytes        int64         `yaml:"maxMcpResponseBytes"`
	MCPCircuitFailureThreshold int           `yaml:"mcpCircuitFailureThreshold"`
	MCPCircuitCooldown         time.Duration `yaml:"mcpCircuitCooldown"`
	RunEventBufferSize         int           `yaml:"runEventBufferSize"`
	DefaultUserConcurrentRuns  int           `yaml:"defaultUserConcurrentRuns"`
	UserSandboxConcurrentRuns  int           `yaml:"userSandboxConcurrentRuns"`
}

// TelemetryConfig 描述 OpenTelemetry 分布式追踪配置（兼容 CozeLoop / 通用 OTLP/HTTP 后端）。
type TelemetryConfig struct {
	Enabled            bool              `yaml:"enabled"`
	ServiceName        string            `yaml:"serviceName"`
	OTLPTracesEndpoint string            `yaml:"otlpTracesEndpoint"`
	OTLPHeaders        map[string]string `yaml:"otlpHeaders" json:"-"`
	SampleRatio        *float64          `yaml:"sampleRatio"`
	ContentCapture     string            `yaml:"contentCapture"`
	MaxAttributeBytes  int               `yaml:"maxAttributeBytes"`
	ExportTimeout      time.Duration     `yaml:"exportTimeout"`
	MaxQueueSize       int               `yaml:"maxQueueSize"`
}

func (t TelemetryConfig) EffectiveServiceName() string {
	if s := strings.TrimSpace(t.ServiceName); s != "" {
		return s
	}
	return defaultTelemetryServiceName
}

func (t TelemetryConfig) EffectiveSampleRatio() float64 {
	if t.SampleRatio == nil {
		return 1.0
	}
	return *t.SampleRatio
}

func (t TelemetryConfig) EffectiveContentCapture() string {
	if s := strings.TrimSpace(t.ContentCapture); s != "" {
		return s
	}
	return defaultTelemetryContentMode
}

func (t TelemetryConfig) EffectiveMaxAttributeBytes() int {
	if t.MaxAttributeBytes > 0 {
		return t.MaxAttributeBytes
	}
	return defaultTelemetryMaxAttrBytes
}

func (t TelemetryConfig) EffectiveExportTimeout() time.Duration {
	if t.ExportTimeout > 0 {
		return t.ExportTimeout
	}
	return defaultTelemetryExportTimeout
}

func (t TelemetryConfig) EffectiveMaxQueueSize() int {
	if t.MaxQueueSize > 0 {
		return t.MaxQueueSize
	}
	return defaultTelemetryMaxQueueSize
}

// ProviderConfig 描述平台托管的大模型统一网关配置（唯一模型入口）。
// syncModels 开启时从网关 /v1/models 动态发现模型，apiKey 在 serve 模式下为必填凭据。
type ProviderConfig struct {
	API                  string `yaml:"api"`
	BaseURL              string `yaml:"baseUrl"`
	APIKey               string `yaml:"apiKey" json:"-"`
	SyncModels           bool   `yaml:"syncModels"`
	DefaultContextWindow int    `yaml:"defaultContextWindow"`
	DefaultMaxTokens     int    `yaml:"defaultMaxTokens"`
}

// DeclaredMCPConfig 描述 server.yaml 中声明的业务 MCP 凭据。
type DeclaredMCPConfig struct {
	BearerToken string            `yaml:"bearerToken" json:"-"`
	Headers     map[string]string `yaml:"headers"`
}

// DeclaredAppSourceConfig 描述声明式业务配置的来源（nacos 或 file 二选一）。
type DeclaredAppSourceConfig struct {
	Name   string `yaml:"name"`
	Mode   string `yaml:"mode"`
	File   string `yaml:"file"`
	Group  string `yaml:"group"`
	DataID string `yaml:"dataId"`
}

// DeclaredAppConfig 描述在 server.yaml 中声明式注册并同步的业务线档案。
type DeclaredAppConfig struct {
	AppID                 string                       `yaml:"appId"`
	Name                  string                       `yaml:"name"`
	Token                 string                       `yaml:"token" json:"-"`
	AllowedModels         []string                     `yaml:"allowedModels"`
	AllowedNacosGroups    []string                     `yaml:"allowedNacosGroups"`
	AllowedMCPServers     []string                     `yaml:"allowedMcpServers"`
	MaxQPS                int                          `yaml:"maxQps"`
	MaxConcurrentRuns     int                          `yaml:"maxConcurrentRuns"`
	MaxUserConcurrentRuns int                          `yaml:"maxUserConcurrentRuns"`
	DailyTokenLimit       int64                        `yaml:"dailyTokenLimit"`
	MCPConfigs            map[string]DeclaredMCPConfig `yaml:"mcpConfigs"`
	SandboxAppID          string                       `yaml:"sandboxAppId"`
	SandboxAppKey         string                       `yaml:"sandboxAppKey" json:"-"`
	Config                DeclaredAppSourceConfig      `yaml:"config"`
}

// EffectiveSandboxAppID 返回该业务在 ShellBerth 中使用的应用标识（未显式指定时直接复用 AppID）。
func (a DeclaredAppConfig) EffectiveSandboxAppID() string {
	if s := strings.TrimSpace(a.SandboxAppID); s != "" {
		return s
	}
	return strings.TrimSpace(a.AppID)
}

// SkillsConfig 描述平台本地 Skill 目录配置（供业务 skillSources(from: local) 引用）。
type SkillsConfig struct {
	LocalRootDir string `yaml:"localRootDir"`
}

// Config 描述中台进程启动所需的平台级静态配置。
type Config struct {
	Server          ServerConfig              `yaml:"server"`
	MySQL           MySQLConfig               `yaml:"mysql"`
	Nacos           NacosConfig               `yaml:"nacos"`
	Skills          SkillsConfig              `yaml:"skills"`
	OSS             OSSConfig                 `yaml:"oss"`
	Sandbox         SandboxConfig             `yaml:"sandbox"`
	SSRF            SSRFConfig                `yaml:"ssrf"`
	Limits          LimitsConfig              `yaml:"limits"`
	Telemetry       TelemetryConfig           `yaml:"telemetry"`
	Providers       map[string]ProviderConfig `yaml:"providers"`
	ModelsFile      string                    `yaml:"modelsFile"`
	DefaultProvider string                    `yaml:"defaultProvider"`
	DefaultModel    string                    `yaml:"defaultModel"`
	Apps            []DeclaredAppConfig       `yaml:"apps"`
}

// Default 返回带默认值的配置对象。
func Default() Config {
	var cfg Config
	cfg.ApplyDefaults()
	return cfg
}

// ApplyDefaults 回填未设置的默认配置项。
func (c *Config) ApplyDefaults() {
	if strings.TrimSpace(c.Server.Addr) == "" {
		c.Server.Addr = defaultListenAddr
	}
	if c.Server.ShutdownTimeout <= 0 {
		c.Server.ShutdownTimeout = defaultShutdownTimeout
	}
	if c.Server.ActiveKeyVersion == "" {
		c.Server.ActiveKeyVersion = "v1"
	}
	if strings.TrimSpace(c.Server.Timezone) == "" {
		c.Server.Timezone = defaultTimezone
	}
	if c.Nacos.SkillTTL <= 0 {
		c.Nacos.SkillTTL = defaultSkillTTL
	}
	if c.Nacos.MCPTTL <= 0 {
		c.Nacos.MCPTTL = defaultMCPTTL
	}
	if strings.TrimSpace(c.OSS.Region) == "" {
		c.OSS.Region = defaultOSSRegion
	}
	if c.OSS.Timeout <= 0 {
		c.OSS.Timeout = defaultOSSTimeout
	}
	if c.Sandbox.ShellBerth.Timeout <= 0 {
		c.Sandbox.ShellBerth.Timeout = defaultShellBerthTimeout
	}
	if strings.TrimSpace(c.Sandbox.ShellBerth.OfficialDir) == "" {
		c.Sandbox.ShellBerth.OfficialDir = defaultShellBerthOfficialDir
	}
	if strings.TrimSpace(c.Sandbox.ShellBerth.AppsS3.Region) == "" {
		c.Sandbox.ShellBerth.AppsS3.Region = defaultOSSRegion
	}
	if c.Sandbox.ShellBerth.AppsS3.Timeout <= 0 {
		c.Sandbox.ShellBerth.AppsS3.Timeout = defaultOSSTimeout
	}
	if c.Sandbox.ShellBerth.IdleAccountDays <= 0 {
		c.Sandbox.ShellBerth.IdleAccountDays = defaultSandboxIdleAccountDays
	}
	if c.Sandbox.Local.Timeout <= 0 {
		c.Sandbox.Local.Timeout = defaultLocalSandboxTimeout
	}
	if c.Limits.ApprovalTimeout <= 0 {
		c.Limits.ApprovalTimeout = defaultApprovalTimeout
	}
	if c.Limits.SSEHeartbeatInterval <= 0 {
		c.Limits.SSEHeartbeatInterval = defaultSSEHeartbeatInterval
	}
	if c.Limits.MCPToolTimeout <= 0 {
		c.Limits.MCPToolTimeout = defaultMCPToolTimeout
	}
	if c.Limits.MaxMCPToolTimeout <= 0 {
		c.Limits.MaxMCPToolTimeout = defaultMaxMCPToolTimeout
	}
	if c.Limits.MaxMCPResponseBytes <= 0 {
		c.Limits.MaxMCPResponseBytes = defaultMaxMCPResponseBytes
	}
	if c.Limits.MCPCircuitFailureThreshold <= 0 {
		c.Limits.MCPCircuitFailureThreshold = defaultMCPCircuitThreshold
	}
	if c.Limits.MCPCircuitCooldown <= 0 {
		c.Limits.MCPCircuitCooldown = defaultMCPCircuitCooldown
	}
	if c.Limits.RunEventBufferSize <= 0 {
		c.Limits.RunEventBufferSize = defaultRunEventBufferSize
	}
	if c.Limits.DefaultUserConcurrentRuns <= 0 {
		c.Limits.DefaultUserConcurrentRuns = defaultUserMaxConcurrentRuns
	}
	// 单用户沙箱并发在 Phase 1 固定为 1，防止同一工作区清场竞争。
	c.Limits.UserSandboxConcurrentRuns = defaultUserMaxSandboxRuns
	if strings.TrimSpace(c.ModelsFile) == "" {
		c.ModelsFile = defaultModelsFile
	}
	c.applyProviderDefaults()
}

// applyProviderDefaults 只在字段缺省（零值）时回填网关默认窗口，负值留给 Validate 拒绝。
func (c *Config) applyProviderDefaults() {
	if len(c.Providers) == 0 {
		return
	}
	// 复制 map 后再回写，避免 ApplyDefaults 修改调用方共享的 map。
	cloned := make(map[string]ProviderConfig, len(c.Providers))
	for name, p := range c.Providers {
		if p.DefaultContextWindow == 0 {
			p.DefaultContextWindow = defaultProviderContextWindow
		}
		if p.DefaultMaxTokens == 0 {
			p.DefaultMaxTokens = min(defaultProviderMaxTokens, p.DefaultContextWindow)
		}
		cloned[name] = p
	}
	c.Providers = cloned
}

// Validate 校验全局配置的必填边界与合法性（阻止未经 ApplyDefaults 初始化的零值配置通过校验）。
func (c *Config) Validate() error {
	if strings.TrimSpace(c.ModelsFile) == "" {
		return fmt.Errorf("config: modelsFile is required")
	}
	if strings.TrimSpace(c.Server.Addr) == "" {
		return fmt.Errorf("config: server.addr is required")
	}
	if c.Server.ShutdownTimeout <= 0 {
		return fmt.Errorf("config: server.shutdownTimeout must be positive")
	}
	tz := strings.TrimSpace(c.Server.Timezone)
	if tz == "" || tz == "Local" || tz != c.Server.Timezone {
		return fmt.Errorf("config: server.timezone must be an explicit IANA timezone")
	}
	if _, err := time.LoadLocation(tz); err != nil {
		return fmt.Errorf("config: invalid server.timezone")
	}
	if err := c.Server.validateKeyVersions(); err != nil {
		return err
	}
	switch c.Sandbox.Provider {
	case SandboxProviderNone, SandboxProviderShellBerth, SandboxProviderLocal:
	default:
		return fmt.Errorf("config: invalid sandbox.provider (must be \"\", %q or %q)", SandboxProviderShellBerth, SandboxProviderLocal)
	}
	if c.Sandbox.ShellBerth.Timeout <= 0 || c.Sandbox.ShellBerth.IdleAccountDays <= 0 || c.Sandbox.Local.Timeout <= 0 || c.Nacos.SkillTTL <= 0 || c.Nacos.MCPTTL <= 0 {
		return fmt.Errorf("config: sandbox.shellBerth.timeout, sandbox.shellBerth.idleAccountDays, sandbox.local.timeout, nacos.skillTTL and nacos.mcpTTL must be positive")
	}
	if c.Sandbox.ShellBerth.BaseURL != "" && !validHTTPURL(c.Sandbox.ShellBerth.BaseURL) {
		return fmt.Errorf("config: invalid sandbox.shellBerth.baseUrl")
	}
	if c.Sandbox.ShellBerth.OfficialDir != "" && !validSandboxReadOnlyDir(c.Sandbox.ShellBerth.OfficialDir) {
		return fmt.Errorf("config: invalid sandbox.shellBerth.officialDir")
	}
	if err := c.OSS.validate("oss"); err != nil {
		return err
	}
	if err := c.Sandbox.ShellBerth.AppsS3.validate("sandbox.shellBerth.appsS3"); err != nil {
		return err
	}
	if c.Sandbox.Local.RootDir != "" && (strings.TrimSpace(c.Sandbox.Local.RootDir) == "" || strings.ContainsRune(c.Sandbox.Local.RootDir, 0)) {
		return fmt.Errorf("config: invalid sandbox.local.rootDir")
	}
	if !paired(c.Nacos.Username, c.Nacos.Password) {
		return fmt.Errorf("config: nacos.username and nacos.password must be configured together")
	}
	if !paired(c.Nacos.AccessKey, c.Nacos.SecretKey) {
		return fmt.Errorf("config: nacos.accessKey and nacos.secretKey must be configured together")
	}
	if err := c.SSRF.validate(); err != nil {
		return err
	}
	if c.Limits.MaxTurns < 0 || c.Limits.MaxToolCalls < 0 {
		return fmt.Errorf("config: limits.maxTurns and limits.maxToolCalls must be non-negative")
	}
	if c.Limits.MaxMCPToolTimeout > defaultMaxMCPToolTimeout {
		return fmt.Errorf("config: maxMcpToolTimeout exceeds 60s")
	}
	if c.Limits.MaxMCPResponseBytes > defaultMaxMCPResponseBytes {
		return fmt.Errorf("config: maxMcpResponseBytes exceeds 5 MiB")
	}
	if c.Limits.ApprovalTimeout <= 0 || c.Limits.SSEHeartbeatInterval <= 0 {
		return fmt.Errorf("config: limits.approvalTimeout and limits.sseHeartbeatInterval must be positive")
	}
	if c.Limits.MCPToolTimeout <= 0 || c.Limits.MaxMCPToolTimeout <= 0 {
		return fmt.Errorf("config: mcpToolTimeout and maxMcpToolTimeout must be positive")
	}
	if c.Limits.MCPToolTimeout > c.Limits.MaxMCPToolTimeout {
		return fmt.Errorf("config: mcpToolTimeout (%s) exceeds maxMcpToolTimeout (%s)", c.Limits.MCPToolTimeout, c.Limits.MaxMCPToolTimeout)
	}
	if c.Limits.MaxMCPResponseBytes <= 0 || c.Limits.RunEventBufferSize <= 0 || c.Limits.DefaultUserConcurrentRuns <= 0 {
		return fmt.Errorf("config: size and concurrency limits must be positive")
	}
	if c.Limits.UserSandboxConcurrentRuns != defaultUserMaxSandboxRuns {
		return fmt.Errorf("config: limits.userSandboxConcurrentRuns must be %d", defaultUserMaxSandboxRuns)
	}
	if c.Telemetry.OTLPTracesEndpoint != "" && !validHTTPURL(c.Telemetry.OTLPTracesEndpoint) {
		return fmt.Errorf("config: invalid telemetry.otlpTracesEndpoint")
	}
	if c.Telemetry.SampleRatio != nil && (*c.Telemetry.SampleRatio < 0 || *c.Telemetry.SampleRatio > 1) {
		return fmt.Errorf("config: telemetry.sampleRatio must be in [0, 1]")
	}
	if c.Telemetry.ExportTimeout < 0 || c.Telemetry.MaxAttributeBytes < 0 || c.Telemetry.MaxQueueSize < 0 {
		return fmt.Errorf("config: telemetry timeout and size limits must be non-negative")
	}
	switch strings.ToLower(strings.TrimSpace(c.Telemetry.ContentCapture)) {
	case "", "off", "metadata_only", "redacted", "full":
	default:
		return fmt.Errorf("config: invalid telemetry.contentCapture %q", c.Telemetry.ContentCapture)
	}
	if err := validateProviders(c.Providers); err != nil {
		return err
	}
	if err := validateDeclaredApps(c.Apps); err != nil {
		return err
	}
	return nil
}

func validateDeclaredApps(apps []DeclaredAppConfig) error {
	seenIDs := make(map[string]struct{}, len(apps))
	seenTokens := make(map[string]struct{}, len(apps))
	seenSandboxIDs := make(map[string]string, len(apps))
	for i, app := range apps {
		id := strings.TrimSpace(app.AppID)
		if id == "" || strings.TrimSpace(app.Name) == "" || strings.TrimSpace(app.Token) == "" {
			return fmt.Errorf("config: apps[%d] requires appId, name and token", i)
		}
		if _, dup := seenIDs[id]; dup {
			return fmt.Errorf("config: duplicate appId %q in apps", id)
		}
		seenIDs[id] = struct{}{}
		if _, dup := seenTokens[app.Token]; dup {
			return fmt.Errorf("config: duplicate token detected in apps.%s", id)
		}
		seenTokens[app.Token] = struct{}{}
		if app.MaxQPS < 0 || app.DailyTokenLimit < 0 || app.MaxConcurrentRuns < 0 || app.MaxUserConcurrentRuns < 0 {
			return fmt.Errorf("config: apps.%s quota and concurrency limits must be non-negative", id)
		}
		maxConc := app.MaxConcurrentRuns
		if maxConc == 0 {
			maxConc = 100
		}
		maxUserConc := app.MaxUserConcurrentRuns
		if maxUserConc == 0 {
			maxUserConc = 3
		}
		if maxUserConc > maxConc {
			return fmt.Errorf("config: apps.%s maxUserConcurrentRuns (%d) exceeds maxConcurrentRuns (%d)", id, maxUserConc, maxConc)
		}
		for _, m := range app.AllowedModels {
			if strings.TrimSpace(m) == "" {
				return fmt.Errorf("config: apps.%s.allowedModels contains empty entry", id)
			}
		}
		for _, g := range app.AllowedNacosGroups {
			if strings.TrimSpace(g) == "" {
				return fmt.Errorf("config: apps.%s.allowedNacosGroups contains empty entry", id)
			}
		}
		for _, m := range app.AllowedMCPServers {
			if strings.TrimSpace(m) == "" {
				return fmt.Errorf("config: apps.%s.allowedMcpServers contains empty entry", id)
			}
		}
		if strings.TrimSpace(app.SandboxAppID) != "" && !ValidShellBerthAppID(strings.TrimSpace(app.SandboxAppID)) {
			return fmt.Errorf("config: apps.%s.sandboxAppId must match ^[a-z][a-z0-9_-]{0,30}$", id)
		}
		if app.SandboxAppKey != "" {
			if strings.TrimSpace(app.SandboxAppKey) == "" || strings.TrimSpace(app.SandboxAppKey) != app.SandboxAppKey ||
				!utf8.ValidString(app.SandboxAppKey) || strings.IndexFunc(app.SandboxAppKey, unicode.IsControl) >= 0 {
				return fmt.Errorf("config: apps.%s.sandboxAppKey is invalid", id)
			}
			if !ValidShellBerthAppID(app.EffectiveSandboxAppID()) {
				return fmt.Errorf("config: apps.%s effective sandboxAppId must match ^[a-z][a-z0-9_-]{0,30}$", id)
			}
		}
		effSBID := app.EffectiveSandboxAppID()
		if prevApp, dup := seenSandboxIDs[effSBID]; dup {
			return fmt.Errorf("config: duplicate effective sandboxAppId %q across apps %q and %q", effSBID, prevApp, id)
		}
		seenSandboxIDs[effSBID] = id
		switch strings.TrimSpace(app.Config.Mode) {
		case "file":
			if strings.TrimSpace(app.Config.File) == "" {
				return fmt.Errorf("config: apps.%s.config.file is required when mode is file", id)
			}
			if strings.TrimSpace(app.Config.Group) != "" || strings.TrimSpace(app.Config.DataID) != "" {
				return fmt.Errorf("config: apps.%s.config cannot set group/dataId when mode is file", id)
			}
		case "nacos":
			if strings.TrimSpace(app.Config.Group) == "" || strings.TrimSpace(app.Config.DataID) == "" {
				return fmt.Errorf("config: apps.%s.config.group and dataId are required when mode is nacos", id)
			}
			if strings.TrimSpace(app.Config.File) != "" {
				return fmt.Errorf("config: apps.%s.config.file cannot be set when mode is nacos", id)
			}
		default:
			return fmt.Errorf("config: apps.%s.config.mode must be \"file\" or \"nacos\"", id)
		}
	}
	return nil
}

func validateProviders(providers map[string]ProviderConfig) error {
	for name, p := range providers {
		if !ValidModelID(name, 64) {
			return fmt.Errorf("config: invalid provider name %q", name)
		}
		switch p.API {
		case "openai-completions", "openai-responses", "anthropic-messages", "google-generative-ai":
		default:
			return fmt.Errorf("config: providers.%s.api is invalid", name)
		}
		if !validHTTPURL(p.BaseURL) || strings.ContainsAny(p.BaseURL, "?#") {
			return fmt.Errorf("config: providers.%s.baseUrl is invalid", name)
		}
		if p.APIKey != "" {
			if strings.TrimSpace(p.APIKey) != p.APIKey || !utf8.ValidString(p.APIKey) || strings.IndexFunc(p.APIKey, unicode.IsControl) >= 0 {
				return fmt.Errorf("config: providers.%s.apiKey is invalid", name)
			}
		}
		if p.DefaultContextWindow <= 0 || p.DefaultMaxTokens <= 0 || p.DefaultMaxTokens > p.DefaultContextWindow {
			return fmt.Errorf("config: providers.%s requires positive defaultContextWindow and defaultMaxTokens <= defaultContextWindow", name)
		}
	}
	return nil
}

func paired(a, b string) bool {
	return (strings.TrimSpace(a) == "") == (strings.TrimSpace(b) == "")
}

func validHTTPURL(raw string) bool {
	if !utf8.ValidString(raw) || raw != strings.TrimSpace(raw) || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return false
	}
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "https" || u.Scheme == "http") && u.Hostname() != "" && u.User == nil
}

// validSandboxReadOnlyDir 校验沙箱只读技能挂载目录（必须为干净绝对路径，禁止包含 ".."、空白/控制字符或覆盖 /workspace）。
func validSandboxReadOnlyDir(raw string) bool {
	if raw == "" || raw != strings.TrimSpace(raw) || !utf8.ValidString(raw) || !strings.HasPrefix(raw, "/") {
		return false
	}
	if strings.ContainsRune(raw, '\\') || strings.IndexFunc(raw, func(r rune) bool { return unicode.IsControl(r) || unicode.IsSpace(r) }) >= 0 {
		return false
	}
	for seg := range strings.SplitSeq(raw, "/") {
		if seg == ".." {
			return false
		}
	}
	cleaned := path.Clean(raw)
	return cleaned != "/" && cleaned != "/workspace" && !strings.HasPrefix(cleaned, "/workspace/")
}

var bracedEnvPattern = regexp.MustCompile(`\$\{[A-Za-z_][A-Za-z0-9_]*\}`)

// expandBracedEnv 仅展开显式 ${VAR} 环境变量占位符，保留密码与 DSN 中裸露的 $xxx 字面量。
func expandBracedEnv(s string) string {
	if !strings.Contains(s, "${") {
		return s
	}
	return bracedEnvPattern.ReplaceAllStringFunc(s, func(match string) string {
		return os.Getenv(match[2 : len(match)-1])
	})
}

// expandStringFields 在 YAML 解析之后再展开环境变量，防止值内的 YAML 特殊字符破坏语法。
func (c *Config) expandStringFields() {
	fields := []*string{
		&c.Server.Addr,
		&c.Server.AdminToken,
		&c.Server.MasterKey,
		&c.Server.ActiveKeyVersion,
		&c.Server.Timezone,
		&c.MySQL.DSN,
		&c.Nacos.ServerAddr,
		&c.Nacos.Namespace,
		&c.Nacos.Username,
		&c.Nacos.Password,
		&c.Nacos.AccessKey,
		&c.Nacos.SecretKey,
		&c.Nacos.IdentityKey,
		&c.Nacos.IdentityValue,
		&c.Nacos.CacheDir,
		&c.Skills.LocalRootDir,
		&c.OSS.Endpoint,
		&c.OSS.Bucket,
		&c.OSS.Region,
		&c.OSS.AccessKeyID,
		&c.OSS.AccessKeySecret,
		&c.OSS.Prefix,
		&c.Sandbox.Provider,
		&c.Sandbox.ShellBerth.BaseURL,
		&c.Sandbox.ShellBerth.AdminKey,
		&c.Sandbox.ShellBerth.OfficialDir,
		&c.Sandbox.ShellBerth.AppsS3.Endpoint,
		&c.Sandbox.ShellBerth.AppsS3.Bucket,
		&c.Sandbox.ShellBerth.AppsS3.Region,
		&c.Sandbox.ShellBerth.AppsS3.AccessKeyID,
		&c.Sandbox.ShellBerth.AppsS3.AccessKeySecret,
		&c.Sandbox.ShellBerth.AppsS3.Prefix,
		&c.Sandbox.Local.RootDir,
		&c.Telemetry.ServiceName,
		&c.Telemetry.OTLPTracesEndpoint,
		&c.Telemetry.ContentCapture,
		&c.ModelsFile,
		&c.DefaultProvider,
		&c.DefaultModel,
	}
	for version, key := range c.Server.MasterKeys {
		c.Server.MasterKeys[version] = expandBracedEnv(key)
	}
	for k, v := range c.Telemetry.OTLPHeaders {
		c.Telemetry.OTLPHeaders[k] = expandBracedEnv(v)
	}
	for name, p := range c.Providers {
		p.API = expandBracedEnv(p.API)
		p.BaseURL = expandBracedEnv(p.BaseURL)
		p.APIKey = expandBracedEnv(p.APIKey)
		c.Providers[name] = p
	}
	for i := range c.Apps {
		c.Apps[i].Token = expandBracedEnv(c.Apps[i].Token)
		c.Apps[i].SandboxAppID = expandBracedEnv(c.Apps[i].SandboxAppID)
		c.Apps[i].SandboxAppKey = expandBracedEnv(c.Apps[i].SandboxAppKey)
		c.Apps[i].Config.File = expandBracedEnv(c.Apps[i].Config.File)
		c.Apps[i].Config.Group = expandBracedEnv(c.Apps[i].Config.Group)
		c.Apps[i].Config.DataID = expandBracedEnv(c.Apps[i].Config.DataID)
		for alias, mcp := range c.Apps[i].MCPConfigs {
			mcp.BearerToken = expandBracedEnv(mcp.BearerToken)
			for k, v := range mcp.Headers {
				mcp.Headers[k] = expandBracedEnv(v)
			}
			c.Apps[i].MCPConfigs[alias] = mcp
		}
	}
	for _, f := range fields {
		if *f != "" {
			*f = expandBracedEnv(*f)
		}
	}
}

// decodeSingleYAML 保留空文件的默认值。解码错误可能含有原始凭据，不向调用方传递。
func decodeSingleYAML(raw []byte, dst any) bool {
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	decoder.KnownFields(true)
	if err := decoder.Decode(dst); err != nil {
		return err == io.EOF
	}
	return decoder.Decode(&yaml.Node{}) == io.EOF
}

// Parse 从 YAML 字节流解析基础配置、按字段展开环境变量占位符并校验合法性。
func Parse(raw []byte) (Config, error) {
	// 先填默认值，显式配置的零值或负值仍需通过 Validate。
	cfg := Default()
	if !decodeSingleYAML(raw, &cfg) {
		return Config{}, fmt.Errorf("config: invalid server YAML")
	}
	cfg.applyProviderDefaults()
	cfg.expandStringFields()
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Load 从 YAML 文件读取基础配置、按字段展开环境变量占位符并校验合法性。
func Load(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	return Parse(raw)
}

// ValidKeyVersion 同时约束配置中的版本名和密文前缀。
func ValidKeyVersion(version string) bool {
	return version != "" && !strings.ContainsRune(version, ':') &&
		strings.IndexFunc(version, unicode.IsSpace) < 0 && strings.IndexFunc(version, unicode.IsControl) < 0
}

// ValidMasterKeyEncoding 校验主密钥是否为非全零的 32 字节标准 Base64（可省填充）或 64 位十六进制编码。
func ValidMasterKeyEncoding(encoded string) bool {
	var key []byte
	var err error
	switch len(encoded) {
	case 64:
		key, err = hex.DecodeString(encoded)
	case 44:
		key, err = base64.StdEncoding.Strict().DecodeString(encoded)
	case 43:
		key, err = base64.RawStdEncoding.Strict().DecodeString(encoded)
	default:
		return false
	}
	defer clear(key)
	return err == nil && len(key) == 32 && [32]byte(key) != [32]byte{}
}

// ValidateForServe 在 Validate 基础上强校验生产启动必填项、主密钥编码、MySQL DSN 库名及可选子系统字段成对完整性。
// 所有涉及凭据与连接串的校验错误均脱敏返回，绝不回显明文。
func (c *Config) ValidateForServe() error {
	if err := c.Validate(); err != nil {
		return err
	}
	if strings.TrimSpace(c.Server.AdminToken) == "" {
		return fmt.Errorf("config: server.adminToken is required")
	}
	_, keys, err := c.Server.ResolveMasterKeys()
	if err != nil {
		return err
	}
	for version, encoded := range keys {
		if !ValidMasterKeyEncoding(encoded) {
			return fmt.Errorf("config: master key %q must be a valid non-zero 32-byte base64 or hex key", version)
		}
	}
	dsn := strings.TrimSpace(c.MySQL.DSN)
	if dsn == "" {
		return fmt.Errorf("config: mysql.dsn is required")
	}
	parsedDSN, err := mysqldriver.ParseDSN(dsn)
	if err != nil || strings.TrimSpace(parsedDSN.DBName) == "" {
		return fmt.Errorf("config: invalid mysql.dsn format (database name is required)")
	}
	if err := c.OSS.validateRequired("oss"); err != nil {
		return err
	}
	hasShellBerth := strings.TrimSpace(c.Sandbox.ShellBerth.BaseURL) != "" ||
		strings.TrimSpace(c.Sandbox.ShellBerth.AdminKey) != "" ||
		c.Sandbox.ShellBerth.HasAppsS3()
	switch c.Sandbox.Provider {
	case SandboxProviderNone:
		if hasShellBerth {
			return fmt.Errorf("config: sandbox.shellBerth is configured but sandbox.provider is empty; set sandbox.provider to %q explicitly", SandboxProviderShellBerth)
		}
	case SandboxProviderShellBerth:
		if strings.TrimSpace(c.Sandbox.ShellBerth.BaseURL) == "" {
			return fmt.Errorf("config: sandbox.shellBerth requires baseUrl when sandbox.provider is %q", SandboxProviderShellBerth)
		}
		allAppsHaveSandboxKey := len(c.Apps) > 0
		for _, app := range c.Apps {
			if !ValidShellBerthAppID(app.EffectiveSandboxAppID()) {
				return fmt.Errorf("config: apps.%s effective sandboxAppId must match ^[a-z][a-z0-9_-]{0,30}$ when sandbox.provider is %q", app.AppID, SandboxProviderShellBerth)
			}
			if strings.TrimSpace(app.SandboxAppKey) == "" {
				allAppsHaveSandboxKey = false
			}
		}
		if strings.TrimSpace(c.Sandbox.ShellBerth.AdminKey) == "" && !allAppsHaveSandboxKey {
			return fmt.Errorf("config: sandbox.shellBerth requires adminKey (or sandboxAppKey on every declared app) when sandbox.provider is %q", SandboxProviderShellBerth)
		}
		if err := c.Sandbox.ShellBerth.AppsS3.validateRequired("sandbox.shellBerth.appsS3"); err != nil {
			return err
		}
	case SandboxProviderLocal:
		if hasShellBerth {
			return fmt.Errorf("config: sandbox.shellBerth cannot be set when sandbox.provider is %q", SandboxProviderLocal)
		}
	}
	if strings.TrimSpace(c.Nacos.ServerAddr) != "" && strings.TrimSpace(c.Nacos.CacheDir) == "" {
		return fmt.Errorf("config: nacos.cacheDir is required when nacos.serverAddr is set")
	}
	if err := c.Skills.validateForServe(); err != nil {
		return err
	}
	// 平台托管网关是唯一模型入口：serve 模式下全平台默认模型必须指向托管 provider 且具备非空 apiKey，缺失即启动 fail-fast。
	defaultProvider := strings.TrimSpace(c.DefaultProvider)
	if defaultProvider == "" || strings.TrimSpace(c.DefaultModel) == "" {
		return fmt.Errorf("config: defaultProvider and defaultModel are required (model access is gateway-only)")
	}
	pc, ok := c.Providers[defaultProvider]
	if !ok {
		return fmt.Errorf("config: defaultProvider %q is not managed by platform providers", defaultProvider)
	}
	if strings.TrimSpace(pc.APIKey) == "" {
		return fmt.Errorf("config: providers.%s.apiKey is required for defaultProvider", defaultProvider)
	}
	for _, app := range c.Apps {
		if strings.TrimSpace(app.Config.Mode) == "nacos" && strings.TrimSpace(c.Nacos.ServerAddr) == "" {
			return fmt.Errorf("config: nacos.serverAddr is required when apps.%s.config.mode is nacos", app.AppID)
		}
	}
	return nil
}

func (s SkillsConfig) validateForServe() error {
	raw := strings.TrimSpace(s.LocalRootDir)
	if raw == "" {
		return nil
	}
	if strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return fmt.Errorf("config: invalid skills.localRootDir")
	}
	absDir, err := filepath.Abs(raw)
	if err != nil {
		return fmt.Errorf("config: resolve skills.localRootDir: %w", err)
	}
	info, err := os.Lstat(absDir)
	if err != nil {
		return fmt.Errorf("config: skills.localRootDir %q is not accessible: %w", raw, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("config: skills.localRootDir %q must not be a symlink", raw)
	}
	if !info.IsDir() {
		return fmt.Errorf("config: skills.localRootDir %q must be a directory", raw)
	}
	return nil
}

func (s ServerConfig) validateKeyVersions() error {
	if !ValidKeyVersion(s.ActiveKeyVersion) {
		return fmt.Errorf("config: invalid server.activeKeyVersion")
	}
	if strings.TrimSpace(s.MasterKey) != "" && len(s.MasterKeys) > 0 {
		return fmt.Errorf("config: server.masterKey and server.masterKeys cannot both be set")
	}
	if len(s.MasterKeys) == 0 {
		if s.ActiveKeyVersion != "v1" {
			return fmt.Errorf("config: server.masterKey only supports v1")
		}
		return nil
	}
	for version, key := range s.MasterKeys {
		if !ValidKeyVersion(version) || strings.TrimSpace(key) == "" {
			return fmt.Errorf("config: invalid version or empty key in server.masterKeys")
		}
	}
	if _, ok := s.MasterKeys[s.ActiveKeyVersion]; !ok {
		return fmt.Errorf("config: server.activeKeyVersion missing from server.masterKeys")
	}
	return nil
}

// ResolveMasterKeys 返回独立的密钥表。配置了 masterKeys 时不合并旧 masterKey。
// 允许无存储配置的进程加载默认值，初始化存储时才要求主密钥存在。
func (s ServerConfig) ResolveMasterKeys() (activeVersion string, keys map[string]string, err error) {
	if s.ActiveKeyVersion == "" {
		s.ActiveKeyVersion = "v1"
	}
	if err := s.validateKeyVersions(); err != nil {
		return "", nil, err
	}
	if len(s.MasterKeys) > 0 {
		return s.ActiveKeyVersion, maps.Clone(s.MasterKeys), nil
	}
	if strings.TrimSpace(s.MasterKey) == "" {
		return "", nil, fmt.Errorf("config: server.masterKey or server.masterKeys required")
	}
	return "v1", map[string]string{"v1": s.MasterKey}, nil
}

func (s SSRFConfig) validate() error {
	for _, prefixes := range [][]string{s.AllowedCIDRs, s.BlockedCIDRs} {
		for i, prefix := range prefixes {
			p, err := netip.ParsePrefix(prefix)
			if err != nil || (p.Addr().Is4In6() && p.Bits() < 96) {
				return fmt.Errorf("config: invalid SSRF CIDR at index %d", i)
			}
		}
	}
	for i, domain := range s.AllowedDomains {
		if !ValidDomainRule(domain) {
			return fmt.Errorf("config: invalid ssrf.allowedDomains[%d]", i)
		}
	}
	return nil
}

// EffectiveSSRF 返回合并中台自身基础设施显式 IP 与平台托管网关域名后的 SSRF 规则副本（不修改原配置）。
// 会从 MySQL DSN、Nacos ServerAddr、ShellBerth BaseURL 与 OSS Endpoint 中提取 IP 字面量追加至 BlockedCIDRs，
// 并将平台托管网关的 DNS 域名加入 AllowedDomains；IP 字面量网关仍需显式配置 ssrf.allowedCidrs。
func (c Config) EffectiveSSRF() SSRFConfig {
	out := SSRFConfig{
		AllowedDomains: slices.Clone(c.SSRF.AllowedDomains),
		AllowedCIDRs:   slices.Clone(c.SSRF.AllowedCIDRs),
		BlockedCIDRs:   slices.Clone(c.SSRF.BlockedCIDRs),
	}
	seen := make(map[string]struct{}, len(out.BlockedCIDRs)+4)
	for _, raw := range out.BlockedCIDRs {
		if p, err := netip.ParsePrefix(raw); err == nil {
			seen[p.Masked().String()] = struct{}{}
		} else {
			seen[raw] = struct{}{}
		}
	}
	addHostIP := func(host string) {
		host = strings.TrimSpace(host)
		if host == "" {
			return
		}
		addr, err := netip.ParseAddr(host)
		if err != nil || addr.Zone() != "" {
			return
		}
		addr = addr.Unmap()
		prefix := netip.PrefixFrom(addr, addr.BitLen()).String()
		if _, exists := seen[prefix]; exists {
			return
		}
		seen[prefix] = struct{}{}
		out.BlockedCIDRs = append(out.BlockedCIDRs, prefix)
	}

	if dsn := strings.TrimSpace(c.MySQL.DSN); dsn != "" {
		if parsed, err := mysqldriver.ParseDSN(dsn); err == nil && parsed.Addr != "" {
			addHostIP(extractEndpointHost(parsed.Addr))
		}
	}
	for item := range strings.SplitSeq(c.Nacos.ServerAddr, ",") {
		addHostIP(extractEndpointHost(item))
	}
	addHostIP(extractEndpointHost(c.Sandbox.ShellBerth.BaseURL))
	addHostIP(extractEndpointHost(c.Sandbox.ShellBerth.AppsS3.Endpoint))
	addHostIP(extractEndpointHost(c.OSS.Endpoint))

	// 平台托管网关的 DNS 域名属于平台级可信出站目标，自动加入域名放行；
	// IP 字面量不自动放大 allowedCidrs，统一要求管理员显式配置，避免业务侧借网关网段探测同主机其他服务。
	allowedDomains := make(map[string]struct{}, len(out.AllowedDomains))
	for _, domain := range out.AllowedDomains {
		allowedDomains[strings.ToLower(strings.TrimSuffix(domain, "."))] = struct{}{}
	}
	providerNames := make([]string, 0, len(c.Providers))
	for name := range c.Providers {
		providerNames = append(providerNames, name)
	}
	slices.Sort(providerNames)
	for _, name := range providerNames {
		host := strings.TrimSpace(extractEndpointHost(c.Providers[name].BaseURL))
		if host == "" {
			continue
		}
		if _, err := netip.ParseAddr(host); err == nil {
			continue
		}
		domain := strings.ToLower(strings.TrimSuffix(host, "."))
		if !ValidDomainRule(domain) {
			continue
		}
		if _, ok := allowedDomains[domain]; !ok {
			allowedDomains[domain] = struct{}{}
			out.AllowedDomains = append(out.AllowedDomains, domain)
		}
	}
	return out
}

func extractEndpointHost(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if strings.Contains(raw, "://") {
		if u, err := url.Parse(raw); err == nil {
			return u.Hostname()
		}
		return ""
	}
	if host, _, err := net.SplitHostPort(raw); err == nil {
		return host
	}
	return strings.Trim(raw, "[]")
}

// ValidDomainRule 仅接受 DNS 主机名（支持 "*.example.com" 单级前缀通配符），IP 地址须使用 CIDR 规则。
func ValidDomainRule(domain string) bool {
	if len(domain) > 253 || domain == "" {
		return false
	}
	host := domain
	if strings.HasPrefix(host, "*.") {
		host = strings.TrimPrefix(host, "*.")
		// 通配符后必须至少包含两段有效域名标签（拒绝 "*"、"*."、"*.com"）。
		if host == "" || !strings.Contains(host, ".") {
			return false
		}
	}
	return ValidHostname(host)
}

// ValidHostname 校验规范化后的 DNS 主机名（拒绝 IP 字面量、空标签、超长标签及非法字符）。
func ValidHostname(host string) bool {
	if len(host) == 0 || len(host) > 253 {
		return false
	}
	if _, err := netip.ParseAddr(host); err == nil {
		return false
	}
	for label := range strings.SplitSeq(host, ".") {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for _, ch := range label {
			isLetter := ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z'
			if !isLetter && (ch < '0' || ch > '9') && ch != '-' {
				return false
			}
		}
	}
	return true
}
