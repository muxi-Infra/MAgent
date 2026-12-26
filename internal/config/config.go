// Package config 加载 Agent 中台服务的基础配置。
package config

import (
	"fmt"
	"os"
	"strings"
	"time"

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
	defaultModelsFile             = "configs/models.yaml"
	defaultShellBerthTimeout      = 30 * time.Second
	defaultSandboxIdleAccountDays = 30
)

// ServerConfig 描述 HTTP 服务监听、停机窗口、管理令牌、主密钥与统一计日时区配置。
type ServerConfig struct {
	Addr            string        `yaml:"addr"`
	ShutdownTimeout time.Duration `yaml:"shutdownTimeout"`
	AdminToken      string        `yaml:"adminToken"`
	MasterKey       string        `yaml:"masterKey"`
	Timezone        string        `yaml:"timezone"`
}

// MySQLConfig 描述 MySQL 持久层连接配置。
type MySQLConfig struct {
	DSN string `yaml:"dsn"`
}

// NacosConfig 描述 Nacos 配置与 Skill 仓库客户端配置。
type NacosConfig struct {
	ServerAddr string        `yaml:"serverAddr"`
	Namespace  string        `yaml:"namespace"`
	Username   string        `yaml:"username"`
	Password   string        `yaml:"password"`
	AccessKey  string        `yaml:"accessKey"`
	SecretKey  string        `yaml:"secretKey"`
	CacheDir   string        `yaml:"cacheDir"`
	SkillTTL   time.Duration `yaml:"skillTTL"`
}

// OSSConfig 描述对象存储 OffloadStore 连接配置。
type OSSConfig struct {
	Endpoint        string `yaml:"endpoint"`
	Bucket          string `yaml:"bucket"`
	AccessKeyID     string `yaml:"accessKeyId"`
	AccessKeySecret string `yaml:"accessKeySecret"`
	Prefix          string `yaml:"prefix"`
}

// ShellBerthConfig 描述云端沙箱网关接入配置。
type ShellBerthConfig struct {
	BaseURL         string        `yaml:"baseUrl"`
	AdminKey        string        `yaml:"adminKey"`
	Timeout         time.Duration `yaml:"timeout"`
	IdleAccountDays int           `yaml:"idleAccountDays"`
}

// SSRFConfig 描述出站请求允许与禁止的域名及网段规则。
type SSRFConfig struct {
	AllowedDomains []string `yaml:"allowedDomains"`
	AllowedCIDRs   []string `yaml:"allowedCidrs"`
	BlockedCIDRs   []string `yaml:"blockedCidrs"`
}

// LimitsConfig 描述全局运行期并发、超时与缓冲硬限配置。
type LimitsConfig struct {
	MaxTurns                  int           `yaml:"maxTurns"`
	MaxToolCalls              int           `yaml:"maxToolCalls"`
	ApprovalTimeout           time.Duration `yaml:"approvalTimeout"`
	SSEHeartbeatInterval      time.Duration `yaml:"sseHeartbeatInterval"`
	MCPToolTimeout            time.Duration `yaml:"mcpToolTimeout"`
	MaxMCPToolTimeout         time.Duration `yaml:"maxMcpToolTimeout"`
	MaxMCPResponseBytes       int64         `yaml:"maxMcpResponseBytes"`
	RunEventBufferSize        int           `yaml:"runEventBufferSize"`
	DefaultUserConcurrentRuns int           `yaml:"defaultUserConcurrentRuns"`
	UserSandboxConcurrentRuns int           `yaml:"userSandboxConcurrentRuns"`
}

// Config 描述中台进程启动所需的平台级静态配置。
type Config struct {
	Server          ServerConfig     `yaml:"server"`
	MySQL           MySQLConfig      `yaml:"mysql"`
	Nacos           NacosConfig      `yaml:"nacos"`
	OSS             OSSConfig        `yaml:"oss"`
	ShellBerth      ShellBerthConfig `yaml:"shellBerth"`
	SSRF            SSRFConfig       `yaml:"ssrf"`
	Limits          LimitsConfig     `yaml:"limits"`
	ModelsFile      string           `yaml:"modelsFile"`
	DefaultProvider string           `yaml:"defaultProvider"`
	DefaultModel    string           `yaml:"defaultModel"`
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
	if strings.TrimSpace(c.Server.Timezone) == "" {
		c.Server.Timezone = defaultTimezone
	}
	if c.Nacos.SkillTTL <= 0 {
		c.Nacos.SkillTTL = defaultSkillTTL
	}
	if c.ShellBerth.Timeout <= 0 {
		c.ShellBerth.Timeout = defaultShellBerthTimeout
	}
	if c.ShellBerth.IdleAccountDays <= 0 {
		c.ShellBerth.IdleAccountDays = defaultSandboxIdleAccountDays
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
}

// Validate 校验全局配置的必填边界与合法性（阻止未经 ApplyDefaults 初始化的零值配置通过校验）。
func (c *Config) Validate() error {
	if strings.TrimSpace(c.Server.Addr) == "" {
		return fmt.Errorf("config: server.addr is required")
	}
	if c.Server.ShutdownTimeout <= 0 {
		return fmt.Errorf("config: server.shutdownTimeout must be positive")
	}
	tz := strings.TrimSpace(c.Server.Timezone)
	if tz == "" {
		return fmt.Errorf("config: server.timezone is required")
	}
	if _, err := time.LoadLocation(tz); err != nil {
		return fmt.Errorf("config: invalid server.timezone %q: %w", c.Server.Timezone, err)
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
	return nil
}

// expandStringFields 在 YAML 解析之后再展开环境变量，防止值内的 YAML 特殊字符破坏语法。
func (c *Config) expandStringFields() {
	fields := []*string{
		&c.Server.Addr,
		&c.Server.AdminToken,
		&c.Server.MasterKey,
		&c.Server.Timezone,
		&c.MySQL.DSN,
		&c.Nacos.ServerAddr,
		&c.Nacos.Namespace,
		&c.Nacos.Username,
		&c.Nacos.Password,
		&c.Nacos.AccessKey,
		&c.Nacos.SecretKey,
		&c.Nacos.CacheDir,
		&c.OSS.Endpoint,
		&c.OSS.Bucket,
		&c.OSS.AccessKeyID,
		&c.OSS.AccessKeySecret,
		&c.OSS.Prefix,
		&c.ShellBerth.BaseURL,
		&c.ShellBerth.AdminKey,
		&c.ModelsFile,
		&c.DefaultProvider,
		&c.DefaultModel,
	}
	for _, f := range fields {
		if *f != "" {
			*f = os.ExpandEnv(*f)
		}
	}
}

// Load 从 YAML 文件读取基础配置、按字段展开环境变量占位符并校验合法性。
func Load(path string) (Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}
	var cfg Config
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return Config{}, err
	}
	cfg.expandStringFields()
	cfg.ApplyDefaults()
	if err := cfg.Validate(); err != nil {
		return Config{}, err
	}
	return cfg, nil
}
