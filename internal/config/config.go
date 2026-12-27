// Package config 加载 Agent 中台服务的基础配置与全局模型目录。
package config

import (
	"encoding/base64"
	"fmt"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"go.yaml.in/yaml/v4"
)

const (
	defaultListenAddr             = ":8080"
	defaultShutdownTimeout        = 30 * time.Second
	defaultTimezone               = "Asia/Shanghai"
	defaultMasterKeyVersion       = "v1"
	aes256KeyBytes                = 32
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

// ServerConfig 描述 HTTP 服务监听、停机窗口、管理令牌、主密钥（支持多版本轮换）与统一计日时区配置。
type ServerConfig struct {
	Addr             string            `yaml:"addr"`
	ShutdownTimeout  time.Duration     `yaml:"shutdownTimeout"`
	AdminToken       string            `yaml:"adminToken"`
	MasterKey        string            `yaml:"masterKey"`
	MasterKeys       map[string]string `yaml:"masterKeys"`
	ActiveKeyVersion string            `yaml:"activeKeyVersion"`
	Timezone         string            `yaml:"timezone"`
}

// ResolveMasterKeys 校验并解码主密钥配置，返回当前活跃版本与 32 字节 AES-256 密钥环。
// 未配置任何主密钥时返回 ("", nil, nil)；错误信息绝不回显原始密钥明文。
func (s ServerConfig) ResolveMasterKeys() (string, map[string][]byte, error) {
	single := strings.TrimSpace(s.MasterKey)
	hasSingle := single != ""
	hasMulti := len(s.MasterKeys) > 0
	activeVer := strings.TrimSpace(s.ActiveKeyVersion)

	if hasSingle && hasMulti {
		return "", nil, fmt.Errorf("config: server.masterKey and server.masterKeys cannot both be set")
	}
	if !hasSingle && !hasMulti {
		if activeVer != "" {
			return "", nil, fmt.Errorf("config: server.activeKeyVersion is set without server.masterKey or server.masterKeys")
		}
		return "", nil, nil
	}

	if hasSingle {
		if activeVer != "" && activeVer != defaultMasterKeyVersion {
			return "", nil, fmt.Errorf("config: server.masterKey only supports default version %q; use server.masterKeys for version %q", defaultMasterKeyVersion, activeVer)
		}
		activeVer = defaultMasterKeyVersion
		raw, err := decodeBase64AES256Key(single, activeVer)
		if err != nil {
			return "", nil, err
		}
		return activeVer, map[string][]byte{activeVer: raw}, nil
	}

	out := make(map[string][]byte, len(s.MasterKeys))
	var soleVer string
	for ver, encoded := range s.MasterKeys {
		trimmedVer := strings.TrimSpace(ver)
		if err := validateKeyVersion(trimmedVer); err != nil {
			return "", nil, err
		}
		if _, dup := out[trimmedVer]; dup {
			return "", nil, fmt.Errorf("config: duplicate master key version %q", trimmedVer)
		}
		raw, err := decodeBase64AES256Key(strings.TrimSpace(encoded), trimmedVer)
		if err != nil {
			return "", nil, err
		}
		out[trimmedVer] = raw
		soleVer = trimmedVer
	}

	if activeVer == "" {
		if len(out) == 1 {
			activeVer = soleVer
		} else {
			return "", nil, fmt.Errorf("config: server.activeKeyVersion is required when multiple server.masterKeys are configured")
		}
	}
	if err := validateKeyVersion(activeVer); err != nil {
		return "", nil, err
	}
	if _, ok := out[activeVer]; !ok {
		return "", nil, fmt.Errorf("config: server.activeKeyVersion %q does not exist in server.masterKeys", activeVer)
	}
	return activeVer, out, nil
}

func validateKeyVersion(ver string) error {
	if ver == "" || len(ver) > 32 {
		return fmt.Errorf("config: master key version must be 1..32 characters")
	}
	for i := 0; i < len(ver); i++ {
		c := ver[i]
		valid := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_'
		if !valid {
			return fmt.Errorf("config: invalid master key version %q (only [a-zA-Z0-9_-] allowed)", ver)
		}
	}
	return nil
}

func decodeBase64AES256Key(encoded, ver string) ([]byte, error) {
	if encoded == "" {
		return nil, fmt.Errorf("config: master key %q is empty", ver)
	}
	raw, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		// 严禁把 encoded 明文带入错误消息。
		return nil, fmt.Errorf("config: master key %q must be valid base64", ver)
	}
	if len(raw) != aes256KeyBytes {
		return nil, fmt.Errorf("config: master key %q must decode to %d bytes (AES-256), got %d", ver, aes256KeyBytes, len(raw))
	}
	return raw, nil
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

// ApplyDefaults 仅对未配置的零值项回填默认值，保留显式填写的负数以便 Validate 报错拦截。
func (c *Config) ApplyDefaults() {
	if strings.TrimSpace(c.Server.Addr) == "" {
		c.Server.Addr = defaultListenAddr
	}
	if c.Server.ShutdownTimeout == 0 {
		c.Server.ShutdownTimeout = defaultShutdownTimeout
	}
	if strings.TrimSpace(c.Server.Timezone) == "" {
		c.Server.Timezone = defaultTimezone
	}
	if c.Nacos.SkillTTL == 0 {
		c.Nacos.SkillTTL = defaultSkillTTL
	}
	if c.ShellBerth.Timeout == 0 {
		c.ShellBerth.Timeout = defaultShellBerthTimeout
	}
	if c.ShellBerth.IdleAccountDays == 0 {
		c.ShellBerth.IdleAccountDays = defaultSandboxIdleAccountDays
	}
	if c.Limits.ApprovalTimeout == 0 {
		c.Limits.ApprovalTimeout = defaultApprovalTimeout
	}
	if c.Limits.SSEHeartbeatInterval == 0 {
		c.Limits.SSEHeartbeatInterval = defaultSSEHeartbeatInterval
	}
	if c.Limits.MCPToolTimeout == 0 {
		c.Limits.MCPToolTimeout = defaultMCPToolTimeout
	}
	if c.Limits.MaxMCPToolTimeout == 0 {
		c.Limits.MaxMCPToolTimeout = defaultMaxMCPToolTimeout
	}
	if c.Limits.MaxMCPResponseBytes == 0 {
		c.Limits.MaxMCPResponseBytes = defaultMaxMCPResponseBytes
	}
	if c.Limits.RunEventBufferSize == 0 {
		c.Limits.RunEventBufferSize = defaultRunEventBufferSize
	}
	if c.Limits.DefaultUserConcurrentRuns == 0 {
		c.Limits.DefaultUserConcurrentRuns = defaultUserMaxConcurrentRuns
	}
	// 单用户沙箱并发在 Phase 1 固定为 1，防止同一工作区清场竞争。
	c.Limits.UserSandboxConcurrentRuns = defaultUserMaxSandboxRuns
	if strings.TrimSpace(c.ModelsFile) == "" {
		c.ModelsFile = defaultModelsFile
	}
}

// Validate 校验静态配置的结构与格式合法性（兼容 Default() 离线默认值，阻止非法配置与未初始化零值）。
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
	if _, _, err := c.Server.ResolveMasterKeys(); err != nil {
		return err
	}
	if c.Nacos.SkillTTL <= 0 {
		return fmt.Errorf("config: nacos.skillTTL must be positive")
	}
	if c.ShellBerth.Timeout <= 0 {
		return fmt.Errorf("config: shellBerth.timeout must be positive")
	}
	if c.ShellBerth.IdleAccountDays <= 0 {
		return fmt.Errorf("config: shellBerth.idleAccountDays must be positive")
	}
	if c.Limits.MaxTurns < 0 || c.Limits.MaxToolCalls < 0 {
		return fmt.Errorf("config: limits.maxTurns and limits.maxToolCalls must be non-negative")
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
	if strings.TrimSpace(c.ModelsFile) == "" {
		return fmt.Errorf("config: modelsFile is required")
	}
	if err := validateSSRF(c.SSRF); err != nil {
		return err
	}
	return nil
}

// ValidateForServe 在 Validate 基础上校验生产启动必填项与可选子系统字段的成对完整性。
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
	if len(keys) == 0 {
		return fmt.Errorf("config: server.masterKey or server.masterKeys is required")
	}
	dsn := strings.TrimSpace(c.MySQL.DSN)
	if dsn == "" {
		return fmt.Errorf("config: mysql.dsn is required")
	}
	parsedDSN, err := mysqldriver.ParseDSN(dsn)
	if err != nil || strings.TrimSpace(parsedDSN.DBName) == "" {
		// 仅返回脱敏提示，防止连接串内密码随错误透出。
		return fmt.Errorf("config: invalid mysql.dsn format (database name is required)")
	}
	if err := validateOSSForServe(c.OSS); err != nil {
		return err
	}
	if err := validateShellBerthForServe(c.ShellBerth); err != nil {
		return err
	}
	if strings.TrimSpace(c.Nacos.ServerAddr) != "" && strings.TrimSpace(c.Nacos.CacheDir) == "" {
		return fmt.Errorf("config: nacos.cacheDir is required when nacos.serverAddr is set")
	}
	return nil
}

func validateOSSForServe(oss OSSConfig) error {
	endpoint := strings.TrimSpace(oss.Endpoint)
	bucket := strings.TrimSpace(oss.Bucket)
	ak := strings.TrimSpace(oss.AccessKeyID)
	sk := strings.TrimSpace(oss.AccessKeySecret)
	anySet := endpoint != "" || bucket != "" || ak != "" || sk != ""
	if !anySet {
		return nil
	}
	if endpoint == "" || bucket == "" || ak == "" || sk == "" {
		return fmt.Errorf("config: oss requires endpoint, bucket, accessKeyId and accessKeySecret when enabled")
	}
	if err := validateHTTPURL("oss.endpoint", endpoint); err != nil {
		return err
	}
	return nil
}

func validateShellBerthForServe(sb ShellBerthConfig) error {
	baseURL := strings.TrimSpace(sb.BaseURL)
	adminKey := strings.TrimSpace(sb.AdminKey)
	if baseURL == "" && adminKey == "" {
		return nil
	}
	if baseURL == "" || adminKey == "" {
		return fmt.Errorf("config: shellBerth requires both baseUrl and adminKey when enabled")
	}
	return validateHTTPURL("shellBerth.baseUrl", baseURL)
}

func validateHTTPURL(field, raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || strings.TrimSpace(u.Hostname()) == "" {
		return fmt.Errorf("config: %s must be a valid http or https URL", field)
	}
	return nil
}

func validateSSRF(ssrf SSRFConfig) error {
	for _, cidr := range ssrf.AllowedCIDRs {
		if _, err := netip.ParsePrefix(strings.TrimSpace(cidr)); err != nil {
			return fmt.Errorf("config: invalid ssrf.allowedCidrs entry %q", cidr)
		}
	}
	for _, cidr := range ssrf.BlockedCIDRs {
		if _, err := netip.ParsePrefix(strings.TrimSpace(cidr)); err != nil {
			return fmt.Errorf("config: invalid ssrf.blockedCidrs entry %q", cidr)
		}
	}
	for _, domain := range ssrf.AllowedDomains {
		if err := validateDomainPattern(domain); err != nil {
			return err
		}
	}
	return nil
}

func validateDomainPattern(raw string) error {
	d := strings.TrimSpace(raw)
	if d == "" {
		return fmt.Errorf("config: ssrf.allowedDomains cannot contain empty entry")
	}
	if strings.ContainsAny(d, " \t\r\n/:") {
		return fmt.Errorf("config: invalid ssrf.allowedDomains entry %q", raw)
	}
	host := strings.TrimPrefix(d, "*.")
	if host == "" || host == "*" || strings.Contains(host, "*") {
		return fmt.Errorf("config: invalid ssrf.allowedDomains entry %q", raw)
	}
	labels := strings.Split(host, ".")
	for _, label := range labels {
		if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
			return fmt.Errorf("config: invalid ssrf.allowedDomains entry %q", raw)
		}
		for i := 0; i < len(label); i++ {
			c := label[i]
			ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-'
			if !ok {
				return fmt.Errorf("config: invalid ssrf.allowedDomains entry %q", raw)
			}
		}
	}
	return nil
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
	for ver, val := range c.Server.MasterKeys {
		if val != "" {
			c.Server.MasterKeys[ver] = os.ExpandEnv(val)
		}
	}
	expandStringSlice(c.SSRF.AllowedDomains)
	expandStringSlice(c.SSRF.AllowedCIDRs)
	expandStringSlice(c.SSRF.BlockedCIDRs)
}

func expandStringSlice(items []string) {
	for i := range items {
		if items[i] != "" {
			items[i] = os.ExpandEnv(items[i])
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
