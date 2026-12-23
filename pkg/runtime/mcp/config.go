// Package mcp 封装官方 MCP Go SDK，为 Runtime 提供多传输连接管理、工具名清洗与热更新能力。
package mcp

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v4"
)

const (
	defaultConnectTimeout   = 15 * time.Second
	defaultInitialReconnect = 1 * time.Second
	defaultMaxReconnect     = 30 * time.Second
	maxToolNameLength       = 64
)

var (
	ErrInvalidConfig    = errors.New("mcp: invalid server config")
	ErrInvalidToolName  = errors.New("mcp: invalid tool name")
	ErrDuplicateName    = errors.New("mcp: duplicate sanitized name")
	ErrServerConnect    = errors.New("mcp: server connect failed")
	ErrMissingBearerEnv = errors.New("mcp: missing bearer token env")
)

// TransportType 定义 MCP 服务器支持的传输协议类型。
type TransportType string

const (
	TransportStdio TransportType = "stdio"
	TransportHTTP  TransportType = "http"
	TransportSSE   TransportType = "sse"
)

// ReconnectPolicy 配置断线或可选服务器启动失败后的退避重连策略。
type ReconnectPolicy struct {
	Disabled     bool          `yaml:"disabled"`
	InitialDelay time.Duration `yaml:"initialDelay"`
	MaxDelay     time.Duration `yaml:"maxDelay"`
	MaxRetries   int           `yaml:"maxRetries"`
}

// HeaderProvider 允许宿主按每次调用上下文动态注入 HTTP 请求头（例如租户/用户身份）。
// 在握手、ListTools 或后台监听等无用户上下文请求中，回调应返回 nil, nil。
type HeaderProvider func(ctx context.Context) (http.Header, error)

// ServerConfig 描述单台 MCP 服务器的连接、认证、超时与重连配置。
type ServerConfig struct {
	Transport TransportType `yaml:"transport"`
	Optional  bool          `yaml:"optional"`

	// stdio 专用字段
	Command string            `yaml:"command"`
	Args    []string          `yaml:"args"`
	Env     map[string]string `yaml:"env"`
	Cwd     string            `yaml:"cwd"`

	// http / sse 专用字段
	URL            string            `yaml:"url"`
	Headers        map[string]string `yaml:"headers"`
	BearerToken    string            `yaml:"bearerToken"`
	BearerTokenEnv string            `yaml:"bearerTokenEnv"`
	HeaderProvider HeaderProvider    `yaml:"-"`

	// 超时与重连
	ConnectTimeout time.Duration    `yaml:"connectTimeout"`
	ToolTimeout    time.Duration    `yaml:"toolTimeout"`
	Reconnect      *ReconnectPolicy `yaml:"reconnect"`
}

type yamlServersFile struct {
	MCPServers map[string]ServerConfig `yaml:"mcpServers"`
}

// LoadServersFromYAML 解析包含 mcpServers 节点的 YAML 配置字节。
func LoadServersFromYAML(raw []byte) (map[string]ServerConfig, error) {
	var doc yamlServersFile
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%w: invalid yaml: %v", ErrInvalidConfig, err)
	}
	return doc.MCPServers, nil
}

// Validate 校验单台 MCP 服务器配置并检查必需字段。
func (c ServerConfig) Validate(serverName string) error {
	if _, err := sanitizeServerName(serverName); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if c.ConnectTimeout < 0 || c.ToolTimeout < 0 {
		return fmt.Errorf("%w: negative timeout for server %q", ErrInvalidConfig, serverName)
	}
	if c.Reconnect != nil {
		if c.Reconnect.InitialDelay < 0 || c.Reconnect.MaxDelay < 0 || c.Reconnect.MaxRetries < 0 {
			return fmt.Errorf("%w: negative reconnect value for server %q", ErrInvalidConfig, serverName)
		}
	}
	switch c.Transport {
	case TransportStdio:
		if strings.TrimSpace(c.Command) == "" {
			return fmt.Errorf("%w: command is required for stdio server %q", ErrInvalidConfig, serverName)
		}
	case TransportHTTP, TransportSSE:
		if strings.TrimSpace(c.URL) == "" {
			return fmt.Errorf("%w: url is required for %s server %q", ErrInvalidConfig, c.Transport, serverName)
		}
		if strings.TrimSpace(c.BearerToken) != "" && strings.TrimSpace(c.BearerTokenEnv) != "" {
			return fmt.Errorf("%w: bearerToken and bearerTokenEnv cannot both be set for server %q", ErrInvalidConfig, serverName)
		}
	default:
		return fmt.Errorf("%w: unsupported transport %q for server %q", ErrInvalidConfig, c.Transport, serverName)
	}
	return nil
}

func (c ServerConfig) withDefaults() ServerConfig {
	out := c
	out.Args = slices.Clone(c.Args)
	if c.ConnectTimeout == 0 {
		out.ConnectTimeout = defaultConnectTimeout
	}
	var rp ReconnectPolicy
	if c.Reconnect != nil {
		rp = *c.Reconnect
	}
	if rp.InitialDelay == 0 {
		rp.InitialDelay = defaultInitialReconnect
	}
	if rp.MaxDelay == 0 {
		rp.MaxDelay = defaultMaxReconnect
	}
	if rp.MaxDelay < rp.InitialDelay {
		rp.MaxDelay = rp.InitialDelay
	}
	out.Reconnect = &rp
	return out
}

func (c ServerConfig) resolveBearerToken() (string, error) {
	if tok := strings.TrimSpace(c.BearerToken); tok != "" {
		return tok, nil
	}
	if envName := strings.TrimSpace(c.BearerTokenEnv); envName != "" {
		val, ok := os.LookupEnv(envName)
		if !ok || strings.TrimSpace(val) == "" {
			return "", fmt.Errorf("%w: environment variable %s is unset or empty", ErrMissingBearerEnv, envName)
		}
		return strings.TrimSpace(val), nil
	}
	return "", nil
}

// SanitizeIdentifier 将原始标识符清洗为兼容各大模型 Provider 的安全名称片段。
// 仅保留 [a-zA-Z0-9_-]，其余字符替换为 '_'；若首字符非字母或 '_' 则前置 '_'。
func SanitizeIdentifier(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", fmt.Errorf("%w: empty identifier", ErrInvalidToolName)
	}
	var b strings.Builder
	b.Grow(len(trimmed) + 1)
	allUnderscore := true
	for i := 0; i < len(trimmed); i++ {
		ch := trimmed[i]
		if isAllowedIdentChar(ch) {
			if i == 0 && !isAlphaOrUnderscore(ch) {
				b.WriteByte('_')
			}
			b.WriteByte(ch)
			if ch != '_' {
				allUnderscore = false
			}
			continue
		}
		b.WriteByte('_')
	}
	res := b.String()
	if res == "" || allUnderscore {
		return "", fmt.Errorf("%w: identifier %q has no alphanumeric characters", ErrInvalidToolName, raw)
	}
	return res, nil
}

func sanitizeServerName(raw string) (string, error) {
	s, err := SanitizeIdentifier(raw)
	if err != nil {
		return "", err
	}
	if strings.Contains(s, "__") {
		return "", fmt.Errorf("%w: server name %q must not contain \"__\"", ErrInvalidToolName, raw)
	}
	return s, nil
}

// FormatToolName 拼装并校验最终暴露给模型的 MCP 工具名：<server>__<tool>。
func FormatToolName(server, tool string) (string, error) {
	s, err := sanitizeServerName(server)
	if err != nil {
		return "", err
	}
	t, err := SanitizeIdentifier(tool)
	if err != nil {
		return "", err
	}
	full := s + "__" + t
	if len(full) > maxToolNameLength {
		return "", fmt.Errorf("%w: %q exceeds %d characters", ErrInvalidToolName, full, maxToolNameLength)
	}
	return full, nil
}

func isAllowedIdentChar(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') ||
		(ch >= 'A' && ch <= 'Z') ||
		(ch >= '0' && ch <= '9') ||
		ch == '_' || ch == '-'
}

func isAlphaOrUnderscore(ch byte) bool {
	return (ch >= 'a' && ch <= 'z') ||
		(ch >= 'A' && ch <= 'Z') ||
		ch == '_'
}
