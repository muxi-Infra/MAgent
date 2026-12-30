// Package mcp 封装官方 MCP Go SDK，为 Runtime 提供多传输连接管理、工具名清洗与热更新能力。
package mcp

import (
	"context"
	"encoding/json"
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
	defaultToolTimeout      = 30 * time.Second
	maxToolTimeout          = 60 * time.Second
	defaultMaxResponseBytes = 5 << 20 // 5 MiB
	defaultInitialReconnect = 1 * time.Second
	defaultMaxReconnect     = 30 * time.Second
	defaultCircuitThreshold = 5
	defaultCircuitCooldown  = 30 * time.Second
	maxToolNameLength       = 64
)

var (
	ErrInvalidConfig    = errors.New("mcp: invalid server config")
	ErrInvalidToolName  = errors.New("mcp: invalid tool name")
	ErrDuplicateName    = errors.New("mcp: duplicate sanitized name")
	ErrServerConnect    = errors.New("mcp: server connect failed")
	ErrMissingBearerEnv = errors.New("mcp: missing bearer token env")
	ErrCircuitOpen      = errors.New("mcp: server circuit open")
)

// CircuitState 表示 MCP 熔断器状态。
type CircuitState string

const (
	CircuitClosed   CircuitState = "closed"
	CircuitOpen     CircuitState = "open"
	CircuitHalfOpen CircuitState = "half_open"
)

// CircuitBreakerPolicy 配置单节点连续传输失败熔断与半开冷却恢复策略。
type CircuitBreakerPolicy struct {
	Disabled         bool          `yaml:"disabled"`
	FailureThreshold int           `yaml:"failureThreshold"`
	Cooldown         time.Duration `yaml:"cooldown"`
}

// ServerHealth 描述单台 MCP 服务器的聚合就绪状态与熔断健康度。
type ServerHealth struct {
	Ready               bool
	CircuitState        CircuitState
	ConsecutiveFailures int
}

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

// StaticToolSchema 描述来自外部配置（如 Nacos）的静态 MCP 工具定义，用于跳过启动期远程 tools/list 拉取。
type StaticToolSchema struct {
	Name        string          `yaml:"name" json:"name"`
	Description string          `yaml:"description,omitempty" json:"description,omitempty"`
	InputSchema json.RawMessage `yaml:"inputSchema,omitempty" json:"inputSchema,omitempty"`
}

// ServerConfig 描述单台 MCP 服务器的连接、认证、超时与重连配置。
type ServerConfig struct {
	Transport TransportType `yaml:"transport"`
	Optional  bool          `yaml:"optional"`

	// stdio 专用字段
	Command string            `yaml:"command"`
	Args    []string          `yaml:"args"`
	Env     map[string]string `yaml:"env"`
	Cwd     string            `yaml:"cwd"`

	// http / sse 专用字段（Endpoints 非空时按多实例轮询与节点级熔断调度，否则回退单 URL）
	URL            string            `yaml:"url"`
	Endpoints      []string          `yaml:"endpoints,omitempty"`
	Headers        map[string]string `yaml:"headers"`
	BearerToken    string            `yaml:"bearerToken"`
	BearerTokenEnv string            `yaml:"bearerTokenEnv"`
	HeaderProvider HeaderProvider    `yaml:"-"`
	// HTTPClient 允许宿主注入自定义出站客户端（例如携带 SSRF 防护拨号器或特定超时策略）；为空时使用默认传输层。
	HTTPClient *http.Client `yaml:"-"`

	// 静态工具定义（非空时跳过启动期远程 tools/list，支持首次 tools/call 懒建连）
	StaticTools []StaticToolSchema `yaml:"staticTools,omitempty"`

	// 超时、响应上限、重连与熔断
	ConnectTimeout   time.Duration         `yaml:"connectTimeout"`
	ToolTimeout      time.Duration         `yaml:"toolTimeout"`
	MaxResponseBytes int64                 `yaml:"maxResponseBytes,omitempty"`
	Reconnect        *ReconnectPolicy      `yaml:"reconnect"`
	CircuitBreaker   *CircuitBreakerPolicy `yaml:"circuitBreaker,omitempty"`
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
	if c.ConnectTimeout < 0 || c.ToolTimeout < 0 || c.MaxResponseBytes < 0 {
		return fmt.Errorf("%w: negative timeout or size limit for server %q", ErrInvalidConfig, serverName)
	}
	for _, st := range c.StaticTools {
		if strings.TrimSpace(st.Name) == "" {
			return fmt.Errorf("%w: empty static tool name for server %q", ErrInvalidConfig, serverName)
		}
	}
	if c.Reconnect != nil {
		if c.Reconnect.InitialDelay < 0 || c.Reconnect.MaxDelay < 0 || c.Reconnect.MaxRetries < 0 {
			return fmt.Errorf("%w: negative reconnect value for server %q", ErrInvalidConfig, serverName)
		}
	}
	if c.CircuitBreaker != nil {
		if c.CircuitBreaker.FailureThreshold < 0 || c.CircuitBreaker.Cooldown < 0 {
			return fmt.Errorf("%w: negative circuit breaker value for server %q", ErrInvalidConfig, serverName)
		}
	}
	switch c.Transport {
	case TransportStdio:
		if strings.TrimSpace(c.Command) == "" {
			return fmt.Errorf("%w: command is required for stdio server %q", ErrInvalidConfig, serverName)
		}
	case TransportHTTP, TransportSSE:
		if len(c.resolvedEndpoints()) == 0 {
			return fmt.Errorf("%w: url or endpoints is required for %s server %q", ErrInvalidConfig, c.Transport, serverName)
		}
		if strings.TrimSpace(c.BearerToken) != "" && strings.TrimSpace(c.BearerTokenEnv) != "" {
			return fmt.Errorf("%w: bearerToken and bearerTokenEnv cannot both be set for server %q", ErrInvalidConfig, serverName)
		}
	default:
		return fmt.Errorf("%w: unsupported transport %q for server %q", ErrInvalidConfig, c.Transport, serverName)
	}
	return nil
}

// resolvedEndpoints 归一化并去重 HTTP/SSE 端点列表（优先 Endpoints，缺省回退单 URL）。
func (c ServerConfig) resolvedEndpoints() []string {
	raw := c.Endpoints
	if len(raw) == 0 && strings.TrimSpace(c.URL) != "" {
		raw = []string{c.URL}
	}
	out := make([]string, 0, len(raw))
	seen := make(map[string]struct{}, len(raw))
	for _, ep := range raw {
		trimmed := strings.TrimSpace(ep)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		out = append(out, trimmed)
	}
	return out
}

func (c ServerConfig) withDefaults() ServerConfig {
	out := c
	out.Args = slices.Clone(c.Args)
	if len(c.StaticTools) > 0 {
		out.StaticTools = make([]StaticToolSchema, len(c.StaticTools))
		for i, st := range c.StaticTools {
			out.StaticTools[i] = StaticToolSchema{
				Name:        st.Name,
				Description: st.Description,
				InputSchema: slices.Clone(st.InputSchema),
			}
		}
	}
	if c.ConnectTimeout == 0 {
		out.ConnectTimeout = defaultConnectTimeout
	}
	if out.ToolTimeout <= 0 {
		out.ToolTimeout = defaultToolTimeout
	} else if out.ToolTimeout > maxToolTimeout {
		out.ToolTimeout = maxToolTimeout
	}
	if out.MaxResponseBytes <= 0 {
		out.MaxResponseBytes = defaultMaxResponseBytes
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
	var cb CircuitBreakerPolicy
	if c.CircuitBreaker != nil {
		cb = *c.CircuitBreaker
	}
	if cb.FailureThreshold <= 0 {
		cb.FailureThreshold = defaultCircuitThreshold
	}
	if cb.Cooldown <= 0 {
		cb.Cooldown = defaultCircuitCooldown
	}
	out.CircuitBreaker = &cb
	if endpoints := c.resolvedEndpoints(); len(endpoints) > 0 {
		out.Endpoints = endpoints
		out.URL = endpoints[0]
	}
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
