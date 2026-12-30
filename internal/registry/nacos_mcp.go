package registry

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/pkg/runtime/mcp"
)

const nacosAdminMCPAPIPath = "/v3/admin/ai/mcp"

// MCPServerDetail 描述从 Nacos 3.2+ MCP Registry 拉取并归一化的 MCP 服务详情。
type MCPServerDetail struct {
	Name      string
	Namespace string
	Version   string
	Protocol  string
	Enabled   bool
	Endpoints []string
	Tools     []MCPToolSchema
	Digest    string
}

// MCPRegistryClient 抽象对接 Nacos 3.2+ MCP Registry 的查询客户端（生产 HTTP 客户端与测试 fake 共用）。
type MCPRegistryClient interface {
	GetMCPServer(ctx context.Context, namespace, mcpName, version string) (MCPServerDetail, error)
}

// Nacos3xMCPClient 复用 Nacos3xSkillClient 的鉴权与多节点故障转移能力，对接 Nacos 3.2+ MCP Registry Open API。
type Nacos3xMCPClient struct {
	http *Nacos3xSkillClient
}

var _ MCPRegistryClient = (*Nacos3xMCPClient)(nil)

// NewNacos3xMCPClient 构造 Nacos 3.2+ MCP Registry HTTP 客户端。
func NewNacos3xMCPClient(cfg config.NacosConfig, httpClient *http.Client) (*Nacos3xMCPClient, error) {
	base, err := NewNacos3xSkillClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	return &Nacos3xMCPClient{http: base}, nil
}

// GetMCPServer 调用 Nacos 3.2+ /v3/admin/ai/mcp 拉取指定 MCP Server 的端点、协议与工具清单。
func (c *Nacos3xMCPClient) GetMCPServer(ctx context.Context, namespace, mcpName, version string) (MCPServerDetail, error) {
	mcpName = strings.TrimSpace(mcpName)
	if mcpName == "" {
		return MCPServerDetail{}, fmt.Errorf("%w: mcpName is required", ErrInvalidArgument)
	}
	ns := firstNonEmpty(strings.TrimSpace(namespace), c.http.defaultNS)
	q := url.Values{"mcpName": {mcpName}}
	if ns != "" {
		q.Set("namespaceId", ns)
	}
	if v := strings.TrimSpace(version); v != "" {
		q.Set("version", v)
	}

	body, _, status, err := c.http.doAuthedGET(ctx, nacosAdminMCPAPIPath, q)
	if err != nil {
		return MCPServerDetail{}, err
	}
	if status == http.StatusNotFound {
		return MCPServerDetail{}, fmt.Errorf("%w: mcp server %q", ErrNotFound, mcpName)
	}
	if status < 200 || status >= 300 {
		return MCPServerDetail{}, fmt.Errorf("registry: nacos mcp get HTTP %d: %s", status, truncateSnippet(body, 256))
	}
	return parseNacosMCPDetail(body, ns, mcpName)
}

type nacosMCPDetailPayload struct {
	ID            string `json:"id"`
	Name          string `json:"name"`
	Protocol      string `json:"protocol"`
	FrontProtocol string `json:"frontProtocol"`
	Enabled       *bool  `json:"enabled"`
	VersionDetail struct {
		Version string `json:"version"`
	} `json:"versionDetail"`
	RemoteServerConfig struct {
		ExportPath string `json:"exportPath"`
	} `json:"remoteServerConfig"`
	BackendEndpoints []struct {
		Address  string `json:"address"`
		Port     int    `json:"port"`
		Path     string `json:"path"`
		Protocol string `json:"protocol"`
		Scheme   string `json:"scheme"`
	} `json:"backendEndpoints"`
	ToolSpec struct {
		Tools []struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			InputSchema json.RawMessage `json:"inputSchema"`
		} `json:"tools"`
	} `json:"toolSpec"`
}

func parseNacosMCPDetail(raw []byte, namespace, mcpName string) (MCPServerDetail, error) {
	var envelope struct {
		Code    int             `json:"code"`
		Message string          `json:"message"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return MCPServerDetail{}, fmt.Errorf("registry: decode nacos mcp json for %q: %w", mcpName, err)
	}
	if envelope.Code != 0 && envelope.Code != http.StatusOK {
		if envelope.Code == http.StatusNotFound || envelope.Code == 20004 {
			return MCPServerDetail{}, fmt.Errorf("%w: mcp server %q", ErrNotFound, mcpName)
		}
		return MCPServerDetail{}, fmt.Errorf("registry: nacos mcp error code=%d msg=%s", envelope.Code, envelope.Message)
	}
	payloadRaw := raw
	if len(envelope.Data) > 0 && string(envelope.Data) != "null" {
		payloadRaw = envelope.Data
	} else if envelope.Code == 0 && len(envelope.Data) > 0 && string(envelope.Data) == "null" {
		return MCPServerDetail{}, fmt.Errorf("%w: mcp server %q", ErrNotFound, mcpName)
	}

	var payload nacosMCPDetailPayload
	if err := json.Unmarshal(payloadRaw, &payload); err != nil {
		return MCPServerDetail{}, fmt.Errorf("registry: decode nacos mcp detail for %q: %w", mcpName, err)
	}

	proto := firstNonEmpty(strings.TrimSpace(payload.FrontProtocol), strings.TrimSpace(payload.Protocol))
	exportPath := strings.TrimSpace(payload.RemoteServerConfig.ExportPath)

	endpoints := make([]string, 0, len(payload.BackendEndpoints))
	seenEP := make(map[string]struct{}, len(payload.BackendEndpoints))
	for _, be := range payload.BackendEndpoints {
		epURL, err := buildMCPEndpointURL(be.Scheme, be.Protocol, be.Address, be.Port, firstNonEmpty(strings.TrimSpace(be.Path), exportPath))
		if err != nil {
			continue
		}
		if _, dup := seenEP[epURL]; dup {
			continue
		}
		seenEP[epURL] = struct{}{}
		endpoints = append(endpoints, epURL)
	}

	tools := make([]MCPToolSchema, 0, len(payload.ToolSpec.Tools))
	for _, t := range payload.ToolSpec.Tools {
		if strings.TrimSpace(t.Name) == "" {
			continue
		}
		tools = append(tools, MCPToolSchema{
			Name:        strings.TrimSpace(t.Name),
			Description: t.Description,
			InputSchema: yamlJSONRaw(bytesClone(t.InputSchema)),
		})
	}

	enabled := true
	if payload.Enabled != nil {
		enabled = *payload.Enabled
	}
	detail := MCPServerDetail{
		Name:      firstNonEmpty(strings.TrimSpace(payload.Name), mcpName),
		Namespace: namespace,
		Version:   strings.TrimSpace(payload.VersionDetail.Version),
		Protocol:  proto,
		Enabled:   enabled,
		Endpoints: endpoints,
		Tools:     tools,
	}
	detail.Digest = computeMCPDetailDigest(detail)
	return detail, nil
}

func buildMCPEndpointURL(scheme, proto, address string, port int, path string) (string, error) {
	addr := strings.TrimSpace(address)
	if addr == "" {
		return "", fmt.Errorf("empty backend endpoint address")
	}
	if strings.Contains(addr, "://") {
		u, err := url.Parse(addr)
		if err != nil || u.Host == "" {
			return "", fmt.Errorf("invalid endpoint url %q", addr)
		}
		if port > 0 && u.Port() == "" {
			u.Host = net.JoinHostPort(u.Hostname(), strconv.Itoa(port))
		}
		if path != "" && (u.Path == "" || u.Path == "/") {
			if !strings.HasPrefix(path, "/") {
				path = "/" + path
			}
			u.Path = path
		}
		return u.String(), nil
	}

	sch := strings.ToLower(strings.TrimSpace(scheme))
	if sch == "" {
		p := strings.ToLower(strings.TrimSpace(proto))
		if p == "https" {
			sch = "https"
		} else {
			sch = "http"
		}
	}
	host := addr
	if port > 0 && !hasExplicitPort(addr) {
		host = net.JoinHostPort(strings.Trim(addr, "[]"), strconv.Itoa(port))
	} else if port == 0 && !strings.HasPrefix(addr, "[") {
		if ip := net.ParseIP(addr); ip != nil && ip.To4() == nil {
			host = "[" + addr + "]"
		}
	}
	if path != "" && !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return fmt.Sprintf("%s://%s%s", sch, host, path), nil
}

func hasExplicitPort(addr string) bool {
	_, _, err := net.SplitHostPort(addr)
	return err == nil
}

// resolveMCPTransport 将 Nacos MCP Registry 协议标识映射为底层 mcp.TransportType。
func resolveMCPTransport(protocol string) (mcp.TransportType, error) {
	switch strings.ToLower(strings.TrimSpace(protocol)) {
	case "mcp-streamable", "streamable", "streamable-http", "streamable_http":
		return mcp.TransportHTTP, nil
	case "mcp-sse", "sse":
		return mcp.TransportSSE, nil
	default:
		return "", fmt.Errorf("%w: unsupported nacos mcp protocol %q (only mcp-streamable and mcp-sse are supported)", ErrConfigValidation, protocol)
	}
}

func computeMCPDetailDigest(d MCPServerDetail) string {
	h := sha256.New()
	_, _ = h.Write([]byte(d.Version + "\n" + d.Protocol + "\n"))
	eps := slices.Clone(d.Endpoints)
	slices.Sort(eps)
	for _, ep := range eps {
		_, _ = h.Write([]byte(ep + "\n"))
	}
	for _, t := range d.Tools {
		_, _ = h.Write([]byte(t.Name + "\x00" + t.Description + "\x00"))
		_, _ = h.Write([]byte(t.InputSchema))
		_, _ = h.Write([]byte("\n"))
	}
	return hex.EncodeToString(h.Sum(nil)[:8])
}

func bytesClone(b []byte) []byte {
	if len(b) == 0 {
		return nil
	}
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// matchAllowedMCPServer 校验 mcpName 是否命中业务白名单（留空不限制，支持精确名与 "prefix*" 前缀通配）。
func matchAllowedMCPServer(allowed []string, mcpName string) bool {
	if len(allowed) == 0 {
		return true
	}
	for _, rule := range allowed {
		r := strings.TrimSpace(rule)
		if r == "" {
			continue
		}
		if r == "*" || r == mcpName {
			return true
		}
		if strings.HasSuffix(r, "*") {
			prefix := strings.TrimSuffix(r, "*")
			if prefix != "" && strings.HasPrefix(mcpName, prefix) {
				return true
			}
		}
	}
	return false
}
