package registry

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
)

func TestNacos3xMCPClient_ParseEndpointsAuthAndProtocols(t *testing.T) {
	var loginCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nacos/v1/auth/login":
			loginCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"accessToken": "tok-mcp-1",
				"tokenTtl":    3600,
			})
		case "/nacos/v3/admin/ai/mcp":
			if r.URL.Query().Get("accessToken") != "tok-mcp-1" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			mcpName := r.URL.Query().Get("mcpName")
			switch mcpName {
			case "mall-order":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code": 0,
					"data": map[string]any{
						"name":     "mall-order",
						"protocol": "mcp-streamable",
						"versionDetail": map[string]any{
							"version": "1.2.0",
						},
						"remoteServerConfig": map[string]any{
							"exportPath": "/mcp",
						},
						"backendEndpoints": []map[string]any{
							{"address": "10.0.1.10", "port": 8081},
							{"address": "10.0.1.11", "port": 8081, "path": "/custom"},
						},
						"toolSpec": map[string]any{
							"tools": []map[string]any{
								{
									"name":        "query_order",
									"description": "查询订单",
									"inputSchema": map[string]any{"type": "object"},
								},
							},
						},
					},
				})
			default:
				w.WriteHeader(http.StatusNotFound)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	cli, err := NewNacos3xMCPClient(config.NacosConfig{
		ServerAddr: srv.URL,
		Namespace:  "prod",
		Username:   "nacos",
		Password:   "pass",
	}, srv.Client())
	if err != nil {
		t.Fatalf("NewNacos3xMCPClient: %v", err)
	}

	detail, err := cli.GetMCPServer(context.Background(), "", "mall-order", "")
	if err != nil {
		t.Fatalf("GetMCPServer: %v", err)
	}
	if detail.Protocol != "mcp-streamable" || detail.Version != "1.2.0" {
		t.Fatalf("unexpected detail metadata: %+v", detail)
	}
	if len(detail.Endpoints) != 2 || detail.Endpoints[0] != "http://10.0.1.10:8081/mcp" || detail.Endpoints[1] != "http://10.0.1.11:8081/custom" {
		t.Fatalf("unexpected endpoints: %+v", detail.Endpoints)
	}
	if len(detail.Tools) != 1 || detail.Tools[0].Name != "query_order" {
		t.Fatalf("unexpected tools: %+v", detail.Tools)
	}
	if detail.Digest == "" {
		t.Fatal("expected non-empty digest")
	}

	if _, err := cli.GetMCPServer(context.Background(), "", "missing", ""); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound, got %v", err)
	}
	if loginCalls.Load() != 1 {
		t.Fatalf("expected cached token reuse (1 login), got %d", loginCalls.Load())
	}
}

func TestAppRegistry_MCPAllowlistProtocolSSRFAndRefresh(t *testing.T) {
	ctx := context.Background()
	mcpSrv := newFakeMCPServer(t, "query")

	validator, err := auth.NewEndpointValidator(config.SSRFConfig{
		BlockedCIDRs: []string{"169.254.0.0/16", "10.0.0.99/32"},
	})
	if err != nil {
		t.Fatalf("NewEndpointValidator: %v", err)
	}

	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.Nacos.MCPTTL = 1 * time.Minute
		d.EndpointValidator = validator
		d.MCPHTTPClient = mcpSrv.server.Client()
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID:              "mall",
			Name:               "Mall",
			Token:              "tok-mall",
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"mall-group"},
			AllowedMCPServers:  []string{"mall-*"},
			Config:             config.DeclaredAppSourceConfig{Mode: "nacos", Group: "mall-group", DataID: "runtime.yaml"},
		}}
	})

	// 1. 不支持的 stdio 协议在编译期拒绝。
	rig.mcpClient.Put("prod", "mall-stdio", "", "stdio", []string{mcpSrv.URL()}, []MCPToolSchema{{Name: "query"}})
	rig.cfgClient.Set("prod", "mall-group", "runtime.yaml", `mcpServers:
  bad:
    mcpName: mall-stdio
profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    systemPrompt: "hi"
`)
	if err := rig.reg.Start(ctx); err == nil || !strings.Contains(err.Error(), "unsupported nacos mcp protocol") {
		t.Fatalf("expected unsupported protocol error, got: %v", err)
	}

	// 2. 不在 allowedMcpServers 白名单中的服务被拒绝。
	rig.mcpClient.Put("prod", "finance-pay", "", "mcp-streamable", []string{mcpSrv.URL()}, []MCPToolSchema{{Name: "query"}})
	rig.cfgClient.Set("prod", "mall-group", "runtime.yaml", `mcpServers:
  pay:
    mcpName: finance-pay
profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    systemPrompt: "hi"
`)
	if err := rig.reg.Start(ctx); err == nil || !errors.Is(err, ErrForbidden) {
		t.Fatalf("expected ErrForbidden for disallowed mcpName, got: %v", err)
	}

	// 3. 命中黑名单（云元数据 / 中台自身基础设施 IP）的动态端点被拦截。
	rig.mcpClient.Put("prod", "mall-meta", "", "mcp-streamable", []string{"http://169.254.169.254/latest/meta-data"}, []MCPToolSchema{{Name: "query"}})
	rig.cfgClient.Set("prod", "mall-group", "runtime.yaml", `mcpServers:
  meta:
    mcpName: mall-meta
profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    systemPrompt: "hi"
`)
	if err := rig.reg.Start(ctx); err == nil || !errors.Is(err, ErrInvalidEndpointURL) {
		t.Fatalf("expected ErrInvalidEndpointURL for cloud metadata endpoint, got: %v", err)
	}

	// 4. 正常 mcp-streamable 上线 + 手动 RefreshMCPServers 感知工具变更 + RuntimeStatus 透出熔断状态。
	rig.mcpClient.Put("prod", "mall-order", "", "mcp-streamable", []string{mcpSrv.URL()}, []MCPToolSchema{{Name: "query", Description: "v1"}})
	rig.cfgClient.Set("prod", "mall-group", "runtime.yaml", `mcpServers:
  order_api:
    mcpName: mall-order
    optional: false
profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    tools: ["order_api__*"]
    systemPrompt: "hi"
`)
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start failed: %v", err)
	}

	status, err := rig.reg.RuntimeStatus(ctx, "mall")
	if err != nil {
		t.Fatalf("RuntimeStatus: %v", err)
	}
	if len(status.MCPServers) != 1 || status.MCPServers[0].CircuitState != "closed" || status.MCPServers[0].ConsecutiveFailures != 0 {
		t.Fatalf("unexpected MCPServers status: %+v", status.MCPServers)
	}

	// 更新 Nacos 中的工具列表并调用 RefreshMCPServers 立即刷新。
	rig.mcpClient.Put("prod", "mall-order", "", "mcp-streamable", []string{mcpSrv.URL()}, []MCPToolSchema{
		{Name: "query", Description: "v2"},
		{Name: "cancel", Description: "v2"},
	})
	refRes, err := rig.reg.RefreshMCPServers(ctx, "mall")
	if err != nil || len(refRes.RefreshedApps) != 1 || refRes.RefreshedApps[0] != "mall" {
		t.Fatalf("RefreshMCPServers = (%+v, %v)", refRes, err)
	}
	status, _ = rig.reg.RuntimeStatus(ctx, "mall")
	if len(status.MCPServers) != 1 || status.MCPServers[0].ToolCount != 2 {
		t.Fatalf("expected 2 tools after refresh, got: %+v", status.MCPServers)
	}
}

// Finding 4 回归测试：裸 IPv6 无端口须补方括号，带 scheme 但无端口时须拼上独立 port。
func TestBuildMCPEndpointURL_IPv6AndSchemeWithPort(t *testing.T) {
	gotIPv6, err := buildMCPEndpointURL("http", "", "fd00::1", 0, "/mcp")
	if err != nil {
		t.Fatalf("buildMCPEndpointURL(ipv6): %v", err)
	}
	if gotIPv6 != "http://[fd00::1]/mcp" {
		t.Fatalf("got %q, want http://[fd00::1]/mcp", gotIPv6)
	}

	gotSchemePort, err := buildMCPEndpointURL("", "", "http://10.0.0.1", 8081, "/mcp")
	if err != nil {
		t.Fatalf("buildMCPEndpointURL(scheme+port): %v", err)
	}
	if gotSchemePort != "http://10.0.0.1:8081/mcp" {
		t.Fatalf("got %q, want http://10.0.0.1:8081/mcp", gotSchemePort)
	}
}

// Finding 5 回归测试：显式指定单个 app_id 刷新失败时必须返回 error（而非静默 200）。
func TestRefreshMCPServers_SingleAppErrorReturnsErr(t *testing.T) {
	ctx := context.Background()
	mcpSrv := newFakeMCPServer(t, "query")
	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID:              "mall",
			Name:               "Mall",
			Token:              "tok-mall",
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"mall-group"},
			Config:             config.DeclaredAppSourceConfig{Mode: "nacos", Group: "mall-group", DataID: "runtime.yaml"},
		}}
	})
	rig.mcpClient.Put("prod", "mall-order", "", "mcp-streamable", []string{mcpSrv.URL()}, []MCPToolSchema{{Name: "query"}})
	rig.cfgClient.Set("prod", "mall-group", "runtime.yaml", `mcpServers:
  order_api:
    mcpName: mall-order
profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    systemPrompt: "hi"
`)
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// 将 Nacos 中该 MCP 改为非法协议，单 App 刷新必须返回错误。
	rig.mcpClient.Put("prod", "mall-order", "", "stdio", []string{mcpSrv.URL()}, []MCPToolSchema{{Name: "query"}})
	if _, err := rig.reg.RefreshMCPServers(ctx, "mall"); err == nil {
		t.Fatal("expected error when refreshing a single app fails")
	}
}
