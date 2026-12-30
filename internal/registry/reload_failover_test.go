package registry

import (
	"context"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
)

func TestNacosHotReloadBadConfigPreservesOldAndLeaseDrains(t *testing.T) {
	ctx := context.Background()
	mcpSrv := newFakeMCPServer(t, "query")

	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.Apps = []config.DeclaredAppConfig{
			{
				AppID:              "appA",
				Name:               "App A",
				Token:              "tok-a",
				AllowedModels:      []string{"deepseek/deepseek-chat"},
				AllowedNacosGroups: []string{"shared-group"},
				Config:             config.DeclaredAppSourceConfig{Mode: "nacos", Group: "shared-group", DataID: "runtime-a.yaml"},
			},
			{
				AppID:              "appB",
				Name:               "App B",
				Token:              "tok-b",
				AllowedModels:      []string{"deepseek/deepseek-chat"},
				AllowedNacosGroups: []string{"shared-group"},
				Config:             config.DeclaredAppSourceConfig{Mode: "nacos", Group: "shared-group", DataID: "runtime-b.yaml"},
			},
		}
	})

	rig.cfgClient.Set("prod", "shared-group", "prompt.md", "prompt v1")
	rig.mcpClient.Put("prod", "mall-order-mcp", "", "mcp-streamable", []string{mcpSrv.URL()}, []MCPToolSchema{{
		Name:        "query",
		Description: "v1",
	}})
	mainYAML := `mcpServers:
  order_api:
    mcpName: mall-order-mcp
    namespace: prod
    optional: false
profiles:
  cs:
    provider: deepseek
    model: deepseek-chat
    tools: ["order_api__*"]
    systemPromptSource:
      from: nacos
      namespace: prod
      group: shared-group
      dataId: prompt.md
`
	rig.cfgClient.Set("prod", "shared-group", "runtime-a.yaml", mainYAML)
	rig.cfgClient.Set("prod", "shared-group", "runtime-b.yaml", mainYAML)

	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// 验证 listenHub 引用计数复用：共享的 prompt.md 只向底层 ConfigClient 注册了一次监听。
	// 总计 3 个独立 key：runtime-a.yaml、runtime-b.yaml、prompt.md（MCP 经由 Nacos MCP Registry 管理）。
	if got := rig.cfgClient.activeListenerCount(); got != 3 {
		t.Fatalf("activeListenerCount = %d, want 3", got)
	}

	// 借出 appA 当前 Runtime 租约，模拟在途 Run 正在执行。
	oldRT, releaseOld, err := rig.reg.AcquireRuntime("appA")
	if err != nil {
		t.Fatalf("AcquireRuntime: %v", err)
	}

	// 推送 prompt.md 更新 -> 触发 appA 和 appB 热切换。
	rig.cfgClient.Push("prod", "shared-group", "prompt.md", "prompt v2")
	waitUntil(t, 3*time.Second, func() bool {
		rtA, errA := rig.reg.GetRuntime("appA")
		rtB, errB := rig.reg.GetRuntime("appB")
		if errA != nil || errB != nil {
			return false
		}
		pA, _ := rtA.Profile("cs")
		pB, _ := rtB.Profile("cs")
		return pA != nil && pA.SystemPrompt == "prompt v2" && pB != nil && pB.SystemPrompt == "prompt v2"
	}, "prompt hot reload on both apps")

	// 旧 Runtime 仍有在途租约，绝不能被提前 Close。
	if oldRT.Status().Closed {
		t.Fatal("old Runtime must stay open while lease is held")
	}
	releaseOld()
	if !oldRT.Status().Closed {
		t.Fatal("old Runtime must close immediately after last lease is released")
	}

	// Nacos MCP Registry 变更为非法协议后触发 TTL 刷新 -> 必须保留旧 Runtime 并记录 SchemaSyncError。
	rtBeforeBad, _ := rig.reg.GetRuntime("appA")
	rig.mcpClient.Put("prod", "mall-order-mcp", "", "stdio", []string{mcpSrv.URL()}, []MCPToolSchema{{Name: "query"}})
	rig.advance(2 * time.Minute)
	rig.reg.maybeTriggerMCPTTL("appA")
	waitUntil(t, 3*time.Second, func() bool {
		st, _ := rig.reg.RuntimeStatus(ctx, "appA")
		return st.SchemaSyncError != ""
	}, "schema sync error recorded")
	rtAfterBad, _ := rig.reg.GetRuntime("appA")
	if rtAfterBad != rtBeforeBad {
		t.Fatal("bad mcp registry update must not overwrite active Runtime")
	}
}
