package registry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
)

func TestNacosHotReloadBadConfigPreservesOldAndLeaseDrains(t *testing.T) {
	ctx := context.Background()
	mcpSrv := newFakeMCPServer(t, "query")
	rig := newTestRig(t)
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	_, err := rig.reg.CreateApp(ctx, CreateAppInput{
		AppID: "appA",
		Name:  "App A",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-a"},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"shared-group"},
		},
	})
	if err != nil {
		t.Fatalf("CreateApp appA: %v", err)
	}
	_, err = rig.reg.CreateApp(ctx, CreateAppInput{
		AppID: "appB",
		Name:  "App B",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-b"},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"shared-group"},
		},
	})
	if err != nil {
		t.Fatalf("CreateApp appB: %v", err)
	}

	rig.cfgClient.Set("prod", "shared-group", "prompt.md", "prompt v1")
	rig.cfgClient.Set("prod", "shared-group", "tools.yaml", "tools:\n  - name: query\n    description: v1\n")
	mainYAML := fmt.Sprintf(`mcpServers:
  order_api:
    transport: http
    url: %s
    optional: false
    schemaSource:
      from: nacos
      namespace: prod
      group: shared-group
      dataId: tools.yaml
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
`, mcpSrv.URL())
	rig.cfgClient.Set("prod", "shared-group", "runtime-a.yaml", mainYAML)
	rig.cfgClient.Set("prod", "shared-group", "runtime-b.yaml", mainYAML)

	for _, pair := range [][2]string{{"appA", "runtime-a.yaml"}, {"appB", "runtime-b.yaml"}} {
		if _, err := rig.reg.CreateConfig(ctx, pair[0], CreateConfigInput{
			Name:           "nacos-v1",
			ConfigMode:     storage.ConfigModeNacos,
			NacosNamespace: "prod",
			NacosGroup:     "shared-group",
			NacosDataID:    pair[1],
			Activate:       true,
		}); err != nil {
			t.Fatalf("CreateConfig %s: %v", pair[0], err)
		}
	}

	// 验证 listenHub 引用计数复用：共享的 prompt.md / tools.yaml 只向底层 ConfigClient 注册了一次监听。
	// 总计 4 个独立 key：runtime-a.yaml、runtime-b.yaml、prompt.md、tools.yaml。
	if got := rig.cfgClient.activeListenerCount(); got != 4 {
		t.Fatalf("activeListenerCount = %d, want 4", got)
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

	// 推送损坏的 tools.yaml -> 必须保留旧 Runtime 并记录 SchemaSyncError。
	rtBeforeBad, _ := rig.reg.GetRuntime("appA")
	rig.cfgClient.Push("prod", "shared-group", "tools.yaml", "tools: [invalid")
	waitUntil(t, 3*time.Second, func() bool {
		st, _ := rig.reg.RuntimeStatus(ctx, "appA")
		return st.SchemaSyncError != ""
	}, "schema sync error recorded")
	rtAfterBad, _ := rig.reg.GetRuntime("appA")
	if rtAfterBad != rtBeforeBad {
		t.Fatal("bad schema push must not overwrite active Runtime")
	}

	// 停用 appA 后，共享的 prompt.md / tools.yaml 监听因为 appB 仍在用而不应被取消。
	disabled := storage.AppStatusDisabled
	if _, err := rig.reg.PatchApp(ctx, "appA", PatchAppInput{Status: &disabled}); err != nil {
		t.Fatalf("disable appA: %v", err)
	}
	if got := rig.cfgClient.activeListenerCount(); got != 3 {
		t.Fatalf("after disabling appA, activeListenerCount = %d, want 3 (shared prompt/tools retained for appB)", got)
	}
}

func TestColdStartTieredFailoverAndMCPAutoRecovery(t *testing.T) {
	ctx := context.Background()
	mcpSrv := newFakeMCPServer(t, "query")

	// 第一阶段：正常运行并生成快照与本地 Skill 缓存。
	rig1 := newTestRig(t)
	if err := rig1.reg.Start(ctx); err != nil {
		t.Fatalf("rig1 Start: %v", err)
	}

	rig1.skClient.Put("prod", "team-a", "refund-policy", "v1", map[string]string{
		"SKILL.md": "---\nname: refund-policy\ndescription: 退款规范\n---\nbody v1",
	})
	rig1.cfgClient.Set("prod", "team-a", "prompt.md", "live prompt")
	rig1.cfgClient.Set("prod", "team-a", "tools.yaml", "tools:\n  - name: query\n    description: 查单\n")
	rig1.cfgClient.Set("prod", "team-a", "runtime.yaml", fmt.Sprintf(`skillSources:
  - from: nacos
    namespace: prod
    group: team-a
mcpServers:
  order_api:
    transport: http
    url: %s
    optional: false
    reconnect:
      initialDelay: 20ms
      maxDelay: 50ms
    schemaSource:
      from: nacos
      namespace: prod
      group: team-a
      dataId: tools.yaml
profiles:
  with_mcp:
    provider: deepseek
    model: deepseek-chat
    tools: ["order_api__*"]
    skills: ["refund-policy"]
    systemPromptSource:
      from: nacos
      namespace: prod
      group: team-a
      dataId: prompt.md
  pure_chat:
    provider: deepseek
    model: deepseek-chat
    systemPrompt: 纯聊天助手
`, mcpSrv.URL()))

	_, err := rig1.reg.CreateApp(ctx, CreateAppInput{
		AppID: "app-snap",
		Name:  "Snapshot App",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-1"},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"team-a"},
		},
	})
	if err != nil {
		t.Fatalf("CreateApp app-snap: %v", err)
	}
	if _, err := rig1.reg.CreateConfig(ctx, "app-snap", CreateConfigInput{
		Name:           "nacos-prod",
		ConfigMode:     storage.ConfigModeNacos,
		NacosNamespace: "prod",
		NacosGroup:     "team-a",
		NacosDataID:    "runtime.yaml",
		Activate:       true,
	}); err != nil {
		t.Fatalf("CreateConfig app-snap: %v", err)
	}

	// 再建一个没有快照的孤立故障业务 app-broken，验证单业务故障隔离。
	_, err = rig1.reg.CreateApp(ctx, CreateAppInput{
		AppID: "app-broken",
		Name:  "Broken App",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-2"},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"team-b"},
		},
	})
	if err != nil {
		t.Fatalf("CreateApp app-broken: %v", err)
	}
	brokenGroup := "team-b"
	brokenData := "missing.yaml"
	brokenCfg, _ := rig1.store.CreateConfig(ctx, storage.AppConfig{
		AppID:       "app-broken",
		Name:        "broken",
		ConfigMode:  storage.ConfigModeNacos,
		NacosGroup:  &brokenGroup,
		NacosDataID: &brokenData,
	})
	_ = rig1.store.SetActiveConfig(ctx, "app-broken", brokenCfg.ID)

	// 保存一份当前宿主机缓存目录给冷启动实例复用。
	persistedCache := rig1.cacheDir
	sharedStore := rig1.store
	rig1.reg.CloseAll(ctx)

	// 第二阶段（场景 1）：模拟 Nacos 宕机冷启动 -> app-snap 走快照降级拉起，app-broken 单业务隔离不阻断进程启动。
	downCfg := newFakeConfigClient()
	downCfg.getErr = errors.New("nacos dial timeout")
	downSkills := newFakeSkillClient()
	downSkills.resolveErr = errors.New("nacos skill timeout")

	coldCfg := rig1.reg.deps.Config
	coldCfg.Nacos.CacheDir = persistedCache
	coldReg := NewAppRegistry(RegistryDependencies{
		Config:            coldCfg,
		Store:             sharedStore,
		WorkspaceProvider: rig1.ws,
		Offload:           fakeOffloadService{},
		ConfigClient:      downCfg,
		SkillClient:       downSkills,
	})
	defer coldReg.CloseAll(ctx)

	if err := coldReg.Ready(ctx); !errors.Is(err, ErrNotReady) {
		t.Fatalf("Ready before Start = %v, want ErrNotReady", err)
	}
	if err := coldReg.Start(ctx); err != nil {
		t.Fatalf("cold Start must not fail on single-app outage, got %v", err)
	}
	if err := coldReg.Ready(ctx); err != nil {
		t.Fatalf("Ready after Start = %v, want nil", err)
	}

	stSnap, err := coldReg.RuntimeStatus(ctx, "app-snap")
	if err != nil || !stSnap.Degraded || stSnap.ConfigSource != "snapshot" || stSnap.LastReloadError == "" {
		t.Fatalf("expected snapshot degraded status, got %+v (err=%v)", stSnap, err)
	}
	if err := coldReg.CheckAgentReady(ctx, "app-snap", "with_mcp"); err != nil {
		t.Fatalf("snapshot fallback agent with_mcp should be ready when MCP is online: %v", err)
	}
	stBroken, _ := coldReg.RuntimeStatus(ctx, "app-broken")
	if !stBroken.Degraded || stBroken.LastReloadError == "" {
		t.Fatalf("broken app should record degraded + last_reload_error: %+v", stBroken)
	}
	coldReg.CloseAll(ctx)

	// 第三阶段（场景 2）：Nacos 正常、但下游 optional: false MCP 离线冷启动 ->
	// 不回退快照（config_source="live", degraded=true），仅依赖该 MCP 的 Profile 报 ErrMCPUnavailable，
	// 纯问答 Profile 正常服务；MCP 恢复后后台重连自动将 degraded 置回 false！
	mcpSrv.fail.Store(true)
	coldReg2 := NewAppRegistry(RegistryDependencies{
		Config:            coldCfg,
		Store:             sharedStore,
		WorkspaceProvider: rig1.ws,
		Offload:           fakeOffloadService{},
		ConfigClient:      rig1.cfgClient,
		SkillClient:       rig1.skClient,
	})
	defer coldReg2.CloseAll(ctx)

	if err := coldReg2.Start(ctx); err != nil {
		t.Fatalf("cold Start with offline MCP failed: %v", err)
	}
	stMCPDown, _ := coldReg2.RuntimeStatus(ctx, "app-snap")
	if stMCPDown.ConfigSource != "live" || !stMCPDown.Degraded {
		t.Fatalf("MCP offline cold start must stay live+degraded, got %+v", stMCPDown)
	}
	if err := coldReg2.CheckAgentReady(ctx, "app-snap", "with_mcp"); !errors.Is(err, ErrMCPUnavailable) {
		t.Fatalf("with_mcp CheckAgentReady = %v, want ErrMCPUnavailable", err)
	}
	if err := coldReg2.CheckAgentReady(ctx, "app-snap", "pure_chat"); err != nil {
		t.Fatalf("pure_chat should remain ready despite unrelated MCP outage: %v", err)
	}

	// 恢复 MCP 服务 -> 等待后台 watchLoop 重连并自愈。
	mcpSrv.fail.Store(false)
	waitUntil(t, 5*time.Second, func() bool {
		st, _ := coldReg2.RuntimeStatus(ctx, "app-snap")
		return !st.Degraded && coldReg2.CheckAgentReady(ctx, "app-snap", "with_mcp") == nil
	}, "MCP background reconnect and degraded auto-recovery")

	// 确保缓存目录未被破坏。
	if _, err := os.Stat(persistedCache); err != nil {
		t.Fatalf("persisted cache missing: %v", err)
	}
	_ = strings.TrimSpace
}
