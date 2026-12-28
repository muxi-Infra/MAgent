package registry

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
)

func TestStartDeclaredAppsFileAndNacosAndHotReload(t *testing.T) {
	ctx := context.Background()
	localFile := writeDeclaredAppFile(t, "profiles:\n  helper:\n    provider: deepseek\n    model: deepseek-chat\n    systemPrompt: v1\n")

	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.Apps = []config.DeclaredAppConfig{
			{
				AppID:         "local-demo",
				Name:          "本地调试",
				Token:         "tok-local-v1",
				AllowedModels: []string{"deepseek/deepseek-chat"},
				MCPConfigs: map[string]config.DeclaredMCPConfig{
					"crm": {BearerToken: "mcp-1", Headers: map[string]string{"X-App": "local"}},
				},
				Config: config.DeclaredAppSourceConfig{Mode: "file", File: localFile},
			},
			{
				AppID:         "mall-nacos",
				Name:          "商城客服",
				Token:         "tok-mall-v1",
				AllowedModels: []string{"deepseek/deepseek-chat"},
				Config:        config.DeclaredAppSourceConfig{Mode: "nacos", Group: "mall-group", DataID: "mall.yaml"},
			},
		}
	})
	rig.cfgClient.Set("prod", "mall-group", "mall.yaml",
		"profiles:\n  nacos_bot:\n    provider: deepseek\n    model: deepseek-chat\n    systemPrompt: from-nacos-v1\n")

	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if _, ok, err := rig.reg.LookupAppByTokenHash(ctx, auth.HashAppToken("tok-local-v1")); err != nil || !ok {
		t.Fatalf("LookupAppByTokenHash local-demo = (%v, %v)", ok, err)
	}
	if _, ok, _ := rig.reg.LookupAppByTokenHash(ctx, auth.HashAppToken("unknown")); ok {
		t.Fatal("unknown token should not authenticate")
	}
	if err := rig.reg.CheckAgentReady(ctx, "local-demo", "helper"); err != nil {
		t.Fatalf("local-demo helper not ready: %v", err)
	}
	if err := rig.reg.CheckAgentReady(ctx, "mall-nacos", "nacos_bot"); err != nil {
		t.Fatalf("mall-nacos nacos_bot not ready: %v", err)
	}

	// Nacos 推送仍可热更新已接入的业务
	rig.cfgClient.Push("prod", "mall-group", "mall.yaml",
		"profiles:\n  nacos_hot:\n    provider: deepseek\n    model: deepseek-chat\n    systemPrompt: hot\n")
	waitUntil(t, 3*time.Second, func() bool {
		return rig.reg.CheckAgentReady(ctx, "mall-nacos", "nacos_hot") == nil
	}, "nacos hot reload")

	// 本地文件缺失时 Start 报错 fail-fast
	badRig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID: "missing", Name: "Missing", Token: "t",
			Config: config.DeclaredAppSourceConfig{Mode: "file", File: filepath.Join(t.TempDir(), "missing.yaml")},
		}}
	})
	if err := badRig.reg.Start(ctx); err == nil {
		t.Fatal("expected Start error when declared config file does not exist")
	}
}
