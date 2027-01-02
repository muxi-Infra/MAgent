package registry

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/pkg/runtime/mcp"
)

func TestAppExampleYAML(t *testing.T) {
	const examplePath = "../../configs/app.example.yaml"
	raw, err := os.ReadFile(examplePath)
	if err != nil {
		t.Fatalf("read app.example.yaml: %v", err)
	}

	// 1. 严格字段解码与审批策略静态校验，防止模板字段与代码漂移。
	doc, err := decodeRuntimeDocument(string(raw))
	if err != nil {
		t.Fatalf("decodeRuntimeDocument(app.example.yaml): %v", err)
	}
	if len(doc.SkillSources) != 1 || len(doc.MCPServers) != 1 || len(doc.Profiles) != 2 {
		t.Fatalf("unexpected template structure: skillSources=%d mcpServers=%d profiles=%d",
			len(doc.SkillSources), len(doc.MCPServers), len(doc.Profiles))
	}
	for name, p := range doc.Profiles {
		if p.Approval != nil {
			if err := p.Approval.Validate(); err != nil {
				t.Fatalf("profile %q approval invalid: %v", name, err)
			}
		}
	}

	// 2. 端到端通过 AppRegistry + 真实 configs/models.yaml 编译装配，确保模板可直接启动。
	ctx := context.Background()
	mcpSrv := newFakeMCPServer(t, "get_order")
	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.ModelsFile = "../../configs/models.yaml"
		d.Config.Nacos.Namespace = ""
		d.Config.DefaultProvider = "mu-xi"
		d.Config.DefaultModel = "glm-5.3-flash"
		d.Config.Limits.MaxTurns = 24
		d.Config.Limits.MaxToolCalls = 48
		d.Config.Providers = map[string]config.ProviderConfig{
			"mu-xi": {
				API:                  "openai-completions",
				BaseURL:              "https://llm-gw.internal/v1",
				APIKey:               "test-gw-key",
				DefaultContextWindow: 128000,
				DefaultMaxTokens:     16384,
			},
		}
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID:              "mall",
			Name:               "电商售后助手",
			Token:              "tok-mall-example",
			AllowedModels:      []string{"mu-xi/glm-5.3-flash"},
			AllowedNacosGroups: []string{"mall-group"},
			AllowedMCPServers:  []string{"mall-*"},
			Config:             config.DeclaredAppSourceConfig{Mode: "file", File: examplePath},
		}}
	})
	rig.cfgClient.Set("", "mall-group", "after-sales-prompt.md", "你是电商售后助手，严格按 SOP 执行。")
	rig.skClient.Put("", "mall-group", "order-sop", "v1", map[string]string{
		"SKILL.md": "---\nname: order-sop\ndescription: 电商售后订单处理规范\n---\n核验订单后再退款。",
	})
	rig.mcpClient.Put("", "mall-order-mcp", "", "mcp-streamable", []string{mcpSrv.URL()}, []MCPToolSchema{
		{Name: "get_order", Description: "查询订单"},
		{Name: "refund_order", Description: "发起退款"},
	})

	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("AppRegistry.Start with app.example.yaml failed: %v", err)
	}

	rt, release, err := rig.reg.AcquireRuntime("mall")
	if err != nil {
		t.Fatalf("AcquireRuntime(mall): %v", err)
	}
	defer release()

	if _, ok := rt.Profile("helper"); !ok {
		t.Fatal("missing helper profile")
	}
	afterSales, ok := rt.Profile("after-sales")
	if !ok {
		t.Fatal("missing after-sales profile")
	}
	if !afterSales.Sandbox || afterSales.MaxTurns != 16 || afterSales.MaxToolCalls != 24 {
		t.Fatalf("unexpected compiled after-sales profile: %+v", afterSales)
	}
	if got := doc.MCPServers["order_api"].CircuitBreaker; got == nil || got.FailureThreshold != 5 || got.Cooldown != 30*time.Second || got.Disabled {
		t.Fatalf("unexpected order_api circuitBreaker: %+v", got)
	}
	if _, err := mcp.FormatToolName("order_api", "get_order"); err != nil {
		t.Fatalf("invalid example mcp tool name: %v", err)
	}
}

func TestRegistryRejectsInvalidCacheRetention(t *testing.T) {
	badPath := filepath.Join(t.TempDir(), "bad-cache.yaml")
	raw := `
profiles:
  helper:
    provider: mu-xi
    model: glm-5.3-flash
    cacheRetention: medium
    systemPrompt: "hi"
`
	if err := os.WriteFile(badPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.ModelsFile = "../../configs/models.yaml"
		d.Config.DefaultProvider = "mu-xi"
		d.Config.DefaultModel = "glm-5.3-flash"
		d.Config.Providers = map[string]config.ProviderConfig{
			"mu-xi": {
				API:                  "openai-completions",
				BaseURL:              "https://llm-gw.internal/v1",
				APIKey:               "test-gw-key",
				DefaultContextWindow: 128000,
				DefaultMaxTokens:     16384,
			},
		}
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID:         "bad-app",
			Name:          "bad-app",
			Token:         "tok-bad-app",
			AllowedModels: []string{"mu-xi/glm-5.3-flash"},
			Config:        config.DeclaredAppSourceConfig{Mode: "file", File: badPath},
		}}
	})
	err := rig.reg.Start(context.Background())
	if !errors.Is(err, ErrConfigValidation) {
		t.Fatalf("expected ErrConfigValidation for invalid cacheRetention, got: %v", err)
	}

	// 验证所有合法值（空串、none、short、long）均可正常编译并保留到 Profile。
	validPath := filepath.Join(t.TempDir(), "valid-cache.yaml")
	validRaw := `
profiles:
  p_empty:
    provider: mu-xi
    model: glm-5.3-flash
    systemPrompt: "hi"
  p_none:
    provider: mu-xi
    model: glm-5.3-flash
    cacheRetention: none
    systemPrompt: "hi"
  p_short:
    provider: mu-xi
    model: glm-5.3-flash
    cacheRetention: short
    systemPrompt: "hi"
  p_long:
    provider: mu-xi
    model: glm-5.3-flash
    cacheRetention: long
    systemPrompt: "hi"
`
	if err := os.WriteFile(validPath, []byte(validRaw), 0o600); err != nil {
		t.Fatal(err)
	}
	validRig := newTestRig(t, func(d *RegistryDependencies) {
		d.Config.ModelsFile = "../../configs/models.yaml"
		d.Config.DefaultProvider = "mu-xi"
		d.Config.DefaultModel = "glm-5.3-flash"
		d.Config.Providers = map[string]config.ProviderConfig{
			"mu-xi": {
				API:                  "openai-completions",
				BaseURL:              "https://llm-gw.internal/v1",
				APIKey:               "test-gw-key",
				DefaultContextWindow: 128000,
				DefaultMaxTokens:     16384,
			},
		}
		d.Config.Apps = []config.DeclaredAppConfig{{
			AppID:         "ok-app",
			Name:          "ok-app",
			Token:         "tok-ok-app",
			AllowedModels: []string{"mu-xi/glm-5.3-flash"},
			Config:        config.DeclaredAppSourceConfig{Mode: "file", File: validPath},
		}}
	})
	if err := validRig.reg.Start(context.Background()); err != nil {
		t.Fatalf("valid cacheRetention config failed to start: %v", err)
	}
	rt, release, err := validRig.reg.AcquireRuntime("ok-app")
	if err != nil {
		t.Fatalf("AcquireRuntime(ok-app): %v", err)
	}
	defer release()
	for name, want := range map[string]string{
		"p_empty": "",
		"p_none":  "none",
		"p_short": "short",
		"p_long":  "long",
	} {
		prof, ok := rt.Profile(name)
		if !ok || string(prof.CacheRetention) != want {
			t.Fatalf("profile %s CacheRetention = %q (ok=%v), want %q", name, prof.CacheRetention, ok, want)
		}
	}
}
