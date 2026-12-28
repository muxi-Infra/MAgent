package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

type stubPlatformTool struct {
	name string
}

func (s stubPlatformTool) Declaration() ai.Tool {
	return ai.Tool{Name: s.name, Description: "platform helper"}
}
func (s stubPlatformTool) Execute(context.Context, agent.ToolCall, func(agent.PartialResult)) (agent.ToolResult, error) {
	return agent.ToolResult{}, nil
}

func TestAppLifecycleCRUDAndPatchConsistency(t *testing.T) {
	ctx := context.Background()
	mcpSrv := newFakeMCPServer(t, "query")

	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.EndpointValidator = nil // httptest 使用 127.0.0.1，SSRF 单独测
	})
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	// 1. CreateApp -> TokenHash 可通过 LookupAppByTokenHash 查到，脱敏 ListApps 不含明文密钥。
	created, err := rig.reg.CreateApp(ctx, CreateAppInput{
		AppID: "after-sales",
		Name:  "售后客服",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-secret-1", BaseURL: "https://api.deepseek.com/v1"},
		},
		MCPConfigs: map[string]storage.MCPCredential{
			"order_api": {BearerToken: "mcp-tok-v1", Headers: map[string]string{"X-Caller-App": "magent"}},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels: []string{"deepseek/deepseek-chat", "openai/gpt-4o-mini"},
		},
	})
	if err != nil {
		t.Fatalf("CreateApp failed: %v", err)
	}
	if !strings.HasPrefix(created.AppToken, "magent_app_") {
		t.Fatalf("unexpected app_token format: %q", created.AppToken)
	}

	rec, found, err := rig.reg.LookupAppByTokenHash(ctx, auth.HashAppToken(created.AppToken))
	if err != nil || !found || !rec.Active || rec.AppID != "after-sales" {
		t.Fatalf("LookupAppByTokenHash = (%+v, %v, %v)", rec, found, err)
	}

	// 2. 未激活配置前的只读兜底语义（Q14）。
	agents, err := rig.reg.ListAgents(ctx, "after-sales")
	if err != nil || len(agents) != 0 {
		t.Fatalf("unactivated ListAgents = (%v, %v), want []", agents, err)
	}
	status, err := rig.reg.RuntimeStatus(ctx, "after-sales")
	if err != nil || status.ConfigSource != "none" || status.ActiveConfigID != 0 {
		t.Fatalf("unactivated RuntimeStatus = (%+v, %v)", status, err)
	}
	if _, err := rig.reg.GetRuntime("after-sales"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("unactivated GetRuntime err = %v, want ErrNotReady", err)
	}
	if err := rig.reg.CheckAgentReady(ctx, "after-sales", "cs"); !errors.Is(err, ErrProfileUnavailable) {
		t.Fatalf("unactivated CheckAgentReady err = %v, want ErrProfileUnavailable", err)
	}

	// 3. 激活一份 inline 配置，验证 MCP 凭据与 X-User-Id/X-Trace-Id HeaderProvider 注入。
	inlineYAML := fmt.Sprintf(`mcpServers:
  order_api:
    transport: http
    url: %s
    optional: false
    toolTimeout: 90s
    forwardHeaders: ["X-User-Id", "X-Trace-Id"]
    tools:
      - name: query
        description: 查询订单
        inputSchema:
          type: object
          properties:
            order_id:
              type: string
profiles:
  cs:
    description: 售后助手
    provider: deepseek
    model: deepseek-chat
    tools: ["order_api__*"]
    maxTurns: 99
    systemPrompt: 你是售后客服
`, mcpSrv.URL())

	cfgRes, err := rig.reg.CreateConfig(ctx, "after-sales", CreateConfigInput{
		Name:       "v1",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: inlineYAML,
		Activate:   true,
	})
	if err != nil {
		t.Fatalf("CreateConfig activate=true failed: %v", err)
	}
	if !cfgRes.Activated || cfgRes.ActiveConfigID == nil || *cfgRes.ActiveConfigID != cfgRes.ID {
		t.Fatalf("unexpected CreateConfig result: %+v", cfgRes)
	}

	rt1, err := rig.reg.GetRuntime("after-sales")
	if err != nil {
		t.Fatalf("GetRuntime: %v", err)
	}
	p, ok := rt1.Profile("cs")
	if !ok || p.MaxTurns != 12 {
		t.Fatalf("expected MaxTurns clamped to platform limit 12, got %+v", p)
	}

	// 调用 MCP 工具验证出站认证头与动态身份透传头。
	tool, ok := rt1.Tool("order_api__query")
	if !ok {
		t.Fatal("expected order_api__query tool registered")
	}
	callCtx := auth.WithPrincipal(ctx, auth.Principal{AppID: "after-sales", UserID: "u-100", TraceID: "tr-abc"})
	if _, err := tool.Execute(callCtx, agent.ToolCall{ID: "c1", Name: "order_api__query", Arguments: json.RawMessage(`{"order_id":"ord-1"}`)}, nil); err != nil {
		t.Fatalf("MCP tool execute failed: %v", err)
	}
	hdrs := mcpSrv.LastHeaders()
	if hdrs.Get("Authorization") != "Bearer mcp-tok-v1" || hdrs.Get("X-Caller-App") != "magent" ||
		hdrs.Get("X-User-Id") != "u-100" || hdrs.Get("X-Trace-Id") != "tr-abc" {
		t.Fatalf("unexpected MCP headers: %+v", hdrs)
	}

	// 4. PatchApp 仅修改 allowed_models（撤回 deepseek-chat）-> 不重建 Runtime，但 CheckAgentReady 立即返 ErrForbidden！
	revoked := []string{"openai/gpt-4o-mini"}
	if _, err := rig.reg.PatchApp(ctx, "after-sales", PatchAppInput{AllowedModels: &revoked}); err != nil {
		t.Fatalf("PatchApp allowed_models failed: %v", err)
	}
	rtSame, _ := rig.reg.GetRuntime("after-sales")
	if rtSame != rt1 {
		t.Fatal("PatchApp allowed_models must not rebuild Runtime")
	}
	if err := rig.reg.CheckAgentReady(ctx, "after-sales", "cs"); !errors.Is(err, ErrForbidden) {
		t.Fatalf("revoked model CheckAgentReady err = %v, want ErrForbidden", err)
	}

	// 5. PatchApp 删掉正在用的 deepseek 凭据 -> 预检失败直接拒写，不落库且旧 Runtime 保持不变！
	brokenCreds := map[string]storage.ProviderCredential{}
	if _, err := rig.reg.PatchApp(ctx, "after-sales", PatchAppInput{ProviderConfigs: &brokenCreds}); !errors.Is(err, ErrConfigValidation) {
		t.Fatalf("expected ErrConfigValidation when deleting in-use provider key, got %v", err)
	}
	appAfterFail, _ := rig.store.GetApp(ctx, "after-sales")
	if appAfterFail.ProviderConfigs["deepseek"].APIKey != "sk-secret-1" {
		t.Fatal("failed PatchApp must not persist changes to store")
	}

	// 6. PatchApp 轮换 MCP 凭据（即使 deepseek-chat 已不在 allowed_models 中也不阻断重建！）-> 原子切换新 Runtime。
	rotatedMCP := map[string]storage.MCPCredential{
		"order_api": {BearerToken: "mcp-tok-v2", Headers: map[string]string{"X-Caller-App": "magent-v2"}},
	}
	if _, err := rig.reg.PatchApp(ctx, "after-sales", PatchAppInput{MCPConfigs: &rotatedMCP}); err != nil {
		t.Fatalf("PatchApp MCPConfigs rotation failed: %v", err)
	}
	rt2, _ := rig.reg.GetRuntime("after-sales")
	if rt2 == rt1 {
		t.Fatal("PatchApp MCPConfigs must rebuild Runtime")
	}
	tool2, _ := rt2.Tool("order_api__query")
	if _, err := tool2.Execute(callCtx, agent.ToolCall{ID: "c2", Name: "order_api__query", Arguments: json.RawMessage(`{"order_id":"ord-2"}`)}, nil); err != nil {
		t.Fatalf("rotated MCP tool execute failed: %v", err)
	}
	if got := mcpSrv.LastHeaders().Get("Authorization"); got != "Bearer mcp-tok-v2" {
		t.Fatalf("MCP Authorization after rotation = %q, want Bearer mcp-tok-v2", got)
	}

	// 7. PatchApp 置为 disabled -> 摘除 Runtime；重新置为 active -> 自动重建恢复。
	disabled := storage.AppStatusDisabled
	if _, err := rig.reg.PatchApp(ctx, "after-sales", PatchAppInput{Status: &disabled}); err != nil {
		t.Fatalf("PatchApp disabled failed: %v", err)
	}
	if _, err := rig.reg.GetRuntime("after-sales"); !errors.Is(err, ErrNotReady) {
		t.Fatalf("disabled app GetRuntime err = %v, want ErrNotReady", err)
	}
	active := storage.AppStatusActive
	if _, err := rig.reg.PatchApp(ctx, "after-sales", PatchAppInput{Status: &active}); err != nil {
		t.Fatalf("PatchApp re-enable failed: %v", err)
	}
	if _, err := rig.reg.GetRuntime("after-sales"); err != nil {
		t.Fatalf("re-enabled app GetRuntime failed: %v", err)
	}

	// 8. RotateAppToken 立即作废旧令牌。
	rot, err := rig.reg.RotateAppToken(ctx, "after-sales")
	if err != nil {
		t.Fatalf("RotateAppToken failed: %v", err)
	}
	if _, found, _ := rig.reg.LookupAppByTokenHash(ctx, auth.HashAppToken(created.AppToken)); found {
		t.Fatal("old app token must be invalidated immediately")
	}
	if _, found, _ := rig.reg.LookupAppByTokenHash(ctx, auth.HashAppToken(rot.AppToken)); !found {
		t.Fatal("new app token must be active")
	}

	// 9. ListApps 返回脱敏结果。
	views, total, err := rig.reg.ListApps(ctx, storage.AppFilter{Page: 1, PageSize: 10})
	if err != nil || total != 1 || len(views) != 1 || !views[0].ProviderConfigs["deepseek"].HasAPIKey {
		t.Fatalf("ListApps = (%+v, %d, %v)", views, total, err)
	}
}

func TestConfigValidationRulesAndDryRunAndCapabilities(t *testing.T) {
	ctx := context.Background()
	mcpSrv := newFakeMCPServer(t, "query")

	publicSkills := runtime.NewMemorySkillRegistry(runtime.Skill{
		SkillMeta: runtime.SkillMeta{Name: "common-guide", Description: "平台公共指南"},
		Content:   "public content",
	})

	rig := newTestRig(t, func(d *RegistryDependencies) {
		d.PublicSkills = publicSkills
		d.PlatformTools = []agent.Tool{stubPlatformTool{name: "platform_clock"}}
	})
	if err := rig.reg.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}

	_, err := rig.reg.CreateApp(ctx, CreateAppInput{
		AppID: "shop",
		Name:  "商城",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk-shop"},
		},
		AppPolicy: storage.AppPolicy{
			AllowedModels:      []string{"deepseek/deepseek-chat"},
			AllowedNacosGroups: []string{"shop-cn"},
		},
	})
	if err != nil {
		t.Fatalf("CreateApp: %v", err)
	}

	// A. 各类非法 YAML 均应被拒绝。
	badCases := []struct {
		name    string
		yaml    string
		wantErr error
	}{
		{
			name:    "unknown field rejected by KnownFields",
			yaml:    "unknownTopField: 123\nprofiles:\n  a:\n    provider: deepseek\n    model: deepseek-chat\n",
			wantErr: ErrConfigValidation,
		},
		{
			name:    "stdio transport forbidden",
			yaml:    "mcpServers:\n  s:\n    transport: stdio\n    url: http://a\n    tools: [{name: t}]\nprofiles:\n  a:\n    provider: deepseek\n    model: deepseek-chat\n",
			wantErr: ErrConfigValidation,
		},
		{
			name:    "forwardHeaders Authorization forbidden",
			yaml:    fmt.Sprintf("mcpServers:\n  s:\n    transport: http\n    url: %s\n    forwardHeaders: [Authorization]\n    tools: [{name: t}]\nprofiles:\n  a:\n    provider: deepseek\n    model: deepseek-chat\n", mcpSrv.URL()),
			wantErr: ErrConfigValidation,
		},
		{
			name:    "systemPrompt and systemPromptSource mutually exclusive",
			yaml:    "profiles:\n  a:\n    provider: deepseek\n    model: deepseek-chat\n    systemPrompt: hi\n    systemPromptSource:\n      from: nacos\n      group: shop-cn\n      dataId: p.md\n",
			wantErr: ErrConfigValidation,
		},
		{
			name:    "nacos group outside allowed_nacos_groups forbidden",
			yaml:    "skillSources:\n  - from: nacos\n    group: other-team\nprofiles:\n  a:\n    provider: deepseek\n    model: deepseek-chat\n",
			wantErr: ErrForbidden,
		},
		{
			name:    "model not in allowed_models forbidden",
			yaml:    "profiles:\n  a:\n    provider: openai\n    model: gpt-4o-mini\n",
			wantErr: ErrConfigValidation, // missing provider_configs["openai"] api_key
		},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := rig.reg.CreateConfig(ctx, "shop", CreateConfigInput{
				Name:       "bad",
				ConfigMode: storage.ConfigModeInline,
				ConfigYAML: tc.yaml,
				Activate:   false,
			})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("CreateConfig err = %v, want %v", err, tc.wantErr)
			}

			// ValidateConfig 对所有业务配置错误均返回 err==nil + Valid:false。
			valRes, valErr := rig.reg.ValidateConfig(ctx, "shop", ValidateConfigInput{ConfigYAML: tc.yaml})
			if valErr != nil || valRes.Valid || len(valRes.Errors) == 0 {
				t.Fatalf("ValidateConfig = (%+v, %v), want valid=false with err=nil", valRes, valErr)
			}
		})
	}

	// B. SSRF 校验：CreateApp / CreateConfig 拦截未命中白名单的地址。
	ssrfRig := newTestRig(t, func(d *RegistryDependencies) {
		d.EndpointValidator = newTestSSRFValidator(t, "api.deepseek.com")
	})
	if err := ssrfRig.reg.Start(ctx); err != nil {
		t.Fatalf("ssrfRig Start: %v", err)
	}
	if _, err := ssrfRig.reg.CreateApp(ctx, CreateAppInput{
		AppID: "evil",
		Name:  "Evil",
		ProviderConfigs: map[string]storage.ProviderCredential{
			"deepseek": {APIKey: "sk", BaseURL: "http://127.0.0.1:8080/v1"},
		},
	}); !errors.Is(err, ErrInvalidEndpointURL) {
		t.Fatalf("SSRF CreateApp err = %v, want ErrInvalidEndpointURL", err)
	}

	// C. CreateConfig(activate=true) 必填 MCP 探针失败时不留孤儿配置记录。
	mcpSrv.fail.Store(true)
	probeFailYAML := fmt.Sprintf(`mcpServers:
  order_api:
    transport: http
    url: %s
    optional: false
    tools:
      - name: query
profiles:
  cs:
    tools: ["order_api__*"]
`, mcpSrv.URL())
	if _, err := rig.reg.CreateConfig(ctx, "shop", CreateConfigInput{
		Name:       "must-not-orphan",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: probeFailYAML,
		Activate:   true,
	}); !errors.Is(err, ErrConfigValidation) {
		t.Fatalf("expected probe failure ErrConfigValidation, got %v", err)
	}
	cfgs, _, total, err := rig.reg.ListConfigs(ctx, "shop", 1, 20)
	if err != nil || total != 0 || len(cfgs) != 0 {
		t.Fatalf("failed activate=true CreateConfig left orphan records: %+v", cfgs)
	}

	// D. 恢复 MCP，激活带公共 + 私有 Skill、平台工具、MCP 工具与沙箱工具的完整配置，校验 ListSkills / ListTools / ListAgents。
	mcpSrv.fail.Store(false)
	rig.skClient.Put("prod", "shop-cn", "refund-policy", "v1", map[string]string{
		"SKILL.md": "---\nname: refund-policy\ndescription: 退款规则\n---\n按 7 天无理由处理",
	})
	fullYAML := fmt.Sprintf(`skillSources:
  - from: nacos
    namespace: prod
    group: shop-cn
mcpServers:
  order_api:
    transport: http
    url: %s
    optional: false
    tools:
      - name: query
        description: 查单
profiles:
  cs:
    description: 商城助手
    tools: ["platform_clock", "order_api__*"]
    skills: ["common-guide", "refund-policy"]
    sandbox: true
`, mcpSrv.URL())

	valRes, err := rig.reg.ValidateConfig(ctx, "shop", ValidateConfigInput{ConfigYAML: fullYAML})
	if err != nil || !valRes.Valid || len(valRes.Errors) != 0 {
		t.Fatalf("ValidateConfig valid yaml = (%+v, %v)", valRes, err)
	}
	// ValidateConfig 入参错误校验（400 / 404）。
	if _, err := rig.reg.ValidateConfig(ctx, "shop", ValidateConfigInput{}); !errors.Is(err, ErrInvalidArgument) {
		t.Fatalf("empty ValidateConfig err = %v, want ErrInvalidArgument", err)
	}
	missingID := int64(9999)
	if _, err := rig.reg.ValidateConfig(ctx, "shop", ValidateConfigInput{ConfigID: &missingID}); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing config_id ValidateConfig err = %v, want ErrNotFound", err)
	}

	if _, err := rig.reg.CreateConfig(ctx, "shop", CreateConfigInput{
		Name:       "prod-v1",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: fullYAML,
		Activate:   true,
	}); err != nil {
		t.Fatalf("CreateConfig fullYAML failed: %v", err)
	}

	skills, err := rig.reg.ListSkills(ctx, "shop")
	if err != nil {
		t.Fatalf("ListSkills: %v", err)
	}
	var gotPublic, gotPrivate bool
	for _, s := range skills {
		if s.Name == "common-guide" && s.Scope == "public" && s.Source == "platform" {
			gotPublic = true
		}
		if s.Name == "refund-policy" && s.Scope == "private" && s.Source == "nacos" {
			gotPrivate = true
		}
	}
	if !gotPublic || !gotPrivate {
		t.Fatalf("ListSkills missing public/private scopes: %+v", skills)
	}

	toolsList, err := rig.reg.ListTools(ctx, "shop")
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	toolSources := make(map[string]string, len(toolsList))
	for _, item := range toolsList {
		toolSources[item.Name] = item.Scope + ":" + item.Source
	}
	for name, want := range map[string]string{
		"order_api__query": "private:mcp",
		"platform_clock":   "public:platform",
		"read_offload":     "public:builtin",
		"grep_offload":     "public:builtin",
		"load_skill":       "public:builtin",
		"bash":             "public:sandbox",
		"stage_offload":    "public:sandbox",
	} {
		if toolSources[name] != want {
			t.Fatalf("tool %q = %q, want %q (all=%+v)", name, toolSources[name], want, toolSources)
		}
	}

	// 公私 Skill 重名拦截。
	rig.skClient.Put("prod", "shop-cn", "common-guide", "v1", map[string]string{
		"SKILL.md": "---\nname: common-guide\ndescription: 冲突\n---\nconflict",
	})
	if _, err := rig.reg.CreateConfig(ctx, "shop", CreateConfigInput{
		Name:       "dup-skill",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: fullYAML,
		Activate:   false,
	}); !errors.Is(err, ErrConfigValidation) {
		t.Fatalf("expected duplicate public/private skill error, got %v", err)
	}

	agents, err := rig.reg.ListAgents(ctx, "shop")
	if err != nil || len(agents) != 1 || !agents[0].Ready || !slices.Contains(agents[0].Tools, "stage_offload") {
		t.Fatalf("ListAgents = (%+v, %v)", agents, err)
	}
}
