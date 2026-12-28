package config

import (
	"slices"
	"strings"
	"testing"
)

func TestProvidersConfigDefaultsAndEnvExpansion(t *testing.T) {
	t.Setenv("TEST_PROVIDER_URL", "https://llm-gw.internal/v1")
	t.Setenv("TEST_PROVIDER_KEY", "gw-secret")

	cfg, err := Load(configFile(t, `providers:
  mu-xi:
    api: openai-completions
    baseUrl: "${TEST_PROVIDER_URL}"
    apiKey: "${TEST_PROVIDER_KEY}"
    syncModels: true
`))
	if err != nil {
		t.Fatalf("Load providers config failed: %v", err)
	}
	p, ok := cfg.Providers["mu-xi"]
	if !ok {
		t.Fatal("provider mu-xi missing")
	}
	if p.API != "openai-completions" || p.BaseURL != "https://llm-gw.internal/v1" || p.APIKey != "gw-secret" || !p.SyncModels {
		t.Fatalf("unexpected provider config: %+v", p)
	}
	if p.DefaultContextWindow != defaultProviderContextWindow || p.DefaultMaxTokens != defaultProviderMaxTokens {
		t.Fatalf("expected gateway default window, got %+v", p)
	}

	// 只配置较小的 defaultContextWindow 时，默认 maxTokens 不应超过上下文窗口。
	small, err := Load(configFile(t, `providers:
  gw:
    api: openai-completions
    baseUrl: https://llm-gw.internal/v1
    defaultContextWindow: 8000
`))
	if err != nil {
		t.Fatalf("Load small-window provider failed: %v", err)
	}
	if got := small.Providers["gw"]; got.DefaultContextWindow != 8000 || got.DefaultMaxTokens != 8000 {
		t.Fatalf("unexpected clamped defaults: %+v", got)
	}
}

func TestProvidersConfigValidation(t *testing.T) {
	valid := `providers:
  gw:
    api: openai-completions
    baseUrl: https://llm-gw.internal/v1
    apiKey: gw-secret
  keyless:
    api: openai-completions
    baseUrl: https://llm-gw.internal/v1
`
	if _, err := Load(configFile(t, valid)); err != nil {
		t.Fatalf("valid providers config rejected: %v", err)
	}

	invalid := []string{
		`providers: {"": {api: openai-completions, baseUrl: "https://gw.internal", apiKey: k}}`,
		`providers: {"bad id": {api: openai-completions, baseUrl: "https://gw.internal", apiKey: k}}`,
		`providers: {gw: {baseUrl: "https://gw.internal", apiKey: k}}`,
		`providers: {gw: {api: unknown, baseUrl: "https://gw.internal", apiKey: k}}`,
		`providers: {gw: {api: openai-completions, apiKey: k}}`,
		`providers: {gw: {api: openai-completions, baseUrl: "ftp://gw.internal", apiKey: k}}`,
		`providers: {gw: {api: openai-completions, baseUrl: "https://gw.internal/v1?x=1", apiKey: k}}`,
		`providers: {gw: {api: openai-completions, baseUrl: "https://gw.internal/v1", apiKey: "   "}}`,
		`providers: {gw: {api: openai-completions, baseUrl: "https://gw.internal/v1", apiKey: k, defaultContextWindow: -1}}`,
		`providers: {gw: {api: openai-completions, baseUrl: "https://gw.internal/v1", apiKey: k, defaultContextWindow: 100, defaultMaxTokens: 200}}`,
	}
	for _, raw := range invalid {
		if _, err := Load(configFile(t, raw)); err == nil {
			t.Errorf("expected rejection of invalid providers config: %s", raw)
		} else if strings.Contains(err.Error(), "gw-secret") || strings.Contains(err.Error(), "k\n") {
			t.Errorf("validation error leaked secret: %v", err)
		}
	}
}

func TestEffectiveSSRFIncludesPlatformProviders(t *testing.T) {
	cfg := Default()
	cfg.Providers = map[string]ProviderConfig{
		"gw": {
			API:                  "openai-completions",
			BaseURL:              "https://llm-gw.internal/v1",
			APIKey:               "k",
			DefaultContextWindow: 128000,
			DefaultMaxTokens:     16384,
		},
		"ip-gw": {
			API:                  "openai-completions",
			BaseURL:              "http://10.20.30.40:8080/v1",
			APIKey:               "k",
			DefaultContextWindow: 128000,
			DefaultMaxTokens:     16384,
		},
	}
	ssrf := cfg.EffectiveSSRF()
	if !slices.Contains(ssrf.AllowedDomains, "llm-gw.internal") {
		t.Fatalf("expected provider domain in allowedDomains, got %v", ssrf.AllowedDomains)
	}
	// IP 字面量供应商不得自动放大全局 allowedCidrs，必须由管理员显式配置。
	if slices.Contains(ssrf.AllowedCIDRs, "10.20.30.40/32") {
		t.Fatalf("provider IP must not be auto-added to allowedCidrs, got %v", ssrf.AllowedCIDRs)
	}
	// 原始配置不得被修改。
	if len(cfg.SSRF.AllowedDomains) != 0 || len(cfg.SSRF.AllowedCIDRs) != 0 {
		t.Fatal("EffectiveSSRF must not mutate original config")
	}
}

func TestModelCatalogFindByIDDictionary(t *testing.T) {
	cfg, err := LoadModelCatalog(configFile(t, `models:
  - provider: ark
    id: deepseek-chat
    name: Ark DeepSeek
    api: openai-completions
    baseUrl: https://ark.example.com/v1
    contextWindow: 32000
    maxTokens: 4096
  - provider: custom
    id: ark-code-latest
    name: Ark Code Alias
    api: openai-completions
    baseUrl: https://custom.example.com/v1
    contextWindow: 200000
    maxTokens: 8192
    reasoning: true
`))
	if err != nil {
		t.Fatalf("LoadModelCatalog: %v", err)
	}
	if got, ok := cfg.Find("ark", "deepseek-chat"); !ok || got.ContextWindow != 32000 {
		t.Fatalf("exact provider lookup failed: %+v, %v", got, ok)
	}
	// 仅按 model id 做字典匹配，用于网关同步时跨 provider 补全规格。
	got, ok := cfg.FindByID("ark-code-latest")
	if !ok || got.ContextWindow != 200000 || !got.Reasoning || got.MaxTokens != 8192 {
		t.Fatalf("FindByID dictionary lookup failed: %+v, %v", got, ok)
	}
	if _, ok := cfg.FindByID("missing-model"); ok {
		t.Fatal("FindByID should miss unknown model")
	}
}
