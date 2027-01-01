package config

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.yaml.in/yaml/v4"
)

func TestDefaultAndValidate(t *testing.T) {
	var zero Config
	if err := zero.Validate(); err == nil {
		t.Fatal("未经 ApplyDefaults 的零值 Config 应校验失败")
	}

	cfg := Default()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Default().Validate() 失败: %v", err)
	}
	if cfg.Server.Addr != ":8080" || cfg.Limits.ApprovalTimeout != 120*time.Second {
		t.Fatalf("默认值不符合预期: %+v", cfg)
	}
	if cfg.Limits.UserSandboxConcurrentRuns != 1 {
		t.Fatalf("单用户沙箱并发必须固定为 1, got=%d", cfg.Limits.UserSandboxConcurrentRuns)
	}

	cfg.Limits.UserSandboxConcurrentRuns = 5
	cfg.ApplyDefaults()
	if cfg.Limits.UserSandboxConcurrentRuns != 1 {
		t.Fatalf("ApplyDefaults 未收口 UserSandboxConcurrentRuns=1, got=%d", cfg.Limits.UserSandboxConcurrentRuns)
	}
}

func TestValidateRejectsInvalidTimezoneAndTimeout(t *testing.T) {
	badTZ := Default()
	badTZ.Server.Timezone = "Invalid/Zone"
	if err := badTZ.Validate(); err == nil {
		t.Fatal("期望非法时区被拒绝")
	}

	badTimeout := Default()
	badTimeout.Limits.MCPToolTimeout = 90 * time.Second
	if err := badTimeout.Validate(); err == nil {
		t.Fatal("期望超过 maxMcpToolTimeout 的 mcpToolTimeout 被拒绝")
	}

	badCapture := Default()
	badCapture.Telemetry.ContentCapture = "invalid_mode"
	if err := badCapture.Validate(); err == nil {
		t.Fatal("期望非法 telemetry.contentCapture 被拒绝")
	}

	badRatio := Default()
	r := 1.5
	badRatio.Telemetry.SampleRatio = &r
	if err := badRatio.Validate(); err == nil {
		t.Fatal("期望越界 telemetry.sampleRatio 被拒绝")
	}
}

func TestLoadExpandsEnvAfterYAMLParseAndValidates(t *testing.T) {
	t.Setenv("TEST_MAGENT_MASTER_KEY", "k:special#value\nline2")
	cfgPath := filepath.Join(t.TempDir(), "server.yaml")
	raw := []byte("server:\n  masterKey: ${TEST_MAGENT_MASTER_KEY}\n")
	if err := os.WriteFile(cfgPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}

	cfg, err := Load(cfgPath)
	if err != nil {
		t.Fatalf("Load 失败: %v", err)
	}
	if cfg.Server.MasterKey != "k:special#value\nline2" {
		t.Fatalf("MasterKey 未按值展开: %q", cfg.Server.MasterKey)
	}
}

func TestParsePreservesBareDollarInSecrets(t *testing.T) {
	t.Setenv("TEST_EXPAND_HOST", "db.internal:3306")
	t.Setenv("zL8", "SHOULD_NOT_EXPAND")
	raw := []byte(`
mysql:
  dsn: "user:aB1!cD#2@eF$zL8@tcp(${TEST_EXPAND_HOST})/app?parseTime=true"
nacos:
  username: "nacos"
  password: "pw$100$${notvar}"
`)
	cfg, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse 失败: %v", err)
	}
	wantDSN := "user:aB1!cD#2@eF$zL8@tcp(db.internal:3306)/app?parseTime=true"
	if cfg.MySQL.DSN != wantDSN {
		t.Fatalf("MySQL.DSN 被误展开: got %q, want %q", cfg.MySQL.DSN, wantDSN)
	}
	wantPass := "pw$100$"
	// ${notvar} 是显式占位符（未设置时展开为空），裸 $100 与前置 $ 均须保留。
	if cfg.Nacos.Password != wantPass {
		t.Fatalf("Nacos.Password 展开异常: got %q, want %q", cfg.Nacos.Password, wantPass)
	}
}

func configFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestServerDefaultsAndExample(t *testing.T) {
	const path = "../../configs/server.example.yaml"
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	decoder := yaml.NewDecoder(bytes.NewReader(raw))
	decoder.KnownFields(true)
	var example Config
	if err := decoder.Decode(&example); err != nil {
		t.Fatal(err)
	}
	t.Setenv("MAGENT_MASTER_KEY", "example-secret")
	t.Setenv("MAGENT_GATEWAY_BASE_URL", "https://llm-gw.internal/v1")
	t.Setenv("MAGENT_GATEWAY_API_KEY", "example-gateway-key")
	for _, key := range []string{"OSS_ENDPOINT", "OSS_BUCKET", "OSS_REGION", "OSS_ACCESS_KEY_ID", "OSS_ACCESS_KEY_SECRET",
		"NACOS_USERNAME", "NACOS_PASSWORD", "NACOS_ACCESS_KEY", "NACOS_SECRET_KEY", "SHELLBERTH_BASE_URL"} {
		t.Setenv(key, "")
	}
	cfg, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Server.MasterKey != "example-secret" || cfg.DefaultProvider != "mu-xi" || cfg.DefaultModel != "" ||
		cfg.Limits.MaxTurns != 24 || cfg.Limits.MaxToolCalls != 48 {
		t.Fatal("missing example settings")
	}
	if gw, ok := cfg.Providers["mu-xi"]; !ok || gw.BaseURL != "https://llm-gw.internal/v1" || gw.APIKey != "example-gateway-key" || !gw.SyncModels {
		t.Fatalf("missing example provider settings: %+v", gw)
	}
	for _, c := range []Config{Default(), cfg} {
		if c.Server.Timezone != "Asia/Shanghai" || c.Server.ActiveKeyVersion != "v1" ||
			c.Nacos.SkillTTL != 5*time.Minute || c.Sandbox.Provider != SandboxProviderNone ||
			c.Sandbox.ShellBerth.Timeout != 30*time.Second || c.Sandbox.ShellBerth.IdleAccountDays != 30 ||
			c.Sandbox.Local.Timeout != 30*time.Second ||
			c.OSS.EffectiveRegion() != "us-east-1" || !c.OSS.UsePathStyle() || c.OSS.Timeout != 30*time.Second ||
			c.Limits.MCPToolTimeout != 30*time.Second || c.Limits.MaxMCPToolTimeout != time.Minute ||
			c.Limits.MaxMCPResponseBytes != 5<<20 || c.Limits.ApprovalTimeout != 2*time.Minute ||
			c.Limits.SSEHeartbeatInterval != 15*time.Second || c.Limits.RunEventBufferSize != 256 ||
			c.Limits.DefaultUserConcurrentRuns != 3 || c.Limits.UserSandboxConcurrentRuns != 1 ||
			c.ModelsFile != "configs/models.yaml" {
			t.Fatal("unexpected platform defaults")
		}
	}
	// models.yaml 是纯网关规格字典：条目不含端点信息，规格按 (provider, id) 与纯 id 两种方式可查。
	catalog, err := LoadModelCatalog("../../configs/models.yaml")
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"deepseek-v4.1-flash", "glm-5.3-flash", "glm-5.4"} {
		model, ok := catalog.Find("mu-xi", id)
		if !ok || model.API != "openai-completions" || model.BaseURL != "" {
			t.Errorf("dictionary entry %s must be gateway-only (no baseUrl): %+v, %v", id, model, ok)
		}
		if _, ok := catalog.Find("other-gw", id); ok {
			t.Errorf("unexpected cross-provider entry for %s", id)
		}
		if byID, ok := catalog.FindByID(id); !ok || byID.ContextWindow <= 0 {
			t.Errorf("FindByID dictionary lookup failed for %s: %+v, %v", id, byID, ok)
		}
	}
}

func TestLoadStrictYAML(t *testing.T) {
	for _, raw := range []string{"", "# defaults\n", "limits: {maxTurns: 0, maxToolCalls: 0}\n...\n"} {
		cfg, err := Load(configFile(t, raw))
		if err != nil || !reflect.DeepEqual(cfg, Default()) {
			t.Fatalf("server defaults not preserved: %v", err)
		}
	}
	for _, raw := range []string{
		"unknown: secret", "server: {unknown: secret}", "limits: {maxTurns: secret}", "server: [secret",
		"server: {adminToken: secret}\n---\n{}", "{}\n---", "{}\n---\n[secret",
	} {
		if _, err := Load(configFile(t, raw)); err == nil || err.Error() != "config: invalid server YAML" {
			t.Errorf("expected sanitized server YAML error, got %v", err)
		}
	}
}

func TestOptionalDependenciesAndLimits(t *testing.T) {
	for _, raw := range []string{
		"limits: {maxTurns: -1}", "limits: {maxToolCalls: -1}", "modelsFile: ''", "modelsFile: '  '",
		"oss: {accessKeyId: sensitive-value}", "oss: {accessKeySecret: sensitive-value}",
		"nacos: {username: sensitive-value}", "nacos: {password: sensitive-value}",
		"nacos: {accessKey: sensitive-value}", "nacos: {secretKey: sensitive-value}", "nacos: {username: '  ', password: sensitive-value}",
	} {
		if _, err := Load(configFile(t, raw)); err == nil || strings.Contains(err.Error(), "sensitive-value") {
			t.Errorf("unexpected validation result for %q: %v", raw, err)
		}
	}
	for _, raw := range []string{"ftp://example.com", "https:///path", "https://:443", "http://user:secret@host",
		"https://host/\nsecret", " https://host", "https://host/\u0080", "https://host/%xxsecret"} {
		t.Setenv("TEST_SHELL_URL", raw)
		_, err := Load(configFile(t, "sandbox: {shellBerth: {baseUrl: \"$TEST_SHELL_URL\"}}"))
		if err == nil || err.Error() != "config: invalid sandbox.shellBerth.baseUrl" {
			t.Errorf("expected sanitized endpoint error, got %v", err)
		}
	}
	for _, raw := range []string{"https://shell.example.com/v1", "http://localhost:8080"} {
		if _, err := Load(configFile(t, "sandbox: {shellBerth: {baseUrl: "+raw+"}}")); err != nil {
			t.Fatal(err)
		}
	}
}

func TestValidatePlatformLimits(t *testing.T) {
	cases := map[string]func(*Config){
		"local":         func(c *Config) { c.Server.Timezone = "Local" },
		"tool cap":      func(c *Config) { c.Limits.MaxMCPToolTimeout = time.Minute + 1 },
		"response cap":  func(c *Config) { c.Limits.MaxMCPResponseBytes = 5<<20 + 1 },
		"timeout":       func(c *Config) { c.Sandbox.ShellBerth.Timeout = 0 },
		"idle":          func(c *Config) { c.Sandbox.ShellBerth.IdleAccountDays = -1 },
		"local timeout": func(c *Config) { c.Sandbox.Local.Timeout = 0 },
		"provider":      func(c *Config) { c.Sandbox.Provider = "docker" },
		"provider pad":  func(c *Config) { c.Sandbox.Provider = " local " },
		"ttl":           func(c *Config) { c.Nacos.SkillTTL = 0 },
		"allowed":       func(c *Config) { c.SSRF.AllowedCIDRs = []string{"10.0.0.0/8", "bad"} },
		"blocked":       func(c *Config) { c.SSRF.BlockedCIDRs = []string{"::/129"} },
		"4in6-short":    func(c *Config) { c.SSRF.AllowedCIDRs = []string{"::ffff:10.20.0.0/16"} },
		"active":        func(c *Config) { c.Server.ActiveKeyVersion = "v2" },
		"empty":         func(c *Config) { c.Server.ActiveKeyVersion = "" },
		"unknown":       func(c *Config) { c.Server.MasterKeys = map[string]string{"v2": "key"} },
		"colon":         func(c *Config) { c.Server.MasterKeys = map[string]string{"v1": "key", "v:2": "old"} },
		"space":         func(c *Config) { c.Server.ActiveKeyVersion = "v 1" },
		"empty key":     func(c *Config) { c.Server.MasterKeys = map[string]string{"v1": "  "} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			cfg := Default()
			mutate(&cfg)
			if err := cfg.Validate(); err == nil {
				t.Fatal("expected validation error")
			}
		})
	}
	for _, bad := range []string{"", "*", "*.", "*.com", "*.127.0.0.1", "a.*.b.com", "a..b", "-abc.org", "x-.org", "/path", "a:443", "https://host", " a.com", "127.0.0.1", strings.Repeat("x", 64)} {
		cfg := Default()
		cfg.SSRF.AllowedDomains = []string{bad}
		if cfg.Validate() == nil {
			t.Errorf("domain %q accepted", bad)
		}
	}
	for _, good := range []string{"api.openai.com", "*.openai.com", "order-mcp.internal"} {
		cfg := Default()
		cfg.SSRF.AllowedDomains = []string{good}
		if err := cfg.Validate(); err != nil {
			t.Errorf("valid domain %q rejected: %v", good, err)
		}
	}
	for _, bad := range []string{
		"nacos: {skillTTL: -5s}",
		"sandbox: {provider: unknown}",
		"sandbox: {provider: ' local'}",
		"sandbox: {shellBerth: {timeout: 0s}}",
		"sandbox: {shellBerth: {idleAccountDays: -1}}",
		"sandbox: {local: {timeout: 0s}}",
		"limits: {maxMcpToolTimeout: 61s}",
	} {
		if _, err := Load(configFile(t, bad)); err == nil {
			t.Errorf("invalid YAML accepted: %s", bad)
		}
	}
}

func TestEffectiveSSRFMergesInfraIPs(t *testing.T) {
	cfg := Default()
	cfg.SSRF.AllowedDomains = []string{"api.openai.com"}
	cfg.SSRF.AllowedCIDRs = []string{"10.0.0.0/8"}
	cfg.SSRF.BlockedCIDRs = []string{"10.0.0.1/32"}
	cfg.MySQL.DSN = "user:pass@tcp(10.0.0.10:3306)/magent?parseTime=true"
	cfg.Nacos.ServerAddr = "10.0.0.20:8848, http://[fd12::34]:8848, nacos.internal:8848, 10.0.0.1:8848"
	cfg.Sandbox.ShellBerth.BaseURL = "http://10.0.0.30:8090"
	cfg.OSS.Endpoint = "https://10.0.0.40:9000"

	eff := cfg.EffectiveSSRF()
	wantBlocked := map[string]bool{
		"10.0.0.1/32":  true,
		"10.0.0.10/32": true,
		"10.0.0.20/32": true,
		"fd12::34/128": true,
		"10.0.0.30/32": true,
		"10.0.0.40/32": true,
	}
	if len(eff.BlockedCIDRs) != len(wantBlocked) {
		t.Fatalf("BlockedCIDRs=%v, want %d unique entries", eff.BlockedCIDRs, len(wantBlocked))
	}
	for _, cidr := range eff.BlockedCIDRs {
		if !wantBlocked[cidr] {
			t.Fatalf("unexpected blocked CIDR %q in %v", cidr, eff.BlockedCIDRs)
		}
	}
	// 不得修改原配置切片。
	if len(cfg.SSRF.BlockedCIDRs) != 1 {
		t.Fatalf("original BlockedCIDRs mutated: %v", cfg.SSRF.BlockedCIDRs)
	}
}

func TestResolveMasterKeysAndRedaction(t *testing.T) {
	cfg := Default()
	if _, _, err := cfg.Server.ResolveMasterKeys(); err == nil {
		t.Fatal("missing master key accepted")
	}
	cfg.Server.MasterKey = "legacy"
	active, keys, err := cfg.Server.ResolveMasterKeys()
	if err != nil || active != "v1" || keys["v1"] != "legacy" {
		t.Fatal("legacy resolution failed")
	}
	t.Setenv("TEST_NEXT_KEY", "secret: #next\nline2")
	// 同时配置 masterKey 与 masterKeys 必须报错，避免轮换时静默忽略旧配置。
	if _, err := Load(configFile(t, `server:
  activeKeyVersion: v2
  masterKey: secret-conflict
  masterKeys:
    v1: secret-first
    v2: ${TEST_NEXT_KEY}`)); err == nil {
		t.Fatal("masterKey + masterKeys conflict accepted")
	}
	cfg, err = Load(configFile(t, `server:
  activeKeyVersion: v2
  masterKeys:
    v1: secret-first
    v2: ${TEST_NEXT_KEY}
  adminToken: secret-admin
mysql: {dsn: secret-dsn}
nacos: {username: user, password: secret-password, accessKey: secret-access, secretKey: secret-nacos}
oss: {accessKeyId: secret-id, accessKeySecret: secret-oss}
sandbox: {shellBerth: {adminKey: secret-shell}}`))
	if err != nil {
		t.Fatal(err)
	}
	active, keys, err = cfg.Server.ResolveMasterKeys()
	if err != nil || active != "v2" || keys["v2"] != os.Getenv("TEST_NEXT_KEY") || keys["v1"] != "secret-first" {
		t.Fatal("keyring resolution failed")
	}
	clear(keys)
	if len(cfg.Server.MasterKeys) != 2 {
		t.Fatal("keyring was aliased")
	}
	data, err := json.Marshal(cfg)
	if err != nil || cfg.Nacos.AccessKey != "secret-access" || bytes.Contains(data, []byte("secret")) || bytes.Contains(data, []byte(`"AccessKey"`)) {
		t.Fatal("JSON redaction failed")
	}
	cfg.Server.ActiveKeyVersion = "v3"
	if _, _, err := cfg.Server.ResolveMasterKeys(); err == nil {
		t.Fatal("missing active version accepted")
	}
}

func TestModelCatalogCopy(t *testing.T) {
	t.Setenv("DO_NOT_EXPAND", "unexpected")
	catalog, err := LoadModelCatalog(configFile(t, `models:
  - {provider: q, id: m, api: openai-completions, contextWindow: 10, maxTokens: 1}
  - provider: p
    id: m
    name: Model
    api: openai-completions
    baseUrl: https://example.com
    headers: {X-Test: "${DO_NOT_EXPAND}"}
    input: [text, image]
    cost:
      input: 1.2
      tiers: [{inputTokensAbove: 20, cacheWrite: 2}]
    contextWindow: 100
    maxTokens: 25
    reasoning: true
    thinkingLevelMap: {high: full, low: null}
    promptCache: {short: 5m, long: 1h}
    samplingParams: {temperature: 0.3, opts: {flags: [true]}}`))
	if err != nil {
		t.Fatal(err)
	}
	m, ok := catalog.Find("p", "m")
	if !ok || !m.Reasoning || m.PromptCache.Long != time.Hour || m.Cost.Input != 1.2 || m.BaseURL != "https://example.com" ||
		string(m.SamplingParams["opts"]) != `{"flags":[true]}` {
		t.Fatal("model metadata missing")
	}
	m.Headers["X-Test"] = "changed"
	m.Input[0] = "changed"
	*m.ThinkingLevelMap["high"] = "changed"
	m.Cost.Tiers[0].CacheWrite = 99
	m.SamplingParams["temperature"][0] = '9'
	again, _ := catalog.Find("p", "m")
	if again.Headers["X-Test"] != "${DO_NOT_EXPAND}" || again.Input[0] != "text" || *again.ThinkingLevelMap["high"] != "full" ||
		again.ThinkingLevelMap["low"] != nil || again.Cost.Tiers[0].CacheWrite != 2 || string(again.SamplingParams["temperature"]) != "0.3" {
		t.Fatal("catalog mutated or expanded environment variable")
	}
}

func TestInvalidCatalog(t *testing.T) {
	const fields = "provider: p, id: m, api: openai-completions, contextWindow: 10, maxTokens: 5"
	cases := []string{"models: []", "models: [", "models: [{" + fields + "}, {" + fields + "}]"}
	for _, bad := range []string{"provider: p", "id: m", "api: openai-completions", "contextWindow: 10", "maxTokens: 5"} {
		cases = append(cases, "models: [{"+strings.Replace(fields, bad, strings.Split(bad, ":")[0]+": null", 1)+"}]")
	}
	for _, cost := range []string{"input: -1", "cacheRead: -.inf", "output: .nan", "tiers: [{cacheWrite: -1}]", "tiers: [{inputTokensAbove: -2}]"} {
		cases = append(cases, "models: [{"+fields+", cost: {"+cost+"}}]")
	}
	for _, bad := range cases {
		if _, err := LoadModelCatalog(configFile(t, bad)); err == nil {
			t.Errorf("accepted invalid catalog %s", bad)
		}
	}
}

func TestCatalogStrictYAML(t *testing.T) {
	const valid = "models: [{provider: p, id: m, api: openai-completions, contextWindow: 10, maxTokens: 5}]"
	for _, raw := range []string{
		valid + "\n---\n" + valid, valid + "\n---", valid + "\n---\n[secret", valid + "\nunknown: secret",
		strings.Replace(valid, "maxTokens: 5", "maxTokens: secret-value", 1),
		strings.Replace(valid, "maxTokens: 5", "apiKey: secret", 1),
	} {
		if _, err := LoadModelCatalog(configFile(t, raw)); err == nil || err.Error() != "config: invalid model catalog YAML" {
			t.Errorf("expected sanitized catalog YAML error, got %v", err)
		}
	}
}

func TestModelEndpointAndHeaders(t *testing.T) {
	const model = "models:\n  - provider: p\n    id: m\n    api: openai-completions\n    contextWindow: 10\n    maxTokens: 5\n    "
	var invalid []string
	for _, raw := range []string{"https://user:secret@host", "https://host?key=secret", "https://host#secret",
		"https://host?", "https://host#", "ftp://host", "http:///path", "http://:80", "https://host/%zzsecret", " https://host"} {
		invalid = append(invalid, fmt.Sprintf("baseUrl: %q", raw))
	}
	for _, key := range []string{"Authorization", "pRoXy-AuThOrIzAtIoN", "X-API-KEY", "api-key", "X-Auth-Token",
		"", " ", " Authorization", "X-\rTest", "X-\u0080"} {
		invalid = append(invalid, fmt.Sprintf("headers: {%q: secret}", key))
	}
	invalid = append(invalid, `headers: {X-Test: "secret\nnext"}`, `headers: {X-Test: "secret\t"}`, `headers: {X-Foo: secret, x-foo: other}`)
	for _, field := range invalid {
		if _, err := LoadModelCatalog(configFile(t, model+field)); err == nil || strings.Contains(err.Error(), "secret") {
			t.Errorf("expected safe rejection of %q, got %v", field, err)
		}
	}
}

func TestModelCatalogMetadata(t *testing.T) {
	const model = "models: [{provider: p, id: m, api: %q, contextWindow: 1, maxTokens: 1, %s}]"
	for _, api := range []string{"openai-completions", "openai-responses", "anthropic-messages", "google-generative-ai"} {
		raw := fmt.Sprintf(model, api, "name: 中文 Model, input: [image, text]")
		if _, err := LoadModelCatalog(configFile(t, raw)); err != nil {
			t.Errorf("valid protocol %q: %v", api, err)
		}
	}
	for _, api := range []string{"unknown", " openai-completions", "openai-completions ", "openai-\nresponses", strings.Repeat("a", 65)} {
		if _, err := LoadModelCatalog(configFile(t, fmt.Sprintf(model, api, "name: Model"))); err == nil {
			t.Errorf("accepted invalid protocol %q", api)
		}
	}
	for _, field := range []string{
		"input: [audio]", "input: [text, text]", "input: [image, text, image]",
		"name: ' leading'", "name: 'trailing '", "name: \"a\\nb\"", "name: \"a\\x00b\"",
		"name: " + strings.Repeat("模", 129), "name: a\xff",
		"promptCache: {short: -1s}", "promptCache: {long: -1m}",
	} {
		raw := fmt.Sprintf(model, "openai-completions", field)
		if _, err := LoadModelCatalog(configFile(t, raw)); err == nil {
			t.Errorf("accepted invalid model field %q", field)
		}
	}
}

func TestModelIdentifierBounds(t *testing.T) {
	provider, id := strings.Repeat("源", 64), strings.Repeat("模", 128)
	const model = "models: [{provider: %q, id: %q, api: openai-completions, contextWindow: 1, maxTokens: 1}]"
	for _, pair := range [][2]string{{provider, id}, {"alice@example.com", "gpt-4.1"}, {"v1.0:beta", "anthropic.claude:0"}} {
		catalog, err := LoadModelCatalog(configFile(t, fmt.Sprintf(model, pair[0], pair[1])))
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := catalog.Find(pair[0], pair[1]); !ok {
			t.Fatalf("missing valid model %q", pair)
		}
	}
	invalid := [][2]string{{provider + "x", id}, {provider, id + "x"}}
	for _, bad := range []string{" a", "b ", "a b", "a\u3000b", "a\nb", "a\rb", "a\tb", "a\x00b", "a/b", "a\\b", "a..b", "..", "."} {
		invalid = append(invalid, [2]string{bad, "m"}, [2]string{"p", bad})
	}
	for _, pair := range invalid {
		if _, err := LoadModelCatalog(configFile(t, fmt.Sprintf(model, pair[0], pair[1]))); err == nil {
			t.Errorf("accepted invalid model identifiers %q", pair)
		}
	}
}

func TestValidateForServeAndThinkingLevelMap(t *testing.T) {
	validKey := base64.StdEncoding.EncodeToString(bytes.Repeat([]byte{0x42}, 32))
	cfg := Default()
	if err := cfg.ValidateForServe(); err == nil {
		t.Fatal("default config without secrets should fail ValidateForServe")
	}

	cfg.Server.AdminToken = "adm-token"
	cfg.Server.MasterKey = validKey
	cfg.MySQL.DSN = "root:pass@tcp(127.0.0.1:3306)/magent?parseTime=true"
	if err := cfg.ValidateForServe(); err == nil || !strings.Contains(err.Error(), "defaultProvider") {
		t.Fatalf("serve config without gateway default model should fail fast, got: %v", err)
	}

	// 平台托管网关是唯一模型入口：serve 模式必须指定托管 provider 下的默认模型。
	cfg.DefaultProvider = "gw-test"
	cfg.DefaultModel = "gw-model"
	cfg.Providers = map[string]ProviderConfig{
		"gw-test": {
			API:                  "openai-completions",
			BaseURL:              "https://llm-gw.test.internal/v1",
			APIKey:               "k",
			DefaultContextWindow: 128000,
			DefaultMaxTokens:     16384,
		},
	}
	if err := cfg.ValidateForServe(); err != nil {
		t.Fatalf("valid serve config failed: %v", err)
	}

	unmanaged := cfg
	unmanaged.DefaultProvider = "not-configured"
	if err := unmanaged.ValidateForServe(); err == nil || !strings.Contains(err.Error(), "not managed") {
		t.Fatalf("unmanaged defaultProvider should fail ValidateForServe, got: %v", err)
	}

	noKey := cfg
	noKey.Providers = map[string]ProviderConfig{
		"gw-test": {
			API:                  "openai-completions",
			BaseURL:              "https://llm-gw.test.internal/v1",
			APIKey:               "",
			DefaultContextWindow: 128000,
			DefaultMaxTokens:     16384,
		},
	}
	if err := noKey.ValidateForServe(); err == nil || !strings.Contains(err.Error(), "apiKey is required") {
		t.Fatalf("defaultProvider without apiKey should fail ValidateForServe, got: %v", err)
	}

	badKey := cfg
	badKey.Server.MasterKey = "SECRET_WEAK_KEY"
	if err := badKey.ValidateForServe(); err == nil || strings.Contains(err.Error(), "SECRET_WEAK_KEY") {
		t.Fatalf("expected redacted bad master key error, got: %v", err)
	}

	emptyDB := cfg
	emptyDB.MySQL.DSN = "root:SECRET_DB_PASS@tcp(127.0.0.1:3306)/"
	if err := emptyDB.ValidateForServe(); err == nil || strings.Contains(err.Error(), "SECRET_DB_PASS") {
		t.Fatalf("expected redacted empty DBName error, got: %v", err)
	}

	halfOSS := cfg
	halfOSS.OSS.Endpoint = "https://oss.example.com"
	if err := halfOSS.ValidateForServe(); err == nil {
		t.Fatal("incomplete OSS config should fail ValidateForServe")
	}

	// 沙箱配置组合校验：provider 与 shellBerth 字段必须语义自洽。
	ambiguousNone := cfg
	ambiguousNone.Sandbox.ShellBerth.BaseURL = "http://shellberth.internal:9000"
	if err := ambiguousNone.ValidateForServe(); err == nil || !strings.Contains(err.Error(), "sandbox.provider") {
		t.Fatalf("empty provider with shellBerth.baseUrl should fail ValidateForServe, got: %v", err)
	}
	ambiguousNoneKey := cfg
	ambiguousNoneKey.Sandbox.ShellBerth.AdminKey = "sb-key"
	if err := ambiguousNoneKey.ValidateForServe(); err == nil || !strings.Contains(err.Error(), "sandbox.provider") {
		t.Fatalf("empty provider with shellBerth.adminKey should fail ValidateForServe, got: %v", err)
	}

	halfSB := cfg
	halfSB.Sandbox.Provider = SandboxProviderShellBerth
	halfSB.Sandbox.ShellBerth.BaseURL = "http://shellberth.internal:9000"
	if err := halfSB.ValidateForServe(); err == nil {
		t.Fatal("shellberth provider missing adminKey should fail ValidateForServe")
	}
	halfSBKey := cfg
	halfSBKey.Sandbox.Provider = SandboxProviderShellBerth
	halfSBKey.Sandbox.ShellBerth.AdminKey = "sb-key"
	if err := halfSBKey.ValidateForServe(); err == nil {
		t.Fatal("shellberth provider missing baseUrl should fail ValidateForServe")
	}
	fullSB := cfg
	fullSB.Sandbox.Provider = SandboxProviderShellBerth
	fullSB.Sandbox.ShellBerth.BaseURL = "http://shellberth.internal:9000"
	fullSB.Sandbox.ShellBerth.AdminKey = "sb-key"
	if err := fullSB.ValidateForServe(); err != nil {
		t.Fatalf("valid shellberth serve config failed: %v", err)
	}
	// 无 adminKey 时，若全部 declared apps 都配置了 sandboxAppKey 也应放行。
	perAppKeySB := cfg
	perAppKeySB.Sandbox.Provider = SandboxProviderShellBerth
	perAppKeySB.Sandbox.ShellBerth.BaseURL = "http://shellberth.internal:9000"
	perAppKeySB.Apps = []DeclaredAppConfig{{
		AppID:         "mall",
		Name:          "Mall",
		Token:         "tok-mall",
		SandboxAppKey: "sb-app-key-mall",
		Config:        DeclaredAppSourceConfig{Mode: "file", File: "mall.yaml"},
	}}
	if err := perAppKeySB.ValidateForServe(); err != nil {
		t.Fatalf("shellberth per-app sandboxAppKey serve config failed: %v", err)
	}
	// appsS3 半配必须拒绝，全配放行；officialDir 非法路径必须拒绝。
	halfAppsS3 := fullSB
	halfAppsS3.Sandbox.ShellBerth.AppsS3.Endpoint = "http://10.0.0.20:9000"
	if err := halfAppsS3.ValidateForServe(); err == nil {
		t.Fatal("incomplete shellBerth.appsS3 should fail ValidateForServe")
	}
	fullAppsS3 := fullSB
	fullAppsS3.Sandbox.ShellBerth.AppsS3 = OSSConfig{
		Endpoint:        "http://10.0.0.20:9000",
		Bucket:          "sandbox-apps",
		Region:          "us-east-1",
		AccessKeyID:     "minio",
		AccessKeySecret: "secret",
		Timeout:         10 * time.Second,
	}
	if err := fullAppsS3.ValidateForServe(); err != nil {
		t.Fatalf("valid shellberth appsS3 serve config failed: %v", err)
	}
	if !slices.Contains(fullAppsS3.EffectiveSSRF().BlockedCIDRs, "10.0.0.20/32") {
		t.Fatalf("EffectiveSSRF should block shellBerth.appsS3 literal IP, got %v", fullAppsS3.EffectiveSSRF().BlockedCIDRs)
	}
	for _, badDir := range []string{"official", "/", "/workspace", "/workspace/skills", "/official/../etc", "/official dir"} {
		bad := fullSB
		bad.Sandbox.ShellBerth.OfficialDir = badDir
		if err := bad.Validate(); err == nil {
			t.Errorf("invalid officialDir %q should fail Validate", badDir)
		}
	}
	badAlias := fullSB
	badAlias.Apps = []DeclaredAppConfig{{
		AppID:        "mall",
		Name:         "Mall",
		Token:        "tok-mall",
		SandboxAppID: "Bad_Upper",
		Config:       DeclaredAppSourceConfig{Mode: "file", File: "mall.yaml"},
	}}
	if err := badAlias.Validate(); err == nil {
		t.Fatal("invalid sandboxAppId should fail Validate")
	}
	// 使用 adminKey 自动建应用时，未设 sandboxAppId/sandboxAppKey 的非法 appId 必须在 ValidateForServe 拦截。
	badImplicitSBID := fullSB
	badImplicitSBID.Apps = []DeclaredAppConfig{{
		AppID:  "Mall_QA",
		Name:   "Mall QA",
		Token:  "tok-mall-qa",
		Config: DeclaredAppSourceConfig{Mode: "file", File: "mall.yaml"},
	}}
	if err := badImplicitSBID.ValidateForServe(); err == nil {
		t.Fatal("invalid implicit effective sandboxAppId should fail ValidateForServe when sandbox.provider is shellberth")
	}
	// 空白/控制字符 sandboxAppKey 必须被拒绝；重复 EffectiveSandboxAppID 必须被拦截防止跨业务串权。
	wsKey := fullSB
	wsKey.Apps = []DeclaredAppConfig{{
		AppID:         "mall",
		Name:          "Mall",
		Token:         "tok-mall",
		SandboxAppKey: "  \n",
		Config:        DeclaredAppSourceConfig{Mode: "file", File: "mall.yaml"},
	}}
	if err := wsKey.Validate(); err == nil {
		t.Fatal("whitespace-only sandboxAppKey should fail Validate")
	}
	dupSBID := fullSB
	dupSBID.Apps = []DeclaredAppConfig{
		{
			AppID:  "mall",
			Name:   "Mall",
			Token:  "tok-mall",
			Config: DeclaredAppSourceConfig{Mode: "file", File: "mall.yaml"},
		},
		{
			AppID:        "mall-2",
			Name:         "Mall 2",
			Token:        "tok-mall-2",
			SandboxAppID: "mall",
			Config:       DeclaredAppSourceConfig{Mode: "file", File: "mall2.yaml"},
		},
	}
	if err := dupSBID.Validate(); err == nil || !strings.Contains(err.Error(), "duplicate effective sandboxAppId") {
		t.Fatalf("duplicate effective sandboxAppId should fail Validate, got %v", err)
	}

	localCfg := cfg
	localCfg.Sandbox.Provider = SandboxProviderLocal
	if err := localCfg.ValidateForServe(); err != nil {
		t.Fatalf("valid local sandbox serve config failed: %v", err)
	}
	mixedLocal := localCfg
	mixedLocal.Sandbox.ShellBerth.BaseURL = "http://shellberth.internal:9000"
	if err := mixedLocal.ValidateForServe(); err == nil {
		t.Fatal("local provider with shellBerth.baseUrl should fail ValidateForServe")
	}
	mixedLocalKey := localCfg
	mixedLocalKey.Sandbox.ShellBerth.AdminKey = "sb-key"
	if err := mixedLocalKey.ValidateForServe(); err == nil {
		t.Fatal("local provider with shellBerth.adminKey should fail ValidateForServe")
	}

	// 模型目录：maxTokens > contextWindow 与非法 thinkingLevelMap key 必须拒绝。
	for _, raw := range []string{
		"models: [{provider: p, id: m, api: openai-completions, contextWindow: 10, maxTokens: 20}]",
		"models: [{provider: p, id: m, api: openai-completions, contextWindow: 10, maxTokens: 5, thinkingLevelMap: {superhigh: high}}]",
	} {
		if _, err := LoadModelCatalog(configFile(t, raw)); err == nil {
			t.Errorf("expected rejection of %s", raw)
		}
	}
}

func TestOSSConfigDefaultsEnvAndValidation(t *testing.T) {
	// 默认开启 Path-Style（适配七牛云 Kodo 与本地 MinIO），默认 region=us-east-1，timeout=30s。
	def := Default()
	if def.OSS.EffectiveRegion() != "us-east-1" || !def.OSS.UsePathStyle() || def.OSS.Timeout != 30*time.Second {
		t.Fatalf("unexpected OSS defaults: %+v", def.OSS)
	}

	// 支持环境变量展开 region，并支持显式关闭 forcePathStyle（适配阿里云 OSS 公网）。
	t.Setenv("TEST_OSS_REGION", "cn-east-1")
	loaded, err := Load(configFile(t, `oss:
  endpoint: https://s3.cn-east-1.qiniucs.com
  bucket: magent-offload
  region: "${TEST_OSS_REGION}"
  accessKeyId: ak
  accessKeySecret: sk
  prefix: offload
  forcePathStyle: false
  timeout: 45s
`))
	if err != nil {
		t.Fatalf("Load OSS config failed: %v", err)
	}
	if loaded.OSS.Region != "cn-east-1" || loaded.OSS.EffectiveRegion() != "cn-east-1" {
		t.Fatalf("unexpected OSS region: %q", loaded.OSS.Region)
	}
	if loaded.OSS.UsePathStyle() {
		t.Fatal("expected explicit forcePathStyle=false to be preserved")
	}
	if loaded.OSS.Timeout != 45*time.Second {
		t.Fatalf("unexpected OSS timeout: %s", loaded.OSS.Timeout)
	}

	// 校验非法 timeout、非法 region、非法 endpoint。
	for _, raw := range []string{
		"oss: {timeout: 0s}",
		"oss: {timeout: -5s}",
		"oss: {region: 'cn east'}",
		"oss: {endpoint: 'ftp://oss.example.com'}",
	} {
		if _, err := Load(configFile(t, raw)); err == nil {
			t.Errorf("expected rejection of invalid OSS YAML %q", raw)
		}
	}
}

func TestSandboxConfigEnvExpansion(t *testing.T) {
	t.Setenv("TEST_SANDBOX_PROVIDER", "local")
	t.Setenv("TEST_SANDBOX_ROOT", "/tmp/magent-local-test")
	t.Setenv("TEST_SB_URL", "https://sb.example.com")
	t.Setenv("TEST_SB_KEY", "sb-secret")

	cfg, err := Load(configFile(t, `sandbox:
  provider: "${TEST_SANDBOX_PROVIDER}"
  shellBerth:
    baseUrl: "${TEST_SB_URL}"
    adminKey: "${TEST_SB_KEY}"
    timeout: 45s
    idleAccountDays: 14
  local:
    rootDir: "${TEST_SANDBOX_ROOT}"
    timeout: 20s
`))
	if err != nil {
		t.Fatalf("Load sandbox config failed: %v", err)
	}
	if cfg.Sandbox.Provider != SandboxProviderLocal ||
		cfg.Sandbox.Local.RootDir != "/tmp/magent-local-test" ||
		cfg.Sandbox.Local.Timeout != 20*time.Second ||
		cfg.Sandbox.ShellBerth.BaseURL != "https://sb.example.com" ||
		cfg.Sandbox.ShellBerth.AdminKey != "sb-secret" ||
		cfg.Sandbox.ShellBerth.Timeout != 45*time.Second ||
		cfg.Sandbox.ShellBerth.IdleAccountDays != 14 {
		t.Fatalf("unexpected sandbox config: %+v", cfg.Sandbox)
	}
}

func TestSandboxLocalRootDirValidation(t *testing.T) {
	for _, bad := range []string{"   ", "/tmp/bad\x00dir"} {
		cfg := Default()
		cfg.Sandbox.Local.RootDir = bad
		if err := cfg.Validate(); err == nil {
			t.Errorf("Validate() should reject invalid sandbox.local.rootDir %q", bad)
		}
	}
}

func TestDeclaredAppsConfigEnvAndValidation(t *testing.T) {
	t.Setenv("TEST_APP_TOK", "tok-mall-123")
	t.Setenv("TEST_MCP_TOK", "mcp-secret")
	loaded, err := Load(configFile(t, `apps:
  - appId: mall
    name: 电商客服
    token: "${TEST_APP_TOK}"
    allowedModels: ["mu-xi/deepseek-chat"]
    mcpConfigs:
      order_api:
        bearerToken: "${TEST_MCP_TOK}"
        headers:
          X-App: mall
    config:
      mode: file
      file: configs/apps/mall.yaml
`))
	if err != nil {
		t.Fatalf("Load declared apps config failed: %v", err)
	}
	if len(loaded.Apps) != 1 || loaded.Apps[0].Token != "tok-mall-123" ||
		loaded.Apps[0].MCPConfigs["order_api"].BearerToken != "mcp-secret" {
		t.Fatalf("unexpected declared apps: %+v", loaded.Apps)
	}

	// 校验非法模式、缺少必填字段、模式与参数冲突、重复 appId / token 以及非法配额
	for _, bad := range []string{
		`apps: [{appId: a, name: A, token: "", config: {mode: file, file: a.yaml}}]`,
		`apps: [{appId: a, name: A, token: t, config: {mode: invalid}}]`,
		`apps: [{appId: a, name: A, token: t, config: {mode: file, group: g, dataId: d}}]`,
		`apps: [{appId: a, name: A, token: t, config: {mode: nacos, file: a.yaml}}]`,
		`apps: [{appId: a, name: A, token: t, config: {mode: file, file: a.yaml}}, {appId: a, name: B, token: t2, config: {mode: file, file: b.yaml}}]`,
		`apps: [{appId: a, name: A, token: same-tok, config: {mode: file, file: a.yaml}}, {appId: b, name: B, token: same-tok, config: {mode: file, file: b.yaml}}]`,
		`apps: [{appId: a, name: A, token: t, maxQps: -1, config: {mode: file, file: a.yaml}}]`,
		`apps: [{appId: a, name: A, token: t, maxConcurrentRuns: 2, config: {mode: file, file: a.yaml}}]`,
		`apps: [{appId: a, name: A, token: t, allowedModels: [""], config: {mode: file, file: a.yaml}}]`,
	} {
		if _, err := Load(configFile(t, bad)); err == nil {
			t.Errorf("expected rejection of %s", bad)
		} else if strings.Contains(err.Error(), "same-tok") {
			t.Errorf("token error must not echo plaintext token, got: %v", err)
		}
	}

	// ValidateForServe: mode=nacos 时必须配置 nacos.serverAddr
	cfg := Default()
	cfg.Server.AdminToken = "adm"
	cfg.Server.MasterKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	cfg.MySQL.DSN = "root:pass@tcp(127.0.0.1:3306)/magent?parseTime=true"
	cfg.DefaultProvider = "gw"
	cfg.DefaultModel = "m"
	cfg.Providers = map[string]ProviderConfig{
		"gw": {API: "openai-completions", BaseURL: "https://gw.test/v1", APIKey: "k", DefaultContextWindow: 100, DefaultMaxTokens: 10},
	}
	cfg.Apps = []DeclaredAppConfig{{
		AppID: "mall", Name: "Mall", Token: "tok",
		Config: DeclaredAppSourceConfig{Mode: "nacos", Group: "g", DataID: "d"},
	}}
	if err := cfg.ValidateForServe(); err == nil || !strings.Contains(err.Error(), "nacos.serverAddr") {
		t.Fatalf("expected nacos.serverAddr error in ValidateForServe, got: %v", err)
	}
}

func TestSkillsLocalRootDirConfigAndValidation(t *testing.T) {
	realDir := t.TempDir()
	filePath := filepath.Join(realDir, "not-a-dir.txt")
	if err := os.WriteFile(filePath, []byte("hi"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	symlinkDir := filepath.Join(t.TempDir(), "skills-link")
	if err := os.Symlink(realDir, symlinkDir); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	// 1. Parse 支持 ${VAR} 展开
	t.Setenv("TEST_SKILLS_ROOT", realDir)
	loaded, err := Load(configFile(t, "skills:\n  localRootDir: \"${TEST_SKILLS_ROOT}\"\n"))
	if err != nil {
		t.Fatalf("Load skills.localRootDir failed: %v", err)
	}
	if loaded.Skills.LocalRootDir != realDir {
		t.Fatalf("expected expanded localRootDir %q, got %q", realDir, loaded.Skills.LocalRootDir)
	}

	// 2. ValidateForServe 校验行为
	makeServeCfg := func(localRoot string) Config {
		cfg := Default()
		cfg.Server.AdminToken = "adm"
		cfg.Server.MasterKey = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
		cfg.MySQL.DSN = "root:pass@tcp(127.0.0.1:3306)/magent?parseTime=true"
		cfg.DefaultProvider = "gw"
		cfg.DefaultModel = "m"
		cfg.Providers = map[string]ProviderConfig{
			"gw": {API: "openai-completions", BaseURL: "https://gw.test/v1", APIKey: "k", DefaultContextWindow: 100, DefaultMaxTokens: 10},
		}
		cfg.Skills.LocalRootDir = localRoot
		return cfg
	}

	cases := []struct {
		name    string
		dir     string
		wantErr string
	}{
		{name: "empty allowed", dir: ""},
		{name: "existing dir allowed", dir: realDir},
		{name: "non-existent dir rejected", dir: filepath.Join(realDir, "missing"), wantErr: "skills.localRootDir"},
		{name: "regular file rejected", dir: filePath, wantErr: "skills.localRootDir"},
		{name: "symlink dir rejected", dir: symlinkDir, wantErr: "skills.localRootDir"},
		{name: "nul byte rejected", dir: "/tmp/bad\x00skills", wantErr: "skills.localRootDir"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := makeServeCfg(tc.dir)
			err := cfg.ValidateForServe()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got: %v", tc.wantErr, err)
			}
		})
	}
}
