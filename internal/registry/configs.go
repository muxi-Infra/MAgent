package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"time"

	"go.yaml.in/yaml/v4"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/ai/providers"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/runtime/mcp"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

// yamlJSONRaw 支持 YAML 原生结构与 JSON RawMessage 之间的无损互转（供 MCP inputSchema、samplingParams 与快照序列化共用）。
type yamlJSONRaw json.RawMessage

func (j *yamlJSONRaw) UnmarshalYAML(node *yaml.Node) error {
	var raw any
	if err := node.Decode(&raw); err != nil {
		return err
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return err
	}
	*j = yamlJSONRaw(encoded)
	return nil
}

func (j yamlJSONRaw) MarshalYAML() (any, error) {
	if len(j) == 0 {
		return nil, nil
	}
	var out any
	return out, json.Unmarshal(j, &out)
}

type nacosRefSpec struct {
	From      string `yaml:"from"`
	Namespace string `yaml:"namespace,omitempty"`
	Group     string `yaml:"group,omitempty"`
	DataID    string `yaml:"dataId,omitempty"`
}

func (ref nacosRefSpec) resolveKey(r *AppRegistry, app storage.App, field string) (listenKey, error) {
	if strings.TrimSpace(ref.From) != "nacos" {
		return listenKey{}, fmt.Errorf("%w: %s.from must be \"nacos\" (got %q)", ErrConfigValidation, field, ref.From)
	}
	if err := checkNacosGroupAllowed(app, ref.Group); err != nil {
		return listenKey{}, err
	}
	dataID := strings.TrimSpace(ref.DataID)
	if dataID == "" {
		return listenKey{}, fmt.Errorf("%w: %s.dataId is required", ErrConfigValidation, field)
	}
	return listenKey{Namespace: r.resolveNamespace(ref.Namespace), Group: strings.TrimSpace(ref.Group), DataID: dataID}, nil
}

type skillSourceSpec struct {
	From      string   `yaml:"from"`
	Namespace string   `yaml:"namespace,omitempty"`
	Group     string   `yaml:"group,omitempty"`
	Dir       string   `yaml:"dir,omitempty"`
	Skills    []string `yaml:"skills,omitempty"`
}

// MCPToolSchema 描述单个 MCP 工具的静态声明，供 Nacos MCP Registry 与测试夹具共用。
type MCPToolSchema struct {
	Name        string      `yaml:"name"`
	Description string      `yaml:"description,omitempty"`
	InputSchema yamlJSONRaw `yaml:"inputSchema,omitempty"`
}

type mcpServerSpec struct {
	MCPName        string                    `yaml:"mcpName"`
	Namespace      string                    `yaml:"namespace,omitempty"`
	Version        string                    `yaml:"version,omitempty"`
	Optional       bool                      `yaml:"optional,omitempty"`
	ConnectTimeout time.Duration             `yaml:"connectTimeout,omitempty"`
	ToolTimeout    time.Duration             `yaml:"toolTimeout,omitempty"`
	ForwardHeaders []string                  `yaml:"forwardHeaders,omitempty"`
	Reconnect      *mcp.ReconnectPolicy      `yaml:"reconnect,omitempty"`
	CircuitBreaker *mcp.CircuitBreakerPolicy `yaml:"circuitBreaker,omitempty"`
}

type compactionPolicySpec struct {
	Disabled           bool   `yaml:"disabled,omitempty"`
	ReserveTokens      int    `yaml:"reserveTokens,omitempty"`
	KeepRecentTokens   int    `yaml:"keepRecentTokens,omitempty"`
	CustomInstructions string `yaml:"customInstructions,omitempty"`
}

func (c *compactionPolicySpec) toSession() *session.CompactionPolicy {
	if c == nil {
		return nil
	}
	return &session.CompactionPolicy{
		Disabled:           c.Disabled,
		ReserveTokens:      c.ReserveTokens,
		KeepRecentTokens:   c.KeepRecentTokens,
		CustomInstructions: c.CustomInstructions,
	}
}

type retryPolicySpec struct {
	MaxTransportRetries *int `yaml:"maxTransportRetries,omitempty"`
	MaxRunRetries       *int `yaml:"maxRunRetries,omitempty"`
}

func (r *retryPolicySpec) toSession() *session.RetryPolicy {
	if r == nil {
		return nil
	}
	return &session.RetryPolicy{
		MaxTransportRetries: clonePtr(r.MaxTransportRetries),
		MaxRunRetries:       clonePtr(r.MaxRunRetries),
	}
}

type profileSpec struct {
	Description          string                  `yaml:"description,omitempty"`
	Provider             ai.ProviderID           `yaml:"provider,omitempty"`
	Model                ai.ModelID              `yaml:"model,omitempty"`
	ThinkingLevel        ai.ThinkingLevel        `yaml:"thinkingLevel,omitempty"`
	Temperature          *float64                `yaml:"temperature,omitempty"`
	MaxTokens            int                     `yaml:"maxTokens,omitempty"`
	CacheRetention       ai.CacheRetention       `yaml:"cacheRetention,omitempty"`
	SamplingParams       map[string]yamlJSONRaw  `yaml:"samplingParams,omitempty"`
	Tools                []string                `yaml:"tools,omitempty"`
	Skills               []string                `yaml:"skills,omitempty"`
	Sandbox              bool                    `yaml:"sandbox,omitempty"`
	Approval             *runtime.ApprovalPolicy `yaml:"approval,omitempty"`
	Compaction           *compactionPolicySpec   `yaml:"compaction,omitempty"`
	Retry                *retryPolicySpec        `yaml:"retry,omitempty"`
	ToolExecution        agent.ToolExecutionMode `yaml:"toolExecution,omitempty"`
	MaxTurns             int                     `yaml:"maxTurns,omitempty"`
	MaxToolCalls         int                     `yaml:"maxToolCalls,omitempty"`
	MaxRepeatedToolCalls int                     `yaml:"maxRepeatedToolCalls,omitempty"`
	ToolTimeout          time.Duration           `yaml:"toolTimeout,omitempty"`
	SystemPrompt         string                  `yaml:"systemPrompt,omitempty"`
	SystemPromptSource   *nacosRefSpec           `yaml:"systemPromptSource,omitempty"`
}

type runtimeDocument struct {
	SkillSources []skillSourceSpec        `yaml:"skillSources,omitempty"`
	MCPServers   map[string]mcpServerSpec `yaml:"mcpServers,omitempty"`
	Profiles     map[string]profileSpec   `yaml:"profiles,omitempty"`
}

type buildOptions struct {
	enforceAllowedModels bool
	probeRequiredMCPs    bool
	allowSkillFetch      bool
	forceSkillRefresh    bool
	viewID               uint64
	configSource         string
	pinnedSkills         []skillRef
}

// buildDeclaredAppAndConfig 按配置来源工厂将 server.yaml 中的业务声明转为内存 App 与 AppConfig。
func buildDeclaredAppAndConfig(appCfg config.DeclaredAppConfig) (storage.App, storage.AppConfig, error) {
	appID, err := requireAppID(appCfg.AppID)
	if err != nil {
		return storage.App{}, storage.AppConfig{}, err
	}
	name := strings.TrimSpace(appCfg.Name)
	if name == "" || strings.TrimSpace(appCfg.Token) == "" {
		return storage.App{}, storage.AppConfig{}, fmt.Errorf("%w: app %q requires name and token", ErrInvalidArgument, appID)
	}
	groups := slices.Clone(appCfg.AllowedNacosGroups)
	if len(groups) == 0 {
		if strings.TrimSpace(appCfg.Config.Mode) == "nacos" && strings.TrimSpace(appCfg.Config.Group) != "" {
			groups = []string{strings.TrimSpace(appCfg.Config.Group)}
		} else {
			groups = []string{appID}
		}
	}
	maxConc := appCfg.MaxConcurrentRuns
	if maxConc == 0 {
		maxConc = storage.DefaultAppMaxConcurrentRuns
	}
	maxUserConc := appCfg.MaxUserConcurrentRuns
	if maxUserConc == 0 {
		maxUserConc = storage.DefaultAppMaxUserConcurrentRuns
	}
	var mcpCreds map[string]storage.MCPCredential
	if len(appCfg.MCPConfigs) > 0 {
		mcpCreds = make(map[string]storage.MCPCredential, len(appCfg.MCPConfigs))
		for alias, c := range appCfg.MCPConfigs {
			mcpCreds[alias] = storage.MCPCredential{
				BearerToken: c.BearerToken,
				Headers:     maps.Clone(c.Headers),
			}
		}
	}
	app := storage.App{
		AppID:      appID,
		Name:       name,
		TokenHash:  auth.HashAppToken(appCfg.Token),
		MCPConfigs: mcpCreds,
		AppPolicy: storage.AppPolicy{
			AllowedModels:         slices.Clone(appCfg.AllowedModels),
			AllowedNacosGroups:    groups,
			AllowedMCPServers:     slices.Clone(appCfg.AllowedMCPServers),
			MaxQPS:                appCfg.MaxQPS,
			MaxConcurrentRuns:     maxConc,
			MaxUserConcurrentRuns: maxUserConc,
			DailyTokenLimit:       appCfg.DailyTokenLimit,
		},
		Status: storage.AppStatusActive,
	}

	cfgName := strings.TrimSpace(appCfg.Config.Name)
	if cfgName == "" {
		cfgName = "declared"
	}
	rec := storage.AppConfig{ID: 1, AppID: appID, Name: cfgName}
	switch strings.TrimSpace(appCfg.Config.Mode) {
	case "file":
		path := strings.TrimSpace(appCfg.Config.File)
		if path == "" {
			return storage.App{}, storage.AppConfig{}, fmt.Errorf("%w: app %q config.file is required", ErrInvalidArgument, appID)
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return storage.App{}, storage.AppConfig{}, fmt.Errorf("%w: app %q read config.file %q: %v", ErrConfigValidation, appID, path, err)
		}
		yamlStr := string(raw)
		rec.ConfigMode = storage.ConfigModeInline
		rec.ConfigYAML = &yamlStr
	case "nacos":
		group := strings.TrimSpace(appCfg.Config.Group)
		dataID := strings.TrimSpace(appCfg.Config.DataID)
		if group == "" || dataID == "" {
			return storage.App{}, storage.AppConfig{}, fmt.Errorf("%w: app %q config.group and dataId are required", ErrInvalidArgument, appID)
		}
		rec.ConfigMode = storage.ConfigModeNacos
		rec.NacosGroup = &group
		rec.NacosDataID = &dataID
	default:
		return storage.App{}, storage.AppConfig{}, fmt.Errorf("%w: app %q unsupported config.mode %q", ErrInvalidArgument, appID, appCfg.Config.Mode)
	}
	return app, rec, nil
}

func requireAppID(appID string) (string, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return "", fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
	}
	return appID, nil
}

func (r *AppRegistry) validateMCPEndpointURL(raw string) error {
	if r.mcpValidator == nil {
		return nil
	}
	if err := r.mcpValidator.ValidateURL(raw); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidEndpointURL, err)
	}
	return nil
}

func validateMCPCredentials(creds map[string]storage.MCPCredential) error {
	for alias, cred := range creds {
		if strings.TrimSpace(alias) == "" {
			return fmt.Errorf("%w: empty mcp server alias", ErrInvalidArgument)
		}
		for k := range cred.Headers {
			if strings.TrimSpace(k) == "" {
				return fmt.Errorf("%w: empty header key in mcp_configs[%q]", ErrInvalidArgument, alias)
			}
		}
	}
	return nil
}

func validateAppPolicy(p storage.AppPolicy, requirePositiveUserRuns bool) error {
	if p.MaxQPS < 0 || p.DailyTokenLimit < 0 || p.MaxConcurrentRuns < 0 || p.MaxUserConcurrentRuns < 0 {
		return fmt.Errorf("%w: quota and concurrency limits must be non-negative", ErrInvalidArgument)
	}
	if (requirePositiveUserRuns && p.MaxUserConcurrentRuns < 1) || p.MaxUserConcurrentRuns > p.MaxConcurrentRuns {
		return fmt.Errorf("%w: max_user_concurrent_runs (%d) exceeds max_concurrent_runs (%d)",
			ErrInvalidArgument, p.MaxUserConcurrentRuns, p.MaxConcurrentRuns)
	}
	for _, list := range []struct {
		name string
		vals []string
	}{
		{"allowed_models", p.AllowedModels},
		{"allowed_nacos_groups", p.AllowedNacosGroups},
	} {
		for _, v := range list.vals {
			if strings.TrimSpace(v) == "" {
				return fmt.Errorf("%w: %s contains empty entry", ErrInvalidArgument, list.name)
			}
		}
	}
	return nil
}

func (r *AppRegistry) resolveNamespace(raw string) string {
	return firstNonEmpty(raw, r.deps.Config.Nacos.Namespace)
}

func checkNacosGroupAllowed(app storage.App, group string) error {
	group = strings.TrimSpace(group)
	if group == "" {
		return fmt.Errorf("%w: nacos group is required", ErrConfigValidation)
	}
	if !slices.Contains(app.AllowedNacosGroups, group) {
		return fmt.Errorf("%w: nacos group %q is not in allowed_nacos_groups", ErrForbidden, group)
	}
	return nil
}

func decodeStrictYAML[T any](raw, label string, singleDoc bool) (T, error) {
	var out T
	dec := yaml.NewDecoder(strings.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&out); err != nil {
		return out, fmt.Errorf("%w: invalid %s: %v", ErrConfigValidation, label, err)
	}
	if singleDoc {
		var trailing yaml.Node
		if err := dec.Decode(&trailing); err != io.EOF {
			return out, fmt.Errorf("%w: %s must contain a single document", ErrConfigValidation, label)
		}
	}
	return out, nil
}

func decodeRuntimeDocument(raw string) (runtimeDocument, error) {
	if strings.TrimSpace(raw) == "" {
		return runtimeDocument{}, fmt.Errorf("%w: runtime YAML is empty", ErrConfigValidation)
	}
	return decodeStrictYAML[runtimeDocument](raw, "runtime YAML", true)
}

func (r *AppRegistry) fetchNacosConfig(ctx context.Context, app storage.App, ref nacosRefSpec, field string) (string, listenKey, error) {
	key, err := ref.resolveKey(r, app, field)
	if err != nil {
		return "", listenKey{}, err
	}
	if r.deps.ConfigClient == nil {
		return "", listenKey{}, fmt.Errorf("%w: nacos config client is not configured", ErrConfigValidation)
	}
	content, err := r.deps.ConfigClient.GetConfig(ctx, key.Namespace, key.Group, key.DataID)
	if err != nil {
		return "", listenKey{}, fmt.Errorf("%w: fetch %s (%s/%s/%s): %v", ErrConfigValidation, field, key.Namespace, key.Group, key.DataID, err)
	}
	return content, key, nil
}

func (r *AppRegistry) loadConfigDocument(ctx context.Context, app storage.App, cfgRecord storage.AppConfig) (runtimeDocument, []watchedConfig, error) {
	var (
		rawYAML   string
		watchKeys []watchedConfig
	)
	switch cfgRecord.ConfigMode {
	case storage.ConfigModeInline:
		rawYAML = derefString(cfgRecord.ConfigYAML)
		if strings.TrimSpace(rawYAML) == "" {
			return runtimeDocument{}, nil, fmt.Errorf("%w: inline config_yaml is empty", ErrConfigValidation)
		}
	case storage.ConfigModeNacos:
		ref := nacosRefSpec{
			From:      "nacos",
			Namespace: derefString(cfgRecord.NacosNamespace),
			Group:     derefString(cfgRecord.NacosGroup),
			DataID:    derefString(cfgRecord.NacosDataID),
		}
		content, key, err := r.fetchNacosConfig(ctx, app, ref, "nacos_config")
		if err != nil {
			return runtimeDocument{}, nil, err
		}
		rawYAML = content
		watchKeys = append(watchKeys, watchedConfig{key: key, kind: watchKindMain})
	default:
		return runtimeDocument{}, nil, fmt.Errorf("%w: unsupported config_mode %q", ErrConfigValidation, cfgRecord.ConfigMode)
	}

	doc, err := decodeRuntimeDocument(rawYAML)
	if err != nil {
		return runtimeDocument{}, nil, err
	}
	if len(doc.Profiles) == 0 {
		return runtimeDocument{}, nil, fmt.Errorf("%w: at least one profile is required", ErrConfigValidation)
	}
	for i, ss := range doc.SkillSources {
		switch strings.TrimSpace(ss.From) {
		case skillSourceNacos:
			if strings.TrimSpace(ss.Dir) != "" {
				return runtimeDocument{}, nil, fmt.Errorf("%w: skillSources[%d].dir is only allowed when from is %q", ErrConfigValidation, i, skillSourceLocal)
			}
			if err := checkNacosGroupAllowed(app, ss.Group); err != nil {
				return runtimeDocument{}, nil, err
			}
		case skillSourceLocal:
			if strings.TrimSpace(ss.Namespace) != "" || strings.TrimSpace(ss.Group) != "" {
				return runtimeDocument{}, nil, fmt.Errorf("%w: skillSources[%d].namespace/group is only allowed when from is %q", ErrConfigValidation, i, skillSourceNacos)
			}
			if _, err := resolveLocalSkillRoot(r.deps.Config.Skills.LocalRootDir, ss.Dir); err != nil {
				return runtimeDocument{}, nil, fmt.Errorf("skillSources[%d]: %w", i, err)
			}
		default:
			return runtimeDocument{}, nil, fmt.Errorf("%w: skillSources[%d].from must be %q or %q (got %q)", ErrConfigValidation, i, skillSourceNacos, skillSourceLocal, ss.From)
		}
	}
	return doc, watchKeys, nil
}

func (r *AppRegistry) compileMCPServers(
	ctx context.Context,
	app storage.App,
	specs map[string]mcpServerSpec,
) (map[string]mcp.ServerConfig, map[string]bool, map[string]mcpServerSpec, []string, []mcpRef, error) {
	names := sortedKeys(specs)
	configs := make(map[string]mcp.ServerConfig, len(names))
	optional := make(map[string]bool, len(names))
	resolved := make(map[string]mcpServerSpec, len(names))
	refs := make([]mcpRef, 0, len(names))

	for _, alias := range names {
		spec := specs[alias]
		mcpName := strings.TrimSpace(spec.MCPName)
		if mcpName == "" {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s.mcpName is required", ErrConfigValidation, alias)
		}
		if !matchAllowedMCPServer(app.AllowedMCPServers, mcpName) {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s mcpName %q is not in allowed_mcp_servers", ErrForbidden, alias, mcpName)
		}
		if r.deps.MCPClient == nil {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s requires nacos mcp registry client", ErrConfigValidation, alias)
		}
		headerProvider, err := parseForwardHeaders(alias, spec.ForwardHeaders)
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		if spec.ToolTimeout < 0 || spec.ConnectTimeout < 0 {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s timeouts must be non-negative", ErrConfigValidation, alias)
		}
		if spec.CircuitBreaker != nil && (spec.CircuitBreaker.FailureThreshold < 0 || spec.CircuitBreaker.Cooldown < 0) {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s circuitBreaker values must be non-negative", ErrConfigValidation, alias)
		}

		ns := r.resolveNamespace(spec.Namespace)
		ver := strings.TrimSpace(spec.Version)
		detail, err := r.deps.MCPClient.GetMCPServer(ctx, ns, mcpName, ver)
		if err != nil {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s fetch nacos mcp %q: %v", ErrConfigValidation, alias, mcpName, err)
		}
		if detail.Digest != "" && !detail.Enabled {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s nacos mcp %q is disabled", ErrConfigValidation, alias, mcpName)
		}
		transport, err := resolveMCPTransport(detail.Protocol)
		if err != nil {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s: %v", ErrConfigValidation, alias, err)
		}
		if len(detail.Endpoints) == 0 {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s nacos mcp %q has no backendEndpoints", ErrConfigValidation, alias, mcpName)
		}
		for _, ep := range detail.Endpoints {
			if err := r.validateMCPEndpointURL(ep); err != nil {
				return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s endpoint %q rejected", err, alias, ep)
			}
		}
		if len(detail.Tools) == 0 {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s nacos mcp %q defines no tools", ErrConfigValidation, alias, mcpName)
		}

		staticTools := make([]mcp.StaticToolSchema, 0, len(detail.Tools))
		for _, ts := range detail.Tools {
			if strings.TrimSpace(ts.Name) == "" {
				return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s contains tool with empty name", ErrConfigValidation, alias)
			}
			if len(ts.InputSchema) > 0 && !json.Valid(ts.InputSchema) {
				return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s tool %q has invalid inputSchema", ErrConfigValidation, alias, ts.Name)
			}
			staticTools = append(staticTools, mcp.StaticToolSchema{
				Name:        strings.TrimSpace(ts.Name),
				Description: ts.Description,
				InputSchema: json.RawMessage(ts.InputSchema),
			})
		}

		cbPolicy := &mcp.CircuitBreakerPolicy{
			FailureThreshold: r.deps.Config.Limits.MCPCircuitFailureThreshold,
			Cooldown:         r.deps.Config.Limits.MCPCircuitCooldown,
		}
		if spec.CircuitBreaker != nil {
			cbPolicy.Disabled = spec.CircuitBreaker.Disabled
			if spec.CircuitBreaker.FailureThreshold > 0 {
				cbPolicy.FailureThreshold = spec.CircuitBreaker.FailureThreshold
			}
			if spec.CircuitBreaker.Cooldown > 0 {
				cbPolicy.Cooldown = spec.CircuitBreaker.Cooldown
			}
		}

		cred := app.MCPConfigs[alias]
		configs[alias] = mcp.ServerConfig{
			Transport:        transport,
			Optional:         spec.Optional,
			URL:              detail.Endpoints[0],
			Endpoints:        slices.Clone(detail.Endpoints),
			Headers:          maps.Clone(cred.Headers),
			BearerToken:      cred.BearerToken,
			HeaderProvider:   headerProvider,
			HTTPClient:       r.mcpHTTP,
			StaticTools:      staticTools,
			ConnectTimeout:   spec.ConnectTimeout,
			ToolTimeout:      clampDuration(spec.ToolTimeout, r.deps.Config.Limits.MCPToolTimeout, r.deps.Config.Limits.MaxMCPToolTimeout),
			MaxResponseBytes: r.deps.Config.Limits.MaxMCPResponseBytes,
			Reconnect:        spec.Reconnect,
			CircuitBreaker:   cbPolicy,
		}
		optional[alias] = spec.Optional
		resolved[alias] = spec
		refs = append(refs, mcpRef{
			Alias:     alias,
			Namespace: ns,
			MCPName:   mcpName,
			Version:   ver,
			Digest:    detail.Digest,
		})
	}
	return configs, optional, resolved, names, refs, nil
}

func (r *AppRegistry) compileProfiles(
	ctx context.Context,
	app storage.App,
	catalog *config.ModelCatalog,
	doc runtimeDocument,
	enforceAllowedModels bool,
) ([]runtime.AgentProfile, map[string]profileSpec, map[string]struct{}, []watchedConfig, error) {
	names := sortedKeys(doc.Profiles)
	profiles := make([]runtime.AgentProfile, 0, len(names))
	resolved := make(map[string]profileSpec, len(names))
	requiredSkills := make(map[string]struct{})
	var watchKeys []watchedConfig

	for _, ss := range doc.SkillSources {
		for _, sk := range ss.Skills {
			if trimmed := strings.TrimSpace(sk); trimmed != "" {
				requiredSkills[trimmed] = struct{}{}
			}
		}
	}

	for _, name := range names {
		if strings.TrimSpace(name) == "" {
			return nil, nil, nil, nil, fmt.Errorf("%w: profile name must not be empty", ErrConfigValidation)
		}
		spec := doc.Profiles[name]
		if strings.TrimSpace(spec.SystemPrompt) != "" && spec.SystemPromptSource != nil {
			return nil, nil, nil, nil, fmt.Errorf("%w: profiles.%s cannot set both systemPrompt and systemPromptSource", ErrConfigValidation, name)
		}
		prompt := spec.SystemPrompt
		if spec.SystemPromptSource != nil {
			fetched, key, err := r.fetchNacosConfig(ctx, app, *spec.SystemPromptSource, fmt.Sprintf("profiles.%s.systemPromptSource", name))
			if err != nil {
				return nil, nil, nil, nil, err
			}
			watchKeys = append(watchKeys, watchedConfig{key: key, kind: watchKindPrompt})
			prompt = fetched
		}

		providerID := ai.ProviderID(firstNonEmpty(string(spec.Provider), r.deps.Config.DefaultProvider))
		modelID := ai.ModelID(firstNonEmpty(string(spec.Model), r.deps.Config.DefaultModel))
		if providerID == "" || modelID == "" {
			return nil, nil, nil, nil, fmt.Errorf("%w: profiles.%s provider and model are required", ErrConfigValidation, name)
		}
		// 平台托管网关是唯一模型入口：引用未托管 provider 的配置在编译期直接拒绝，杜绝业务直连上游。
		pc, managed := r.deps.Config.Providers[string(providerID)]
		if !managed {
			return nil, nil, nil, nil, fmt.Errorf("%w: profiles.%s provider %q is not managed by platform providers (direct upstream access is disabled)", ErrConfigValidation, name, providerID)
		}
		if _, exists := catalog.Find(string(providerID), string(modelID)); !exists {
			return nil, nil, nil, nil, fmt.Errorf("%w: profiles.%s references unknown model %s/%s", ErrConfigValidation, name, providerID, modelID)
		}
		if strings.TrimSpace(pc.APIKey) == "" {
			return nil, nil, nil, nil, fmt.Errorf("%w: profiles.%s provider %q has no api_key in platform providers", ErrConfigValidation, name, providerID)
		}
		if enforceAllowedModels && len(app.AllowedModels) > 0 {
			fullModel := fmt.Sprintf("%s/%s", providerID, modelID)
			if !slices.Contains(app.AllowedModels, fullModel) {
				return nil, nil, nil, nil, fmt.Errorf("%w: profiles.%s model %q is not in allowed_models", ErrForbidden, name, fullModel)
			}
		}
		if spec.MaxTurns < 0 || spec.MaxToolCalls < 0 || spec.ToolTimeout < 0 {
			return nil, nil, nil, nil, fmt.Errorf("%w: profiles.%s maxTurns, maxToolCalls and toolTimeout must be non-negative", ErrConfigValidation, name)
		}
		if !ai.ValidCacheRetention(spec.CacheRetention) {
			return nil, nil, nil, nil, fmt.Errorf("%w: profiles.%s invalid cacheRetention %q", ErrConfigValidation, name, spec.CacheRetention)
		}

		for _, sk := range spec.Skills {
			if trimmed := strings.TrimSpace(sk); trimmed != "" {
				requiredSkills[trimmed] = struct{}{}
			}
		}

		var sampling map[string]json.RawMessage
		if len(spec.SamplingParams) > 0 {
			sampling = make(map[string]json.RawMessage, len(spec.SamplingParams))
			for k, v := range spec.SamplingParams {
				sampling[k] = bytes.Clone([]byte(v))
			}
		}
		profiles = append(profiles, runtime.AgentProfile{
			Name:                 name,
			Description:          spec.Description,
			Provider:             providerID,
			Model:                modelID,
			ThinkingLevel:        spec.ThinkingLevel,
			Temperature:          spec.Temperature,
			MaxTokens:            spec.MaxTokens,
			CacheRetention:       spec.CacheRetention,
			SamplingParams:       sampling,
			Tools:                slices.Clone(spec.Tools),
			Skills:               slices.Clone(spec.Skills),
			Sandbox:              spec.Sandbox,
			Approval:             spec.Approval,
			Compaction:           spec.Compaction.toSession(),
			Retry:                spec.Retry.toSession(),
			ToolExecution:        spec.ToolExecution,
			MaxTurns:             clampIntLimit(spec.MaxTurns, r.deps.Config.Limits.MaxTurns),
			MaxToolCalls:         clampIntLimit(spec.MaxToolCalls, r.deps.Config.Limits.MaxToolCalls),
			MaxRepeatedToolCalls: spec.MaxRepeatedToolCalls,
			ToolTimeout:          spec.ToolTimeout,
			SystemPrompt:         prompt,
		})
		spec.SystemPrompt, spec.SystemPromptSource = prompt, nil
		resolved[name] = spec
	}
	return profiles, resolved, requiredSkills, watchKeys, nil
}

func (r *AppRegistry) buildRuntimeForConfig(ctx context.Context, app storage.App, cfgRecord storage.AppConfig, opts buildOptions) (*builtRuntime, error) {
	catalog, err := r.effectiveCatalog()
	if err != nil {
		return nil, err
	}
	doc, watchKeys, err := r.loadConfigDocument(ctx, app, cfgRecord)
	if err != nil {
		return nil, err
	}
	mcpConfigs, mcpOptional, _, mcpNames, mcpRefs, err := r.compileMCPServers(ctx, app, doc.MCPServers)
	if err != nil {
		return nil, err
	}
	profiles, _, requiredSkills, profileWatch, err := r.compileProfiles(ctx, app, catalog, doc, opts.enforceAllowedModels)
	if err != nil {
		return nil, err
	}
	watchKeys = append(watchKeys, profileWatch...)

	skillRes, err := r.prepareAppSkills(ctx, app.AppID, opts.viewID, doc.SkillSources, requiredSkills, opts)
	if err != nil {
		return nil, err
	}
	cleanup := func(rt *runtime.Runtime) {
		if rt != nil {
			_ = rt.Close(context.Background())
		}
		if skillRes.viewDir != "" {
			_ = removeReadOnlyPath(skillRes.viewDir)
		}
		r.skillCache.releaseCacheDirs(skillRes.cacheDirs)
	}

	models, err := r.buildAppModels(catalog)
	if err != nil {
		cleanup(nil)
		return nil, err
	}

	mounts := slices.Clone(r.deps.PublicSkillMounts)
	if skillRes.viewDir != "" {
		mounts = append(mounts, runtime.WorkspaceMount{HostPath: skillRes.viewDir, MountPath: "/skills", ReadOnly: true})
	}
	hasSandboxProfile := false
	for _, p := range profiles {
		if p.Sandbox {
			hasSandboxProfile = true
			break
		}
	}
	skillSandboxDir := ""
	if sp, ok := r.deps.WorkspaceProvider.(skillSandboxDirProvider); ok {
		skillSandboxDir = sp.SkillSandboxDir()
	}
	var sandboxSyncDirs []string
	if hasSandboxProfile {
		sandboxSyncDirs = make([]string, 0, len(r.deps.PublicSkillMounts)+1)
		for _, m := range r.deps.PublicSkillMounts {
			if dir := strings.TrimSpace(m.HostPath); dir != "" {
				sandboxSyncDirs = append(sandboxSyncDirs, dir)
			}
		}
		if skillRes.viewDir != "" {
			sandboxSyncDirs = append(sandboxSyncDirs, skillRes.viewDir)
		}
	}
	var offloadStore session.OffloadStore
	if r.deps.Offload != nil {
		offloadStore = r.deps.Offload.ForSession(app.AppID, "")
	}

	rt, err := runtime.NewWithContext(ctx, runtime.Config{
		Models:            models,
		DefaultProvider:   ai.ProviderID(strings.TrimSpace(r.deps.Config.DefaultProvider)),
		DefaultModel:      ai.ModelID(strings.TrimSpace(r.deps.Config.DefaultModel)),
		Tools:             slices.Clone(r.deps.PlatformTools),
		Profiles:          profiles,
		Skills:            skillRes.registry,
		OffloadStore:      offloadStore,
		AppID:             app.AppID,
		WorkspaceProvider: r.deps.WorkspaceProvider,
		WorkspaceMounts:   mounts,
		SkillSandboxDir:   skillSandboxDir,
		LazyWorkspace:     true,
		// 模型凭据唯一来源是平台托管网关；缺失已在 compileProfiles 编译期拦截。
		GetAPIKey: func(_ context.Context, provider ai.ProviderID) (string, error) {
			if pc, ok := r.deps.Config.Providers[string(provider)]; ok && strings.TrimSpace(pc.APIKey) != "" {
				return pc.APIKey, nil
			}
			return "", fmt.Errorf("registry: missing api_key for provider %q", provider)
		},
		MCPServers: mcpConfigs,
	})
	if err != nil {
		cleanup(nil)
		return nil, fmt.Errorf("%w: %v", ErrConfigValidation, err)
	}

	// 激活/干跑级探针：并行探测全部 MCP，任一 optional: false 失败立即回滚并返回 422。
	if opts.probeRequiredMCPs && len(mcpConfigs) > 0 {
		results := rt.ProbeMCPServers(ctx)
		var failed []string
		for _, alias := range mcpNames {
			if !mcpOptional[alias] && results[alias] != nil {
				failed = append(failed, fmt.Sprintf("mcp server %q probe failed: %v", alias, results[alias]))
			}
		}
		if len(failed) > 0 {
			cleanup(rt)
			return nil, fmt.Errorf("%w: %s", ErrConfigValidation, strings.Join(failed, "; "))
		}
	}

	entry := newRuntimeEntry(rt, opts.configSource)
	entry.mcpOptional = mcpOptional
	entry.profileMCPs = computeProfileRequiredMCPs(profiles, mcpOptional)
	entry.skillViewDir = skillRes.viewDir
	entry.skillCacheDirs = skillRes.cacheDirs
	entry.skillRefs = skillRes.refs
	entry.mcpRefs = mcpRefs

	agentNames, toolNames := collectRuntimeSummary(rt)
	return &builtRuntime{
		entry:             entry,
		watchKeys:         watchKeys,
		agents:            agentNames,
		tools:             toolNames,
		syncSandboxSkills: hasSandboxProfile,
		sandboxSyncDirs:   sandboxSyncDirs,
	}, nil
}

func (r *AppRegistry) buildAppModels(catalog *config.ModelCatalog) (*ai.Models, error) {
	seen := make(map[string]struct{})
	for _, m := range catalog.Models {
		seen[m.Provider] = struct{}{}
	}
	var providerOpts []providers.Option
	if r.deps.HTTPClient != nil {
		providerOpts = append(providerOpts, providers.WithHTTPClient(r.deps.HTTPClient))
	}
	providerList := make([]ai.Provider, 0, len(seen))
	for _, pid := range sortedKeys(seen) {
		providerList = append(providerList, providers.New(ai.ProviderID(pid), providerOpts...))
	}

	models := ai.NewModels(ai.ModelsOptions{Providers: providerList})
	for _, def := range catalog.Models {
		// 平台托管网关统一提供协议与端点；业务侧不存在任何凭据/端点覆盖来源。
		if pc, ok := r.deps.Config.Providers[def.Provider]; ok {
			def.API = pc.API
			def.BaseURL = pc.BaseURL
		}
		aiModel := convertModelDef(def)
		if err := models.Register(aiModel); err != nil {
			return nil, fmt.Errorf("registry: register model %s/%s: %w", def.Provider, def.ID, err)
		}
	}
	return models, nil
}

func convertModelDef(def config.ModelDefinition) *ai.Model {
	input := make([]ai.Modality, len(def.Input))
	for i, m := range def.Input {
		input[i] = ai.Modality(m)
	}
	tiers := make([]ai.ModelCostTier, len(def.Cost.Tiers))
	for i, t := range def.Cost.Tiers {
		tiers[i] = ai.ModelCostTier{
			InputTokensAbove: t.InputTokensAbove,
			Input:            t.Input,
			Output:           t.Output,
			CacheRead:        t.CacheRead,
			CacheWrite:       t.CacheWrite,
		}
	}
	var thinkingMap map[ai.ThinkingLevel]*string
	if len(def.ThinkingLevelMap) > 0 {
		thinkingMap = make(map[ai.ThinkingLevel]*string, len(def.ThinkingLevelMap))
		for k, v := range def.ThinkingLevelMap {
			thinkingMap[ai.ThinkingLevel(k)] = clonePtr(v)
		}
	}
	var sampling map[string]json.RawMessage
	if len(def.SamplingParams) > 0 {
		sampling = make(map[string]json.RawMessage, len(def.SamplingParams))
		for k, v := range def.SamplingParams {
			sampling[k] = bytes.Clone(v)
		}
	}
	return &ai.Model{
		BaseModel: ai.BaseModel{
			ID:       ai.ModelID(def.ID),
			Name:     def.Name,
			API:      ai.API(def.API),
			Provider: ai.ProviderID(def.Provider),
			BaseURL:  def.BaseURL,
			Headers:  maps.Clone(def.Headers),
			Input:    input,
			Cost: ai.ModelCost{
				Input:      def.Cost.Input,
				Output:     def.Cost.Output,
				CacheRead:  def.Cost.CacheRead,
				CacheWrite: def.Cost.CacheWrite,
				Tiers:      tiers,
			},
		},
		ContextWindow:    def.ContextWindow,
		MaxTokens:        def.MaxTokens,
		Reasoning:        def.Reasoning,
		ThinkingLevelMap: thinkingMap,
		PromptCache:      ai.ModelPromptCache{Short: def.PromptCache.Short, Long: def.PromptCache.Long},
		SamplingParams:   sampling,
	}
}

func parseForwardHeaders(alias string, headers []string) (mcp.HeaderProvider, error) {
	var fwdUser, fwdTrace bool
	for _, raw := range headers {
		h := strings.TrimSpace(raw)
		switch strings.ToLower(h) {
		case "":
			return nil, fmt.Errorf("%w: mcpServers.%s.forwardHeaders contains empty header", ErrConfigValidation, alias)
		case "x-user-id":
			fwdUser = true
		case "x-trace-id":
			fwdTrace = true
		default:
			return nil, fmt.Errorf("%w: mcpServers.%s.forwardHeaders only allows X-User-Id and X-Trace-Id (got %q)", ErrConfigValidation, alias, h)
		}
	}
	if !fwdUser && !fwdTrace {
		return nil, nil
	}
	return func(ctx context.Context) (http.Header, error) {
		p, ok := auth.PrincipalFromContext(ctx)
		if !ok {
			return nil, nil
		}
		hdr := make(http.Header, 2)
		if fwdUser && p.UserID != "" {
			hdr.Set(auth.HeaderUserID, p.UserID)
		}
		if fwdTrace && p.TraceID != "" {
			hdr.Set(auth.HeaderTraceID, p.TraceID)
		}
		if len(hdr) == 0 {
			return nil, nil
		}
		return hdr, nil
	}, nil
}

func clampDuration(val, defaultVal, maxVal time.Duration) time.Duration {
	if val <= 0 {
		val = defaultVal
	}
	if maxVal > 0 && val > maxVal {
		return maxVal
	}
	return val
}

func clampIntLimit(val, maxVal int) int {
	if maxVal > 0 && (val <= 0 || val > maxVal) {
		return maxVal
	}
	return val
}

func computeProfileRequiredMCPs(profiles []runtime.AgentProfile, mcpOptional map[string]bool) map[string][]string {
	requiredByAlias := make(map[string]string, len(mcpOptional)*2)
	var allRequired []string
	for name, optional := range mcpOptional {
		if optional {
			continue
		}
		allRequired = append(allRequired, name)
		requiredByAlias[name] = name
		if sanitized, err := mcp.SanitizeIdentifier(name); err == nil {
			requiredByAlias[sanitized] = name
		}
	}
	slices.Sort(allRequired)

	out := make(map[string][]string, len(profiles))
	for _, p := range profiles {
		if len(p.Tools) == 1 && p.Tools[0] == "*" {
			out[p.Name] = slices.Clone(allRequired)
			continue
		}
		seen := make(map[string]struct{})
		for _, entry := range p.Tools {
			server, _, ok := strings.Cut(entry, "__")
			if !ok || server == "" {
				continue
			}
			if canonical, isReq := requiredByAlias[server]; isReq {
				seen[canonical] = struct{}{}
			}
		}
		out[p.Name] = sortedKeys(seen)
	}
	return out
}

func collectRuntimeSummary(rt *runtime.Runtime) (agents []string, toolNames []string) {
	profiles := rt.Profiles()
	agents = make([]string, 0, len(profiles))
	for _, p := range profiles {
		agents = append(agents, p.Name)
	}
	infos, _ := rt.ToolInfos("")
	toolNames = make([]string, 0, len(infos))
	seen := make(map[string]struct{}, len(infos))
	for _, info := range infos {
		if _, dup := seen[info.Declaration.Name]; !dup {
			seen[info.Declaration.Name] = struct{}{}
			toolNames = append(toolNames, info.Declaration.Name)
		}
	}
	return agents, toolNames
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
