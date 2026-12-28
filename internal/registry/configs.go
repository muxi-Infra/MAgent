package registry

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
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
	Skills    []string `yaml:"skills,omitempty"`
}

type mcpToolSchemaSpec struct {
	Name        string      `yaml:"name"`
	Description string      `yaml:"description,omitempty"`
	InputSchema yamlJSONRaw `yaml:"inputSchema,omitempty"`
}

type mcpServerSpec struct {
	Transport      string               `yaml:"transport"`
	URL            string               `yaml:"url"`
	Optional       bool                 `yaml:"optional,omitempty"`
	ConnectTimeout time.Duration        `yaml:"connectTimeout,omitempty"`
	ToolTimeout    time.Duration        `yaml:"toolTimeout,omitempty"`
	ForwardHeaders []string             `yaml:"forwardHeaders,omitempty"`
	Tools          []mcpToolSchemaSpec  `yaml:"tools,omitempty"`
	SchemaSource   *nacosRefSpec        `yaml:"schemaSource,omitempty"`
	Reconnect      *mcp.ReconnectPolicy `yaml:"reconnect,omitempty"`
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

func (r *AppRegistry) loadActiveApp(ctx context.Context, rawAppID string) (string, storage.App, error) {
	if r.deps.Store == nil {
		return "", storage.App{}, ErrNotImplemented
	}
	appID, err := requireAppID(rawAppID)
	if err != nil {
		return "", storage.App{}, err
	}
	app, err := r.deps.Store.GetApp(ctx, appID)
	if err != nil {
		return "", storage.App{}, mapStorageError(err)
	}
	if app.Status == storage.AppStatusDisabled {
		return "", storage.App{}, fmt.Errorf("%w: app %q is disabled", ErrForbidden, appID)
	}
	return appID, app, nil
}

// ListConfigs 分页查询业务线配置历史版本。
func (r *AppRegistry) ListConfigs(ctx context.Context, appID string, page, pageSize int) ([]storage.AppConfigSummary, *int64, int, error) {
	if r.deps.Store == nil {
		return nil, nil, 0, ErrNotImplemented
	}
	appID, err := requireAppID(appID)
	if err != nil {
		return nil, nil, 0, err
	}
	if page, pageSize, err = normalizePagination(page, pageSize); err != nil {
		return nil, nil, 0, err
	}
	app, err := r.deps.Store.GetApp(ctx, appID)
	if err != nil {
		return nil, nil, 0, mapStorageError(err)
	}
	items, total, err := r.deps.Store.ListConfigs(ctx, appID, page, pageSize)
	if err != nil {
		return nil, nil, 0, mapStorageError(err)
	}
	if items == nil {
		items = []storage.AppConfigSummary{}
	}
	return items, clonePtr(app.ActiveConfigID), total, nil
}

// CreateConfig 预检并创建新配置版本，可选立即激活。
// activate=true 时在写库前先完成全部静态预检与 optional: false MCP 探针，避免失败留下孤儿配置记录。
func (r *AppRegistry) CreateConfig(ctx context.Context, appID string, in CreateConfigInput) (ConfigCreateResult, error) {
	name := strings.TrimSpace(in.Name)
	if name == "" {
		return ConfigCreateResult{}, fmt.Errorf("%w: app_id and name are required", ErrInvalidArgument)
	}
	appID, app, err := r.loadActiveApp(ctx, appID)
	if err != nil {
		return ConfigCreateResult{}, err
	}
	cfgRecord, err := buildAppConfigRecord(appID, name, in, r.now().UTC())
	if err != nil {
		return ConfigCreateResult{}, err
	}

	slot := r.getOrCreateSlot(appID)
	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		enforceAllowedModels: true,
		probeRequiredMCPs:    in.Activate,
		allowSkillFetch:      true,
		viewID:               slot.nextViewID(),
		configSource:         configSourceLive,
	})
	if err != nil {
		return ConfigCreateResult{}, err
	}

	if !in.Activate {
		agents, toolNames := slices.Clone(built.agents), slices.Clone(built.tools)
		r.discardBuiltRuntime(built)
		summary, err := r.deps.Store.CreateConfig(ctx, cfgRecord)
		if err != nil {
			return ConfigCreateResult{}, mapStorageError(err)
		}
		return ConfigCreateResult{
			ID:             summary.ID,
			Name:           summary.Name,
			ConfigMode:     summary.ConfigMode,
			ActiveConfigID: clonePtr(app.ActiveConfigID),
			Agents:         agents,
			Tools:          toolNames,
		}, nil
	}

	slot.opMu.Lock()
	defer slot.opMu.Unlock()

	if r.isClosed() {
		r.discardBuiltRuntime(built)
		return ConfigCreateResult{}, ErrNotReady
	}
	if _, _, err := r.loadActiveApp(ctx, appID); err != nil {
		r.discardBuiltRuntime(built)
		return ConfigCreateResult{}, err
	}
	summary, err := r.deps.Store.CreateConfig(ctx, cfgRecord)
	if err != nil {
		r.discardBuiltRuntime(built)
		return ConfigCreateResult{}, mapStorageError(err)
	}

	built.entry.configID = summary.ID
	if _, err := r.commitBuiltRuntimeLocked(ctx, slot, appID, built, commitOptions{
		persistSnapshot: true,
		syncListeners:   true,
		setActiveConfig: true,
		verifyAppActive: true,
	}); err != nil {
		return ConfigCreateResult{}, err
	}
	activeID := summary.ID
	return ConfigCreateResult{
		ID:             summary.ID,
		Name:           summary.Name,
		ConfigMode:     summary.ConfigMode,
		Activated:      true,
		ActiveConfigID: &activeID,
		Agents:         slices.Clone(built.agents),
		Tools:          slices.Clone(built.tools),
	}, nil
}

// ActivateConfig 激活指定配置版本（对已生效版本重入调用触发绕过 TTL 的强制刷新）。
func (r *AppRegistry) ActivateConfig(ctx context.Context, appID string, configID int64) (ActivateConfigResult, error) {
	if configID <= 0 {
		return ActivateConfigResult{}, fmt.Errorf("%w: app_id and positive config_id are required", ErrInvalidArgument)
	}
	appID, app, err := r.loadActiveApp(ctx, appID)
	if err != nil {
		return ActivateConfigResult{}, err
	}
	cfgRecord, err := r.deps.Store.GetConfig(ctx, appID, configID)
	if err != nil {
		return ActivateConfigResult{}, mapStorageError(err)
	}

	slot := r.getOrCreateSlot(appID)
	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		enforceAllowedModels: true,
		probeRequiredMCPs:    true,
		allowSkillFetch:      true,
		forceSkillRefresh:    app.ActiveConfigID != nil && *app.ActiveConfigID == configID,
		viewID:               slot.nextViewID(),
		configSource:         configSourceLive,
	})
	if err != nil {
		slot.setSyncError(watchKindMain, err.Error())
		return ActivateConfigResult{}, err
	}

	slot.opMu.Lock()
	defer slot.opMu.Unlock()
	if _, err := r.commitBuiltRuntimeLocked(ctx, slot, appID, built, commitOptions{
		persistSnapshot: true,
		syncListeners:   true,
		setActiveConfig: true,
		verifyAppActive: true,
	}); err != nil {
		return ActivateConfigResult{}, err
	}
	return ActivateConfigResult{
		ActiveConfigID: configID,
		Agents:         slices.Clone(built.agents),
		Tools:          slices.Clone(built.tools),
	}, nil
}

// ValidateConfig 执行干跑预检与 MCP 连通性探针，不修改线上激活配置。
// 仅入参格式非法返 ErrInvalidArgument（400）或 config_id 不存在返 ErrNotFound（404）；其余业务配置错误统一落入 Errors 返回 200。
func (r *AppRegistry) ValidateConfig(ctx context.Context, appID string, in ValidateConfigInput) (ValidateConfigResult, error) {
	if r.deps.Store == nil {
		return ValidateConfigResult{}, ErrNotImplemented
	}
	appID, err := requireAppID(appID)
	if err != nil {
		return ValidateConfigResult{}, err
	}
	hasID, hasYAML := in.ConfigID != nil, strings.TrimSpace(in.ConfigYAML) != ""
	if hasID == hasYAML {
		return ValidateConfigResult{}, fmt.Errorf("%w: exactly one of config_id or config_yaml is required", ErrInvalidArgument)
	}
	if hasID && *in.ConfigID <= 0 {
		return ValidateConfigResult{}, fmt.Errorf("%w: config_id must be positive", ErrInvalidArgument)
	}

	app, err := r.deps.Store.GetApp(ctx, appID)
	if err != nil {
		return ValidateConfigResult{}, mapStorageError(err)
	}
	var cfgRecord storage.AppConfig
	if hasID {
		cfgRecord, err = r.deps.Store.GetConfig(ctx, appID, *in.ConfigID)
		if err != nil {
			return ValidateConfigResult{}, mapStorageError(err)
		}
	} else {
		yamlCopy := in.ConfigYAML
		cfgRecord = storage.AppConfig{AppID: appID, Name: "dry-run", ConfigMode: storage.ConfigModeInline, ConfigYAML: &yamlCopy}
	}

	slot := r.getOrCreateSlot(appID)
	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		enforceAllowedModels: true,
		probeRequiredMCPs:    true,
		allowSkillFetch:      true,
		viewID:               slot.nextViewID(),
		configSource:         configSourceLive,
	})
	if err != nil {
		return ValidateConfigResult{Valid: false, Agents: []string{}, Tools: []string{}, Errors: []string{err.Error()}}, nil
	}
	agents, toolNames := slices.Clone(built.agents), slices.Clone(built.tools)
	r.discardBuiltRuntime(built)
	return ValidateConfigResult{Valid: true, Agents: agents, Tools: toolNames, Errors: []string{}}, nil
}

func buildAppConfigRecord(appID, name string, in CreateConfigInput, now time.Time) (storage.AppConfig, error) {
	rec := storage.AppConfig{AppID: appID, Name: name, ConfigMode: in.ConfigMode, CreatedAt: now}
	switch in.ConfigMode {
	case storage.ConfigModeInline:
		if strings.TrimSpace(in.ConfigYAML) == "" {
			return storage.AppConfig{}, fmt.Errorf("%w: config_yaml is required for inline mode", ErrInvalidArgument)
		}
		if strings.TrimSpace(in.NacosNamespace) != "" || strings.TrimSpace(in.NacosGroup) != "" || strings.TrimSpace(in.NacosDataID) != "" {
			return storage.AppConfig{}, fmt.Errorf("%w: nacos fields are not allowed in inline mode", ErrInvalidArgument)
		}
		yamlCopy := in.ConfigYAML
		rec.ConfigYAML = &yamlCopy
	case storage.ConfigModeNacos:
		if strings.TrimSpace(in.ConfigYAML) != "" {
			return storage.AppConfig{}, fmt.Errorf("%w: config_yaml is not allowed in nacos mode", ErrInvalidArgument)
		}
		group, dataID := strings.TrimSpace(in.NacosGroup), strings.TrimSpace(in.NacosDataID)
		if group == "" || dataID == "" {
			return storage.AppConfig{}, fmt.Errorf("%w: nacos_group and nacos_data_id are required for nacos mode", ErrInvalidArgument)
		}
		if ns := strings.TrimSpace(in.NacosNamespace); ns != "" {
			rec.NacosNamespace = &ns
		}
		rec.NacosGroup, rec.NacosDataID = &group, &dataID
	default:
		return storage.AppConfig{}, fmt.Errorf("%w: unsupported config_mode %q", ErrInvalidArgument, in.ConfigMode)
	}
	return rec, nil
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

func decodeMCPToolsYAML(raw string) ([]mcpToolSchemaSpec, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty mcp schemaSource content", ErrConfigValidation)
	}
	// 兼容对象包装（tools: [...]）与顶层数组（- name: ...）两种常见 Nacos Schema 写法。
	var node yaml.Node
	if err := yaml.Unmarshal([]byte(trimmed), &node); err != nil {
		return nil, fmt.Errorf("%w: invalid mcp schemaSource YAML: %v", ErrConfigValidation, err)
	}
	if len(node.Content) == 0 {
		return nil, fmt.Errorf("%w: empty mcp schemaSource YAML", ErrConfigValidation)
	}
	if node.Content[0].Kind == yaml.SequenceNode {
		return decodeStrictYAML[[]mcpToolSchemaSpec](trimmed, "mcp schemaSource tools list", false)
	}
	wrapper, err := decodeStrictYAML[struct {
		Tools []mcpToolSchemaSpec `yaml:"tools"`
	}](trimmed, "mcp schemaSource document", false)
	return wrapper.Tools, err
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

func (r *AppRegistry) extractRecoveryWatchKeys(app storage.App, cfgRecord storage.AppConfig) []watchedConfig {
	switch cfgRecord.ConfigMode {
	case storage.ConfigModeNacos:
		ref := nacosRefSpec{
			From:      "nacos",
			Namespace: derefString(cfgRecord.NacosNamespace),
			Group:     derefString(cfgRecord.NacosGroup),
			DataID:    derefString(cfgRecord.NacosDataID),
		}
		if key, err := ref.resolveKey(r, app, "nacos"); err == nil {
			return []watchedConfig{{key: key, kind: watchKindMain}}
		}
	case storage.ConfigModeInline:
		doc, err := decodeRuntimeDocument(derefString(cfgRecord.ConfigYAML))
		if err != nil {
			return nil
		}
		var keys []watchedConfig
		for _, srv := range doc.MCPServers {
			if srv.SchemaSource != nil {
				if key, err := srv.SchemaSource.resolveKey(r, app, "schemaSource"); err == nil {
					keys = append(keys, watchedConfig{key: key, kind: watchKindSchema})
				}
			}
		}
		for _, prof := range doc.Profiles {
			if prof.SystemPromptSource != nil {
				if key, err := prof.SystemPromptSource.resolveKey(r, app, "systemPromptSource"); err == nil {
					keys = append(keys, watchedConfig{key: key, kind: watchKindPrompt})
				}
			}
		}
		return keys
	}
	return nil
}

func (r *AppRegistry) buildRuntimeFromSnapshot(ctx context.Context, app storage.App, snap storage.AppSnapshot, viewID uint64) (*builtRuntime, error) {
	pinned, err := decodeSkillManifest(snap.SkillManifest)
	if err != nil {
		return nil, fmt.Errorf("%w: decode snapshot skill_manifest: %v", ErrConfigValidation, err)
	}
	yamlCopy := snap.ResolvedYAML
	return r.buildRuntimeForConfig(ctx, app, storage.AppConfig{
		ID:         snap.ConfigID,
		AppID:      app.AppID,
		Name:       "snapshot",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: &yamlCopy,
	}, buildOptions{
		allowSkillFetch: true,
		viewID:          viewID,
		configSource:    configSourceSnapshot,
		pinnedSkills:    pinned,
	})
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
		if strings.TrimSpace(ss.From) != "nacos" {
			return runtimeDocument{}, nil, fmt.Errorf("%w: skillSources[%d].from must be \"nacos\" (got %q)", ErrConfigValidation, i, ss.From)
		}
		if err := checkNacosGroupAllowed(app, ss.Group); err != nil {
			return runtimeDocument{}, nil, err
		}
	}
	return doc, watchKeys, nil
}

func (r *AppRegistry) compileMCPServers(
	ctx context.Context,
	app storage.App,
	specs map[string]mcpServerSpec,
) (map[string]mcp.ServerConfig, map[string]bool, map[string]mcpServerSpec, []string, []watchedConfig, error) {
	names := sortedKeys(specs)
	configs := make(map[string]mcp.ServerConfig, len(names))
	optional := make(map[string]bool, len(names))
	resolved := make(map[string]mcpServerSpec, len(names))
	var watchKeys []watchedConfig

	for _, alias := range names {
		spec := specs[alias]
		if mcp.TransportType(strings.TrimSpace(spec.Transport)) != mcp.TransportHTTP {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s.transport must be \"http\" (got %q)", ErrConfigValidation, alias, spec.Transport)
		}
		if strings.TrimSpace(spec.URL) == "" {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s.url is required", ErrConfigValidation, alias)
		}
		if err := r.validateEndpointURL(spec.URL); err != nil {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s.url rejected", err, alias)
		}
		headerProvider, err := parseForwardHeaders(alias, spec.ForwardHeaders)
		if err != nil {
			return nil, nil, nil, nil, nil, err
		}
		if spec.ToolTimeout < 0 || spec.ConnectTimeout < 0 {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s timeouts must be non-negative", ErrConfigValidation, alias)
		}
		if (len(spec.Tools) > 0) == (spec.SchemaSource != nil) {
			return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s must specify exactly one of tools or schemaSource", ErrConfigValidation, alias)
		}

		toolSpecs := spec.Tools
		if spec.SchemaSource != nil {
			rawSchema, key, err := r.fetchNacosConfig(ctx, app, *spec.SchemaSource, fmt.Sprintf("mcpServers.%s.schemaSource", alias))
			if err != nil {
				return nil, nil, nil, nil, nil, err
			}
			watchKeys = append(watchKeys, watchedConfig{key: key, kind: watchKindSchema})
			toolSpecs, err = decodeMCPToolsYAML(rawSchema)
			if err != nil {
				return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s: %v", ErrConfigValidation, alias, err)
			}
			if len(toolSpecs) == 0 {
				return nil, nil, nil, nil, nil, fmt.Errorf("%w: mcpServers.%s.schemaSource defines no tools", ErrConfigValidation, alias)
			}
		}

		staticTools := make([]mcp.StaticToolSchema, 0, len(toolSpecs))
		for _, ts := range toolSpecs {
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

		cred := app.MCPConfigs[alias]
		configs[alias] = mcp.ServerConfig{
			Transport:        mcp.TransportHTTP,
			Optional:         spec.Optional,
			URL:              spec.URL,
			Headers:          maps.Clone(cred.Headers),
			BearerToken:      cred.BearerToken,
			HeaderProvider:   headerProvider,
			HTTPClient:       r.deps.HTTPClient,
			StaticTools:      staticTools,
			ConnectTimeout:   spec.ConnectTimeout,
			ToolTimeout:      clampDuration(spec.ToolTimeout, r.deps.Config.Limits.MCPToolTimeout, r.deps.Config.Limits.MaxMCPToolTimeout),
			MaxResponseBytes: r.deps.Config.Limits.MaxMCPResponseBytes,
			Reconnect:        spec.Reconnect,
		}
		optional[alias] = spec.Optional
		spec.Tools, spec.SchemaSource = toolSpecs, nil
		resolved[alias] = spec
	}
	return configs, optional, resolved, names, watchKeys, nil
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
		if _, exists := catalog.Find(string(providerID), string(modelID)); !exists {
			return nil, nil, nil, nil, fmt.Errorf("%w: profiles.%s references unknown model %s/%s", ErrConfigValidation, name, providerID, modelID)
		}
		if !r.hasProviderAPIKey(app, string(providerID)) {
			return nil, nil, nil, nil, fmt.Errorf("%w: profiles.%s missing api_key in provider_configs[%q] and platform providers[%q]", ErrConfigValidation, name, providerID, providerID)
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
	mcpConfigs, mcpOptional, resolvedMCPs, mcpNames, mcpWatch, err := r.compileMCPServers(ctx, app, doc.MCPServers)
	if err != nil {
		return nil, err
	}
	profiles, resolvedProfiles, requiredSkills, profileWatch, err := r.compileProfiles(ctx, app, catalog, doc, opts.enforceAllowedModels)
	if err != nil {
		return nil, err
	}
	watchKeys = append(append(watchKeys, mcpWatch...), profileWatch...)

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

	models, err := r.buildAppModels(catalog, app)
	if err != nil {
		cleanup(nil)
		return nil, err
	}

	mounts := slices.Clone(r.deps.PublicSkillMounts)
	if skillRes.viewDir != "" {
		mounts = append(mounts, runtime.WorkspaceMount{HostPath: skillRes.viewDir, MountPath: "/skills", ReadOnly: true})
	}
	var offloadStore session.OffloadStore
	if r.deps.Offload != nil {
		offloadStore = r.deps.Offload.ForSession(app.AppID, "")
	}

	credsCopy := cloneProviderCreds(app.ProviderConfigs)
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
		LazyWorkspace:     true,
		PromptHandler:     r.deps.PromptHandler,
		GetAPIKey: func(_ context.Context, provider ai.ProviderID) (string, error) {
			if cred, ok := credsCopy[string(provider)]; ok && strings.TrimSpace(cred.APIKey) != "" {
				return cred.APIKey, nil
			}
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

	resolvedYAMLBytes, err := yaml.Marshal(runtimeDocument{
		SkillSources: slices.Clone(doc.SkillSources),
		MCPServers:   resolvedMCPs,
		Profiles:     resolvedProfiles,
	})
	if err != nil {
		cleanup(rt)
		return nil, fmt.Errorf("registry: marshal resolved snapshot yaml: %w", err)
	}

	entry := newRuntimeEntry(rt, cfgRecord.ID, opts.configSource)
	entry.mcpOptional = mcpOptional
	entry.profileMCPs = computeProfileRequiredMCPs(profiles, mcpOptional)
	entry.skillViewDir = skillRes.viewDir
	entry.skillCacheDirs = skillRes.cacheDirs
	entry.skillRefs = skillRes.refs

	agentNames, toolNames := collectRuntimeSummary(rt)
	return &builtRuntime{
		entry:         entry,
		resolvedYAML:  string(resolvedYAMLBytes),
		skillManifest: encodeSkillManifest(skillRes.refs),
		watchKeys:     watchKeys,
		agents:        agentNames,
		tools:         toolNames,
	}, nil
}

func (r *AppRegistry) buildAppModels(catalog *config.ModelCatalog, app storage.App) (*ai.Models, error) {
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
		// 平台托管网关统一提供协议与默认地址；业务 provider_configs.base_url 优先级最高。
		if pc, ok := r.deps.Config.Providers[def.Provider]; ok {
			def.API = pc.API
			def.BaseURL = pc.BaseURL
		}
		if cred, ok := app.ProviderConfigs[def.Provider]; ok && strings.TrimSpace(cred.BaseURL) != "" {
			def.BaseURL = strings.TrimSpace(cred.BaseURL)
		}
		aiModel := convertModelDef(def)
		if err := models.Register(aiModel); err != nil {
			return nil, fmt.Errorf("registry: register model %s/%s: %w", def.Provider, def.ID, err)
		}
	}
	return models, nil
}

func (r *AppRegistry) hasProviderAPIKey(app storage.App, provider string) bool {
	if cred, ok := app.ProviderConfigs[provider]; ok && strings.TrimSpace(cred.APIKey) != "" {
		return true
	}
	pc, ok := r.deps.Config.Providers[provider]
	return ok && strings.TrimSpace(pc.APIKey) != ""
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
