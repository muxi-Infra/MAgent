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

// yamlJSONRaw 支持 YAML 原生结构与 JSON RawMessage 之间的无损互转（供 MCP inputSchema 与快照序列化共用）。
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
	if err := json.Unmarshal(j, &out); err != nil {
		return nil, err
	}
	return out, nil
}

type nacosRefSpec struct {
	From      string `yaml:"from"`
	Namespace string `yaml:"namespace,omitempty"`
	Group     string `yaml:"group,omitempty"`
	DataID    string `yaml:"dataId,omitempty"`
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
	out := &session.RetryPolicy{}
	if r.MaxTransportRetries != nil {
		v := *r.MaxTransportRetries
		out.MaxTransportRetries = &v
	}
	if r.MaxRunRetries != nil {
		v := *r.MaxRunRetries
		out.MaxRunRetries = &v
	}
	return out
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

// ListConfigs 分页查询业务线配置历史版本。
func (r *AppRegistry) ListConfigs(ctx context.Context, appID string, page, pageSize int) ([]storage.AppConfigSummary, *int64, int, error) {
	if r.deps.Store == nil {
		return nil, nil, 0, ErrNotImplemented
	}
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return nil, nil, 0, fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
	}
	if page == 0 {
		page = 1
	}
	if pageSize == 0 {
		pageSize = 20
	}
	if page < 1 || pageSize < 1 || pageSize > 100 {
		return nil, nil, 0, fmt.Errorf("%w: invalid pagination page=%d page_size=%d", ErrInvalidArgument, page, pageSize)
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
	var activeID *int64
	if app.ActiveConfigID != nil {
		v := *app.ActiveConfigID
		activeID = &v
	}
	return items, activeID, total, nil
}

// CreateConfig 预检并创建新配置版本，可选立即激活。
// activate=true 时在写库前先完成全部静态预检与 optional: false MCP 探针，避免失败留下孤儿配置记录。
func (r *AppRegistry) CreateConfig(ctx context.Context, appID string, in CreateConfigInput) (ConfigCreateResult, error) {
	if r.deps.Store == nil {
		return ConfigCreateResult{}, ErrNotImplemented
	}
	appID = strings.TrimSpace(appID)
	name := strings.TrimSpace(in.Name)
	if appID == "" || name == "" {
		return ConfigCreateResult{}, fmt.Errorf("%w: app_id and name are required", ErrInvalidArgument)
	}

	app, err := r.deps.Store.GetApp(ctx, appID)
	if err != nil {
		return ConfigCreateResult{}, mapStorageError(err)
	}
	if app.Status == storage.AppStatusDisabled {
		return ConfigCreateResult{}, fmt.Errorf("%w: app %q is disabled", ErrForbidden, appID)
	}

	cfgRecord, err := buildAppConfigRecord(appID, name, in, r.now().UTC())
	if err != nil {
		return ConfigCreateResult{}, err
	}

	slot := r.getOrCreateSlot(appID)

	// 锁外完成静态预检、Skill 按需拉取与（activate=true 时的）必填 MCP 连通性探针。
	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		enforceAllowedModels: true,
		probeRequiredMCPs:    in.Activate,
		allowSkillFetch:      true,
		forceSkillRefresh:    false,
		viewID:               slot.nextViewID(),
		configSource:         configSourceLive,
	})
	if err != nil {
		return ConfigCreateResult{}, err
	}

	if !in.Activate {
		agents := slices.Clone(built.agents)
		toolNames := slices.Clone(built.tools)
		r.discardBuiltRuntime(built)

		summary, err := r.deps.Store.CreateConfig(ctx, cfgRecord)
		if err != nil {
			return ConfigCreateResult{}, mapStorageError(err)
		}
		var activeID *int64
		if app.ActiveConfigID != nil {
			v := *app.ActiveConfigID
			activeID = &v
		}
		return ConfigCreateResult{
			ID:             summary.ID,
			Name:           summary.Name,
			ConfigMode:     summary.ConfigMode,
			Activated:      false,
			ActiveConfigID: activeID,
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
	curApp, err := r.deps.Store.GetApp(ctx, appID)
	if err != nil {
		r.discardBuiltRuntime(built)
		return ConfigCreateResult{}, mapStorageError(err)
	}
	if curApp.Status != storage.AppStatusActive {
		r.discardBuiltRuntime(built)
		return ConfigCreateResult{}, fmt.Errorf("%w: app %q is disabled", ErrForbidden, appID)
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
	if r.deps.Store == nil {
		return ActivateConfigResult{}, ErrNotImplemented
	}
	appID = strings.TrimSpace(appID)
	if appID == "" || configID <= 0 {
		return ActivateConfigResult{}, fmt.Errorf("%w: app_id and positive config_id are required", ErrInvalidArgument)
	}

	app, err := r.deps.Store.GetApp(ctx, appID)
	if err != nil {
		return ActivateConfigResult{}, mapStorageError(err)
	}
	if app.Status == storage.AppStatusDisabled {
		return ActivateConfigResult{}, fmt.Errorf("%w: app %q is disabled", ErrForbidden, appID)
	}
	cfgRecord, err := r.deps.Store.GetConfig(ctx, appID, configID)
	if err != nil {
		return ActivateConfigResult{}, mapStorageError(err)
	}

	slot := r.getOrCreateSlot(appID)
	forceRefresh := app.ActiveConfigID != nil && *app.ActiveConfigID == configID

	// 锁外完成新 Runtime 编译与全部 optional: false MCP 探针，失败保留旧 Runtime 并记录最近错误。
	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		enforceAllowedModels: true,
		probeRequiredMCPs:    true,
		allowSkillFetch:      true,
		forceSkillRefresh:    forceRefresh,
		viewID:               slot.nextViewID(),
		configSource:         configSourceLive,
	})
	if err != nil {
		slot.setLastReloadError(err.Error())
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
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return ValidateConfigResult{}, fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
	}
	hasID := in.ConfigID != nil
	hasYAML := strings.TrimSpace(in.ConfigYAML) != ""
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
		cfgRecord = storage.AppConfig{
			AppID:      appID,
			Name:       "dry-run",
			ConfigMode: storage.ConfigModeInline,
			ConfigYAML: &yamlCopy,
		}
	}

	slot := r.getOrCreateSlot(appID)
	built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		enforceAllowedModels: true,
		probeRequiredMCPs:    true,
		allowSkillFetch:      true,
		forceSkillRefresh:    false,
		viewID:               slot.nextViewID(),
		configSource:         configSourceLive,
	})
	if err != nil {
		return ValidateConfigResult{
			Valid:  false,
			Agents: []string{},
			Tools:  []string{},
			Errors: []string{err.Error()},
		}, nil
	}

	agents := slices.Clone(built.agents)
	toolNames := slices.Clone(built.tools)
	r.discardBuiltRuntime(built)
	return ValidateConfigResult{
		Valid:  true,
		Agents: agents,
		Tools:  toolNames,
		Errors: []string{},
	}, nil
}

func buildAppConfigRecord(appID, name string, in CreateConfigInput, now time.Time) (storage.AppConfig, error) {
	rec := storage.AppConfig{
		AppID:      appID,
		Name:       name,
		ConfigMode: in.ConfigMode,
		CreatedAt:  now,
	}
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
		group := strings.TrimSpace(in.NacosGroup)
		dataID := strings.TrimSpace(in.NacosDataID)
		if group == "" || dataID == "" {
			return storage.AppConfig{}, fmt.Errorf("%w: nacos_group and nacos_data_id are required for nacos mode", ErrInvalidArgument)
		}
		ns := strings.TrimSpace(in.NacosNamespace)
		if ns != "" {
			rec.NacosNamespace = &ns
		}
		rec.NacosGroup = &group
		rec.NacosDataID = &dataID
	default:
		return storage.AppConfig{}, fmt.Errorf("%w: unsupported config_mode %q", ErrInvalidArgument, in.ConfigMode)
	}
	return rec, nil
}

func (r *AppRegistry) resolveNamespace(raw string) string {
	ns := strings.TrimSpace(raw)
	if ns != "" {
		return ns
	}
	return strings.TrimSpace(r.deps.Config.Nacos.Namespace)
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

func decodeRuntimeDocument(raw string) (runtimeDocument, error) {
	if strings.TrimSpace(raw) == "" {
		return runtimeDocument{}, fmt.Errorf("%w: runtime YAML is empty", ErrConfigValidation)
	}
	var doc runtimeDocument
	dec := yaml.NewDecoder(strings.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&doc); err != nil {
		return runtimeDocument{}, fmt.Errorf("%w: invalid runtime YAML: %v", ErrConfigValidation, err)
	}
	var trailing yaml.Node
	if err := dec.Decode(&trailing); err != io.EOF {
		return runtimeDocument{}, fmt.Errorf("%w: runtime YAML must contain a single document", ErrConfigValidation)
	}
	return doc, nil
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
	root := node.Content[0]
	if root.Kind == yaml.SequenceNode {
		var list []mcpToolSchemaSpec
		dec := yaml.NewDecoder(strings.NewReader(trimmed))
		dec.KnownFields(true)
		if err := dec.Decode(&list); err != nil {
			return nil, fmt.Errorf("%w: invalid mcp schemaSource tools list: %v", ErrConfigValidation, err)
		}
		return list, nil
	}
	var wrapper struct {
		Tools []mcpToolSchemaSpec `yaml:"tools"`
	}
	dec := yaml.NewDecoder(strings.NewReader(trimmed))
	dec.KnownFields(true)
	if err := dec.Decode(&wrapper); err != nil {
		return nil, fmt.Errorf("%w: invalid mcp schemaSource document: %v", ErrConfigValidation, err)
	}
	return wrapper.Tools, nil
}

func (r *AppRegistry) fetchNacosConfig(ctx context.Context, app storage.App, ref nacosRefSpec, field string) (string, listenKey, error) {
	if strings.TrimSpace(ref.From) != "nacos" {
		return "", listenKey{}, fmt.Errorf("%w: %s.from must be \"nacos\" (got %q)", ErrConfigValidation, field, ref.From)
	}
	if err := checkNacosGroupAllowed(app, ref.Group); err != nil {
		return "", listenKey{}, err
	}
	dataID := strings.TrimSpace(ref.DataID)
	if dataID == "" {
		return "", listenKey{}, fmt.Errorf("%w: %s.dataId is required", ErrConfigValidation, field)
	}
	if r.deps.ConfigClient == nil {
		return "", listenKey{}, fmt.Errorf("%w: nacos config client is not configured", ErrConfigValidation)
	}
	ns := r.resolveNamespace(ref.Namespace)
	group := strings.TrimSpace(ref.Group)
	content, err := r.deps.ConfigClient.GetConfig(ctx, ns, group, dataID)
	if err != nil {
		return "", listenKey{}, fmt.Errorf("%w: fetch %s (%s/%s/%s): %v", ErrConfigValidation, field, ns, group, dataID, err)
	}
	return content, listenKey{Namespace: ns, Group: group, DataID: dataID}, nil
}

func (r *AppRegistry) extractRecoveryWatchKeys(app storage.App, cfgRecord storage.AppConfig) []watchedConfig {
	switch cfgRecord.ConfigMode {
	case storage.ConfigModeNacos:
		group := strings.TrimSpace(derefString(cfgRecord.NacosGroup))
		dataID := strings.TrimSpace(derefString(cfgRecord.NacosDataID))
		if group == "" || dataID == "" || checkNacosGroupAllowed(app, group) != nil {
			return nil
		}
		return []watchedConfig{{
			key:  listenKey{Namespace: r.resolveNamespace(derefString(cfgRecord.NacosNamespace)), Group: group, DataID: dataID},
			kind: watchKindMain,
		}}
	case storage.ConfigModeInline:
		if cfgRecord.ConfigYAML == nil {
			return nil
		}
		doc, err := decodeRuntimeDocument(*cfgRecord.ConfigYAML)
		if err != nil {
			return nil
		}
		var keys []watchedConfig
		for _, srv := range doc.MCPServers {
			if srv.SchemaSource != nil && strings.TrimSpace(srv.SchemaSource.From) == "nacos" &&
				checkNacosGroupAllowed(app, srv.SchemaSource.Group) == nil && strings.TrimSpace(srv.SchemaSource.DataID) != "" {
				keys = append(keys, watchedConfig{
					key: listenKey{
						Namespace: r.resolveNamespace(srv.SchemaSource.Namespace),
						Group:     strings.TrimSpace(srv.SchemaSource.Group),
						DataID:    strings.TrimSpace(srv.SchemaSource.DataID),
					},
					kind: watchKindSchema,
				})
			}
		}
		for _, prof := range doc.Profiles {
			if prof.SystemPromptSource != nil && strings.TrimSpace(prof.SystemPromptSource.From) == "nacos" &&
				checkNacosGroupAllowed(app, prof.SystemPromptSource.Group) == nil && strings.TrimSpace(prof.SystemPromptSource.DataID) != "" {
				keys = append(keys, watchedConfig{
					key: listenKey{
						Namespace: r.resolveNamespace(prof.SystemPromptSource.Namespace),
						Group:     strings.TrimSpace(prof.SystemPromptSource.Group),
						DataID:    strings.TrimSpace(prof.SystemPromptSource.DataID),
					},
					kind: watchKindPrompt,
				})
			}
		}
		return keys
	default:
		return nil
	}
}

func (r *AppRegistry) buildRuntimeFromSnapshot(ctx context.Context, app storage.App, snap storage.AppSnapshot, viewID uint64) (*builtRuntime, error) {
	pinned, err := decodeSkillManifest(snap.SkillManifest)
	if err != nil {
		return nil, fmt.Errorf("%w: decode snapshot skill_manifest: %v", ErrConfigValidation, err)
	}
	yamlCopy := snap.ResolvedYAML
	cfgRecord := storage.AppConfig{
		ID:         snap.ConfigID,
		AppID:      app.AppID,
		Name:       "snapshot",
		ConfigMode: storage.ConfigModeInline,
		ConfigYAML: &yamlCopy,
	}
	return r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
		enforceAllowedModels: false,
		probeRequiredMCPs:    false,
		allowSkillFetch:      true,
		forceSkillRefresh:    false,
		viewID:               viewID,
		configSource:         configSourceSnapshot,
		pinnedSkills:         pinned,
	})
}

func (r *AppRegistry) buildRuntimeForConfig(ctx context.Context, app storage.App, cfgRecord storage.AppConfig, opts buildOptions) (*builtRuntime, error) {
	catalog, err := r.ensureCatalog()
	if err != nil {
		return nil, err
	}

	var (
		rawYAML   string
		watchKeys []watchedConfig
	)
	switch cfgRecord.ConfigMode {
	case storage.ConfigModeInline:
		if cfgRecord.ConfigYAML == nil || strings.TrimSpace(*cfgRecord.ConfigYAML) == "" {
			return nil, fmt.Errorf("%w: inline config_yaml is empty", ErrConfigValidation)
		}
		rawYAML = *cfgRecord.ConfigYAML
	case storage.ConfigModeNacos:
		group := derefString(cfgRecord.NacosGroup)
		if err := checkNacosGroupAllowed(app, group); err != nil {
			return nil, err
		}
		dataID := derefString(cfgRecord.NacosDataID)
		if strings.TrimSpace(dataID) == "" {
			return nil, fmt.Errorf("%w: nacos_data_id is required", ErrConfigValidation)
		}
		if r.deps.ConfigClient == nil {
			return nil, fmt.Errorf("%w: nacos config client is not configured", ErrConfigValidation)
		}
		ns := r.resolveNamespace(derefString(cfgRecord.NacosNamespace))
		content, fetchErr := r.deps.ConfigClient.GetConfig(ctx, ns, group, dataID)
		if fetchErr != nil {
			return nil, fmt.Errorf("%w: fetch nacos config (%s/%s/%s): %v", ErrConfigValidation, ns, group, dataID, fetchErr)
		}
		rawYAML = content
		watchKeys = append(watchKeys, watchedConfig{
			key:  listenKey{Namespace: ns, Group: group, DataID: dataID},
			kind: watchKindMain,
		})
	default:
		return nil, fmt.Errorf("%w: unsupported config_mode %q", ErrConfigValidation, cfgRecord.ConfigMode)
	}

	doc, err := decodeRuntimeDocument(rawYAML)
	if err != nil {
		return nil, err
	}
	if len(doc.Profiles) == 0 {
		return nil, fmt.Errorf("%w: at least one profile is required", ErrConfigValidation)
	}

	// 1. 校验 skillSources 白名单（仅允许 from: nacos 且 group 命中 allowed_nacos_groups）。
	for i, ss := range doc.SkillSources {
		if strings.TrimSpace(ss.From) != "nacos" {
			return nil, fmt.Errorf("%w: skillSources[%d].from must be \"nacos\" (got %q)", ErrConfigValidation, i, ss.From)
		}
		if err := checkNacosGroupAllowed(app, ss.Group); err != nil {
			return nil, err
		}
	}

	// 2. 解析并组装 MCP Servers（展开 schemaSource，校验 SSRF、forwardHeaders、超时与响应硬限）。
	resolvedDoc := runtimeDocument{
		SkillSources: slices.Clone(doc.SkillSources),
		MCPServers:   make(map[string]mcpServerSpec, len(doc.MCPServers)),
		Profiles:     make(map[string]profileSpec, len(doc.Profiles)),
	}
	mcpConfigs := make(map[string]mcp.ServerConfig, len(doc.MCPServers))
	mcpOptional := make(map[string]bool, len(doc.MCPServers))
	mcpNames := make([]string, 0, len(doc.MCPServers))
	for name := range doc.MCPServers {
		mcpNames = append(mcpNames, name)
	}
	slices.Sort(mcpNames)

	for _, alias := range mcpNames {
		spec := doc.MCPServers[alias]
		if mcp.TransportType(strings.TrimSpace(spec.Transport)) != mcp.TransportHTTP {
			return nil, fmt.Errorf("%w: mcpServers.%s.transport must be \"http\" (got %q)", ErrConfigValidation, alias, spec.Transport)
		}
		if strings.TrimSpace(spec.URL) == "" {
			return nil, fmt.Errorf("%w: mcpServers.%s.url is required", ErrConfigValidation, alias)
		}
		if err := r.validateEndpointURL(spec.URL); err != nil {
			return nil, fmt.Errorf("%w: mcpServers.%s.url rejected", err, alias)
		}
		if err := validateForwardHeaders(alias, spec.ForwardHeaders); err != nil {
			return nil, err
		}
		if spec.ToolTimeout < 0 || spec.ConnectTimeout < 0 {
			return nil, fmt.Errorf("%w: mcpServers.%s timeouts must be non-negative", ErrConfigValidation, alias)
		}

		hasInlineTools := len(spec.Tools) > 0
		hasSchemaSource := spec.SchemaSource != nil
		if hasInlineTools == hasSchemaSource {
			return nil, fmt.Errorf("%w: mcpServers.%s must specify exactly one of tools or schemaSource", ErrConfigValidation, alias)
		}

		toolSpecs := spec.Tools
		if hasSchemaSource {
			rawSchema, key, fetchErr := r.fetchNacosConfig(ctx, app, *spec.SchemaSource, fmt.Sprintf("mcpServers.%s.schemaSource", alias))
			if fetchErr != nil {
				return nil, fetchErr
			}
			watchKeys = append(watchKeys, watchedConfig{key: key, kind: watchKindSchema})
			toolSpecs, err = decodeMCPToolsYAML(rawSchema)
			if err != nil {
				return nil, fmt.Errorf("%w: mcpServers.%s: %v", ErrConfigValidation, alias, err)
			}
			if len(toolSpecs) == 0 {
				return nil, fmt.Errorf("%w: mcpServers.%s.schemaSource defines no tools", ErrConfigValidation, alias)
			}
		}

		staticTools := make([]mcp.StaticToolSchema, 0, len(toolSpecs))
		for _, ts := range toolSpecs {
			if strings.TrimSpace(ts.Name) == "" {
				return nil, fmt.Errorf("%w: mcpServers.%s contains tool with empty name", ErrConfigValidation, alias)
			}
			if len(ts.InputSchema) > 0 && !json.Valid(ts.InputSchema) {
				return nil, fmt.Errorf("%w: mcpServers.%s tool %q has invalid inputSchema", ErrConfigValidation, alias, ts.Name)
			}
			staticTools = append(staticTools, mcp.StaticToolSchema{
				Name:        strings.TrimSpace(ts.Name),
				Description: ts.Description,
				InputSchema: json.RawMessage(ts.InputSchema),
			})
		}

		toolTimeout := clampDuration(spec.ToolTimeout, r.deps.Config.Limits.MCPToolTimeout, r.deps.Config.Limits.MaxMCPToolTimeout)
		cred := app.MCPConfigs[alias]
		mcpConfigs[alias] = mcp.ServerConfig{
			Transport:        mcp.TransportHTTP,
			Optional:         spec.Optional,
			URL:              spec.URL,
			Headers:          maps.Clone(cred.Headers),
			BearerToken:      cred.BearerToken,
			HeaderProvider:   buildMCPHeaderProvider(spec.ForwardHeaders),
			HTTPClient:       r.deps.HTTPClient,
			StaticTools:      staticTools,
			ConnectTimeout:   spec.ConnectTimeout,
			ToolTimeout:      toolTimeout,
			MaxResponseBytes: r.deps.Config.Limits.MaxMCPResponseBytes,
			Reconnect:        spec.Reconnect,
		}
		mcpOptional[alias] = spec.Optional

		// 快照展开：将 schemaSource 内联为 tools，确保快照零外部 Nacos 依赖。
		resolvedSpec := spec
		resolvedSpec.Tools = toolSpecs
		resolvedSpec.SchemaSource = nil
		resolvedDoc.MCPServers[alias] = resolvedSpec
	}

	// 3. 解析并校验 Profiles（展开 systemPromptSource、回退默认模型、钳制全局硬限、校验模型与凭据）。
	profileNames := make([]string, 0, len(doc.Profiles))
	for name := range doc.Profiles {
		profileNames = append(profileNames, name)
	}
	slices.Sort(profileNames)

	profiles := make([]runtime.AgentProfile, 0, len(profileNames))
	requiredSkillNames := make(map[string]struct{})
	for _, ss := range doc.SkillSources {
		for _, sk := range ss.Skills {
			if trimmed := strings.TrimSpace(sk); trimmed != "" {
				requiredSkillNames[trimmed] = struct{}{}
			}
		}
	}

	for _, name := range profileNames {
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("%w: profile name must not be empty", ErrConfigValidation)
		}
		spec := doc.Profiles[name]
		if strings.TrimSpace(spec.SystemPrompt) != "" && spec.SystemPromptSource != nil {
			return nil, fmt.Errorf("%w: profiles.%s cannot set both systemPrompt and systemPromptSource", ErrConfigValidation, name)
		}
		prompt := spec.SystemPrompt
		if spec.SystemPromptSource != nil {
			fetchedPrompt, key, fetchErr := r.fetchNacosConfig(ctx, app, *spec.SystemPromptSource, fmt.Sprintf("profiles.%s.systemPromptSource", name))
			if fetchErr != nil {
				return nil, fetchErr
			}
			watchKeys = append(watchKeys, watchedConfig{key: key, kind: watchKindPrompt})
			prompt = fetchedPrompt
		}

		providerID := spec.Provider
		modelID := spec.Model
		if providerID == "" {
			providerID = ai.ProviderID(strings.TrimSpace(r.deps.Config.DefaultProvider))
		}
		if modelID == "" {
			modelID = ai.ModelID(strings.TrimSpace(r.deps.Config.DefaultModel))
		}
		if providerID == "" || modelID == "" {
			return nil, fmt.Errorf("%w: profiles.%s provider and model are required", ErrConfigValidation, name)
		}
		if _, exists := catalog.Find(string(providerID), string(modelID)); !exists {
			return nil, fmt.Errorf("%w: profiles.%s references unknown model %s/%s", ErrConfigValidation, name, providerID, modelID)
		}
		if cred, ok := app.ProviderConfigs[string(providerID)]; !ok || strings.TrimSpace(cred.APIKey) == "" {
			return nil, fmt.Errorf("%w: profiles.%s missing api_key in provider_configs[%q]", ErrConfigValidation, name, providerID)
		}
		if opts.enforceAllowedModels && len(app.AllowedModels) > 0 {
			fullModel := fmt.Sprintf("%s/%s", providerID, modelID)
			if !slices.Contains(app.AllowedModels, fullModel) {
				return nil, fmt.Errorf("%w: profiles.%s model %q is not in allowed_models", ErrForbidden, name, fullModel)
			}
		}

		if spec.MaxTurns < 0 || spec.MaxToolCalls < 0 || spec.ToolTimeout < 0 {
			return nil, fmt.Errorf("%w: profiles.%s maxTurns, maxToolCalls and toolTimeout must be non-negative", ErrConfigValidation, name)
		}
		maxTurns := clampIntLimit(spec.MaxTurns, r.deps.Config.Limits.MaxTurns)
		maxToolCalls := clampIntLimit(spec.MaxToolCalls, r.deps.Config.Limits.MaxToolCalls)

		for _, sk := range spec.Skills {
			if trimmed := strings.TrimSpace(sk); trimmed != "" {
				requiredSkillNames[trimmed] = struct{}{}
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
			MaxTurns:             maxTurns,
			MaxToolCalls:         maxToolCalls,
			MaxRepeatedToolCalls: spec.MaxRepeatedToolCalls,
			ToolTimeout:          spec.ToolTimeout,
			SystemPrompt:         prompt,
		})

		resolvedProfile := spec
		resolvedProfile.SystemPrompt = prompt
		resolvedProfile.SystemPromptSource = nil
		resolvedDoc.Profiles[name] = resolvedProfile
	}

	// 4. 解析私有 Skill、构建去重只读硬链接视图并与公共 Skill 合并（严格拦截重名）。
	skillRes, err := r.prepareAppSkills(ctx, app.AppID, opts.viewID, doc.SkillSources, requiredSkillNames, opts)
	if err != nil {
		return nil, err
	}
	cleanupSkillView := func() {
		if skillRes.viewDir != "" {
			_ = removeReadOnlyPath(skillRes.viewDir)
		}
		if len(skillRes.cacheDirs) > 0 {
			r.skillCache.releaseCacheDirs(skillRes.cacheDirs)
		}
	}

	// 5. 构建该 app 独立 *ai.Models（不按 allowed_models 裁剪目录）。
	models, err := r.buildAppModels(catalog, app)
	if err != nil {
		cleanupSkillView()
		return nil, err
	}

	// 6. 装配 WorkspaceMounts（公共只读挂载 + 私有硬链接只读视图 /skills）与 OffloadStore（fail-closed 哨兵）。
	var mounts []runtime.WorkspaceMount
	if len(r.deps.PublicSkillMounts) > 0 {
		mounts = append(mounts, r.deps.PublicSkillMounts...)
	}
	if skillRes.viewDir != "" {
		mounts = append(mounts, runtime.WorkspaceMount{
			HostPath:  skillRes.viewDir,
			MountPath: "/skills",
			ReadOnly:  true,
		})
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
			cred, ok := credsCopy[string(provider)]
			if !ok || strings.TrimSpace(cred.APIKey) == "" {
				return "", fmt.Errorf("registry: missing api_key for provider %q", provider)
			}
			return cred.APIKey, nil
		},
		MCPServers: mcpConfigs,
	})
	if err != nil {
		cleanupSkillView()
		return nil, fmt.Errorf("%w: %v", ErrConfigValidation, err)
	}

	// 7. 若要求激活/干跑级探针，则并行探测全部 MCP；任一 optional: false 失败立即回滚并返回 422。
	if opts.probeRequiredMCPs && len(mcpConfigs) > 0 {
		results := rt.ProbeMCPServers(ctx)
		var failed []string
		for _, alias := range mcpNames {
			if mcpOptional[alias] {
				continue
			}
			if probeErr := results[alias]; probeErr != nil {
				failed = append(failed, fmt.Sprintf("mcp server %q probe failed: %v", alias, probeErr))
			}
		}
		if len(failed) > 0 {
			_ = rt.Close(context.Background())
			cleanupSkillView()
			return nil, fmt.Errorf("%w: %s", ErrConfigValidation, strings.Join(failed, "; "))
		}
	}

	resolvedYAMLBytes, err := yaml.Marshal(resolvedDoc)
	if err != nil {
		_ = rt.Close(context.Background())
		cleanupSkillView()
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
	providerIDs := make([]string, 0)
	seen := make(map[string]struct{})
	for _, m := range catalog.Models {
		if _, ok := seen[m.Provider]; !ok {
			seen[m.Provider] = struct{}{}
			providerIDs = append(providerIDs, m.Provider)
		}
	}
	slices.Sort(providerIDs)

	var providerOpts []providers.Option
	if r.deps.HTTPClient != nil {
		providerOpts = append(providerOpts, providers.WithHTTPClient(r.deps.HTTPClient))
	}
	providerList := make([]ai.Provider, 0, len(providerIDs))
	for _, pid := range providerIDs {
		providerList = append(providerList, providers.New(ai.ProviderID(pid), providerOpts...))
	}

	models := ai.NewModels(ai.ModelsOptions{Providers: providerList})
	for _, def := range catalog.Models {
		aiModel := convertModelDef(def)
		if cred, ok := app.ProviderConfigs[def.Provider]; ok && strings.TrimSpace(cred.BaseURL) != "" {
			aiModel.BaseURL = strings.TrimSpace(cred.BaseURL)
		}
		if err := models.Register(aiModel); err != nil {
			return nil, fmt.Errorf("registry: register model %s/%s: %w", def.Provider, def.ID, err)
		}
	}
	return models, nil
}

func convertModelDef(def config.ModelDefinition) *ai.Model {
	input := make([]ai.Modality, 0, len(def.Input))
	for _, m := range def.Input {
		input = append(input, ai.Modality(m))
	}
	tiers := make([]ai.ModelCostTier, 0, len(def.Cost.Tiers))
	for _, t := range def.Cost.Tiers {
		tiers = append(tiers, ai.ModelCostTier{
			InputTokensAbove: t.InputTokensAbove,
			Input:            t.Input,
			Output:           t.Output,
			CacheRead:        t.CacheRead,
			CacheWrite:       t.CacheWrite,
		})
	}
	var thinkingMap map[ai.ThinkingLevel]*string
	if len(def.ThinkingLevelMap) > 0 {
		thinkingMap = make(map[ai.ThinkingLevel]*string, len(def.ThinkingLevelMap))
		for k, v := range def.ThinkingLevelMap {
			if v != nil {
				cp := *v
				thinkingMap[ai.ThinkingLevel(k)] = &cp
			} else {
				thinkingMap[ai.ThinkingLevel(k)] = nil
			}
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
		PromptCache: ai.ModelPromptCache{
			Short: def.PromptCache.Short,
			Long:  def.PromptCache.Long,
		},
		SamplingParams: sampling,
	}
}

func validateForwardHeaders(alias string, headers []string) error {
	for _, raw := range headers {
		h := strings.TrimSpace(raw)
		if h == "" {
			return fmt.Errorf("%w: mcpServers.%s.forwardHeaders contains empty header", ErrConfigValidation, alias)
		}
		switch strings.ToLower(h) {
		case "x-user-id", "x-trace-id":
		default:
			return fmt.Errorf("%w: mcpServers.%s.forwardHeaders only allows X-User-Id and X-Trace-Id (got %q)", ErrConfigValidation, alias, h)
		}
	}
	return nil
}

func buildMCPHeaderProvider(forwardHeaders []string) mcp.HeaderProvider {
	var fwdUser, fwdTrace bool
	for _, raw := range forwardHeaders {
		switch strings.ToLower(strings.TrimSpace(raw)) {
		case "x-user-id":
			fwdUser = true
		case "x-trace-id":
			fwdTrace = true
		}
	}
	if !fwdUser && !fwdTrace {
		return nil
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
	}
}

func clampDuration(val, defaultVal, maxVal time.Duration) time.Duration {
	if val <= 0 {
		val = defaultVal
	}
	if maxVal > 0 && val > maxVal {
		val = maxVal
	}
	return val
}

func clampIntLimit(val, maxVal int) int {
	if maxVal <= 0 {
		return val
	}
	if val <= 0 || val > maxVal {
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
		var req []string
		for _, entry := range p.Tools {
			var server string
			if s, ok := strings.CutSuffix(entry, "__*"); ok {
				server = s
			} else if s, _, ok := strings.Cut(entry, "__"); ok {
				server = s
			}
			if server == "" {
				continue
			}
			if canonical, isReq := requiredByAlias[server]; isReq {
				if _, dup := seen[canonical]; !dup {
					seen[canonical] = struct{}{}
					req = append(req, canonical)
				}
			}
		}
		slices.Sort(req)
		out[p.Name] = req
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
		if _, dup := seen[info.Declaration.Name]; dup {
			continue
		}
		seen[info.Declaration.Name] = struct{}{}
		toolNames = append(toolNames, info.Declaration.Name)
	}
	return agents, toolNames
}
