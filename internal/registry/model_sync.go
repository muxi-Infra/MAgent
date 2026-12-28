package registry

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

const (
	modelSyncTimeout       = 10 * time.Second
	maxModelsResponseBytes = 4 << 20
	defaultModelInputMode  = "text"
)

// ProviderModelSyncStats 描述单个平台托管网关本次 /v1/models 同步的匹配结果。
type ProviderModelSyncStats struct {
	Synced          int `json:"synced"`
	MatchedCatalog  int `json:"matched_catalog"`
	FallbackDefault int `json:"fallback_default"`
}

// ModelSyncResult 描述 POST /admin/v1/models/sync 的响应结构。
type ModelSyncResult struct {
	Providers map[string]ProviderModelSyncStats `json:"providers"`
	SyncedAt  time.Time                         `json:"synced_at"`
}

// effectiveCatalog 合并 models.yaml 静态定义与平台网关最近一次成功同步的模型目录。
// 托管且开启 syncModels 的 provider 同步成功后以网关列表为准，失败或未同步时回退 models.yaml。
func (r *AppRegistry) effectiveCatalog() (*config.ModelCatalog, error) {
	base, err := r.ensureCatalog()
	if err != nil {
		return nil, err
	}
	r.catalogMu.RLock()
	synced := make(map[string][]config.ModelDefinition, len(r.syncedModels))
	for provider, models := range r.syncedModels {
		synced[provider] = slices.Clone(models)
	}
	r.catalogMu.RUnlock()

	out := &config.ModelCatalog{}
	for _, def := range base.Models {
		if pc, ok := r.deps.Config.Providers[def.Provider]; ok && pc.SyncModels {
			if _, hasSynced := synced[def.Provider]; hasSynced {
				continue
			}
		}
		out.Models = append(out.Models, def)
	}
	for _, provider := range sortedKeys(synced) {
		out.Models = append(out.Models, synced[provider]...)
	}
	return out, nil
}

// SyncModels 手动拉取所有 syncModels 平台网关的 /v1/models；任一网关失败则保持现有目录不变。
func (r *AppRegistry) SyncModels(ctx context.Context) (ModelSyncResult, error) {
	r.syncMu.Lock()
	defer r.syncMu.Unlock()

	base, err := r.ensureCatalog()
	if err != nil {
		return ModelSyncResult{}, err
	}
	providers := r.syncManagedProviders()
	next := make(map[string][]config.ModelDefinition, len(providers))
	result := ModelSyncResult{Providers: make(map[string]ProviderModelSyncStats, len(providers))}
	for _, name := range providers {
		pc := r.deps.Config.Providers[name]
		ids, err := r.fetchProviderModels(ctx, name, pc)
		if err != nil {
			return ModelSyncResult{}, fmt.Errorf("%w: provider %q: %v", ErrModelSyncFailed, name, err)
		}
		defs, stats := buildSyncedModelDefs(base, name, pc, ids)
		next[name] = defs
		result.Providers[name] = stats
	}

	syncedAt := r.now().UTC()
	r.catalogMu.Lock()
	r.syncedModels = next
	r.catalogMu.Unlock()
	result.SyncedAt = syncedAt

	affected := make(map[string]struct{}, len(providers))
	for _, name := range providers {
		affected[name] = struct{}{}
	}
	r.refreshRuntimesForProviders(ctx, affected)
	return result, nil
}

// coldSyncModels 在冷启动时并行不可行，逐网关尽力同步；单个失败仅降级该网关，不阻塞进程启动。
func (r *AppRegistry) coldSyncModels(ctx context.Context) {
	r.syncMu.Lock()
	defer r.syncMu.Unlock()

	base, err := r.ensureCatalog()
	if err != nil {
		return
	}
	providers := r.syncManagedProviders()
	if len(providers) == 0 {
		return
	}
	next := make(map[string][]config.ModelDefinition, len(providers))
	for _, name := range providers {
		pc := r.deps.Config.Providers[name]
		ids, err := r.fetchProviderModels(ctx, name, pc)
		if err != nil {
			slog.WarnContext(ctx, "registry: cold start model sync failed, falling back to models.yaml / cached catalog",
				"provider", name, "error", err)
			continue
		}
		defs, _ := buildSyncedModelDefs(base, name, pc, ids)
		next[name] = defs
	}
	if len(next) == 0 {
		return
	}
	r.catalogMu.Lock()
	for provider, defs := range next {
		r.syncedModels[provider] = defs
	}
	r.catalogMu.Unlock()
}

func (r *AppRegistry) syncManagedProviders() []string {
	out := make([]string, 0, len(r.deps.Config.Providers))
	for name, pc := range r.deps.Config.Providers {
		if pc.SyncModels {
			out = append(out, name)
		}
	}
	slices.Sort(out)
	return out
}

func (r *AppRegistry) fetchProviderModels(ctx context.Context, name string, pc config.ProviderConfig) ([]string, error) {
	reqCtx, cancel := context.WithTimeout(ctx, modelSyncTimeout)
	defer cancel()

	endpoint := strings.TrimRight(pc.BaseURL, "/") + "/models"
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build models request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	setModelSyncAuth(req, pc)
	client := r.deps.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: modelSyncTimeout}
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("request %s/models: %w", strings.TrimRight(pc.BaseURL, "/"), err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		return nil, fmt.Errorf("provider %q returned status %d", name, resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxModelsResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read models response: %w", err)
	}
	if int64(len(body)) > maxModelsResponseBytes {
		return nil, fmt.Errorf("models response exceeds %d bytes", maxModelsResponseBytes)
	}
	var payload struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, fmt.Errorf("decode models response: %w", err)
	}
	ids := make([]string, 0, len(payload.Data))
	seen := make(map[string]struct{}, len(payload.Data))
	for _, item := range payload.Data {
		id := strings.TrimSpace(item.ID)
		if !config.ValidModelID(id, 128) {
			return nil, fmt.Errorf("provider %q returned invalid model id", name)
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids, nil
}

func setModelSyncAuth(req *http.Request, pc config.ProviderConfig) {
	if pc.APIKey == "" {
		return
	}
	switch pc.API {
	case "anthropic-messages":
		req.Header.Set("x-api-key", pc.APIKey)
		req.Header.Set("anthropic-version", "2023-06-01")
	case "google-generative-ai":
		req.Header.Set("x-goog-api-key", pc.APIKey)
	default:
		req.Header.Set("Authorization", "Bearer "+pc.APIKey)
	}
}

func buildSyncedModelDefs(base *config.ModelCatalog, provider string, pc config.ProviderConfig, ids []string) ([]config.ModelDefinition, ProviderModelSyncStats) {
	defs := make([]config.ModelDefinition, 0, len(ids))
	var stats ProviderModelSyncStats
	for _, id := range ids {
		stats.Synced++
		matched, ok := base.Find(provider, id)
		if !ok {
			matched, ok = base.FindByID(id)
		}
		def := config.ModelDefinition{
			Provider:      provider,
			ID:            id,
			Name:          id,
			API:           pc.API,
			BaseURL:       pc.BaseURL,
			Input:         []string{defaultModelInputMode},
			ContextWindow: pc.DefaultContextWindow,
			MaxTokens:     pc.DefaultMaxTokens,
		}
		if ok {
			stats.MatchedCatalog++
			if matched.Name != "" {
				def.Name = matched.Name
			}
			if len(matched.Input) > 0 {
				def.Input = matched.Input
			}
			if matched.ContextWindow > 0 {
				def.ContextWindow = matched.ContextWindow
			}
			if matched.MaxTokens > 0 {
				def.MaxTokens = matched.MaxTokens
			}
			def.Reasoning = matched.Reasoning
			def.Cost = matched.Cost
			def.ThinkingLevelMap = matched.ThinkingLevelMap
			def.PromptCache = matched.PromptCache
			def.SamplingParams = matched.SamplingParams
		} else {
			stats.FallbackDefault++
		}
		// 字典窗口可能大于或小于网关默认值，确保 maxTokens 不越界。
		if def.MaxTokens > def.ContextWindow {
			def.MaxTokens = def.ContextWindow
		}
		defs = append(defs, def)
	}
	return defs, stats
}

// refreshRuntimesForProviders 重建引用了被同步 provider 的活跃业务 Runtime，失败时保留旧实例。
func (r *AppRegistry) refreshRuntimesForProviders(ctx context.Context, providers map[string]struct{}) {
	if r.deps.Store == nil || len(providers) == 0 {
		return
	}
	apps, err := r.deps.Store.ListActiveApps(ctx)
	if err != nil {
		slog.WarnContext(ctx, "registry: list active apps for model refresh failed", "error", err)
		return
	}
	for _, app := range apps {
		if app.ActiveConfigID == nil {
			continue
		}
		slot := r.getSlot(app.AppID)
		if slot == nil {
			continue
		}
		slot.stateMu.RLock()
		entry := slot.active
		slot.stateMu.RUnlock()
		if entry == nil || entry.rt == nil || !runtimeUsesAnyProvider(entry.rt, providers) {
			continue
		}
		cfgRecord, err := r.deps.Store.GetConfig(ctx, app.AppID, *app.ActiveConfigID)
		if err != nil {
			slog.WarnContext(ctx, "registry: load active config for model refresh failed",
				"app_id", app.AppID, "error", err)
			continue
		}
		built, err := r.buildRuntimeForConfig(ctx, app, cfgRecord, buildOptions{
			allowSkillFetch: true,
			viewID:          slot.nextViewID(),
			configSource:    configSourceLive,
		})
		if err != nil {
			slog.WarnContext(ctx, "registry: rebuild runtime for model refresh failed, keeping old runtime",
				"app_id", app.AppID, "error", err)
			continue
		}
		slot.opMu.Lock()
		_, err = r.commitBuiltRuntimeLocked(ctx, slot, app.AppID, built, commitOptions{
			checkActiveConfigID: true,
			verifyAppActive:     true,
		})
		slot.opMu.Unlock()
		if err != nil {
			slog.WarnContext(ctx, "registry: commit refreshed runtime failed",
				"app_id", app.AppID, "error", err)
		}
	}
}

func runtimeUsesAnyProvider(rt *runtime.Runtime, providers map[string]struct{}) bool {
	for _, profile := range rt.Profiles() {
		if profile == nil {
			continue
		}
		if _, ok := providers[string(profile.Provider)]; ok {
			return true
		}
	}
	return false
}
