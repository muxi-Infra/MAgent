package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

const (
	modelSyncTimeout         = 10 * time.Second
	maxModelsResponseBytes   = 4 << 20
	defaultModelInputMode    = "text"
	modelCatalogCacheVersion = 1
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

// modelCatalogCache 是跨进程重启复用的上次成功同步模型目录。
type modelCatalogCache struct {
	Version  int                                 `json:"version"`
	SyncedAt time.Time                           `json:"synced_at"`
	Models   map[string][]config.ModelDefinition `json:"models"`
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
	var failures []error
	for _, name := range providers {
		pc := r.deps.Config.Providers[name]
		ids, err := r.fetchProviderModels(ctx, name, pc)
		if err != nil {
			failures = append(failures, fmt.Errorf("provider %q: %w", name, err))
			continue
		}
		defs, stats := buildSyncedModelDefs(base, name, pc, ids)
		next[name] = defs
		result.Providers[name] = stats
	}
	if len(failures) > 0 {
		return ModelSyncResult{}, fmt.Errorf("%w: %v", ErrModelSyncFailed, errors.Join(failures...))
	}

	syncedAt := r.now().UTC()
	r.catalogMu.Lock()
	r.syncedModels = next
	r.catalogMu.Unlock()
	result.SyncedAt = syncedAt
	if len(providers) > 0 {
		r.saveModelCatalogCache(next)
	}

	affected := make(map[string]struct{}, len(providers))
	for _, name := range providers {
		affected[name] = struct{}{}
	}
	r.refreshRuntimesForProviders(ctx, affected)
	return result, nil
}

// coldSyncModels 在冷启动时并发尽力同步；单个失败仅降级该网关，不阻塞进程启动。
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
	type syncOutcome struct {
		name string
		defs []config.ModelDefinition
		err  error
	}
	outcomes := make(chan syncOutcome, len(providers))
	var wg sync.WaitGroup
	for _, name := range providers {
		pc := r.deps.Config.Providers[name]
		wg.Add(1)
		go func(name string, pc config.ProviderConfig) {
			defer wg.Done()
			ids, err := r.fetchProviderModels(ctx, name, pc)
			if err != nil {
				outcomes <- syncOutcome{name: name, err: err}
				return
			}
			defs, _ := buildSyncedModelDefs(base, name, pc, ids)
			outcomes <- syncOutcome{name: name, defs: defs}
		}(name, pc)
	}
	wg.Wait()
	close(outcomes)

	var failures []string
	r.catalogMu.Lock()
	updated := false
	for outcome := range outcomes {
		if outcome.err != nil {
			failures = append(failures, fmt.Sprintf("provider %q: %v", outcome.name, outcome.err))
			continue
		}
		r.syncedModels[outcome.name] = outcome.defs
		updated = true
	}
	var snapshot map[string][]config.ModelDefinition
	if updated {
		snapshot = make(map[string][]config.ModelDefinition, len(r.syncedModels))
		for provider, defs := range r.syncedModels {
			snapshot[provider] = slices.Clone(defs)
		}
	}
	r.catalogMu.Unlock()

	for _, failure := range failures {
		slog.WarnContext(ctx, "registry: cold start model sync failed, falling back to models.yaml / cached catalog",
			"detail", failure)
	}
	if updated {
		r.saveModelCatalogCache(snapshot)
	}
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
		startEpoch := slot.epoch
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
		commitOpts := commitOptions{
			expectedEpoch:       &startEpoch,
			checkActiveConfigID: true,
			verifyAppActive:     true,
		}
		if err != nil && entry.configSource == configSourceSnapshot {
			// Nacos 不可用时业务以快照运行，模型同步后仍需基于同一快照刷新模型目录。
			snap, snapErr := r.deps.Store.GetSnapshot(ctx, app.AppID)
			if snapErr == nil && snap.ConfigID == entry.configID {
				built, err = r.buildRuntimeFromSnapshot(ctx, app, snap, slot.nextViewID())
				commitOpts = commitOptions{
					expectedEpoch:   &startEpoch,
					verifyAppActive: true,
				}
			}
		}
		if err != nil {
			slog.WarnContext(ctx, "registry: rebuild runtime for model refresh failed, keeping old runtime",
				"app_id", app.AppID, "error", err)
			continue
		}
		slot.opMu.Lock()
		_, err = r.commitBuiltRuntimeLocked(ctx, slot, app.AppID, built, commitOpts)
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

func (r *AppRegistry) modelCacheFilePath() string {
	modelsFile := strings.TrimSpace(r.deps.Config.ModelsFile)
	if modelsFile == "" {
		return ""
	}
	return modelsFile + ".cache.json"
}

// loadModelCatalogCache 在冷启动同步前恢复上次成功目录；配置已移除同步的 provider 会被忽略。
func (r *AppRegistry) loadModelCatalogCache(ctx context.Context) {
	path := r.modelCacheFilePath()
	if path == "" {
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.WarnContext(ctx, "registry: read model catalog cache failed", "path", path, "error", err)
		}
		return
	}
	var cache modelCatalogCache
	if err := json.Unmarshal(raw, &cache); err != nil || cache.Version != modelCatalogCacheVersion {
		slog.WarnContext(ctx, "registry: ignore invalid model catalog cache", "path", path)
		return
	}
	loaded := make(map[string][]config.ModelDefinition, len(cache.Models))
	for provider, defs := range cache.Models {
		pc, ok := r.deps.Config.Providers[provider]
		if !ok || !pc.SyncModels {
			continue
		}
		valid := make([]config.ModelDefinition, 0, len(defs))
		for _, def := range defs {
			if def.Provider != provider || !config.ValidModelID(def.ID, 128) ||
				def.ContextWindow <= 0 || def.MaxTokens <= 0 || def.MaxTokens > def.ContextWindow {
				continue
			}
			// 平台网关协议与地址以当前配置为准，避免沿用旧缓存中的过期端点。
			def.API = pc.API
			def.BaseURL = pc.BaseURL
			valid = append(valid, def)
		}
		loaded[provider] = valid
	}
	if len(loaded) == 0 {
		return
	}
	r.catalogMu.Lock()
	r.syncedModels = loaded
	r.catalogMu.Unlock()
}

// saveModelCatalogCache 原子写入上次成功同步目录；写盘失败只告警，不影响内存目录生效。
func (r *AppRegistry) saveModelCatalogCache(models map[string][]config.ModelDefinition) {
	path := r.modelCacheFilePath()
	if path == "" || len(models) == 0 {
		return
	}
	payload, err := json.Marshal(modelCatalogCache{
		Version:  modelCatalogCacheVersion,
		SyncedAt: r.now().UTC(),
		Models:   models,
	})
	if err != nil {
		slog.Warn("registry: marshal model catalog cache failed", "error", err)
		return
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		slog.Warn("registry: create model catalog cache dir failed", "path", dir, "error", err)
		return
	}
	tmp, err := os.CreateTemp(dir, ".models-cache-*")
	if err != nil {
		slog.Warn("registry: create model catalog cache temp file failed", "path", dir, "error", err)
		return
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(payload); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		slog.Warn("registry: write model catalog cache failed", "path", path, "error", err)
		return
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		slog.Warn("registry: close model catalog cache failed", "path", path, "error", err)
		return
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		slog.Warn("registry: replace model catalog cache failed", "path", path, "error", err)
	}
}
