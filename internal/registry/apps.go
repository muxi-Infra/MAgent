package registry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/muxi-Infra/MAgent/internal/auth"
	"github.com/muxi-Infra/MAgent/internal/storage"
)

// CreateApp 开通业务线，验证 SSRF 并加密落库。
func (r *AppRegistry) CreateApp(ctx context.Context, in CreateAppInput) (CreateAppResult, error) {
	if r.deps.Store == nil {
		return CreateAppResult{}, ErrNotImplemented
	}
	appID, err := requireAppID(in.AppID)
	name := strings.TrimSpace(in.Name)
	if err != nil || name == "" {
		return CreateAppResult{}, fmt.Errorf("%w: app_id and name are required", ErrInvalidArgument)
	}

	policy := in.AppPolicy
	if len(policy.AllowedNacosGroups) == 0 {
		policy.AllowedNacosGroups = []string{appID}
	}
	if policy.MaxConcurrentRuns == 0 {
		policy.MaxConcurrentRuns = storage.DefaultAppMaxConcurrentRuns
	}
	if policy.MaxUserConcurrentRuns == 0 {
		policy.MaxUserConcurrentRuns = storage.DefaultAppMaxUserConcurrentRuns
	}
	if err := r.validateAppSpec(in.ProviderConfigs, in.MCPConfigs, policy); err != nil {
		return CreateAppResult{}, err
	}

	rawToken, err := generateAppToken()
	if err != nil {
		return CreateAppResult{}, err
	}
	now := r.now().UTC()
	app := storage.App{
		AppID:           appID,
		Name:            name,
		TokenHash:       auth.HashAppToken(rawToken),
		ProviderConfigs: cloneProviderCreds(in.ProviderConfigs),
		MCPConfigs:      cloneMCPCreds(in.MCPConfigs),
		AppPolicy:       cloneAppPolicy(policy),
		Status:          storage.AppStatusActive,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	if _, err := r.deps.Store.CreateApp(ctx, app); err != nil {
		return CreateAppResult{}, mapStorageError(err)
	}
	return CreateAppResult{
		AppID:     appID,
		Name:      name,
		AppToken:  rawToken,
		Status:    storage.AppStatusActive,
		CreatedAt: now,
	}, nil
}

// ListApps 分页查询已入驻业务脱敏档案。
func (r *AppRegistry) ListApps(ctx context.Context, filter storage.AppFilter) ([]storage.AppView, int, error) {
	if r.deps.Store == nil {
		return nil, 0, ErrNotImplemented
	}
	var err error
	if filter.Page, filter.PageSize, err = normalizePagination(filter.Page, filter.PageSize); err != nil {
		return nil, 0, err
	}
	if err := validateOptionalAppStatus(filter.Status); err != nil {
		return nil, 0, err
	}
	items, total, err := r.deps.Store.ListApps(ctx, filter)
	if err != nil {
		return nil, 0, mapStorageError(err)
	}
	if items == nil {
		items = []storage.AppView{}
	}
	return items, total, nil
}

// PatchApp 局部更新业务配置、配额或启停状态；变更凭据、分组或恢复激活时强一致预检后落库并原子切换 Runtime。
func (r *AppRegistry) PatchApp(ctx context.Context, appID string, in PatchAppInput) (storage.AppView, error) {
	if r.deps.Store == nil {
		return storage.AppView{}, ErrNotImplemented
	}
	appID, err := requireAppID(appID)
	if err != nil {
		return storage.AppView{}, err
	}
	if in.ProviderConfigs != nil {
		if err := r.validateProviderCredentials(*in.ProviderConfigs); err != nil {
			return storage.AppView{}, err
		}
	}
	if in.MCPConfigs != nil {
		if err := validateMCPCredentials(*in.MCPConfigs); err != nil {
			return storage.AppView{}, err
		}
	}
	if err := validateOptionalAppStatus(in.Status); err != nil {
		return storage.AppView{}, err
	}

	slot := r.getOrCreateSlot(appID)
	slot.opMu.Lock()
	defer slot.opMu.Unlock()

	curApp, err := r.deps.Store.GetApp(ctx, appID)
	if err != nil {
		return storage.AppView{}, mapStorageError(err)
	}
	nextApp := applyAppPatch(curApp, in)
	if err := validateAppPolicy(nextApp.AppPolicy, true); err != nil {
		return storage.AppView{}, err
	}

	patch := storage.AppPatch{
		AllowedModels:         in.AllowedModels,
		ProviderConfigs:       in.ProviderConfigs,
		MCPConfigs:            in.MCPConfigs,
		AllowedNacosGroups:    in.AllowedNacosGroups,
		MaxQPS:                in.MaxQPS,
		MaxConcurrentRuns:     in.MaxConcurrentRuns,
		MaxUserConcurrentRuns: in.MaxUserConcurrentRuns,
		DailyTokenLimit:       in.DailyTokenLimit,
		Status:                in.Status,
		UpdatedAt:             r.now().UTC(),
	}

	// 1. 业务切为 disabled -> 先落库，再立即注销监听并排空摘除线上 Runtime。
	if nextApp.Status == storage.AppStatusDisabled {
		view, err := r.deps.Store.PatchApp(ctx, appID, patch)
		if err != nil {
			return storage.AppView{}, mapStorageError(err)
		}
		r.syncListenersForSlot(appID, slot, nil)
		r.detachActiveRuntimeLocked(slot)
		return view, nil
	}

	// 2. 处于或恢复 active 且有生效配置，变更涉及凭据/分组/恢复激活 -> 预检先建、探针通过后再落库原子切换。
	needsRebuild := nextApp.ActiveConfigID != nil &&
		(in.ProviderConfigs != nil || in.MCPConfigs != nil || in.AllowedNacosGroups != nil ||
			(in.Status != nil && curApp.Status != storage.AppStatusActive))
	if !needsRebuild {
		view, err := r.deps.Store.PatchApp(ctx, appID, patch)
		return view, mapStorageError(err)
	}

	if r.isClosed() {
		return storage.AppView{}, ErrNotReady
	}
	cfgRecord, err := r.deps.Store.GetConfig(ctx, appID, *nextApp.ActiveConfigID)
	if err != nil {
		return storage.AppView{}, mapStorageError(err)
	}
	built, err := r.buildRuntimeForConfig(ctx, nextApp, cfgRecord, buildOptions{
		enforceAllowedModels: false, // 撤回单个模型不阻断同业务其他 Agent 重建
		probeRequiredMCPs:    true,
		allowSkillFetch:      true,
		viewID:               slot.nextViewID(),
		configSource:         configSourceLive,
	})
	if err != nil {
		return storage.AppView{}, err
	}

	view, err := r.deps.Store.PatchApp(ctx, appID, patch)
	if err != nil {
		r.discardBuiltRuntime(built)
		return storage.AppView{}, mapStorageError(err)
	}
	if _, err := r.commitBuiltRuntimeLocked(ctx, slot, appID, built, commitOptions{
		persistSnapshot: true,
		syncListeners:   true,
	}); err != nil {
		return storage.AppView{}, err
	}
	return view, nil
}

// RotateAppToken 轮换 app_token，立即作废旧令牌。
func (r *AppRegistry) RotateAppToken(ctx context.Context, appID string) (RotateTokenResult, error) {
	if r.deps.Store == nil {
		return RotateTokenResult{}, ErrNotImplemented
	}
	appID, err := requireAppID(appID)
	if err != nil {
		return RotateTokenResult{}, err
	}
	rawToken, err := generateAppToken()
	if err != nil {
		return RotateTokenResult{}, err
	}
	now := r.now().UTC()
	if err := r.deps.Store.RotateAppToken(ctx, appID, auth.HashAppToken(rawToken), now); err != nil {
		return RotateTokenResult{}, mapStorageError(err)
	}
	return RotateTokenResult{AppID: appID, AppToken: rawToken, RotatedAt: now}, nil
}

func (r *AppRegistry) validateAppSpec(
	providers map[string]storage.ProviderCredential,
	mcps map[string]storage.MCPCredential,
	policy storage.AppPolicy,
) error {
	if err := r.validateProviderCredentials(providers); err != nil {
		return err
	}
	if err := validateMCPCredentials(mcps); err != nil {
		return err
	}
	return validateAppPolicy(policy, false)
}

func (r *AppRegistry) validateEndpointURL(raw string) error {
	if r.deps.EndpointValidator == nil {
		return nil
	}
	if err := r.deps.EndpointValidator.ValidateURL(raw); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidEndpointURL, err)
	}
	return nil
}

func (r *AppRegistry) validateProviderCredentials(creds map[string]storage.ProviderCredential) error {
	for provider, cred := range creds {
		if strings.TrimSpace(provider) == "" {
			return fmt.Errorf("%w: empty provider name", ErrInvalidArgument)
		}
		if cred.BaseURL != "" {
			if strings.ContainsAny(cred.BaseURL, "?#") {
				return fmt.Errorf("%w: provider %q base_url must not contain query or fragment", ErrInvalidEndpointURL, provider)
			}
			if err := r.validateEndpointURL(cred.BaseURL); err != nil {
				return fmt.Errorf("%w: provider %q base_url rejected", err, provider)
			}
		}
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

func validateOptionalAppStatus(status *storage.AppStatus) error {
	if status != nil && *status != storage.AppStatusActive && *status != storage.AppStatusDisabled {
		return fmt.Errorf("%w: invalid status %q", ErrInvalidArgument, *status)
	}
	return nil
}

func applyAppPatch(cur storage.App, in PatchAppInput) storage.App {
	next := cur
	next.AppPolicy = cloneAppPolicy(cur.AppPolicy)
	next.ProviderConfigs = cloneProviderCreds(cur.ProviderConfigs)
	next.MCPConfigs = cloneMCPCreds(cur.MCPConfigs)

	cloneSliceIfNotNil(&next.AllowedModels, in.AllowedModels)
	cloneSliceIfNotNil(&next.AllowedNacosGroups, in.AllowedNacosGroups)
	if in.ProviderConfigs != nil {
		next.ProviderConfigs = cloneProviderCreds(*in.ProviderConfigs)
	}
	if in.MCPConfigs != nil {
		next.MCPConfigs = cloneMCPCreds(*in.MCPConfigs)
	}
	setIfNotNil(&next.MaxQPS, in.MaxQPS)
	setIfNotNil(&next.MaxConcurrentRuns, in.MaxConcurrentRuns)
	setIfNotNil(&next.MaxUserConcurrentRuns, in.MaxUserConcurrentRuns)
	setIfNotNil(&next.DailyTokenLimit, in.DailyTokenLimit)
	setIfNotNil(&next.Status, in.Status)
	return next
}

func generateAppToken() (string, error) {
	var raw [24]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("registry: generate app token: %w", err)
	}
	return "magent_app_" + hex.EncodeToString(raw[:]), nil
}

func requireAppID(appID string) (string, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return "", fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
	}
	return appID, nil
}

func normalizePagination(page, pageSize int) (int, int, error) {
	if page == 0 {
		page = 1
	}
	if pageSize == 0 {
		pageSize = 20
	}
	if page < 1 || pageSize < 1 || pageSize > 100 {
		return 0, 0, fmt.Errorf("%w: invalid pagination page=%d page_size=%d", ErrInvalidArgument, page, pageSize)
	}
	return page, pageSize, nil
}

func setIfNotNil[T any](dst, src *T) {
	if src != nil {
		*dst = *src
	}
}

func cloneSliceIfNotNil[T any](dst, src *[]T) {
	if src != nil {
		*dst = slices.Clone(*src)
	}
}

func cloneProviderCreds(in map[string]storage.ProviderCredential) map[string]storage.ProviderCredential {
	if in == nil {
		return map[string]storage.ProviderCredential{}
	}
	return maps.Clone(in)
}

func cloneMCPCreds(in map[string]storage.MCPCredential) map[string]storage.MCPCredential {
	if in == nil {
		return map[string]storage.MCPCredential{}
	}
	out := make(map[string]storage.MCPCredential, len(in))
	for k, v := range in {
		out[k] = storage.MCPCredential{BearerToken: v.BearerToken, Headers: maps.Clone(v.Headers)}
	}
	return out
}

func cloneAppPolicy(in storage.AppPolicy) storage.AppPolicy {
	out := in
	out.AllowedModels = slices.Clone(in.AllowedModels)
	out.AllowedNacosGroups = slices.Clone(in.AllowedNacosGroups)
	return out
}
