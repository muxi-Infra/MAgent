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
	appID := strings.TrimSpace(in.AppID)
	name := strings.TrimSpace(in.Name)
	if appID == "" || name == "" {
		return CreateAppResult{}, fmt.Errorf("%w: app_id and name are required", ErrInvalidArgument)
	}
	if err := r.validateProviderCredentials(in.ProviderConfigs); err != nil {
		return CreateAppResult{}, err
	}
	if err := validateMCPCredentials(in.MCPConfigs); err != nil {
		return CreateAppResult{}, err
	}
	if err := validateAppPolicy(in.AppPolicy); err != nil {
		return CreateAppResult{}, err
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
	if policy.MaxUserConcurrentRuns > policy.MaxConcurrentRuns {
		return CreateAppResult{}, fmt.Errorf("%w: max_user_concurrent_runs (%d) exceeds max_concurrent_runs (%d)",
			ErrInvalidArgument, policy.MaxUserConcurrentRuns, policy.MaxConcurrentRuns)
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
	if filter.Page == 0 {
		filter.Page = 1
	}
	if filter.PageSize == 0 {
		filter.PageSize = 20
	}
	if filter.Page < 1 || filter.PageSize < 1 || filter.PageSize > 100 {
		return nil, 0, fmt.Errorf("%w: invalid pagination page=%d page_size=%d", ErrInvalidArgument, filter.Page, filter.PageSize)
	}
	if filter.Status != nil && *filter.Status != storage.AppStatusActive && *filter.Status != storage.AppStatusDisabled {
		return nil, 0, fmt.Errorf("%w: invalid status %q", ErrInvalidArgument, *filter.Status)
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
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return storage.AppView{}, fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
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
	if in.Status != nil && *in.Status != storage.AppStatusActive && *in.Status != storage.AppStatusDisabled {
		return storage.AppView{}, fmt.Errorf("%w: invalid status %q", ErrInvalidArgument, *in.Status)
	}

	slot := r.getOrCreateSlot(appID)
	slot.opMu.Lock()
	defer slot.opMu.Unlock()

	curApp, err := r.deps.Store.GetApp(ctx, appID)
	if err != nil {
		return storage.AppView{}, mapStorageError(err)
	}

	nextApp := applyAppPatch(curApp, in)
	if err := validateAppPolicy(nextApp.AppPolicy); err != nil {
		return storage.AppView{}, err
	}
	if nextApp.MaxUserConcurrentRuns < 1 || nextApp.MaxUserConcurrentRuns > nextApp.MaxConcurrentRuns {
		return storage.AppView{}, fmt.Errorf("%w: max_user_concurrent_runs (%d) must be in 1..%d",
			ErrInvalidArgument, nextApp.MaxUserConcurrentRuns, nextApp.MaxConcurrentRuns)
	}

	now := r.now().UTC()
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
		UpdatedAt:             now,
	}

	// 情况 1：业务切为 disabled -> 先落库，再立即注销监听并排空摘除线上 Runtime。
	if nextApp.Status == storage.AppStatusDisabled {
		view, err := r.deps.Store.PatchApp(ctx, appID, patch)
		if err != nil {
			return storage.AppView{}, mapStorageError(err)
		}
		r.syncListenersForSlot(appID, slot, nil)
		r.detachActiveRuntimeLocked(slot)
		return view, nil
	}

	// 情况 2：处于或恢复 active 且有生效配置，变更涉及凭据/分组/恢复激活 -> 预检先建、探针通过后再落库原子切换。
	needsRebuild := nextApp.ActiveConfigID != nil &&
		(in.ProviderConfigs != nil || in.MCPConfigs != nil || in.AllowedNacosGroups != nil ||
			(in.Status != nil && curApp.Status != storage.AppStatusActive))

	if needsRebuild {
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
			forceSkillRefresh:    false,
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

	// 情况 3：仅改 allowed_models / 限流 / 日配额，或尚无 active_config_id -> 直接落库，不中断现有 Runtime。
	view, err := r.deps.Store.PatchApp(ctx, appID, patch)
	if err != nil {
		return storage.AppView{}, mapStorageError(err)
	}
	return view, nil
}

// RotateAppToken 轮换 app_token，立即作废旧令牌。
func (r *AppRegistry) RotateAppToken(ctx context.Context, appID string) (RotateTokenResult, error) {
	if r.deps.Store == nil {
		return RotateTokenResult{}, ErrNotImplemented
	}
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return RotateTokenResult{}, fmt.Errorf("%w: app_id is required", ErrInvalidArgument)
	}
	rawToken, err := generateAppToken()
	if err != nil {
		return RotateTokenResult{}, err
	}
	now := r.now().UTC()
	if err := r.deps.Store.RotateAppToken(ctx, appID, auth.HashAppToken(rawToken), now); err != nil {
		return RotateTokenResult{}, mapStorageError(err)
	}
	return RotateTokenResult{
		AppID:     appID,
		AppToken:  rawToken,
		RotatedAt: now,
	}, nil
}

func generateAppToken() (string, error) {
	var raw [24]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("registry: generate app token: %w", err)
	}
	return "magent_app_" + hex.EncodeToString(raw[:]), nil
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

func validateAppPolicy(p storage.AppPolicy) error {
	if p.MaxQPS < 0 || p.DailyTokenLimit < 0 || p.MaxConcurrentRuns < 0 || p.MaxUserConcurrentRuns < 0 {
		return fmt.Errorf("%w: quota and concurrency limits must be non-negative", ErrInvalidArgument)
	}
	for _, m := range p.AllowedModels {
		if strings.TrimSpace(m) == "" {
			return fmt.Errorf("%w: allowed_models contains empty entry", ErrInvalidArgument)
		}
	}
	for _, g := range p.AllowedNacosGroups {
		if strings.TrimSpace(g) == "" {
			return fmt.Errorf("%w: allowed_nacos_groups contains empty entry", ErrInvalidArgument)
		}
	}
	return nil
}

func applyAppPatch(cur storage.App, in PatchAppInput) storage.App {
	next := cur
	next.AllowedModels = slices.Clone(cur.AllowedModels)
	next.AllowedNacosGroups = slices.Clone(cur.AllowedNacosGroups)
	next.ProviderConfigs = cloneProviderCreds(cur.ProviderConfigs)
	next.MCPConfigs = cloneMCPCreds(cur.MCPConfigs)

	if in.AllowedModels != nil {
		next.AllowedModels = slices.Clone(*in.AllowedModels)
	}
	if in.AllowedNacosGroups != nil {
		next.AllowedNacosGroups = slices.Clone(*in.AllowedNacosGroups)
	}
	if in.ProviderConfigs != nil {
		next.ProviderConfigs = cloneProviderCreds(*in.ProviderConfigs)
	}
	if in.MCPConfigs != nil {
		next.MCPConfigs = cloneMCPCreds(*in.MCPConfigs)
	}
	if in.MaxQPS != nil {
		next.MaxQPS = *in.MaxQPS
	}
	if in.MaxConcurrentRuns != nil {
		next.MaxConcurrentRuns = *in.MaxConcurrentRuns
	}
	if in.MaxUserConcurrentRuns != nil {
		next.MaxUserConcurrentRuns = *in.MaxUserConcurrentRuns
	}
	if in.DailyTokenLimit != nil {
		next.DailyTokenLimit = *in.DailyTokenLimit
	}
	if in.Status != nil {
		next.Status = *in.Status
	}
	return next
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
		out[k] = storage.MCPCredential{
			BearerToken: v.BearerToken,
			Headers:     maps.Clone(v.Headers),
		}
	}
	return out
}

func cloneAppPolicy(in storage.AppPolicy) storage.AppPolicy {
	out := in
	out.AllowedModels = slices.Clone(in.AllowedModels)
	out.AllowedNacosGroups = slices.Clone(in.AllowedNacosGroups)
	return out
}
