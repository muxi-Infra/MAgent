package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"time"
)

// 与 DDL 默认值一致。QPS 和日 Token 限额允许为零，调用方需要默认值时显式传入。
const (
	DefaultAppMaxQPS                = 50
	DefaultAppMaxConcurrentRuns     = 100
	DefaultAppMaxUserConcurrentRuns = 3
	DefaultAppDailyTokenLimit       = 10_000_000
)

const appColumns = `app_id, name, token_hash, allowed_models, provider_configs, mcp_configs,
    allowed_nacos_groups, active_config_id, max_qps, max_concurrent_runs, max_user_concurrent_runs,
    daily_token_limit, status, created_at, updated_at`

// 平台表关键租户列已声明 utf8mb4_bin，直接等值比较既区分大小写又可命中主键与二级索引。
const appMatch = "app_id = ?"

type appData struct {
	models, providers, mcp, groups string
}

func (s *MySQLPlatformStore) encodeApp(app App, data appData) (appData, error) {
	if !validSafeIDs(64, app.AppID) || !validDisplayName(app.Name, 128) || !validSafeIDs(128, app.TokenHash) ||
		!validSafeIDs(128, app.AllowedNacosGroups...) ||
		(app.Status != AppStatusActive && app.Status != AppStatusDisabled) ||
		app.MaxQPS < 0 || app.DailyTokenLimit < 0 || app.MaxUserConcurrentRuns < 1 ||
		app.MaxUserConcurrentRuns > app.MaxConcurrentRuns {
		return appData{}, ErrInvalidInput
	}
	// 白名单使用 provider/model 时分别校验两段，单独的模型 ID 沿用相同规则。
	for _, entry := range app.AllowedModels {
		provider, model, qualified := strings.Cut(entry, "/")
		if !qualified {
			model = entry
		}
		if (qualified && !validSafeIDs(64, provider)) || !validSafeIDs(128, model) {
			return appData{}, ErrInvalidInput
		}
	}
	for provider, cred := range app.ProviderConfigs {
		if !validSafeIDs(64, provider) {
			return appData{}, ErrInvalidInput
		}
		if cred.BaseURL != "" {
			u := parseBaseURL(cred.BaseURL)
			if u == nil || u.User != nil || strings.ContainsAny(cred.BaseURL, "?#") {
				return appData{}, ErrInvalidInput
			}
		}
	}
	models, err := json.Marshal(cloneStrings(app.AllowedModels))
	if err != nil {
		return appData{}, err
	}
	groups, err := json.Marshal(cloneStrings(app.AllowedNacosGroups))
	if err != nil {
		return appData{}, err
	}
	data.models, data.groups = string(models), string(groups)
	// PATCH 未涉及且版本仍为当前活跃密钥的凭据保留原密文；若密钥已轮换则自动按新版本重加密。
	if data.providers == "" {
		data.providers, err = s.cipher.EncryptJSONWithAAD(aadProviderConfigs(app.AppID), app.ProviderConfigs)
		if err != nil {
			return appData{}, err
		}
	}
	if data.mcp == "" {
		data.mcp, err = s.cipher.EncryptJSONWithAAD(aadMCPConfigs(app.AppID), app.MCPConfigs)
		if err != nil {
			return appData{}, err
		}
	}
	return data, nil
}

func (s *MySQLPlatformStore) CreateApp(ctx context.Context, app App) (AppView, error) {
	if app.Status == "" {
		app.Status = AppStatusActive
	}
	if len(app.AllowedNacosGroups) == 0 {
		app.AllowedNacosGroups = []string{app.AppID}
	}
	if app.MaxConcurrentRuns == 0 {
		app.MaxConcurrentRuns = DefaultAppMaxConcurrentRuns
	}
	if app.MaxUserConcurrentRuns == 0 {
		app.MaxUserConcurrentRuns = DefaultAppMaxUserConcurrentRuns
	}
	app.CreatedAt = platformTime(app.CreatedAt)
	if app.UpdatedAt.IsZero() {
		app.UpdatedAt = app.CreatedAt
	}
	app.UpdatedAt = platformTime(app.UpdatedAt)
	data, err := s.encodeApp(app, appData{})
	if err != nil {
		return AppView{}, err
	}
	_, err = s.db.ExecContext(ctx, `INSERT INTO platform_apps (`+appColumns+`)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		app.AppID, app.Name, app.TokenHash, data.models, data.providers, data.mcp,
		data.groups, app.ActiveConfigID, app.MaxQPS, app.MaxConcurrentRuns,
		app.MaxUserConcurrentRuns, app.DailyTokenLimit, app.Status, app.CreatedAt, app.UpdatedAt)
	if err != nil {
		return AppView{}, dbError(err)
	}
	return BuildAppView(app), nil
}

func (s *MySQLPlatformStore) scanApp(row scanner, data *appData) (App, error) {
	var a App
	err := row.Scan(&a.AppID, &a.Name, &a.TokenHash, &data.models, &data.providers, &data.mcp,
		&data.groups, &a.ActiveConfigID, &a.MaxQPS, &a.MaxConcurrentRuns, &a.MaxUserConcurrentRuns,
		&a.DailyTokenLimit, &a.Status, &a.CreatedAt, &a.UpdatedAt)
	if err != nil {
		return App{}, dbError(err)
	}
	if err := json.Unmarshal([]byte(data.models), &a.AllowedModels); err != nil {
		return App{}, err
	}
	if err := json.Unmarshal([]byte(data.groups), &a.AllowedNacosGroups); err != nil {
		return App{}, err
	}
	if err := s.cipher.DecryptJSONWithAAD(aadProviderConfigs(a.AppID), data.providers, &a.ProviderConfigs); err != nil {
		return App{}, err
	}
	if err := s.cipher.DecryptJSONWithAAD(aadMCPConfigs(a.AppID), data.mcp, &a.MCPConfigs); err != nil {
		return App{}, err
	}
	return a, nil
}

const selectApp = "SELECT " + appColumns + " FROM platform_apps WHERE "

func (s *MySQLPlatformStore) GetApp(ctx context.Context, appID string) (App, error) {
	if !validSafeIDs(64, appID) {
		return App{}, ErrInvalidInput
	}
	return s.scanApp(s.db.QueryRowContext(ctx, selectApp+appMatch, appID), &appData{})
}

func (s *MySQLPlatformStore) GetAppByTokenHash(ctx context.Context, tokenHash string) (App, error) {
	if !validSafeIDs(128, tokenHash) {
		return App{}, ErrInvalidInput
	}
	return s.scanApp(s.db.QueryRowContext(ctx, selectApp+"token_hash = ?", tokenHash), &appData{})
}

// ListActiveApps 返回全部处于 active 状态的完整业务档案（含解密凭据），供冷启动单次装配 Runtime。
func (s *MySQLPlatformStore) ListActiveApps(ctx context.Context) ([]App, error) {
	rows, err := s.db.QueryContext(ctx,
		selectApp+"status = ? ORDER BY created_at DESC, app_id DESC",
		AppStatusActive,
	)
	if err != nil {
		return nil, err
	}
	return collectRows(rows, func(row scanner) (App, error) {
		return s.scanApp(row, &appData{})
	})
}

func (s *MySQLPlatformStore) ListApps(ctx context.Context, filter AppFilter) ([]AppView, int, error) {
	from := "platform_apps"
	var args []any
	if filter.Status != nil {
		if *filter.Status != AppStatusActive && *filter.Status != AppStatusDisabled {
			return nil, 0, ErrInvalidInput
		}
		from += " WHERE status = ?"
		args = append(args, *filter.Status)
	}
	return listPage(ctx, s.db, filter.Page, filter.PageSize, appColumns, from,
		"created_at DESC, app_id DESC", args, func(row scanner) (AppView, error) {
			app, err := s.scanApp(row, &appData{})
			if err != nil {
				return AppView{}, err
			}
			return BuildAppView(app), nil
		})
}

func applyField[T any](dst *T, patch *T) {
	if patch != nil {
		*dst = *patch
	}
}

func (s *MySQLPlatformStore) PatchApp(ctx context.Context, appID string, patch AppPatch) (AppView, error) {
	if !validSafeIDs(64, appID) {
		return AppView{}, ErrInvalidInput
	}
	var view AppView
	err := s.transact(ctx, func(tx *sql.Tx) error {
		var data appData
		app, err := s.scanApp(tx.QueryRowContext(ctx, selectApp+appMatch+" FOR UPDATE", appID), &data)
		if err != nil {
			return err
		}
		applyField(&app.AllowedModels, patch.AllowedModels)
		applyField(&app.AllowedNacosGroups, patch.AllowedNacosGroups)
		applyField(&app.MaxQPS, patch.MaxQPS)
		applyField(&app.MaxConcurrentRuns, patch.MaxConcurrentRuns)
		applyField(&app.MaxUserConcurrentRuns, patch.MaxUserConcurrentRuns)
		applyField(&app.DailyTokenLimit, patch.DailyTokenLimit)
		applyField(&app.Status, patch.Status)
		activePrefix := s.cipher.active + ":"
		if patch.ProviderConfigs != nil || !strings.HasPrefix(data.providers, activePrefix) {
			if patch.ProviderConfigs != nil {
				app.ProviderConfigs = *patch.ProviderConfigs
			}
			data.providers = ""
		}
		if patch.MCPConfigs != nil || !strings.HasPrefix(data.mcp, activePrefix) {
			if patch.MCPConfigs != nil {
				app.MCPConfigs = *patch.MCPConfigs
			}
			data.mcp = ""
		}
		app.UpdatedAt = platformTime(patch.UpdatedAt)
		data, err = s.encodeApp(app, data)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `UPDATE platform_apps SET allowed_models = ?, provider_configs = ?,
            mcp_configs = ?, allowed_nacos_groups = ?, max_qps = ?, max_concurrent_runs = ?,
            max_user_concurrent_runs = ?, daily_token_limit = ?, status = ?, updated_at = ? WHERE `+appMatch,
			data.models, data.providers, data.mcp, data.groups, app.MaxQPS, app.MaxConcurrentRuns,
			app.MaxUserConcurrentRuns, app.DailyTokenLimit, app.Status, app.UpdatedAt, appID)
		if err == nil {
			view = BuildAppView(app)
		}
		return err
	})
	if err != nil {
		return AppView{}, err
	}
	return view, nil
}

func (s *MySQLPlatformStore) RotateAppToken(ctx context.Context, appID, newTokenHash string, rotatedAt time.Time) error {
	if !validSafeIDs(64, appID) || !validSafeIDs(128, newTokenHash) {
		return ErrInvalidInput
	}
	result, err := s.db.ExecContext(ctx, "UPDATE platform_apps SET token_hash = ?, updated_at = ? WHERE "+appMatch,
		newTokenHash, platformTime(rotatedAt), appID)
	return s.checkUpdated(ctx, result, err, "SELECT app_id FROM platform_apps WHERE "+appMatch, appID)
}
