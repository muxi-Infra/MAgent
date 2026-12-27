package storage

import (
	"context"
	"database/sql"
	"strings"
	"time"
)

func cloneStringPtr(v *string) *string {
	if v == nil {
		return nil
	}
	s := *v
	return &s
}

func (s *MySQLPlatformStore) CreateConfig(ctx context.Context, cfg AppConfig) (AppConfigSummary, error) {
	if !validSafeIDs(64, cfg.AppID) || !validDisplayName(cfg.Name, 128) {
		return AppConfigSummary{}, ErrInvalidInput
	}
	for _, field := range []*string{cfg.NacosNamespace, cfg.NacosGroup, cfg.NacosDataID} {
		if field != nil && !validSafeIDs(128, *field) {
			return AppConfigSummary{}, ErrInvalidInput
		}
	}
	switch cfg.ConfigMode {
	case ConfigModeInline:
		if cfg.ConfigYAML == nil || strings.TrimSpace(*cfg.ConfigYAML) == "" {
			return AppConfigSummary{}, ErrInvalidInput
		}
	case ConfigModeNacos:
		if cfg.NacosGroup == nil || cfg.NacosDataID == nil {
			return AppConfigSummary{}, ErrInvalidInput
		}
	default:
		return AppConfigSummary{}, ErrInvalidInput
	}
	cfg.CreatedAt = platformTime(cfg.CreatedAt)
	result, err := s.db.ExecContext(ctx, `INSERT INTO platform_app_configs
        (app_id, name, config_mode, config_yaml, nacos_namespace, nacos_group, nacos_data_id, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		cfg.AppID, cfg.Name, cfg.ConfigMode, cfg.ConfigYAML, cfg.NacosNamespace, cfg.NacosGroup, cfg.NacosDataID, cfg.CreatedAt)
	if err != nil {
		return AppConfigSummary{}, dbError(err)
	}
	id, err := result.LastInsertId()
	if err != nil {
		return AppConfigSummary{}, err
	}
	return AppConfigSummary{
		ID: id, Name: cfg.Name, ConfigMode: cfg.ConfigMode, CreatedAt: cfg.CreatedAt,
		NacosNamespace: cloneStringPtr(cfg.NacosNamespace),
		NacosGroup:     cloneStringPtr(cfg.NacosGroup),
		NacosDataID:    cloneStringPtr(cfg.NacosDataID),
	}, nil
}

const configMatch = appMatch + " AND id = ?"

func (s *MySQLPlatformStore) GetConfig(ctx context.Context, appID string, configID int64) (AppConfig, error) {
	if !validSafeIDs(64, appID) {
		return AppConfig{}, ErrInvalidInput
	}
	var cfg AppConfig
	err := s.db.QueryRowContext(ctx, `SELECT id, app_id, name, config_mode, config_yaml,
        nacos_namespace, nacos_group, nacos_data_id, created_at FROM platform_app_configs WHERE `+configMatch,
		appID, configID).Scan(&cfg.ID, &cfg.AppID, &cfg.Name, &cfg.ConfigMode, &cfg.ConfigYAML,
		&cfg.NacosNamespace, &cfg.NacosGroup, &cfg.NacosDataID, &cfg.CreatedAt)
	return cfg, dbError(err)
}

func (s *MySQLPlatformStore) ListConfigs(ctx context.Context, appID string, page, pageSize int) ([]AppConfigSummary, int, error) {
	if !validSafeIDs(64, appID) {
		return nil, 0, ErrInvalidInput
	}
	return listPage(ctx, s.db, page, pageSize,
		"id, name, config_mode, nacos_namespace, nacos_group, nacos_data_id, created_at",
		"platform_app_configs WHERE "+appMatch, "created_at DESC, id DESC", []any{appID},
		func(row scanner) (AppConfigSummary, error) {
			var c AppConfigSummary
			err := row.Scan(&c.ID, &c.Name, &c.ConfigMode, &c.NacosNamespace, &c.NacosGroup, &c.NacosDataID, &c.CreatedAt)
			return c, err
		})
}

func (s *MySQLPlatformStore) SetActiveConfig(ctx context.Context, appID string, configID int64) error {
	if !validSafeIDs(64, appID) {
		return ErrInvalidInput
	}
	return s.transact(ctx, func(tx *sql.Tx) error {
		var id int64
		if err := tx.QueryRowContext(ctx, "SELECT id FROM platform_app_configs WHERE "+configMatch+" FOR UPDATE",
			appID, configID).Scan(&id); err != nil {
			return err
		}
		var owner string
		if err := tx.QueryRowContext(ctx, "SELECT app_id FROM platform_apps WHERE "+appMatch+" FOR UPDATE",
			appID).Scan(&owner); err != nil {
			return err
		}
		// 支持对同一配置的幂等重入，不依赖 MySQL changed rows。
		_, err := tx.ExecContext(ctx, "UPDATE platform_apps SET active_config_id = ?, updated_at = ? WHERE "+appMatch,
			id, platformTime(time.Now()), owner)
		return err
	})
}

func (s *MySQLPlatformStore) GetSnapshot(ctx context.Context, appID string) (AppSnapshot, error) {
	if !validSafeIDs(64, appID) {
		return AppSnapshot{}, ErrInvalidInput
	}
	var snap AppSnapshot
	err := s.db.QueryRowContext(ctx, `SELECT app_id, config_id, resolved_yaml, skill_manifest, updated_at
        FROM platform_app_snapshots WHERE `+appMatch, appID).Scan(
		&snap.AppID, &snap.ConfigID, &snap.ResolvedYAML, &snap.SkillManifest, &snap.UpdatedAt)
	return snap, dbError(err)
}

func (s *MySQLPlatformStore) UpsertSnapshot(ctx context.Context, snap AppSnapshot) error {
	if !validSafeIDs(64, snap.AppID) || snap.ConfigID <= 0 {
		return ErrInvalidInput
	}
	at := platformTime(snap.UpdatedAt)
	_, err := s.db.ExecContext(ctx, `INSERT INTO platform_app_snapshots
        (app_id, config_id, resolved_yaml, skill_manifest, updated_at) VALUES (?, ?, ?, ?, ?)
        ON DUPLICATE KEY UPDATE config_id = ?, resolved_yaml = ?, skill_manifest = ?, updated_at = ?`,
		snap.AppID, snap.ConfigID, snap.ResolvedYAML, snap.SkillManifest, at,
		snap.ConfigID, snap.ResolvedYAML, snap.SkillManifest, at)
	return dbError(err)
}
