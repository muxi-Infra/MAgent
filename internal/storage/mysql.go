package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/memory"
	mysqlsession "github.com/muxi-Infra/MAgent/pkg/session/store/mysql"
)

const (
	mysqlErrDuplicateKey = 1062
	mysqlErrDeadlock     = 1213
	deadlockMaxRetries   = 5
	defaultPageSize      = 20
	maxPageSize          = 100
	defaultMaxOpenConns  = 32
	defaultMaxIdleConns  = 8
	defaultConnLifetime  = 30 * time.Minute
	defaultConnIdleTime  = 5 * time.Minute
)

// NormalizeMySQLDSN 校验 MySQL DSN 合法性（含非空库名）并强制补齐 parseTime=true 与 loc=UTC。
// 校验失败时返回脱敏错误，避免连接串内密码随错误透出。
func NormalizeMySQLDSN(dsn string) (string, error) {
	trimmed := strings.TrimSpace(dsn)
	if trimmed == "" {
		return "", fmt.Errorf("%w: mysql dsn is required", ErrInvalidInput)
	}
	cfg, err := mysqldriver.ParseDSN(trimmed)
	if err != nil || strings.TrimSpace(cfg.DBName) == "" {
		return "", fmt.Errorf("%w: invalid mysql dsn format (database name is required)", ErrInvalidInput)
	}
	cfg.ParseTime = true
	cfg.Loc = time.UTC
	return cfg.FormatDSN(), nil
}

// MySQLStore 基于共享 *sql.DB 实现 9 张平台治理表（PlatformStore）与会话存储工厂分发（SessionStoreProvider）。
// 秘钥加解密完全收口在本实现内部，调用方不感知密文格式。
type MySQLStore struct {
	db             *sql.DB
	ownsDB         bool
	ring           *KeyRing
	sessionFactory *mysqlsession.Factory
}

var (
	_ PlatformStore        = (*MySQLStore)(nil)
	_ SessionStoreProvider = (*MySQLStore)(nil)
)

// OpenMySQL 打开独立 MySQL 连接池并构造 MySQLStore（Close 会关闭该连接池）。
func OpenMySQL(ctx context.Context, dsn string, ring *KeyRing) (*MySQLStore, error) {
	if ring == nil {
		return nil, fmt.Errorf("%w: key ring is required", ErrInvalidInput)
	}
	norm, err := NormalizeMySQLDSN(dsn)
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("mysql", norm)
	if err != nil {
		return nil, fmt.Errorf("storage: open mysql failed")
	}
	db.SetMaxOpenConns(defaultMaxOpenConns)
	db.SetMaxIdleConns(defaultMaxIdleConns)
	db.SetConnMaxLifetime(defaultConnLifetime)
	db.SetConnMaxIdleTime(defaultConnIdleTime)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("storage: ping mysql failed: %w", err)
	}
	st, err := NewMySQLStore(db, ring)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	st.ownsDB = true
	return st, nil
}

// NewMySQLStore 使用宿主传入的共享 *sql.DB 构造 MySQLStore（Close 不关闭外部连接池）。
func NewMySQLStore(db *sql.DB, ring *KeyRing) (*MySQLStore, error) {
	if db == nil {
		return nil, fmt.Errorf("%w: nil *sql.DB", ErrInvalidInput)
	}
	if ring == nil {
		return nil, fmt.Errorf("%w: nil key ring", ErrInvalidInput)
	}
	sf, err := mysqlsession.NewFactory(db)
	if err != nil {
		return nil, err
	}
	return &MySQLStore{
		db:             db,
		ownsDB:         false,
		ring:           ring,
		sessionFactory: sf,
	}, nil
}

// EnsureSchema 在共享库中幂等创建 SDK 2 张会话表（sessions/entries）与 9 张平台治理表。
func (s *MySQLStore) EnsureSchema(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := mysqlsession.EnsureSchema(ctx, s.db); err != nil {
		return err
	}
	for _, stmt := range strings.Split(PlatformSchemaSQL, ";") {
		q := strings.TrimSpace(stmt)
		if q == "" {
			continue
		}
		if _, err := s.db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("storage: ensure platform schema failed: %w", err)
		}
	}
	return nil
}

// Ping 检查 MySQL 连接池连通性。
func (s *MySQLStore) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

// Close 释放 MySQLStore 资源；仅当由 OpenMySQL 自行创建连接池时才关闭 *sql.DB。
func (s *MySQLStore) Close() error {
	if s.ownsDB && s.db != nil {
		return s.db.Close()
	}
	return nil
}

// ForRun 按 ephemeral 模式分发底层会话存储工厂：持久化复用共享 MySQL Factory，无痕单轮使用无状态内存工厂防止泄漏。
func (s *MySQLStore) ForRun(ephemeral bool) store.Factory {
	if ephemeral {
		return newEphemeralSessionFactory()
	}
	return s.sessionFactory
}

type ephemeralSessionFactory struct{}

func newEphemeralSessionFactory() store.Factory {
	return ephemeralSessionFactory{}
}

func (ephemeralSessionFactory) Create(ctx context.Context, header store.SessionHeader) (store.Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// memory.New 不把会话登记进任何全局 map，随单轮 Run 结束自动 GC。
	return memory.New(header)
}

func (ephemeralSessionFactory) Open(ctx context.Context, _ string) (store.Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, store.ErrNoEntry
}

// -----------------------------------------------------------------------------
// 业务档案（platform_apps）
// -----------------------------------------------------------------------------

const appSelectColumns = `app_id, name, token_hash, allowed_models, provider_configs, mcp_configs,
	allowed_nacos_groups, active_config_id, max_qps, max_concurrent_runs,
	max_user_concurrent_runs, daily_token_limit, status, created_at, updated_at`

func (s *MySQLStore) CreateApp(ctx context.Context, app App) (AppView, error) {
	app.AppID = strings.TrimSpace(app.AppID)
	app.Name = strings.TrimSpace(app.Name)
	app.TokenHash = strings.TrimSpace(app.TokenHash)
	if app.AppID == "" || app.Name == "" || app.TokenHash == "" {
		return AppView{}, fmt.Errorf("%w: app_id, name and token_hash are required", ErrInvalidInput)
	}
	if app.Status == "" {
		app.Status = AppStatusActive
	}
	if err := validateAppStatus(app.Status); err != nil {
		return AppView{}, err
	}
	if err := validateAppPolicyNumbers(app.AppPolicy); err != nil {
		return AppView{}, err
	}
	now := time.Now().UTC()
	app.CreatedAt = utcOrDefault(app.CreatedAt, now)
	app.UpdatedAt = utcOrDefault(app.UpdatedAt, app.CreatedAt)

	allowedModelsJSON, err := marshalStringSliceJSON(app.AllowedModels)
	if err != nil {
		return AppView{}, err
	}
	allowedGroupsJSON, err := marshalStringSliceJSON(app.AllowedNacosGroups)
	if err != nil {
		return AppView{}, err
	}
	provEnc, mcpEnc, err := s.encryptAppSecrets(app.AppID, app.ProviderConfigs, app.MCPConfigs)
	if err != nil {
		return AppView{}, err
	}

	_, err = s.db.ExecContext(ctx, `
		INSERT INTO platform_apps (
			app_id, name, token_hash, allowed_models, provider_configs, mcp_configs,
			allowed_nacos_groups, active_config_id, max_qps, max_concurrent_runs,
			max_user_concurrent_runs, daily_token_limit, status, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		app.AppID, app.Name, app.TokenHash, allowedModelsJSON, provEnc, mcpEnc,
		allowedGroupsJSON, toNullInt64(app.ActiveConfigID), app.MaxQPS, app.MaxConcurrentRuns,
		app.MaxUserConcurrentRuns, app.DailyTokenLimit, string(app.Status), app.CreatedAt, app.UpdatedAt,
	)
	if err != nil {
		if isDuplicateKey(err) {
			return AppView{}, fmt.Errorf("%w: app %q or token_hash already exists", ErrAlreadyExists, app.AppID)
		}
		return AppView{}, err
	}
	return app.View(), nil
}

func (s *MySQLStore) GetApp(ctx context.Context, appID string) (App, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return App{}, fmt.Errorf("%w: app_id is required", ErrInvalidInput)
	}
	row := s.db.QueryRowContext(ctx, `SELECT `+appSelectColumns+` FROM platform_apps WHERE app_id = ?`, appID)
	return s.scanAppRow(row)
}

func (s *MySQLStore) GetAppByTokenHash(ctx context.Context, tokenHash string) (App, error) {
	tokenHash = strings.TrimSpace(tokenHash)
	if tokenHash == "" {
		return App{}, fmt.Errorf("%w: token_hash is required", ErrInvalidInput)
	}
	row := s.db.QueryRowContext(ctx, `SELECT `+appSelectColumns+` FROM platform_apps WHERE token_hash = ?`, tokenHash)
	return s.scanAppRow(row)
}

func (s *MySQLStore) ListActiveApps(ctx context.Context) ([]App, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+appSelectColumns+` FROM platform_apps WHERE status = ? ORDER BY app_id ASC`,
		string(AppStatusActive),
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	out := []App{}
	for rows.Next() {
		app, err := s.scanAppRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, app)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *MySQLStore) ListApps(ctx context.Context, filter AppFilter) ([]AppView, int, error) {
	page, pageSize, err := normalizePage(filter.Page, filter.PageSize)
	if err != nil {
		return nil, 0, err
	}
	var where string
	var args []any
	if filter.Status != nil {
		if err := validateAppStatus(*filter.Status); err != nil {
			return nil, 0, err
		}
		where = " WHERE status = ?"
		args = append(args, string(*filter.Status))
	}

	var total int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM platform_apps`+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}

	offset := (page - 1) * pageSize
	queryArgs := append(append([]any{}, args...), pageSize, offset)
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+appSelectColumns+` FROM platform_apps`+where+` ORDER BY updated_at DESC, app_id ASC LIMIT ? OFFSET ?`,
		queryArgs...,
	)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()

	items := []AppView{}
	for rows.Next() {
		app, err := s.scanAppRow(rows)
		if err != nil {
			return nil, 0, err
		}
		items = append(items, app.View())
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

func (s *MySQLStore) PatchApp(ctx context.Context, appID string, patch AppPatch) (AppView, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return AppView{}, fmt.Errorf("%w: app_id is required", ErrInvalidInput)
	}
	var view AppView
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		row := tx.QueryRowContext(ctx, `SELECT `+appSelectColumns+` FROM platform_apps WHERE app_id = ? FOR UPDATE`, appID)
		app, err := s.scanAppRow(row)
		if err != nil {
			return err
		}
		if patch.AllowedModels != nil {
			app.AllowedModels = append([]string(nil), (*patch.AllowedModels)...)
		}
		if patch.AllowedNacosGroups != nil {
			app.AllowedNacosGroups = append([]string(nil), (*patch.AllowedNacosGroups)...)
		}
		if patch.ProviderConfigs != nil {
			app.ProviderConfigs = *patch.ProviderConfigs
		}
		if patch.MCPConfigs != nil {
			app.MCPConfigs = *patch.MCPConfigs
		}
		if patch.MaxQPS != nil {
			app.MaxQPS = *patch.MaxQPS
		}
		if patch.MaxConcurrentRuns != nil {
			app.MaxConcurrentRuns = *patch.MaxConcurrentRuns
		}
		if patch.MaxUserConcurrentRuns != nil {
			app.MaxUserConcurrentRuns = *patch.MaxUserConcurrentRuns
		}
		if patch.DailyTokenLimit != nil {
			app.DailyTokenLimit = *patch.DailyTokenLimit
		}
		if patch.Status != nil {
			if err := validateAppStatus(*patch.Status); err != nil {
				return err
			}
			app.Status = *patch.Status
		}
		if err := validateAppPolicyNumbers(app.AppPolicy); err != nil {
			return err
		}
		app.UpdatedAt = utcOrDefault(patch.UpdatedAt, time.Now().UTC())

		allowedModelsJSON, err := marshalStringSliceJSON(app.AllowedModels)
		if err != nil {
			return err
		}
		allowedGroupsJSON, err := marshalStringSliceJSON(app.AllowedNacosGroups)
		if err != nil {
			return err
		}
		// 写入路径统一使用活跃版本密钥加密，完成历史密文的平滑升级。
		provEnc, mcpEnc, err := s.encryptAppSecrets(app.AppID, app.ProviderConfigs, app.MCPConfigs)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `
			UPDATE platform_apps
			SET allowed_models = ?, provider_configs = ?, mcp_configs = ?,
				allowed_nacos_groups = ?, max_qps = ?, max_concurrent_runs = ?,
				max_user_concurrent_runs = ?, daily_token_limit = ?, status = ?, updated_at = ?
			WHERE app_id = ?`,
			allowedModelsJSON, provEnc, mcpEnc,
			allowedGroupsJSON, app.MaxQPS, app.MaxConcurrentRuns,
			app.MaxUserConcurrentRuns, app.DailyTokenLimit, string(app.Status), app.UpdatedAt,
			app.AppID,
		)
		if err != nil {
			return err
		}
		view = app.View()
		return nil
	})
	if err != nil {
		return AppView{}, err
	}
	return view, nil
}

func (s *MySQLStore) RotateAppToken(ctx context.Context, appID, newTokenHash string, rotatedAt time.Time) error {
	appID = strings.TrimSpace(appID)
	newTokenHash = strings.TrimSpace(newTokenHash)
	if appID == "" || newTokenHash == "" {
		return fmt.Errorf("%w: app_id and new_token_hash are required", ErrInvalidInput)
	}
	at := utcOrDefault(rotatedAt, time.Now().UTC())
	return s.withTx(ctx, func(tx *sql.Tx) error {
		var exists int
		if err := tx.QueryRowContext(ctx, `SELECT 1 FROM platform_apps WHERE app_id = ? FOR UPDATE`, appID).Scan(&exists); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		_, err := tx.ExecContext(ctx, `UPDATE platform_apps SET token_hash = ?, updated_at = ? WHERE app_id = ?`, newTokenHash, at, appID)
		if err != nil {
			if isDuplicateKey(err) {
				return fmt.Errorf("%w: token_hash already in use", ErrAlreadyExists)
			}
			return err
		}
		return nil
	})
}

// -----------------------------------------------------------------------------
// 配置与冷启动快照（platform_app_configs / platform_app_snapshots）
// -----------------------------------------------------------------------------

func (s *MySQLStore) CreateConfig(ctx context.Context, cfg AppConfig) (AppConfigSummary, error) {
	cfg.AppID = strings.TrimSpace(cfg.AppID)
	cfg.Name = strings.TrimSpace(cfg.Name)
	if cfg.AppID == "" || cfg.Name == "" {
		return AppConfigSummary{}, fmt.Errorf("%w: app_id and name are required", ErrInvalidInput)
	}
	if cfg.ConfigMode != ConfigModeInline && cfg.ConfigMode != ConfigModeNacos {
		return AppConfigSummary{}, fmt.Errorf("%w: invalid config_mode %q", ErrInvalidInput, cfg.ConfigMode)
	}
	cfg.CreatedAt = utcOrDefault(cfg.CreatedAt, time.Now().UTC())

	res, err := s.db.ExecContext(ctx, `
		INSERT INTO platform_app_configs (
			app_id, name, config_mode, config_yaml, nacos_namespace, nacos_group, nacos_data_id, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		cfg.AppID, cfg.Name, string(cfg.ConfigMode),
		toNullString(cfg.ConfigYAML), toNullString(cfg.NacosNamespace),
		toNullString(cfg.NacosGroup), toNullString(cfg.NacosDataID), cfg.CreatedAt,
	)
	if err != nil {
		return AppConfigSummary{}, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return AppConfigSummary{}, err
	}
	return AppConfigSummary{
		ID:             id,
		Name:           cfg.Name,
		ConfigMode:     cfg.ConfigMode,
		NacosNamespace: cloneStringPtr(cfg.NacosNamespace),
		NacosGroup:     cloneStringPtr(cfg.NacosGroup),
		NacosDataID:    cloneStringPtr(cfg.NacosDataID),
		CreatedAt:      cfg.CreatedAt,
	}, nil
}

func (s *MySQLStore) GetConfig(ctx context.Context, appID string, configID int64) (AppConfig, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" || configID <= 0 {
		return AppConfig{}, fmt.Errorf("%w: app_id and positive config_id are required", ErrInvalidInput)
	}
	var (
		cfg        AppConfig
		mode       string
		configYAML sql.NullString
		ns, grp    sql.NullString
		dataID     sql.NullString
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT id, app_id, name, config_mode, config_yaml, nacos_namespace, nacos_group, nacos_data_id, created_at
		FROM platform_app_configs
		WHERE app_id = ? AND id = ?`, appID, configID,
	).Scan(&cfg.ID, &cfg.AppID, &cfg.Name, &mode, &configYAML, &ns, &grp, &dataID, &cfg.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return AppConfig{}, ErrNotFound
	}
	if err != nil {
		return AppConfig{}, err
	}
	cfg.ConfigMode = ConfigMode(mode)
	cfg.ConfigYAML = fromNullString(configYAML)
	cfg.NacosNamespace = fromNullString(ns)
	cfg.NacosGroup = fromNullString(grp)
	cfg.NacosDataID = fromNullString(dataID)
	return cfg, nil
}

func (s *MySQLStore) ListConfigs(ctx context.Context, appID string, page, pageSize int) ([]AppConfigSummary, int, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return nil, 0, fmt.Errorf("%w: app_id is required", ErrInvalidInput)
	}
	page, pageSize, err := normalizePage(page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	var total int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM platform_app_configs WHERE app_id = ?`, appID).Scan(&total); err != nil {
		return nil, 0, err
	}
	offset := (page - 1) * pageSize
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, name, config_mode, nacos_namespace, nacos_group, nacos_data_id, created_at
		FROM platform_app_configs
		WHERE app_id = ?
		ORDER BY created_at DESC, id DESC
		LIMIT ? OFFSET ?`, appID, pageSize, offset,
	)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()

	items := []AppConfigSummary{}
	for rows.Next() {
		var (
			item    AppConfigSummary
			mode    string
			ns, grp sql.NullString
			dataID  sql.NullString
		)
		if err := rows.Scan(&item.ID, &item.Name, &mode, &ns, &grp, &dataID, &item.CreatedAt); err != nil {
			return nil, 0, err
		}
		item.ConfigMode = ConfigMode(mode)
		item.NacosNamespace = fromNullString(ns)
		item.NacosGroup = fromNullString(grp)
		item.NacosDataID = fromNullString(dataID)
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

func (s *MySQLStore) SetActiveConfig(ctx context.Context, appID string, configID int64) error {
	appID = strings.TrimSpace(appID)
	if appID == "" || configID <= 0 {
		return fmt.Errorf("%w: app_id and positive config_id are required", ErrInvalidInput)
	}
	return s.withTx(ctx, func(tx *sql.Tx) error {
		var exists int
		if err := tx.QueryRowContext(ctx, `SELECT 1 FROM platform_apps WHERE app_id = ? FOR UPDATE`, appID).Scan(&exists); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		// 校验目标配置存在且归属当前 app_id，防悬空或跨租户绑定。
		if err := tx.QueryRowContext(ctx, `SELECT 1 FROM platform_app_configs WHERE id = ? AND app_id = ?`, configID, appID).Scan(&exists); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		_, err := tx.ExecContext(ctx, `UPDATE platform_apps SET active_config_id = ?, updated_at = ? WHERE app_id = ?`, configID, time.Now().UTC(), appID)
		return err
	})
}

func (s *MySQLStore) GetSnapshot(ctx context.Context, appID string) (AppSnapshot, error) {
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return AppSnapshot{}, fmt.Errorf("%w: app_id is required", ErrInvalidInput)
	}
	var snap AppSnapshot
	err := s.db.QueryRowContext(ctx, `
		SELECT app_id, config_id, resolved_yaml, skill_manifest, updated_at
		FROM platform_app_snapshots
		WHERE app_id = ?`, appID,
	).Scan(&snap.AppID, &snap.ConfigID, &snap.ResolvedYAML, &snap.SkillManifest, &snap.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return AppSnapshot{}, ErrNotFound
	}
	if err != nil {
		return AppSnapshot{}, err
	}
	return snap, nil
}

func (s *MySQLStore) UpsertSnapshot(ctx context.Context, snap AppSnapshot) error {
	snap.AppID = strings.TrimSpace(snap.AppID)
	if snap.AppID == "" || snap.ConfigID <= 0 {
		return fmt.Errorf("%w: app_id and positive config_id are required", ErrInvalidInput)
	}
	snap.UpdatedAt = utcOrDefault(snap.UpdatedAt, time.Now().UTC())
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO platform_app_snapshots (app_id, config_id, resolved_yaml, skill_manifest, updated_at)
		VALUES (?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE
			config_id = VALUES(config_id),
			resolved_yaml = VALUES(resolved_yaml),
			skill_manifest = VALUES(skill_manifest),
			updated_at = VALUES(updated_at)`,
		snap.AppID, snap.ConfigID, snap.ResolvedYAML, snap.SkillManifest, snap.UpdatedAt,
	)
	return err
}

// -----------------------------------------------------------------------------
// 沙箱账号映射（platform_sandbox_accounts）
// -----------------------------------------------------------------------------

func (s *MySQLStore) GetOrCreateSandboxAccount(ctx context.Context, appID, userID string, initFn func(ctx context.Context) (SandboxAccount, error)) (SandboxAccount, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	if appID == "" || userID == "" {
		return SandboxAccount{}, fmt.Errorf("%w: app_id and user_id are required", ErrInvalidInput)
	}
	if acc, err := s.getSandboxAccountByAppUser(ctx, appID, userID); err == nil {
		return acc, nil
	} else if !errors.Is(err, ErrNotFound) {
		return SandboxAccount{}, err
	}

	if initFn == nil {
		return SandboxAccount{}, fmt.Errorf("%w: initFn is required when sandbox account does not exist", ErrInvalidInput)
	}
	// 在数据库事务/锁之外调用外部 ShellBerth 初始化回调，避免持锁等待远端网络 I/O。
	acc, err := initFn(ctx)
	if err != nil {
		return SandboxAccount{}, err
	}
	acc.AccountID = strings.TrimSpace(acc.AccountID)
	if acc.AccountID == "" {
		return SandboxAccount{}, fmt.Errorf("%w: sandbox account_id is required", ErrInvalidInput)
	}
	acc.AppID = appID
	acc.UserID = userID
	acc.UpdatedAt = utcOrDefault(acc.UpdatedAt, time.Now().UTC())

	apiKeyEnc, err := s.ring.EncryptString(aadSandboxAPIKey(acc.AppID, acc.UserID, acc.AccountID), acc.APIKey)
	if err != nil {
		return SandboxAccount{}, err
	}
	_, err = s.db.ExecContext(ctx, `
		INSERT INTO platform_sandbox_accounts (account_id, app_id, user_id, api_key_enc, updated_at)
		VALUES (?, ?, ?, ?, ?)`,
		acc.AccountID, acc.AppID, acc.UserID, apiKeyEnc, acc.UpdatedAt,
	)
	if err != nil {
		if isDuplicateKey(err) {
			// 并发首次创建撞上 uk_app_user 时回读胜出方记录；若撞的是跨租户主键 account_id 冲突则按 ErrAlreadyExists 返回。
			existing, getErr := s.getSandboxAccountByAppUser(ctx, appID, userID)
			if errors.Is(getErr, ErrNotFound) {
				return SandboxAccount{}, fmt.Errorf("%w: sandbox account_id %q already exists", ErrAlreadyExists, acc.AccountID)
			}
			return existing, getErr
		}
		return SandboxAccount{}, err
	}
	return acc, nil
}

func (s *MySQLStore) getSandboxAccountByAppUser(ctx context.Context, appID, userID string) (SandboxAccount, error) {
	row := s.db.QueryRowContext(ctx, `
		SELECT account_id, app_id, user_id, api_key_enc, updated_at
		FROM platform_sandbox_accounts
		WHERE app_id = ? AND user_id = ?`, appID, userID,
	)
	return s.scanSandboxAccountRow(row)
}

func (s *MySQLStore) TouchSandboxAccount(ctx context.Context, accountID string, at time.Time) error {
	return s.touchUpdatedAt(ctx,
		`SELECT 1 FROM platform_sandbox_accounts WHERE account_id = ? FOR UPDATE`,
		`UPDATE platform_sandbox_accounts SET updated_at = ? WHERE account_id = ?`,
		"account_id", accountID, at,
	)
}

func (s *MySQLStore) ListStaleSandboxAccounts(ctx context.Context, inactiveBefore time.Time) ([]SandboxAccount, error) {
	if inactiveBefore.IsZero() {
		return nil, fmt.Errorf("%w: inactiveBefore is required", ErrInvalidInput)
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT account_id, app_id, user_id, api_key_enc, updated_at
		FROM platform_sandbox_accounts
		WHERE updated_at < ?
		ORDER BY updated_at ASC, account_id ASC`, inactiveBefore.UTC(),
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	out := []SandboxAccount{}
	for rows.Next() {
		acc, err := s.scanSandboxAccountRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, acc)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

func (s *MySQLStore) DeleteSandboxAccount(ctx context.Context, accountID string) error {
	accountID = strings.TrimSpace(accountID)
	if accountID == "" {
		return fmt.Errorf("%w: account_id is required", ErrInvalidInput)
	}
	res, err := s.db.ExecContext(ctx, `DELETE FROM platform_sandbox_accounts WHERE account_id = ?`, accountID)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	return nil
}

// -----------------------------------------------------------------------------
// 会话归属与 Run 生命周期（sessions + platform_sessions / platform_runs）
// -----------------------------------------------------------------------------

func (s *MySQLStore) CreatePersistentSession(ctx context.Context, rec SessionRecord, header store.SessionHeader) (SessionView, error) {
	rec.SessionID = strings.TrimSpace(rec.SessionID)
	rec.AppID = strings.TrimSpace(rec.AppID)
	rec.UserID = strings.TrimSpace(rec.UserID)
	rec.AgentID = strings.TrimSpace(rec.AgentID)
	if rec.SessionID == "" || rec.AppID == "" || rec.UserID == "" || rec.AgentID == "" {
		return SessionView{}, fmt.Errorf("%w: session_id, app_id, user_id and agent_id are required", ErrInvalidInput)
	}
	header.ID = strings.TrimSpace(header.ID)
	if header.ID == "" {
		header.ID = rec.SessionID
	} else if header.ID != rec.SessionID {
		return SessionView{}, fmt.Errorf("%w: session header id mismatches session_id", ErrInvalidInput)
	}
	if header.Version == 0 {
		header.Version = store.CurrentVersion
	}
	if header.Version != store.CurrentVersion {
		return SessionView{}, store.ErrUnsupportedVersion
	}
	if rec.Status == "" {
		rec.Status = SessionStatusActive
	}
	if rec.Status != SessionStatusActive && rec.Status != SessionStatusArchived {
		return SessionView{}, fmt.Errorf("%w: invalid session status %q", ErrInvalidInput, rec.Status)
	}

	now := time.Now().UTC()
	rec.CreatedAt = utcOrDefault(rec.CreatedAt, now)
	rec.UpdatedAt = utcOrDefault(rec.UpdatedAt, rec.CreatedAt)
	header.CreatedAt = utcOrDefault(header.CreatedAt, rec.CreatedAt)

	err := s.withTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO sessions (id, version, cwd, created_at, parent_session, profile, leaf_id) VALUES (?, ?, ?, ?, ?, ?, '')`,
			header.ID, header.Version, header.Cwd, header.CreatedAt, header.ParentSession, header.Profile,
		); err != nil {
			if isDuplicateKey(err) {
				return fmt.Errorf("%w: session %q already exists", ErrAlreadyExists, rec.SessionID)
			}
			return err
		}
		if _, err := tx.ExecContext(ctx, `
			INSERT INTO platform_sessions (session_id, app_id, user_id, agent_id, title, status, created_at, updated_at)
			VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
			rec.SessionID, rec.AppID, rec.UserID, rec.AgentID, rec.Title, string(rec.Status), rec.CreatedAt, rec.UpdatedAt,
		); err != nil {
			if isDuplicateKey(err) {
				return fmt.Errorf("%w: session %q already exists", ErrAlreadyExists, rec.SessionID)
			}
			return err
		}
		return nil
	})
	if err != nil {
		return SessionView{}, err
	}
	updated := rec.UpdatedAt
	return SessionView{
		SessionID: rec.SessionID,
		AgentID:   rec.AgentID,
		Title:     rec.Title,
		Status:    rec.Status,
		CreatedAt: rec.CreatedAt,
		UpdatedAt: &updated,
	}, nil
}

func (s *MySQLStore) GetSession(ctx context.Context, appID, userID, sessionID string) (SessionRecord, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	if appID == "" || userID == "" || sessionID == "" {
		return SessionRecord{}, fmt.Errorf("%w: app_id, user_id and session_id are required", ErrInvalidInput)
	}
	var (
		rec    SessionRecord
		status string
	)
	err := s.db.QueryRowContext(ctx, `
		SELECT session_id, app_id, user_id, agent_id, title, status, created_at, updated_at
		FROM platform_sessions
		WHERE session_id = ?`, sessionID,
	).Scan(&rec.SessionID, &rec.AppID, &rec.UserID, &rec.AgentID, &rec.Title, &status, &rec.CreatedAt, &rec.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return SessionRecord{}, ErrNotFound
	}
	if err != nil {
		return SessionRecord{}, err
	}
	rec.Status = SessionStatus(status)
	if rec.AppID != appID || rec.UserID != userID {
		return SessionRecord{}, ErrForbidden
	}
	return rec, nil
}

func (s *MySQLStore) ListSessions(ctx context.Context, appID, userID string, status SessionStatus, page, pageSize int) ([]SessionView, int, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	if appID == "" || userID == "" {
		return nil, 0, fmt.Errorf("%w: app_id and user_id are required", ErrInvalidInput)
	}
	page, pageSize, err := normalizePage(page, pageSize)
	if err != nil {
		return nil, 0, err
	}
	where := " WHERE app_id = ? AND user_id = ?"
	args := []any{appID, userID}
	if status != "" {
		if status != SessionStatusActive && status != SessionStatusArchived {
			return nil, 0, fmt.Errorf("%w: invalid session status %q", ErrInvalidInput, status)
		}
		where += " AND status = ?"
		args = append(args, string(status))
	}

	var total int
	if err := s.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM platform_sessions`+where, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	offset := (page - 1) * pageSize
	queryArgs := append(append([]any{}, args...), pageSize, offset)
	rows, err := s.db.QueryContext(ctx, `
		SELECT session_id, agent_id, title, status, created_at, updated_at
		FROM platform_sessions`+where+`
		ORDER BY updated_at DESC, session_id DESC
		LIMIT ? OFFSET ?`, queryArgs...,
	)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = rows.Close() }()

	items := []SessionView{}
	for rows.Next() {
		var (
			item      SessionView
			st        string
			updatedAt time.Time
		)
		if err := rows.Scan(&item.SessionID, &item.AgentID, &item.Title, &st, &item.CreatedAt, &updatedAt); err != nil {
			return nil, 0, err
		}
		item.Status = SessionStatus(st)
		item.UpdatedAt = &updatedAt
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return items, total, nil
}

func (s *MySQLStore) ArchiveSession(ctx context.Context, appID, userID, sessionID string, at time.Time) (SessionView, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	if appID == "" || userID == "" || sessionID == "" {
		return SessionView{}, fmt.Errorf("%w: app_id, user_id and session_id are required", ErrInvalidInput)
	}
	ts := utcOrDefault(at, time.Now().UTC())
	var view SessionView
	err := s.withTx(ctx, func(tx *sql.Tx) error {
		var (
			rec    SessionRecord
			status string
		)
		err := tx.QueryRowContext(ctx, `
			SELECT session_id, app_id, user_id, agent_id, title, status, created_at, updated_at
			FROM platform_sessions
			WHERE session_id = ? FOR UPDATE`, sessionID,
		).Scan(&rec.SessionID, &rec.AppID, &rec.UserID, &rec.AgentID, &rec.Title, &status, &rec.CreatedAt, &rec.UpdatedAt)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		if rec.AppID != appID || rec.UserID != userID {
			return ErrForbidden
		}
		rec.Status = SessionStatus(status)
		if rec.Status != SessionStatusArchived {
			if _, err := tx.ExecContext(ctx,
				`UPDATE platform_sessions SET status = ?, updated_at = ? WHERE session_id = ?`,
				string(SessionStatusArchived), ts, sessionID,
			); err != nil {
				return err
			}
			rec.Status = SessionStatusArchived
			rec.UpdatedAt = ts
		}
		u := rec.UpdatedAt
		view = SessionView{
			SessionID: rec.SessionID,
			AgentID:   rec.AgentID,
			Title:     rec.Title,
			Status:    rec.Status,
			CreatedAt: rec.CreatedAt,
			UpdatedAt: &u,
		}
		return nil
	})
	if err != nil {
		return SessionView{}, err
	}
	return view, nil
}

func (s *MySQLStore) TouchSession(ctx context.Context, sessionID string, at time.Time) error {
	return s.touchUpdatedAt(ctx,
		`SELECT 1 FROM platform_sessions WHERE session_id = ? FOR UPDATE`,
		`UPDATE platform_sessions SET updated_at = ? WHERE session_id = ?`,
		"session_id", sessionID, at,
	)
}

func (s *MySQLStore) touchUpdatedAt(ctx context.Context, lockSQL, updateSQL, fieldName, id string, at time.Time) error {
	id = strings.TrimSpace(id)
	if id == "" {
		return fmt.Errorf("%w: %s is required", ErrInvalidInput, fieldName)
	}
	ts := utcOrDefault(at, time.Now().UTC())
	return s.withTx(ctx, func(tx *sql.Tx) error {
		var exists int
		if err := tx.QueryRowContext(ctx, lockSQL, id).Scan(&exists); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		_, err := tx.ExecContext(ctx, updateSQL, ts, id)
		return err
	})
}

func (s *MySQLStore) CreateRun(ctx context.Context, run RunRecord) error {
	run.RunID = strings.TrimSpace(run.RunID)
	run.AppID = strings.TrimSpace(run.AppID)
	run.UserID = strings.TrimSpace(run.UserID)
	run.SessionID = strings.TrimSpace(run.SessionID)
	run.AgentID = strings.TrimSpace(run.AgentID)
	if run.RunID == "" || run.AppID == "" || run.UserID == "" || run.SessionID == "" || run.AgentID == "" {
		return fmt.Errorf("%w: run_id, app_id, user_id, session_id and agent_id are required", ErrInvalidInput)
	}
	if run.Status == "" {
		run.Status = RunStatusRunning
	}
	if err := validateRunStatus(run.Status, false); err != nil {
		return err
	}
	run.StartedAt = utcOrDefault(run.StartedAt, time.Now().UTC())

	_, err := s.db.ExecContext(ctx, `
		INSERT INTO platform_runs (
			run_id, app_id, user_id, session_id, agent_id, ephemeral, instance_id,
			status, stop_reason, error_message, input_tokens, output_tokens,
			cache_read_tokens, cache_write_tokens, started_at, settled_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		run.RunID, run.AppID, run.UserID, run.SessionID, run.AgentID, run.Ephemeral, run.InstanceID,
		string(run.Status), run.StopReason, toNullStringValue(run.ErrorMessage),
		run.InputTokens, run.OutputTokens, run.CacheReadTokens, run.CacheWriteTokens,
		run.StartedAt, toNullTime(run.SettledAt),
	)
	if err != nil {
		if isDuplicateKey(err) {
			return fmt.Errorf("%w: run %q already exists", ErrAlreadyExists, run.RunID)
		}
		return err
	}
	return nil
}

func (s *MySQLStore) FinishRun(ctx context.Context, runID string, finish RunFinish) error {
	runID = strings.TrimSpace(runID)
	if runID == "" {
		return fmt.Errorf("%w: run_id is required", ErrInvalidInput)
	}
	if err := validateRunStatus(finish.Status, true); err != nil {
		return err
	}
	settledAt := utcOrDefault(finish.SettledAt, time.Now().UTC())
	return s.withTx(ctx, func(tx *sql.Tx) error {
		var exists int
		if err := tx.QueryRowContext(ctx, `SELECT 1 FROM platform_runs WHERE run_id = ? FOR UPDATE`, runID).Scan(&exists); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			return err
		}
		_, err := tx.ExecContext(ctx, `
			UPDATE platform_runs
			SET status = ?, stop_reason = ?, error_message = ?,
				input_tokens = ?, output_tokens = ?, cache_read_tokens = ?, cache_write_tokens = ?,
				settled_at = ?
			WHERE run_id = ?`,
			string(finish.Status), finish.StopReason, toNullStringValue(finish.ErrorMessage),
			finish.InputTokens, finish.OutputTokens, finish.CacheReadTokens, finish.CacheWriteTokens,
			settledAt, runID,
		)
		return err
	})
}

func (s *MySQLStore) ConvergeStaleRuns(ctx context.Context, errMessage string, at time.Time) (int64, error) {
	if strings.TrimSpace(errMessage) == "" {
		errMessage = "server restarted"
	}
	ts := utcOrDefault(at, time.Now().UTC())
	// Phase 1 单实例启动全量收敛（不按 instance_id 过滤），同时补齐 stop_reason 与 settled_at。
	res, err := s.db.ExecContext(ctx, `
		UPDATE platform_runs
		SET status = ?, stop_reason = ?, error_message = ?, settled_at = ?
		WHERE status = ?`,
		string(RunStatusError), "error", errMessage, ts, string(RunStatusRunning),
	)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// -----------------------------------------------------------------------------
// 日配额计数与审计流水（platform_daily_usage / platform_usage_logs / platform_approval_logs）
// -----------------------------------------------------------------------------

func (s *MySQLStore) GetDailyUsage(ctx context.Context, appID, statDate string) (int64, error) {
	appID = strings.TrimSpace(appID)
	statDate = strings.TrimSpace(statDate)
	if appID == "" || validateStatDate(statDate) != nil {
		return 0, fmt.Errorf("%w: app_id and YYYY-MM-DD stat_date are required", ErrInvalidInput)
	}
	var used int64
	err := s.db.QueryRowContext(ctx,
		`SELECT tokens_used FROM platform_daily_usage WHERE app_id = ? AND stat_date = ?`,
		appID, statDate,
	).Scan(&used)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	return used, nil
}

func (s *MySQLStore) AddDailyUsage(ctx context.Context, appID, statDate string, deltaTokens int64, at time.Time) (int64, error) {
	appID = strings.TrimSpace(appID)
	statDate = strings.TrimSpace(statDate)
	if appID == "" || validateStatDate(statDate) != nil || deltaTokens < 0 {
		return 0, fmt.Errorf("%w: invalid daily usage arguments", ErrInvalidInput)
	}
	ts := utcOrDefault(at, time.Now().UTC())
	var total int64
	var lastErr error
	// 跨日首次并发写同一 (app_id, stat_date) 主键时 InnoDB 可能触发 1213 死锁，做有限退避重试。
	for attempt := 0; attempt < deadlockMaxRetries; attempt++ {
		lastErr = s.withTx(ctx, func(tx *sql.Tx) error {
			if _, err := tx.ExecContext(ctx, `
				INSERT INTO platform_daily_usage (app_id, stat_date, tokens_used, updated_at)
				VALUES (?, ?, ?, ?)
				ON DUPLICATE KEY UPDATE
					tokens_used = tokens_used + VALUES(tokens_used),
					updated_at = VALUES(updated_at)`,
				appID, statDate, deltaTokens, ts,
			); err != nil {
				return err
			}
			return tx.QueryRowContext(ctx,
				`SELECT tokens_used FROM platform_daily_usage WHERE app_id = ? AND stat_date = ?`,
				appID, statDate,
			).Scan(&total)
		})
		if lastErr == nil {
			return total, nil
		}
		if !isDeadlock(lastErr) || attempt == deadlockMaxRetries-1 {
			return 0, lastErr
		}
		backoff := time.Duration(5<<attempt) * time.Millisecond
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, ctx.Err()
		case <-timer.C:
		}
	}
	return 0, lastErr
}

func (s *MySQLStore) AppendUsageLog(ctx context.Context, log UsageLog) error {
	log.RunID = strings.TrimSpace(log.RunID)
	log.AppID = strings.TrimSpace(log.AppID)
	log.UserID = strings.TrimSpace(log.UserID)
	log.SessionID = strings.TrimSpace(log.SessionID)
	log.AgentID = strings.TrimSpace(log.AgentID)
	if log.RunID == "" || log.AppID == "" || log.UserID == "" || log.SessionID == "" || log.AgentID == "" {
		return fmt.Errorf("%w: usage log identifiers are required", ErrInvalidInput)
	}
	if log.UsageType != UsageTypeInference && log.UsageType != UsageTypeCompaction {
		return fmt.Errorf("%w: invalid usage_type %q", ErrInvalidInput, log.UsageType)
	}
	log.CreatedAt = utcOrDefault(log.CreatedAt, time.Now().UTC())

	_, err := s.db.ExecContext(ctx, `
		INSERT INTO platform_usage_logs (
			run_id, app_id, user_id, session_id, agent_id, usage_type, provider, model,
			input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
			duration_ms, status, trace_id, created_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		log.RunID, log.AppID, log.UserID, log.SessionID, log.AgentID, string(log.UsageType),
		log.Provider, log.Model,
		log.InputTokens, log.OutputTokens, log.CacheReadTokens, log.CacheWriteTokens,
		log.DurationMS, log.Status, log.TraceID, log.CreatedAt,
	)
	return err
}

func (s *MySQLStore) AppendApprovalLog(ctx context.Context, log ApprovalLog) error {
	log.RunID = strings.TrimSpace(log.RunID)
	log.AppID = strings.TrimSpace(log.AppID)
	log.UserID = strings.TrimSpace(log.UserID)
	log.SessionID = strings.TrimSpace(log.SessionID)
	log.ToolCallID = strings.TrimSpace(log.ToolCallID)
	log.ToolName = strings.TrimSpace(log.ToolName)
	if log.RunID == "" || log.AppID == "" || log.UserID == "" || log.SessionID == "" || log.ToolCallID == "" || log.ToolName == "" {
		return fmt.Errorf("%w: approval log identifiers are required", ErrInvalidInput)
	}
	switch log.Decision {
	case ApprovalDecisionApproved, ApprovalDecisionRejected, ApprovalDecisionTimeout, ApprovalDecisionAborted:
	default:
		return fmt.Errorf("%w: invalid approval decision %q", ErrInvalidInput, log.Decision)
	}
	argsJSON := strings.TrimSpace(log.Arguments)
	if argsJSON == "" {
		argsJSON = "{}"
	}
	if !json.Valid([]byte(argsJSON)) {
		return fmt.Errorf("%w: approval arguments must be valid json", ErrInvalidInput)
	}
	now := time.Now().UTC()
	log.CreatedAt = utcOrDefault(log.CreatedAt, now)
	log.DecidedAt = utcOrDefault(log.DecidedAt, now)

	_, err := s.db.ExecContext(ctx, `
		INSERT INTO platform_approval_logs (
			run_id, app_id, user_id, session_id, tool_call_id, tool_name,
			arguments, decision, reason, created_at, decided_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		log.RunID, log.AppID, log.UserID, log.SessionID, log.ToolCallID, log.ToolName,
		argsJSON, string(log.Decision), toNullStringValue(log.Reason), log.CreatedAt, log.DecidedAt,
	)
	return err
}

// -----------------------------------------------------------------------------
// 内部扫描、加密辅助与类型转换
// -----------------------------------------------------------------------------

type rowScanner interface {
	Scan(dest ...any) error
}

func (s *MySQLStore) withTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *MySQLStore) scanAppRow(sc rowScanner) (App, error) {
	var (
		app              App
		allowedModelsRaw []byte
		providerEnc      string
		mcpEnc           string
		allowedGroupsRaw []byte
		activeConfigID   sql.NullInt64
		status           string
	)
	err := sc.Scan(
		&app.AppID, &app.Name, &app.TokenHash, &allowedModelsRaw, &providerEnc, &mcpEnc,
		&allowedGroupsRaw, &activeConfigID, &app.MaxQPS, &app.MaxConcurrentRuns,
		&app.MaxUserConcurrentRuns, &app.DailyTokenLimit, &status, &app.CreatedAt, &app.UpdatedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return App{}, ErrNotFound
	}
	if err != nil {
		return App{}, err
	}
	if err := unmarshalStringSliceJSON(allowedModelsRaw, &app.AllowedModels); err != nil {
		return App{}, err
	}
	if err := unmarshalStringSliceJSON(allowedGroupsRaw, &app.AllowedNacosGroups); err != nil {
		return App{}, err
	}
	app.ProviderConfigs = make(map[string]ProviderCredential)
	if err := s.ring.DecryptJSON(aadProviderConfigs(app.AppID), providerEnc, &app.ProviderConfigs); err != nil {
		return App{}, err
	}
	app.MCPConfigs = make(map[string]MCPCredential)
	if err := s.ring.DecryptJSON(aadMCPConfigs(app.AppID), mcpEnc, &app.MCPConfigs); err != nil {
		return App{}, err
	}
	if activeConfigID.Valid {
		v := activeConfigID.Int64
		app.ActiveConfigID = &v
	}
	app.Status = AppStatus(status)
	return app, nil
}

func (s *MySQLStore) scanSandboxAccountRow(sc rowScanner) (SandboxAccount, error) {
	var (
		acc       SandboxAccount
		apiKeyEnc string
	)
	err := sc.Scan(&acc.AccountID, &acc.AppID, &acc.UserID, &apiKeyEnc, &acc.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return SandboxAccount{}, ErrNotFound
	}
	if err != nil {
		return SandboxAccount{}, err
	}
	plain, err := s.ring.DecryptString(aadSandboxAPIKey(acc.AppID, acc.UserID, acc.AccountID), apiKeyEnc)
	if err != nil {
		return SandboxAccount{}, err
	}
	acc.APIKey = plain
	return acc, nil
}

func (s *MySQLStore) encryptAppSecrets(appID string, providers map[string]ProviderCredential, mcps map[string]MCPCredential) (string, string, error) {
	if providers == nil {
		providers = map[string]ProviderCredential{}
	}
	if mcps == nil {
		mcps = map[string]MCPCredential{}
	}
	provEnc, err := s.ring.EncryptJSON(aadProviderConfigs(appID), providers)
	if err != nil {
		return "", "", err
	}
	mcpEnc, err := s.ring.EncryptJSON(aadMCPConfigs(appID), mcps)
	if err != nil {
		return "", "", err
	}
	return provEnc, mcpEnc, nil
}

func aadProviderConfigs(appID string) []byte {
	return []byte("platform_apps:" + appID + ":provider_configs")
}

func aadMCPConfigs(appID string) []byte {
	return []byte("platform_apps:" + appID + ":mcp_configs")
}

func aadSandboxAPIKey(appID, userID, accountID string) []byte {
	return []byte(fmt.Sprintf("platform_sandbox_accounts:%d:%s:%d:%s:%s:api_key", len(appID), appID, len(userID), userID, accountID))
}

func isDuplicateKey(err error) bool {
	var me *mysqldriver.MySQLError
	return errors.As(err, &me) && me.Number == mysqlErrDuplicateKey
}

func isDeadlock(err error) bool {
	var me *mysqldriver.MySQLError
	return errors.As(err, &me) && me.Number == mysqlErrDeadlock
}

func validateRunStatus(status RunStatus, terminalOnly bool) error {
	switch status {
	case RunStatusSettled, RunStatusAborted, RunStatusError:
		return nil
	case RunStatusRunning:
		if terminalOnly {
			return fmt.Errorf("%w: finish run status cannot be %q", ErrInvalidInput, status)
		}
		return nil
	default:
		return fmt.Errorf("%w: invalid run status %q", ErrInvalidInput, status)
	}
}

func normalizePage(page, pageSize int) (int, int, error) {
	if page == 0 {
		page = 1
	}
	if pageSize == 0 {
		pageSize = defaultPageSize
	}
	if page < 1 || pageSize < 1 || pageSize > maxPageSize {
		return 0, 0, fmt.Errorf("%w: invalid pagination page=%d page_size=%d", ErrInvalidInput, page, pageSize)
	}
	return page, pageSize, nil
}

func validateAppStatus(status AppStatus) error {
	if status != AppStatusActive && status != AppStatusDisabled {
		return fmt.Errorf("%w: invalid app status %q", ErrInvalidInput, status)
	}
	return nil
}

func validateAppPolicyNumbers(p AppPolicy) error {
	if p.MaxQPS < 0 || p.MaxConcurrentRuns < 0 || p.MaxUserConcurrentRuns < 0 || p.DailyTokenLimit < 0 {
		return fmt.Errorf("%w: app policy limits must be non-negative", ErrInvalidInput)
	}
	return nil
}

func validateStatDate(statDate string) error {
	if len(statDate) != len("2006-01-02") {
		return ErrInvalidInput
	}
	_, err := time.Parse("2006-01-02", statDate)
	return err
}

func marshalStringSliceJSON(in []string) (string, error) {
	if in == nil {
		in = []string{}
	}
	raw, err := json.Marshal(in)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func unmarshalStringSliceJSON(raw []byte, dst *[]string) error {
	if len(raw) == 0 {
		*dst = []string{}
		return nil
	}
	var out []string
	if err := json.Unmarshal(raw, &out); err != nil {
		return err
	}
	if out == nil {
		out = []string{}
	}
	*dst = out
	return nil
}

func utcOrDefault(ts, fallback time.Time) time.Time {
	if ts.IsZero() {
		return fallback.UTC()
	}
	return ts.UTC()
}

func toNullInt64(p *int64) sql.NullInt64 {
	if p == nil {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: *p, Valid: true}
}

func toNullString(p *string) sql.NullString {
	if p == nil {
		return sql.NullString{}
	}
	return sql.NullString{String: *p, Valid: true}
}

func toNullStringValue(s string) sql.NullString {
	if s == "" {
		return sql.NullString{}
	}
	return sql.NullString{String: s, Valid: true}
}

func fromNullString(ns sql.NullString) *string {
	if !ns.Valid {
		return nil
	}
	v := ns.String
	return &v
}

func cloneStringPtr(p *string) *string {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

func toNullTime(t *time.Time) sql.NullTime {
	if t == nil || t.IsZero() {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: t.UTC(), Valid: true}
}
