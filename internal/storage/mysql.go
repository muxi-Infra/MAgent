package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	mysqldriver "github.com/go-sql-driver/mysql"
)

// EnsureSchema 幂等创建七张治理表并校验租户列排序规则，不要求 DSN 开启 multiStatements。
// SDK 的 sessions 和 entries 另由 mysqlstore.EnsureSchema 创建。
func EnsureSchema(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return ErrInvalidInput
	}
	var ddl strings.Builder
	for line := range strings.Lines(PlatformSchemaSQL) {
		if !strings.HasPrefix(strings.TrimSpace(line), "--") {
			ddl.WriteString(line)
		}
	}
	for stmt := range strings.SplitSeq(ddl.String(), ";") {
		if q := strings.TrimSpace(stmt); q != "" {
			if _, err := db.ExecContext(ctx, q); err != nil {
				return fmt.Errorf("storage: create platform schema: %w", err)
			}
		}
	}
	if err := dropLegacySandboxAccountAPIKeyColumn(ctx, db); err != nil {
		return err
	}
	return checkTenantCollations(ctx, db)
}

// dropLegacySandboxAccountAPIKeyColumn 幂等清理旧版 platform_sandbox_accounts 残留的 api_key_enc 列，
// 防止老库升级后因 NOT NULL 无默认值触发 MySQL 1364。
func dropLegacySandboxAccountAPIKeyColumn(ctx context.Context, db *sql.DB) error {
	rows, err := db.QueryContext(ctx, `SELECT TABLE_NAME, COLUMN_NAME, COLLATION_NAME
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()
		AND TABLE_NAME = ? AND COLUMN_NAME = ?`, "platform_sandbox_accounts", "api_key_enc")
	if err != nil {
		return fmt.Errorf("storage: check legacy platform_sandbox_accounts.api_key_enc: %w", err)
	}
	hasLegacy := rows.Next()
	closeErr := rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("storage: check legacy platform_sandbox_accounts.api_key_enc: %w", err)
	}
	if closeErr != nil {
		return fmt.Errorf("storage: check legacy platform_sandbox_accounts.api_key_enc: %w", closeErr)
	}
	if !hasLegacy {
		return nil
	}
	if _, err := db.ExecContext(ctx, "ALTER TABLE platform_sandbox_accounts DROP COLUMN api_key_enc"); err != nil {
		var me *mysqldriver.MySQLError
		// 1091 表示并发启动的另一实例已先删掉该列，按幂等成功处理。
		if errors.As(err, &me) && me.Number == 1091 {
			return nil
		}
		return fmt.Errorf("storage: drop legacy platform_sandbox_accounts.api_key_enc: %w", err)
	}
	return nil
}

// IF NOT EXISTS 不会修正旧表。只检查参与租户隔离和凭据查找的列，不能用表默认值代替。
func checkTenantCollations(ctx context.Context, db *sql.DB) error {
	columns := [][2]string{
		{"platform_sandbox_apps", "app_id"}, {"platform_sandbox_apps", "sandbox_app_id"},
		{"platform_sandbox_accounts", "account_id"}, {"platform_sandbox_accounts", "app_id"}, {"platform_sandbox_accounts", "user_id"},
		{"platform_sessions", "app_id"}, {"platform_sessions", "user_id"},
		{"platform_runs", "app_id"}, {"platform_runs", "user_id"},
		{"platform_daily_usage", "app_id"},
		{"platform_usage_logs", "app_id"}, {"platform_usage_logs", "user_id"},
		{"platform_approval_logs", "app_id"}, {"platform_approval_logs", "user_id"},
	}
	args := make([]any, 0, 2*len(columns))
	conds := make([]string, len(columns))
	for i, col := range columns {
		conds[i] = "(TABLE_NAME = ? AND COLUMN_NAME = ?)"
		args = append(args, col[0], col[1])
	}
	// MySQL 5.7 优化器对 information_schema.COLUMNS 的多元素元组 IN 存在返回空集的缺陷，使用显式 OR 谓词兼容 5.7/8.0。
	rows, err := db.QueryContext(ctx, `SELECT TABLE_NAME, COLUMN_NAME, COLLATION_NAME
		FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()
		AND (`+strings.Join(conds, " OR ")+")", args...)
	if err != nil {
		return fmt.Errorf("storage: check tenant collations: %w", err)
	}
	defer func() { _ = rows.Close() }()
	actual := make(map[[2]string]string, len(columns))
	for rows.Next() {
		var col [2]string
		var collation sql.NullString
		if err := rows.Scan(&col[0], &col[1], &collation); err != nil {
			return fmt.Errorf("storage: read tenant collation: %w", err)
		}
		actual[col] = collation.String
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("storage: check tenant collations: %w", err)
	}
	for _, col := range columns {
		got, ok := actual[col]
		if !ok {
			return fmt.Errorf("storage: missing %s.%s (expected utf8mb4_bin), migrate or rebuild the table", col[0], col[1])
		}
		if got != "utf8mb4_bin" {
			return fmt.Errorf("storage: incompatible collation for %s.%s (got %q, want utf8mb4_bin), migrate or rebuild the table", col[0], col[1], got)
		}
	}
	return nil
}

const appMatch = "app_id = ?"

// MySQLPlatformStore 通过同一个连接池管理 SDK 会话头、治理数据与审计流水。
type MySQLPlatformStore struct {
	db        *sql.DB
	cipher    *Cipher
	closeDB   bool
	closeOnce sync.Once
	closeErr  error

	sandboxMu       sync.Mutex
	sandboxLocks    map[[2]string]*sandboxLock
	sandboxAppLocks map[string]*sandboxLock
}

var _ PlatformStore = (*MySQLPlatformStore)(nil)

type MySQLOption func(*MySQLPlatformStore)

// WithCloseDB 指定 Close 是否一并关闭连接池。
func WithCloseDB(owned bool) MySQLOption {
	return func(s *MySQLPlatformStore) { s.closeDB = owned }
}

// NewMySQLPlatformStore 默认借用外部连接池。共享池应使用 parseTime=true、loc=UTC。
func NewMySQLPlatformStore(db *sql.DB, cipher *Cipher, opts ...MySQLOption) (*MySQLPlatformStore, error) {
	if db == nil || cipher == nil || cipher.keys[cipher.active] == nil {
		return nil, ErrInvalidInput
	}
	s := &MySQLPlatformStore{
		db:              db,
		cipher:          cipher,
		sandboxLocks:    make(map[[2]string]*sandboxLock),
		sandboxAppLocks: make(map[string]*sandboxLock),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(s)
		}
	}
	return s, nil
}

const defaultMySQLDialTimeout = 10 * time.Second

func parseMySQLPlatformDSN(dsn string) (*mysqldriver.Config, error) {
	cfg, err := mysqldriver.ParseDSN(dsn)
	if err != nil || strings.TrimSpace(cfg.DBName) == "" {
		return nil, fmt.Errorf("%w: invalid MySQL DSN", ErrInvalidInput)
	}
	cfg.ParseTime, cfg.ClientFoundRows, cfg.Loc = true, true, time.UTC
	if cfg.Timeout == 0 {
		cfg.Timeout = defaultMySQLDialTimeout
	}
	return cfg, nil
}

// OpenMySQLPlatformStore 创建、验证并默认持有新连接池。建表由部署方显式调用。
func OpenMySQLPlatformStore(ctx context.Context, dsn string, cipher *Cipher, opts ...MySQLOption) (*MySQLPlatformStore, error) {
	if strings.TrimSpace(dsn) == "" || cipher == nil {
		return nil, ErrInvalidInput
	}
	cfg, err := parseMySQLPlatformDSN(dsn)
	if err != nil {
		return nil, err
	}
	connector, err := mysqldriver.NewConnector(cfg)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid MySQL connector configuration", ErrInvalidInput)
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(8)
	db.SetConnMaxLifetime(3 * time.Minute)
	db.SetConnMaxIdleTime(time.Minute)
	s, err := NewMySQLPlatformStore(db, cipher, append([]MySQLOption{WithCloseDB(true)}, opts...)...)
	if err == nil {
		err = s.Ping(ctx)
	}
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// DB 返回共享连接池，用于执行建表和构造 SessionStoreProvider。关闭责任由 WithCloseDB 决定。
func (s *MySQLPlatformStore) DB() *sql.DB { return s.db }

func (s *MySQLPlatformStore) Ping(ctx context.Context) error {
	return s.db.PingContext(ctx)
}

func (s *MySQLPlatformStore) Close() error {
	s.closeOnce.Do(func() {
		if s.closeDB {
			s.closeErr = s.db.Close()
		}
	})
	return s.closeErr
}

func (s *MySQLPlatformStore) transact(ctx context.Context, fn func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if err := fn(tx); err != nil {
		return dbError(err)
	}
	return dbError(tx.Commit())
}

func isDeadlock(err error) bool {
	var me *mysqldriver.MySQLError
	return errors.As(err, &me) && me.Number == 1213
}

func aadSandboxAppKey(appID, sandboxAppID string) []byte {
	return []byte(fmt.Sprintf("platform_sandbox_apps:%d:%s:%d:%s:app_key", len(appID), appID, len(sandboxAppID), sandboxAppID))
}

func dbError(err error) error {
	if err == nil {
		return nil
	}
	var me *mysqldriver.MySQLError
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return ErrNotFound
	case errors.As(err, &me) && me.Number == 1062:
		return ErrAlreadyExists
	default:
		return err
	}
}

func affectedRows(result sql.Result, err error) (int64, error) {
	if err != nil {
		return 0, dbError(err)
	}
	return result.RowsAffected()
}

// 未启用 clientFoundRows 时，重复写入相同值也返回零行。只在此时按主键确认存在性。
func (s *MySQLPlatformStore) checkUpdated(ctx context.Context, result sql.Result, err error, lookup, id string) error {
	if n, err := affectedRows(result, err); err != nil || n != 0 {
		return err
	}
	var found string
	return dbError(s.db.QueryRowContext(ctx, lookup, id).Scan(&found))
}

// 标识可用作 OSS 键的一段。可选字段允许空值，必填字段由 validSafeIDs 检查。
func validSafeField(value string, limit int) bool {
	if value == "." || strings.Contains(value, "..") || strings.ContainsAny(value, "/\\") ||
		!utf8.ValidString(value) || utf8.RuneCountInString(value) > limit {
		return false
	}
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func validSafeIDs(limit int, fields ...string) bool {
	for _, value := range fields {
		if value == "" || !validSafeField(value, limit) {
			return false
		}
	}
	return true
}

const maxMySQLTextBytes = 65535

func validMySQLText(s string) bool {
	return len(s) <= maxMySQLTextBytes && utf8.ValidString(s) && !strings.ContainsRune(s, '\x00')
}

// platform_* 的 DATETIME(3) 统一存 UTC，确保写入返回值与重读结果一致。
func platformTime(at time.Time) time.Time {
	if at.IsZero() {
		at = time.Now()
	}
	return at.UTC().Truncate(time.Millisecond)
}

type scanner interface {
	Scan(...any) error
}

func collectRows[T any](rows *sql.Rows, scan func(scanner) (T, error)) ([]T, error) {
	defer func() { _ = rows.Close() }()
	items := []T{}
	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// columns、from、order 均为内部 SQL 片段，用户输入只能通过 args 绑定。
func listPage[T any](ctx context.Context, db *sql.DB, page, size int, columns, from, order string, args []any, scan func(scanner) (T, error)) ([]T, int, error) {
	page = max(1, page)
	if size <= 0 {
		size = 20
	}
	size = min(size, 100)
	var total int
	if err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+from, args...).Scan(&total); err != nil {
		return nil, 0, err
	}
	if total == 0 || (page-1) > math.MaxInt/size {
		return []T{}, total, nil
	}
	query := "SELECT " + columns + " FROM " + from + " ORDER BY " + order + " LIMIT ? OFFSET ?"
	pageArgs := append(slices.Clone(args), size, (page-1)*size)
	rows, err := db.QueryContext(ctx, query, pageArgs...)
	if err != nil {
		return nil, 0, err
	}
	items, err := collectRows(rows, scan)
	return items, total, err
}
