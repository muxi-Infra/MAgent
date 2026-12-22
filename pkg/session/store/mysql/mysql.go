package mysql

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// CurrentVersion 是当前 MySQL 会话存储 schema 版本号。
const CurrentVersion = store.CurrentVersion

//go:embed schema.sql
var schemaSQL string

var (
	errNilDB            = errors.New("mysql: nil *sql.DB")
	errEmptySessionID   = errors.New("mysql: empty session id")
	errSessionNotFound  = errors.New("mysql: session not found")
	errSessionExists    = errors.New("mysql: session already exists")
	errNilEntry         = errors.New("mysql: entry is nil")
	errEmptyEntryID     = errors.New("mysql: entry id is empty")
	errDuplicateEntryID = errors.New("mysql: duplicate entry id")
	errClosed           = errors.New("mysql: store closed")
)

const mysqlErrDuplicateKey = 1062

func isDuplicateKeyErr(err error) bool {
	var me *mysqldriver.MySQLError
	return errors.As(err, &me) && me.Number == mysqlErrDuplicateKey
}

// EnsureSchema 幂等创建 sessions 与 entries 表结构，可安全重复调用。
func EnsureSchema(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errNilDB
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, stmt := range strings.Split(schemaSQL, ";") {
		q := strings.TrimSpace(stmt)
		if q == "" {
			continue
		}
		if _, err := db.ExecContext(ctx, q); err != nil {
			return fmt.Errorf("mysql: ensure schema failed: %w", err)
		}
	}
	return nil
}

// Factory 基于共享 *sql.DB 实现 store.Factory。
type Factory struct {
	db *sql.DB
}

// NewFactory 创建使用宿主共享连接池 db 的 MySQL 存储工厂。
func NewFactory(db *sql.DB) (*Factory, error) {
	if db == nil {
		return nil, errNilDB
	}
	return &Factory{db: db}, nil
}

// Create 在 sessions 表中插入新会话记录并返回对应的 Store 实例。
func (f *Factory) Create(ctx context.Context, header store.SessionHeader) (store.Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(header.ID) == "" {
		return nil, errEmptySessionID
	}
	if header.Version == 0 {
		header.Version = CurrentVersion
	}
	if header.Version != CurrentVersion {
		return nil, store.ErrUnsupportedVersion
	}
	createdAt := header.CreatedAt
	if createdAt.IsZero() {
		createdAt = time.Now().UTC()
	} else {
		createdAt = createdAt.UTC()
	}

	_, err := f.db.ExecContext(
		ctx,
		`INSERT INTO sessions (id, version, cwd, created_at, parent_session, profile, leaf_id) VALUES (?, ?, ?, ?, ?, ?, '')`,
		header.ID, header.Version, header.Cwd, createdAt, header.ParentSession, header.Profile,
	)
	if err != nil {
		if isDuplicateKeyErr(err) {
			return nil, fmt.Errorf("%w: %s", errSessionExists, header.ID)
		}
		return nil, err
	}
	return &Store{db: f.db, sessionID: header.ID}, nil
}

// Open 按 sessionID 打开已有会话并返回对应的 Store 实例。
func (f *Factory) Open(ctx context.Context, sessionID string) (store.Store, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(sessionID) == "" {
		return nil, errEmptySessionID
	}
	var version int
	err := f.db.QueryRowContext(ctx, `SELECT version FROM sessions WHERE id = ?`, sessionID).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("%w: %s", errSessionNotFound, sessionID)
	}
	if err != nil {
		return nil, err
	}
	if version != CurrentVersion {
		return nil, store.ErrUnsupportedVersion
	}
	return &Store{db: f.db, sessionID: sessionID}, nil
}

// Store 是基于 MySQL 的 store.Store 实现，不在内存中缓存可变树状态。
type Store struct {
	db        *sql.DB
	sessionID string
	closed    atomic.Bool
}

func (s *Store) checkReady(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.closed.Load() {
		return errClosed
	}
	return nil
}

// Header 从数据库读取当前会话头部元信息。
func (s *Store) Header(ctx context.Context) (store.SessionHeader, error) {
	if err := s.checkReady(ctx); err != nil {
		return store.SessionHeader{}, err
	}
	var h store.SessionHeader
	err := s.db.QueryRowContext(
		ctx,
		`SELECT id, version, cwd, created_at, parent_session, profile FROM sessions WHERE id = ?`,
		s.sessionID,
	).Scan(&h.ID, &h.Version, &h.Cwd, &h.CreatedAt, &h.ParentSession, &h.Profile)
	if errors.Is(err, sql.ErrNoRows) {
		return store.SessionHeader{}, fmt.Errorf("%w: %s", errSessionNotFound, s.sessionID)
	}
	if err != nil {
		return store.SessionHeader{}, err
	}
	if h.Version != CurrentVersion {
		return store.SessionHeader{}, store.ErrUnsupportedVersion
	}
	return h, nil
}

func (s *Store) withSessionTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var version int
	err = tx.QueryRowContext(ctx, `SELECT version FROM sessions WHERE id = ? FOR UPDATE`, s.sessionID).Scan(&version)
	if errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("%w: %s", errSessionNotFound, s.sessionID)
	}
	if err != nil {
		return err
	}
	if version != CurrentVersion {
		return store.ErrUnsupportedVersion
	}

	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) ensureEntryExists(ctx context.Context, tx *sql.Tx, id store.EntryID) (bool, error) {
	var exists int
	err := tx.QueryRowContext(
		ctx,
		`SELECT 1 FROM entries WHERE session_id = ? AND id = ? LIMIT 1`,
		s.sessionID, string(id),
	).Scan(&exists)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// Append 在事务中锁住会话行，校验父节点并追加条目，同时推进 leaf_id。
func (s *Store) Append(ctx context.Context, entry store.Entry) error {
	if err := s.checkReady(ctx); err != nil {
		return err
	}
	if entry == nil {
		return errNilEntry
	}
	base := entry.Base()
	if base.ID == "" {
		return errEmptyEntryID
	}

	payload, err := store.MarshalEntry(entry)
	if err != nil {
		return err
	}

	ts := base.Timestamp
	if ts.IsZero() {
		ts = time.Now().UTC()
	} else {
		ts = ts.UTC()
	}

	return s.withSessionTx(ctx, func(tx *sql.Tx) error {
		if base.ParentID != "" {
			ok, err := s.ensureEntryExists(ctx, tx, base.ParentID)
			if err != nil {
				return err
			}
			if !ok {
				return fmt.Errorf("%w: parent %s", store.ErrNoEntry, base.ParentID)
			}
		}

		_, err := tx.ExecContext(
			ctx,
			`INSERT INTO entries (session_id, id, parent_id, type, payload, timestamp) VALUES (?, ?, ?, ?, ?, ?)`,
			s.sessionID, string(base.ID), string(base.ParentID), string(entry.Type()), string(payload), ts,
		)
		if err != nil {
			if isDuplicateKeyErr(err) {
				return fmt.Errorf("%w: %s", errDuplicateEntryID, base.ID)
			}
			return err
		}

		_, err = tx.ExecContext(ctx, `UPDATE sessions SET leaf_id = ? WHERE id = ?`, string(base.ID), s.sessionID)
		return err
	})
}

// Get 按 EntryID 查询单个条目，不存在时返回 store.ErrNoEntry。
func (s *Store) Get(ctx context.Context, id store.EntryID) (store.Entry, error) {
	if err := s.checkReady(ctx); err != nil {
		return nil, err
	}
	if id == "" {
		return nil, store.ErrNoEntry
	}
	var typ string
	var payload []byte
	err := s.db.QueryRowContext(
		ctx,
		`SELECT type, payload FROM entries WHERE session_id = ? AND id = ?`,
		s.sessionID, string(id),
	).Scan(&typ, &payload)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, store.ErrNoEntry
	}
	if err != nil {
		return nil, err
	}
	return store.UnmarshalEntry(store.EntryType(typ), payload)
}

// Entries 按全局自增 seq 顺序返回 since 之后追加的所有条目。
func (s *Store) Entries(ctx context.Context, since store.EntryID) ([]store.Entry, error) {
	if err := s.checkReady(ctx); err != nil {
		return nil, err
	}
	var sinceSeq uint64
	if since != "" {
		err := s.db.QueryRowContext(
			ctx,
			`SELECT seq FROM entries WHERE session_id = ? AND id = ?`,
			s.sessionID, string(since),
		).Scan(&sinceSeq)
		if errors.Is(err, sql.ErrNoRows) {
			return nil, store.ErrNoEntry
		}
		if err != nil {
			return nil, err
		}
	}

	rows, err := s.db.QueryContext(
		ctx,
		`SELECT type, payload FROM entries WHERE session_id = ? AND seq > ? ORDER BY seq ASC`,
		s.sessionID, sinceSeq,
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []store.Entry
	for rows.Next() {
		var typ string
		var payload []byte
		if err := rows.Scan(&typ, &payload); err != nil {
			return nil, err
		}
		entry, err := store.UnmarshalEntry(store.EntryType(typ), payload)
		if err != nil {
			return nil, err
		}
		out = append(out, entry)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// Leaf 返回当前分支末端条目 ID；空会话返回 ("", false, nil)。
func (s *Store) Leaf(ctx context.Context) (store.EntryID, bool, error) {
	if err := s.checkReady(ctx); err != nil {
		return "", false, err
	}
	var leafID string
	err := s.db.QueryRowContext(ctx, `SELECT leaf_id FROM sessions WHERE id = ?`, s.sessionID).Scan(&leafID)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, fmt.Errorf("%w: %s", errSessionNotFound, s.sessionID)
	}
	if err != nil {
		return "", false, err
	}
	if leafID == "" {
		return "", false, nil
	}
	return store.EntryID(leafID), true, nil
}

// SetLeaf 在事务中校验目标条目并更新 sessions.leaf_id，不写入 LeafRecord。
func (s *Store) SetLeaf(ctx context.Context, id store.EntryID) error {
	if err := s.checkReady(ctx); err != nil {
		return err
	}
	if id == "" {
		return store.ErrNoEntry
	}
	return s.withSessionTx(ctx, func(tx *sql.Tx) error {
		ok, err := s.ensureEntryExists(ctx, tx, id)
		if err != nil {
			return err
		}
		if !ok {
			return store.ErrNoEntry
		}
		_, err = tx.ExecContext(ctx, `UPDATE sessions SET leaf_id = ? WHERE id = ?`, string(id), s.sessionID)
		return err
	})
}

// Children 按追加顺序返回指定父节点下的所有直接子条目 ID。
func (s *Store) Children(ctx context.Context, id store.EntryID) ([]store.EntryID, error) {
	if err := s.checkReady(ctx); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(
		ctx,
		`SELECT id FROM entries WHERE session_id = ? AND parent_id = ? ORDER BY seq ASC`,
		s.sessionID, string(id),
	)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()

	var out []store.EntryID
	for rows.Next() {
		var childID string
		if err := rows.Scan(&childID); err != nil {
			return nil, err
		}
		out = append(out, store.EntryID(childID))
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// Close 幂等关闭当前 Store 实例，不关闭外部传入的共享 *sql.DB。
func (s *Store) Close() error {
	s.closed.Store(true)
	return nil
}
