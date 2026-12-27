package storage

import (
	"context"
	"database/sql"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

const (
	sessionColumns    = "session_id, app_id, user_id, agent_id, title, status, created_at, updated_at"
	selectSessionByID = "SELECT " + sessionColumns + " FROM platform_sessions WHERE session_id = ?"
)

func sessionView(r SessionRecord) SessionView {
	return SessionView{
		SessionID: r.SessionID, AgentID: r.AgentID, Title: r.Title, Status: r.Status,
		CreatedAt: r.CreatedAt, UpdatedAt: &r.UpdatedAt,
	}
}

func scanSession(row scanner) (SessionRecord, error) {
	var r SessionRecord
	err := row.Scan(&r.SessionID, &r.AppID, &r.UserID, &r.AgentID, &r.Title, &r.Status, &r.CreatedAt, &r.UpdatedAt)
	return r, dbError(err)
}

func (s *MySQLPlatformStore) CreatePersistentSession(ctx context.Context, rec SessionRecord, header store.SessionHeader) (SessionView, error) {
	if rec.Status == "" {
		rec.Status = SessionStatusActive
	}
	if header.Profile == "" {
		header.Profile = rec.AgentID
	}
	if !validSafeIDs(64, rec.AppID, rec.AgentID) || !validSafeIDs(128, rec.SessionID, rec.UserID) ||
		header.Profile != rec.AgentID || !validSafeField(header.ParentSession, 128) || !validMySQLText(header.Cwd) ||
		!utf8.ValidString(rec.Title) || utf8.RuneCountInString(rec.Title) > 255 || strings.IndexFunc(rec.Title, unicode.IsControl) >= 0 ||
		(rec.Status != SessionStatusActive && rec.Status != SessionStatusArchived) {
		return SessionView{}, ErrInvalidInput
	}
	header.ID = rec.SessionID
	if header.Version == 0 {
		header.Version = store.CurrentVersion
	}
	if header.Version != store.CurrentVersion {
		return SessionView{}, store.ErrUnsupportedVersion
	}
	if rec.CreatedAt.IsZero() {
		rec.CreatedAt = header.CreatedAt
	}
	rec.CreatedAt = platformTime(rec.CreatedAt)
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = rec.CreatedAt
	}
	rec.UpdatedAt = platformTime(rec.UpdatedAt)
	if header.CreatedAt.IsZero() {
		header.CreatedAt = rec.CreatedAt
	}
	// SDK Factory.Create 使用连接池，不能加入本事务。此处保持相同的表头格式和空 leaf。
	err := s.transact(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx, `INSERT INTO sessions
            (id, version, cwd, created_at, parent_session, profile, leaf_id) VALUES (?, ?, ?, ?, ?, ?, ?)`,
			header.ID, header.Version, header.Cwd, header.CreatedAt.UTC(), header.ParentSession, header.Profile, "")
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, "INSERT INTO platform_sessions ("+sessionColumns+") VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
			rec.SessionID, rec.AppID, rec.UserID, rec.AgentID, rec.Title, rec.Status, rec.CreatedAt, rec.UpdatedAt)
		return err
	})
	if err != nil {
		return SessionView{}, err
	}
	return sessionView(rec), nil
}

func (s *MySQLPlatformStore) GetSession(ctx context.Context, appID, userID, sessionID string) (SessionRecord, error) {
	if !validSafeIDs(64, appID) || !validSafeIDs(128, userID, sessionID) {
		return SessionRecord{}, ErrInvalidInput
	}
	rec, err := scanSession(s.db.QueryRowContext(ctx, selectSessionByID, sessionID))
	if err != nil {
		return SessionRecord{}, err
	}
	if rec.AppID != appID || rec.UserID != userID {
		return SessionRecord{}, ErrForbidden
	}
	return rec, nil
}

func (s *MySQLPlatformStore) ListSessions(ctx context.Context, appID, userID string, status SessionStatus, page, pageSize int) ([]SessionView, int, error) {
	if status == "" {
		status = SessionStatusActive
	}
	if !validSafeIDs(64, appID) || !validSafeIDs(128, userID) || (status != SessionStatusActive && status != SessionStatusArchived) {
		return nil, 0, ErrInvalidInput
	}
	return listPage(ctx, s.db, page, pageSize, sessionColumns, "platform_sessions WHERE "+ownerMatch+" AND status = ?",
		"updated_at DESC, session_id DESC", []any{appID, userID, status}, func(row scanner) (SessionView, error) {
			rec, err := scanSession(row)
			return sessionView(rec), err
		})
}

func (s *MySQLPlatformStore) ArchiveSession(ctx context.Context, appID, userID, sessionID string, at time.Time) (SessionView, error) {
	if !validSafeIDs(64, appID) || !validSafeIDs(128, userID, sessionID) {
		return SessionView{}, ErrInvalidInput
	}
	var rec SessionRecord
	err := s.transact(ctx, func(tx *sql.Tx) error {
		var err error
		rec, err = scanSession(tx.QueryRowContext(ctx, selectSessionByID+" FOR UPDATE", sessionID))
		if err != nil {
			return err
		}
		if rec.AppID != appID || rec.UserID != userID {
			return ErrForbidden
		}
		if rec.Status == SessionStatusArchived {
			return nil
		}
		rec.Status, rec.UpdatedAt = SessionStatusArchived, platformTime(at)
		_, err = tx.ExecContext(ctx, "UPDATE platform_sessions SET status = ?, updated_at = ? WHERE session_id = ?",
			rec.Status, rec.UpdatedAt, sessionID)
		return err
	})
	if err != nil {
		return SessionView{}, err
	}
	return sessionView(rec), nil
}

func (s *MySQLPlatformStore) TouchSession(ctx context.Context, sessionID string, at time.Time) error {
	if !validSafeIDs(128, sessionID) {
		return ErrInvalidInput
	}
	result, err := s.db.ExecContext(ctx, "UPDATE platform_sessions SET updated_at = ? WHERE session_id = ?",
		platformTime(at), sessionID)
	return s.checkUpdated(ctx, result, err, "SELECT session_id FROM platform_sessions WHERE session_id = ?", sessionID)
}
