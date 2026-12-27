package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
	"unicode/utf8"
)

// StatDateInLocation 按平台固定时区切日。未提供时区时使用 UTC，避免依赖宿主机。
func StatDateInLocation(at time.Time, loc *time.Location) string {
	if loc == nil {
		loc = time.UTC
	}
	return at.In(loc).Format(time.DateOnly)
}

const selectDaily = "SELECT tokens_used FROM platform_daily_usage WHERE " + appMatch + " AND stat_date = ?"

func validDay(appID, statDate string) bool {
	day, err := time.Parse(time.DateOnly, statDate)
	return validSafeIDs(64, appID) && err == nil && day.Year() >= 1000
}

func (s *MySQLPlatformStore) GetDailyUsage(ctx context.Context, appID, statDate string) (int64, error) {
	if !validDay(appID, statDate) {
		return 0, ErrInvalidInput
	}
	var total int64
	err := s.db.QueryRowContext(ctx, selectDaily, appID, statDate).Scan(&total)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return total, err
}

const dailyUsageDeadlockRetries = 5

func (s *MySQLPlatformStore) AddDailyUsage(ctx context.Context, appID, statDate string, deltaTokens int64, at time.Time) (int64, error) {
	if !validDay(appID, statDate) || deltaTokens < 0 {
		return 0, ErrInvalidInput
	}
	var total int64
	at = platformTime(at)
	var lastErr error
	// 跨日首次并发写同一 (app_id, stat_date) 主键时 InnoDB 可能触发 1213 死锁，做有限指数退避重试。
	for attempt := range dailyUsageDeadlockRetries {
		lastErr = s.transact(ctx, func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, `INSERT INTO platform_daily_usage (app_id, stat_date, tokens_used, updated_at)
            VALUES (?, ?, ?, ?) ON DUPLICATE KEY UPDATE tokens_used = tokens_used + ?, updated_at = ?`,
				appID, statDate, deltaTokens, at, deltaTokens, at)
			if err != nil {
				return err
			}
			// 写锁保持到事务提交，返回本次增量对应的累计值。
			return tx.QueryRowContext(ctx, selectDaily, appID, statDate).Scan(&total)
		})
		if lastErr == nil {
			return total, nil
		}
		if !isDeadlock(lastErr) || attempt == dailyUsageDeadlockRetries-1 {
			return 0, lastErr
		}
		timer := time.NewTimer(time.Duration(5<<attempt) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, ctx.Err()
		case <-timer.C:
		}
	}
	return 0, lastErr
}

func (s *MySQLPlatformStore) AppendUsageLog(ctx context.Context, log UsageLog) error {
	if !validSafeIDs(64, log.AppID, log.AgentID, log.Provider) || !validSafeIDs(128, log.RunID, log.UserID, log.SessionID, log.Model) ||
		!validSafeField(log.Status, 32) || !validSafeField(log.TraceID, 128) ||
		(log.UsageType != UsageTypeInference && log.UsageType != UsageTypeCompaction) ||
		!log.validTokens() || log.DurationMS < 0 {
		return ErrInvalidInput
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO platform_usage_logs
        (run_id, app_id, user_id, session_id, agent_id, usage_type, provider, model, input_tokens,
         output_tokens, cache_read_tokens, cache_write_tokens, duration_ms, status, trace_id, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		log.RunID, log.AppID, log.UserID, log.SessionID, log.AgentID, log.UsageType, log.Provider, log.Model,
		log.InputTokens, log.OutputTokens, log.CacheReadTokens, log.CacheWriteTokens, log.DurationMS,
		log.Status, log.TraceID, platformTime(log.CreatedAt))
	return dbError(err)
}

func (s *MySQLPlatformStore) AppendApprovalLog(ctx context.Context, log ApprovalLog) error {
	if !validSafeIDs(64, log.AppID) || !validSafeIDs(128, log.RunID, log.UserID, log.SessionID, log.ToolCallID, log.ToolName) {
		return ErrInvalidInput
	}
	switch log.Decision {
	case ApprovalDecisionApproved, ApprovalDecisionRejected, ApprovalDecisionTimeout, ApprovalDecisionAborted:
	default:
		return ErrInvalidInput
	}
	if log.Arguments == "" {
		log.Arguments = "{}"
	}
	if !validMySQLText(log.Reason) || !utf8.ValidString(log.Arguments) || !json.Valid([]byte(log.Arguments)) {
		return ErrInvalidInput
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO platform_approval_logs
        (run_id, app_id, user_id, session_id, tool_call_id, tool_name, arguments, decision, reason, created_at, decided_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		log.RunID, log.AppID, log.UserID, log.SessionID, log.ToolCallID, log.ToolName,
		log.Arguments, log.Decision, log.Reason, platformTime(log.CreatedAt), platformTime(log.DecidedAt))
	return dbError(err)
}
