package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
)

// ErrConflict 表示现有记录的状态不允许本次写入。
var ErrConflict = errors.New("storage: conflict")

func terminal(status RunStatus) bool {
	return status == RunStatusSettled || status == RunStatusAborted || status == RunStatusError
}

func (u TokenUsage) validTokens() bool {
	return u.InputTokens >= 0 && u.OutputTokens >= 0 && u.CacheReadTokens >= 0 && u.CacheWriteTokens >= 0
}

func (s *MySQLPlatformStore) CreateRun(ctx context.Context, run RunRecord) error {
	if run.Status == "" {
		run.Status = RunStatusRunning
	}
	if !validSafeIDs(64, run.AppID, run.AgentID) || !validSafeIDs(128, run.RunID, run.UserID, run.SessionID) ||
		!validSafeField(run.InstanceID, 128) || !validSafeField(run.StopReason, 64) ||
		!validMySQLText(run.ErrorMessage) || !run.validTokens() ||
		(run.Status != RunStatusRunning && !terminal(run.Status)) {
		return ErrInvalidInput
	}
	var settledAt *time.Time
	if run.SettledAt != nil {
		ts := platformTime(*run.SettledAt)
		settledAt = &ts
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO platform_runs
        (run_id, app_id, user_id, session_id, agent_id, ephemeral, instance_id, status, stop_reason,
         error_message, input_tokens, output_tokens, cache_read_tokens, cache_write_tokens, started_at, settled_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		run.RunID, run.AppID, run.UserID, run.SessionID, run.AgentID, run.Ephemeral, run.InstanceID,
		run.Status, run.StopReason, run.ErrorMessage, run.InputTokens, run.OutputTokens, run.CacheReadTokens,
		run.CacheWriteTokens, platformTime(run.StartedAt), settledAt)
	return dbError(err)
}

// 结算不能因上游错误文本失败。range 将非法字节解码为 U+FFFD，按替换后的字节数截断。
func sanitizeMySQLText(s string, maxBytes int) string {
	if len(s) <= maxBytes && utf8.ValidString(s) && !strings.ContainsRune(s, '\x00') {
		return s
	}
	var b strings.Builder
	for _, r := range s {
		if r == 0 {
			continue
		}
		if b.Len()+utf8.RuneLen(r) > maxBytes {
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}

func (s *MySQLPlatformStore) FinishRun(ctx context.Context, runID string, finish RunFinish) error {
	if !validSafeIDs(128, runID) || !validSafeField(finish.StopReason, 64) || !terminal(finish.Status) || !finish.validTokens() {
		return ErrInvalidInput
	}
	finish.ErrorMessage = sanitizeMySQLText(finish.ErrorMessage, maxMySQLTextBytes)
	result, err := s.db.ExecContext(ctx, `UPDATE platform_runs SET status = ?, stop_reason = ?, error_message = ?,
        input_tokens = ?, output_tokens = ?, cache_read_tokens = ?, cache_write_tokens = ?, settled_at = ?
        WHERE run_id = ? AND status = 'running'`, finish.Status, finish.StopReason, finish.ErrorMessage,
		finish.InputTokens, finish.OutputTokens, finish.CacheReadTokens, finish.CacheWriteTokens,
		platformTime(finish.SettledAt), runID)
	if n, err := affectedRows(result, err); err != nil || n != 0 {
		return err
	}
	var status RunStatus
	if err := s.db.QueryRowContext(ctx, "SELECT status FROM platform_runs WHERE run_id = ?", runID).Scan(&status); err != nil {
		return dbError(err)
	}
	if !terminal(status) {
		// 两条语句间状态可能已变，不能确认本次结算成功，也不能无条件重写。
		return fmt.Errorf("%w: run state changed during finish", ErrConflict)
	}
	return ErrConflict
}

// ConvergeStaleRuns 仅在单实例启动、接收新请求前执行。重启可能更换 instance_id。
func (s *MySQLPlatformStore) ConvergeStaleRuns(ctx context.Context, errMessage string, at time.Time) (int64, error) {
	if errMessage == "" {
		errMessage = "server restarted"
	}
	errMessage = sanitizeMySQLText(errMessage, maxMySQLTextBytes)
	return affectedRows(s.db.ExecContext(ctx, `UPDATE platform_runs SET status = 'error', stop_reason = 'server_restarted',
        error_message = ?, settled_at = ? WHERE status = 'running'`, errMessage, platformTime(at)))
}
