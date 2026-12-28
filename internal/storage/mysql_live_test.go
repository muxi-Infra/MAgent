package storage

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/session/store"
	mysqlstore "github.com/muxi-Infra/MAgent/pkg/session/store/mysql"
)

// 使用独立测试库。启动收敛会处理整张 platform_runs 表，不能与运行中的服务共用。
func TestMySQLPlatformStore_LiveMySQL(t *testing.T) {
	dsn := strings.TrimSpace(os.Getenv("MAGENT_TEST_MYSQL_DSN"))
	if dsn == "" {
		t.Skip("set MAGENT_TEST_MYSQL_DSN to an isolated MySQL test database")
	}
	setup, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	s, err := OpenMySQLPlatformStore(setup, dsn, testCipher(t))
	checkError(t, err, nil)
	t.Cleanup(func() { checkError(t, s.Close(), nil) })
	checkError(t, mysqlstore.EnsureSchema(setup, s.DB()), nil)
	checkError(t, EnsureSchema(setup, s.DB()), nil)
	checkError(t, EnsureSchema(setup, s.DB()), nil)

	ctx := t.Context()
	id := fmt.Sprintf("test66-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		clean, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		for _, table := range []string{"platform_usage_logs", "platform_approval_logs", "platform_runs",
			"platform_sessions", "platform_daily_usage", "platform_app_snapshots",
			"platform_app_configs", "platform_sandbox_accounts", "platform_apps"} {
			if _, err := s.DB().ExecContext(clean, "DELETE FROM "+table+" WHERE app_id = ?", id); err != nil {
				t.Errorf("clean %s: %v", table, err)
			}
		}
		if _, err := s.DB().ExecContext(clean, "DELETE FROM sessions WHERE id = ?", id); err != nil {
			t.Errorf("clean SDK session: %v", err)
		}
	})

	app := exampleApp(id)
	_, err = s.CreateApp(ctx, app)
	checkError(t, err, nil)
	_, err = s.CreateApp(ctx, app)
	checkError(t, err, ErrAlreadyExists)
	_, err = s.PatchApp(ctx, id, AppPatch{MaxQPS: ptr(12)})
	checkError(t, err, nil)
	checkError(t, s.RotateAppToken(ctx, id, id+"-new", testTime), nil)
	checkError(t, s.RotateAppToken(ctx, id, id+"-new", testTime), nil)
	got, err := s.GetAppByTokenHash(ctx, id+"-new")
	checkError(t, err, nil)
	if got.AppID != id || got.MCPConfigs["m"].BearerToken != "private-token" || got.MaxQPS != 12 {
		t.Fatal("app round trip failed")
	}
	got, err = s.GetApp(ctx, id)
	checkError(t, err, nil)
	if got.TokenHash != id+"-new" || got.AppID != id {
		t.Fatal("app lookup failed")
	}
	activeApps, err := s.ListActiveApps(ctx)
	checkError(t, err, nil)
	if !slices.ContainsFunc(activeApps, func(a App) bool {
		return a.AppID == id && a.MCPConfigs["m"].BearerToken == "private-token"
	}) {
		t.Fatal("app missing from ListActiveApps")
	}
	for page := 1; ; page++ {
		apps, total, err := s.ListApps(ctx, AppFilter{Page: page, PageSize: 100})
		checkError(t, err, nil)
		if slices.ContainsFunc(apps, func(v AppView) bool {
			return v.AppID == id && v.MaxQPS == 12 && v.MCPConfigs["m"].HasBearerToken
		}) {
			break
		}
		if page*100 >= total {
			t.Fatal("app missing from list")
		}
	}

	cfg, err := s.CreateConfig(ctx, AppConfig{AppID: id, Name: "inline", ConfigMode: ConfigModeInline, ConfigYAML: ptr("agents: []")})
	checkError(t, err, nil)
	saved, err := s.GetConfig(ctx, id, cfg.ID)
	checkError(t, err, nil)
	if saved.ConfigYAML == nil || *saved.ConfigYAML != "agents: []" {
		t.Fatal("inline YAML missing")
	}
	configs, total, err := s.ListConfigs(ctx, id, 1, 10)
	checkError(t, err, nil)
	if total != 1 || len(configs) != 1 || configs[0].ID != cfg.ID || configs[0].Name != cfg.Name {
		t.Fatal("config list mismatch")
	}
	checkError(t, s.SetActiveConfig(ctx, id, cfg.ID), nil)
	snap := AppSnapshot{AppID: id, ConfigID: cfg.ID, ResolvedYAML: "agents: []", SkillManifest: "[]", UpdatedAt: testTime}
	checkError(t, s.UpsertSnapshot(ctx, snap), nil)
	snap.SkillManifest = `["new"]`
	checkError(t, s.UpsertSnapshot(ctx, snap), nil)
	stored, err := s.GetSnapshot(ctx, id)
	checkError(t, err, nil)
	if stored != snap {
		t.Fatal("snapshot upsert mismatch")
	}
	acct, err := s.GetOrCreateSandboxAccount(ctx, id, "user", func(context.Context) (SandboxAccount, error) {
		return SandboxAccount{AccountID: id, APIKey: "test-only-key"}, nil
	})
	checkError(t, err, nil)
	for range 2 {
		checkError(t, s.TouchSandboxAccount(ctx, acct.AccountID, testTime), nil)
	}
	stale, err := s.ListStaleSandboxAccounts(ctx, testTime.Add(time.Millisecond))
	checkError(t, err, nil)
	if !slices.ContainsFunc(stale, func(a SandboxAccount) bool {
		return a.AccountID == id && a.UpdatedAt.Equal(testTime) && a.APIKey == acct.APIKey
	}) {
		t.Fatal("missing stale sandbox account")
	}
	checkError(t, s.DeleteSandboxAccount(ctx, acct.AccountID), nil)
	exerciseDailyConcurrency(t, s, id, "2026-12-25")

	rec := SessionRecord{AppID: id, SessionID: id, UserID: "user", AgentID: "agent"}
	_, err = s.CreatePersistentSession(ctx, rec, store.SessionHeader{})
	checkError(t, err, nil)
	_, err = s.GetSession(ctx, id, "user", id)
	checkError(t, err, nil)
	_, err = s.GetSession(ctx, id, "USER", id)
	checkError(t, err, ErrForbidden)
	_, err = s.GetSession(ctx, id, "user", id+"-missing")
	checkError(t, err, ErrNotFound)
	_, err = s.ArchiveSession(ctx, id, "USER", id, time.Time{})
	checkError(t, err, ErrForbidden)
	for range 2 {
		checkError(t, s.TouchSession(ctx, id, testTime), nil)
	}
	sessions, total, err := s.ListSessions(ctx, id, "user", SessionStatusActive, 1, 10)
	checkError(t, err, nil)
	if total != 1 || len(sessions) != 1 || sessions[0].SessionID != id ||
		sessions[0].UpdatedAt == nil || !sessions[0].UpdatedAt.Equal(testTime) {
		t.Fatal("session list or touch mismatch")
	}
	provider, err := NewSessionStoreProvider(s.DB())
	checkError(t, err, nil)
	sdk, err := provider.ForRun(false).Open(ctx, id)
	checkError(t, err, nil)
	h, err := sdk.Header(ctx)
	checkError(t, err, nil)
	checkError(t, sdk.Close(), nil)
	if h.ID != id || h.Profile != "agent" {
		t.Fatal("invalid SDK header")
	}
	_, err = s.ArchiveSession(ctx, id, "user", id, time.Time{})
	checkError(t, err, nil)

	var existing int
	checkError(t, s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM platform_runs WHERE status = 'running'").Scan(&existing), nil)
	if existing != 0 {
		t.Fatal("refusing to converge unrelated runs in a shared test database")
	}
	for _, suffix := range []string{"-one", "-two", "-done"} {
		r := exampleRun(id + suffix)
		r.AppID, r.SessionID, r.UserID = id, id, "user"
		checkError(t, s.CreateRun(ctx, r), nil)
	}
	done := id + "-done"
	finish := RunFinish{Status: RunStatusSettled, StopReason: "stop", TokenUsage: TokenUsage{InputTokens: 17}, SettledAt: testTime}
	checkError(t, s.FinishRun(ctx, done, finish), nil)
	checkError(t, s.FinishRun(ctx, done, RunFinish{Status: RunStatusAborted}), ErrConflict)
	checkError(t, s.FinishRun(ctx, id+"-missing", finish), ErrNotFound)
	count, err := s.ConvergeStaleRuns(ctx, "", time.Time{})
	checkError(t, err, nil)
	if count != 2 {
		t.Fatalf("converged %d runs, want 2", count)
	}
	checkError(t, s.FinishRun(ctx, id+"-one", finish), ErrConflict)
	var reason, message string
	checkError(t, s.DB().QueryRowContext(ctx, "SELECT stop_reason, error_message FROM platform_runs WHERE run_id = ? AND status = 'error'", id+"-one").Scan(&reason, &message), nil)
	if reason != "server_restarted" || message != "server restarted" {
		t.Fatal("wrong recovery state")
	}
	var tokens int
	var settledAt time.Time
	checkError(t, s.DB().QueryRowContext(ctx, `SELECT stop_reason, input_tokens, settled_at FROM platform_runs
		WHERE run_id = ? AND status = 'settled'`, done).Scan(&reason, &tokens, &settledAt), nil)
	if reason != finish.StopReason || tokens != finish.InputTokens || !settledAt.Equal(testTime) {
		t.Fatal("terminal run overwritten")
	}

	checkError(t, s.AppendUsageLog(ctx, UsageLog{RunID: done, AppID: id, UserID: "user", SessionID: id, AgentID: "agent",
		UsageType: UsageTypeInference, Provider: "openai", Model: "gpt-4o-mini", TokenUsage: finish.TokenUsage, Status: "ok"}), nil)
	checkError(t, s.AppendApprovalLog(ctx, ApprovalLog{RunID: done, AppID: id, UserID: "user", SessionID: id,
		ToolCallID: "call", ToolName: "execute", Arguments: `{"id":1}`, Decision: ApprovalDecisionApproved}), nil)
	for _, table := range []string{"platform_usage_logs", "platform_approval_logs"} {
		var n int
		checkError(t, s.DB().QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table+" WHERE app_id = ? AND run_id = ?", id, done).Scan(&n), nil)
		if n != 1 {
			t.Errorf("expected one log in %s, got %d", table, n)
		}
	}
}
