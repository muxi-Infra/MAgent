package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/session/store"
	mysqlstore "github.com/muxi-Infra/MAgent/pkg/session/store/mysql"
)

var testTime = time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)

func testStore(t *testing.T) (*MySQLPlatformStore, *testDatabase) {
	t.Helper()
	db, d := newTestDatabase()
	t.Cleanup(func() { _ = db.Close() })
	checkError(t, mysqlstore.EnsureSchema(t.Context(), db), nil)
	checkError(t, EnsureSchema(t.Context(), db), nil)
	s, err := NewMySQLPlatformStore(db, testCipher(t))
	checkError(t, err, nil)
	return s, d
}

func record(t *testing.T, d *testDatabase, table string, pk ...string) testRow {
	t.Helper()
	d.mu.Lock()
	defer d.mu.Unlock()
	tab := d.tables[table]
	row := testRow{}
	for i, v := range pk {
		row[tab.keys[0][i]] = v
	}
	r, ok := tab.rows[rowKey(row, tab.keys[0])]
	if !ok {
		t.Fatalf("missing %s row %v", table, pk)
	}
	return r
}

func TestMySQLSchemaAndPool(t *testing.T) {
	ctx := t.Context()
	db, d := newTestDatabase()
	t.Cleanup(func() { _ = db.Close() })
	c := testCipher(t)
	checkError(t, EnsureSchema(ctx, nil), ErrInvalidInput)
	_, err := NewMySQLPlatformStore(nil, c)
	checkError(t, err, ErrInvalidInput)
	_, err = NewMySQLPlatformStore(db, nil)
	checkError(t, err, ErrInvalidInput)
	_, err = NewSessionStoreProvider(nil)
	checkError(t, err, ErrInvalidInput)
	_, err = OpenMySQLPlatformStore(ctx, "secret-bad-dsn", c)
	checkError(t, err, ErrInvalidInput)
	noSecrets(t, err.Error(), "secret-bad-dsn")
	_, err = OpenMySQLPlatformStore(ctx, "root:secret-pwd@tcp(127.0.0.1:3306)/", c)
	checkError(t, err, ErrInvalidInput)
	noSecrets(t, err.Error(), "secret-pwd")
	for i := 1; i <= 2; i++ {
		checkError(t, EnsureSchema(ctx, db), nil)
		if d.creates != 7*i || len(d.tables) != 7 {
			t.Fatal("schema statement count", d.creates)
		}
	}
	shared, err := NewMySQLPlatformStore(db, c)
	checkError(t, err, nil)
	checkError(t, shared.Ping(ctx), nil)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	checkError(t, shared.Ping(cancelled), context.Canceled)
	checkError(t, EnsureSchema(cancelled, db), context.Canceled)
	checkError(t, shared.Close(), nil)
	checkError(t, shared.Close(), nil)
	checkError(t, db.PingContext(ctx), nil)
	owned, err := NewMySQLPlatformStore(db, c, WithCloseDB(true))
	checkError(t, err, nil)
	checkError(t, owned.Close(), nil)
	checkError(t, owned.Close(), nil)
	if db.PingContext(ctx) == nil {
		t.Fatal("owned pool still open")
	}
}

func TestEnsureSchemaRejectsLegacyTables(t *testing.T) {
	ctx := t.Context()
	db, d := newTestDatabase()
	t.Cleanup(func() { _ = db.Close() })
	// 模拟旧库的用户列继承表级 utf8mb4_unicode_ci。
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS platform_sessions (
		session_id VARCHAR(128) NOT NULL PRIMARY KEY,
		app_id VARCHAR(64) NOT NULL,
		user_id VARCHAR(128) NOT NULL
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`)
	checkError(t, err, nil)
	err = EnsureSchema(ctx, db)
	for _, want := range []string{"platform_sessions.app_id", "utf8mb4_unicode_ci", "utf8mb4_bin", "migrate"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("expected migration error containing %q, got %v", want, err)
		}
	}
	table := d.tables["platform_sessions"]
	table.collations["app_id"] = "utf8mb4_bin"
	delete(table.columns, "user_id")
	if err := EnsureSchema(ctx, db); err == nil || !strings.Contains(err.Error(), "platform_sessions.user_id") {
		t.Fatalf("expected missing column error, got %v", err)
	}
}

func TestEnsureSchemaDropsLegacySandboxAccountAPIKeyColumn(t *testing.T) {
	ctx := t.Context()
	db, d := newTestDatabase()
	t.Cleanup(func() { _ = db.Close() })
	// 模拟旧版本 MAgent 建好的 platform_sandbox_accounts 表（含已废弃的 api_key_enc NOT NULL 列）。
	_, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS platform_sandbox_accounts (
		account_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL PRIMARY KEY,
		app_id VARCHAR(64) COLLATE utf8mb4_bin NOT NULL,
		user_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
		api_key_enc TEXT NOT NULL,
		updated_at DATETIME(3) NOT NULL
	) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci`)
	checkError(t, err, nil)
	if !d.tables["platform_sandbox_accounts"].columns["api_key_enc"] {
		t.Fatal("expected legacy api_key_enc column before EnsureSchema")
	}
	checkError(t, EnsureSchema(ctx, db), nil)
	if d.tables["platform_sandbox_accounts"].columns["api_key_enc"] {
		t.Fatal("EnsureSchema should drop legacy platform_sandbox_accounts.api_key_enc column")
	}
	// 幂等再执行一次不得报错。
	checkError(t, EnsureSchema(ctx, db), nil)
}

func TestEnsureSchemaChecksEveryTenantColumn(t *testing.T) {
	s, d := testStore(t)
	for name, table := range d.tables {
		if !strings.HasPrefix(name, "platform_") {
			continue
		}
		for _, col := range []string{"app_id", "user_id", "account_id", "token_hash"} {
			if !table.columns[col] {
				continue
			}
			table.collations[col] = "utf8mb4_unicode_ci"
			if err := EnsureSchema(t.Context(), s.DB()); err == nil || !strings.Contains(err.Error(), name+"."+col) {
				t.Errorf("unchecked tenant column %s.%s: %v", name, col, err)
			}
			table.collations[col] = "utf8mb4_bin"
		}
	}
}

// utf8mb4_bin 采用 PAD SPACE，查询参数也必须在进入 SQL 前拦截。
func TestTenantLookupsRejectTrailingSpace(t *testing.T) {
	s, _ := testStore(t)
	ctx := t.Context()
	_, _, err := s.ListSessions(ctx, "a", "user ", SessionStatusActive, 1, 10)
	checkError(t, err, ErrInvalidInput)
	_, err = s.GetDailyUsage(ctx, "a ", "2026-12-25")
	checkError(t, err, ErrInvalidInput)
}

func TestMySQLSafeIdentifiersAndNames(t *testing.T) {
	s, _ := testStore(t)
	ctx := t.Context()
	rec := SessionRecord{AppID: "v1.0:beta", UserID: "alice@example.com", SessionID: "s+1", AgentID: "gpt-4.1"}
	_, err := s.CreatePersistentSession(ctx, rec, store.SessionHeader{})
	checkError(t, err, nil)
	for _, bad := range []string{"a\nb", "a\rb", "a\x00b", "a\tb", "a\u0080b", "a b", "a\u3000b", "a/b", "a\\b", "a..b", "..", "."} {
		_, err = s.GetSession(ctx, "v1.0:beta", rec.UserID, bad)
		checkError(t, err, ErrInvalidInput)
		checkError(t, s.FinishRun(ctx, "r", RunFinish{Status: RunStatusError, StopReason: bad}), ErrInvalidInput)
		checkError(t, s.AppendApprovalLog(ctx, ApprovalLog{AppID: "a", RunID: "r", UserID: "u", SessionID: "s",
			ToolName: "tool", ToolCallID: bad, Decision: ApprovalDecisionApproved}), ErrInvalidInput)
	}
}

func TestMySQLIdentifierBounds(t *testing.T) {
	s, _ := testStore(t)
	ctx := t.Context()
	max64 := strings.Repeat("甲", 64)
	max128 := strings.Repeat("乙", 128)
	for _, bad := range []string{"a ", "\u3000a", "a\xff", max64 + "x"} {
		_, err := s.AddDailyUsage(ctx, bad, "2026-12-25", 1, testTime)
		checkError(t, err, ErrInvalidInput)
	}
	for _, bad := range []string{"id ", " id", "id\xff", max128 + "x"} {
		_, err := s.GetOrCreateSandboxAccount(ctx, "a", bad, func(context.Context) (SandboxAccount, error) {
			t.Fatal("invalid user should be rejected before provisioning")
			return SandboxAccount{}, nil
		})
		checkError(t, err, ErrInvalidInput)
		_, err = s.GetOrCreateSandboxAccount(ctx, "a", "u", func(context.Context) (SandboxAccount, error) {
			return SandboxAccount{AccountID: bad}, nil
		})
		checkError(t, err, ErrInvalidInput)
		checkError(t, s.TouchSandboxAccount(ctx, bad, testTime), ErrInvalidInput)
		checkError(t, s.DeleteSandboxAccount(ctx, bad), ErrInvalidInput)
		checkError(t, s.TouchSession(ctx, bad, testTime), ErrInvalidInput)
		_, err = s.GetSession(ctx, "a", bad, "s")
		checkError(t, err, ErrInvalidInput)
		_, err = s.ArchiveSession(ctx, "a", bad, "s", testTime)
		checkError(t, err, ErrInvalidInput)
		checkError(t, s.FinishRun(ctx, bad, RunFinish{Status: RunStatusSettled}), ErrInvalidInput)
	}
	rec := SessionRecord{AppID: "a", UserID: "u", SessionID: max128, AgentID: max64}
	_, err := s.CreatePersistentSession(ctx, rec, store.SessionHeader{})
	checkError(t, err, nil)
	rec.AgentID += "x"
	_, err = s.CreatePersistentSession(ctx, rec, store.SessionHeader{})
	checkError(t, err, ErrInvalidInput)
	rec.AgentID, rec.SessionID = "agent", "s "
	_, err = s.CreatePersistentSession(ctx, rec, store.SessionHeader{})
	checkError(t, err, ErrInvalidInput)
}

func TestMySQLRunAndLogFieldBounds(t *testing.T) {
	s, _ := testStore(t)
	ctx := t.Context()
	max64 := strings.Repeat("甲", 64)
	max128 := strings.Repeat("乙", 128)
	run := exampleRun(max128)
	run.InstanceID = max128
	checkError(t, s.CreateRun(ctx, run), nil)
	run.InstanceID += "x"
	checkError(t, s.CreateRun(ctx, run), ErrInvalidInput)
	run.InstanceID, run.StopReason = "", "stop "
	checkError(t, s.CreateRun(ctx, run), ErrInvalidInput)
	checkError(t, s.FinishRun(ctx, max128, RunFinish{Status: RunStatusSettled, StopReason: max64 + "x"}), ErrInvalidInput)
	checkError(t, s.FinishRun(ctx, max128, RunFinish{Status: RunStatusSettled, StopReason: max64}), nil)

	usage := UsageLog{RunID: max128, AppID: "a", UserID: "u", SessionID: "s", AgentID: "agent",
		UsageType: UsageTypeInference, Provider: max64, Model: max128, TraceID: max128, Status: strings.Repeat("好", 32)}
	checkError(t, s.AppendUsageLog(ctx, usage), nil)
	for _, field := range []string{"Provider", "Model", "TraceID", "Status", "RunID"} {
		bad := usage
		v := reflect.ValueOf(&bad).Elem().FieldByName(field)
		v.SetString(v.String() + "x")
		checkError(t, s.AppendUsageLog(ctx, bad), ErrInvalidInput)
	}
	usage.Status, usage.TraceID = "", ""
	checkError(t, s.AppendUsageLog(ctx, usage), nil)
	approval := ApprovalLog{RunID: max128, AppID: "a", UserID: "u", SessionID: "s",
		ToolCallID: max128, ToolName: max128, Decision: ApprovalDecisionApproved}
	checkError(t, s.AppendApprovalLog(ctx, approval), nil)
	approval.ToolName += "x"
	checkError(t, s.AppendApprovalLog(ctx, approval), ErrInvalidInput)
	approval.ToolName, approval.ToolCallID = "tool", "call "
	checkError(t, s.AppendApprovalLog(ctx, approval), ErrInvalidInput)
}

func TestIdempotentUpdatesChangedRowsOnly(t *testing.T) {
	s, d := testStore(t)
	d.changedRowsOnly = true
	ctx := t.Context()
	_, err := s.GetOrCreateSandboxAccount(ctx, "a", "u", func(context.Context) (SandboxAccount, error) {
		return SandboxAccount{AccountID: "acct", UpdatedAt: testTime}, nil
	})
	checkError(t, err, nil)
	rec := SessionRecord{AppID: "a", UserID: "u", SessionID: "s", AgentID: "agent", CreatedAt: testTime}
	_, err = s.CreatePersistentSession(ctx, rec, store.SessionHeader{})
	checkError(t, err, nil)
	at := testTime.Add(time.Second)
	for range 2 {
		checkError(t, s.TouchSession(ctx, "s", at), nil)
		checkError(t, s.TouchSandboxAccount(ctx, "acct", at), nil)
	}
	checkError(t, s.TouchSession(ctx, "missing", at), ErrNotFound)
	checkError(t, s.TouchSandboxAccount(ctx, "missing", at), ErrNotFound)
}

func TestSandboxAccountSingleCreatorAndCanceledWaiter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := testStore(t)
		ctx := t.Context()
		want := SandboxAccount{AppID: "a", UserID: "u", AccountID: "acct", UpdatedAt: testTime}
		var calls atomic.Int32
		release := make(chan struct{})
		initFn := func(context.Context) (SandboxAccount, error) {
			calls.Add(1)
			<-release
			return want, nil
		}
		const callers = 8
		accounts := make(chan SandboxAccount, callers)
		create := func() {
			got, err := s.GetOrCreateSandboxAccount(ctx, "a", "u", initFn)
			if err != nil {
				t.Errorf("create account: %v", err)
			}
			accounts <- got
		}
		go create()
		synctest.Wait() // 首个请求已进入 initFn，保持未落库状态。
		for range callers - 1 {
			go create()
		}
		waitCtx, cancel := context.WithCancel(ctx)
		canceled := make(chan error, 1)
		go func() {
			_, err := s.GetOrCreateSandboxAccount(waitCtx, "a", "u", initFn)
			canceled <- err
		}()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-canceled:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("waiter returned %v, want context.Canceled", err)
			}
		default:
			t.Error("canceled waiter blocked on creator")
		}
		close(release)
		for range callers {
			if got := <-accounts; got != want {
				t.Error("caller did not receive the created account")
			}
		}
		if calls.Load() != 1 || len(s.sandboxLocks) != 0 {
			t.Fatalf("init calls = %d, remaining locks = %d", calls.Load(), len(s.sandboxLocks))
		}
	})
}

func TestSandboxAccountIndependentOwners(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, _ := testStore(t)
		owners := [][2]string{{"a", "u"}, {"a", "v"}, {"b", "u"}}
		entered := make(chan struct{}, len(owners))
		release := make(chan struct{})
		for _, key := range owners {
			go func() {
				_, err := s.GetOrCreateSandboxAccount(t.Context(), key[0], key[1], func(context.Context) (SandboxAccount, error) {
					entered <- struct{}{}
					<-release
					return SandboxAccount{AccountID: key[0] + key[1]}, nil
				})
				if err != nil {
					t.Errorf("owner %v: %v", key, err)
				}
			}()
		}
		synctest.Wait()
		if len(entered) != len(owners) {
			t.Error("different owners blocked each other")
		}
		close(release)
		synctest.Wait()
	})
}

func TestMySQLSandboxAccounts(t *testing.T) {
	s, d := testStore(t)
	ctx := t.Context()
	_, err := s.GetOrCreateSandboxAccount(ctx, "a", "u", nil)
	checkError(t, err, ErrInvalidInput)
	initErr := errors.New("provisioning failure")
	_, err = s.GetOrCreateSandboxAccount(ctx, "a", "u", func(context.Context) (SandboxAccount, error) { return SandboxAccount{}, initErr })
	checkError(t, err, initErr)
	_, err = s.GetOrCreateSandboxAccount(ctx, "a", "u", func(context.Context) (SandboxAccount, error) { return SandboxAccount{}, nil })
	checkError(t, err, ErrInvalidInput)
	// 两个独立 Store 共享同一数据库，均读到空行后才允许 INSERT，保证触发 1062。
	other, err := NewMySQLPlatformStore(s.DB(), s.cipher)
	checkError(t, err, nil)
	var ready sync.WaitGroup
	ready.Add(2)
	type outcome struct {
		account SandboxAccount
		err     error
	}
	results := make(chan outcome, 2)
	for i, client := range []*MySQLPlatformStore{s, other} {
		go func() {
			acct, err := client.GetOrCreateSandboxAccount(ctx, "a", "u", func(context.Context) (SandboxAccount, error) {
				ready.Done()
				ready.Wait()
				return SandboxAccount{AccountID: fmt.Sprintf("account-%d", i), UpdatedAt: testTime}, nil
			})
			results <- outcome{acct, err}
		}()
	}
	one, two := <-results, <-results
	checkError(t, one.err, nil)
	checkError(t, two.err, nil)
	winner := one.account
	if winner != two.account || winner.AppID != "a" || winner.UserID != "u" || d.duplicates != 1 {
		t.Fatal("loser did not reload committed account")
	}
	reused, err := s.GetOrCreateSandboxAccount(ctx, "a", "u", nil)
	checkError(t, err, nil)
	if reused != winner {
		t.Fatal("wrong account on reuse")
	}
	_, err = s.GetOrCreateSandboxAccount(ctx, "b", "u", func(context.Context) (SandboxAccount, error) { return winner, nil })
	checkError(t, err, ErrAlreadyExists)
	cutoff := testTime.AddDate(0, 0, -30)
	for i := range 3 {
		id := fmt.Sprintf("old%d", i)
		_, err = s.GetOrCreateSandboxAccount(ctx, "a", id, func(context.Context) (SandboxAccount, error) {
			return SandboxAccount{AccountID: id}, nil
		})
		checkError(t, err, nil)
		checkError(t, s.TouchSandboxAccount(ctx, id, cutoff.AddDate(0, 0, -i)), nil)
	}
	stale, err := s.ListStaleSandboxAccounts(ctx, cutoff)
	checkError(t, err, nil)
	if len(stale) != 2 || stale[0].AccountID != "old2" || stale[1].AccountID != "old1" {
		t.Fatal("incorrect stale cutoff or order")
	}
	checkError(t, s.DeleteSandboxAccount(ctx, "old1"), nil)
	checkError(t, s.DeleteSandboxAccount(ctx, "old1"), ErrNotFound)
	checkError(t, s.TouchSandboxAccount(ctx, "old1", testTime), ErrNotFound)
}

func TestMySQLSandboxApps(t *testing.T) {
	s, d := testStore(t)
	ctx := t.Context()
	_, err := s.GetOrCreateSandboxApp(ctx, "a", nil)
	checkError(t, err, ErrInvalidInput)
	initErr := errors.New("app provisioning failure")
	_, err = s.GetOrCreateSandboxApp(ctx, "a", func(context.Context) (SandboxApp, error) { return SandboxApp{}, initErr })
	checkError(t, err, initErr)
	_, err = s.GetOrCreateSandboxApp(ctx, "a", func(context.Context) (SandboxApp, error) { return SandboxApp{SandboxAppID: "sb-a"}, nil })
	checkError(t, err, ErrInvalidInput)

	// 两个独立 Store 并发写同一 app_id，触发 1062 后落败方重读胜出记录。
	other, err := NewMySQLPlatformStore(s.DB(), s.cipher)
	checkError(t, err, nil)
	var ready sync.WaitGroup
	ready.Add(2)
	type outcome struct {
		app SandboxApp
		err error
	}
	results := make(chan outcome, 2)
	for i, client := range []*MySQLPlatformStore{s, other} {
		go func() {
			app, err := client.GetOrCreateSandboxApp(ctx, "a", func(context.Context) (SandboxApp, error) {
				ready.Done()
				ready.Wait()
				return SandboxApp{
					SandboxAppID: fmt.Sprintf("sb-app-%d", i),
					AppKey:       fmt.Sprintf("app-secret-%d", i),
					UpdatedAt:    testTime,
				}, nil
			})
			results <- outcome{app, err}
		}()
	}
	one, two := <-results, <-results
	checkError(t, one.err, nil)
	checkError(t, two.err, nil)
	winner := one.app
	if winner != two.app || winner.AppID != "a" || d.duplicates != 1 {
		t.Fatal("loser did not reload committed sandbox app")
	}
	enc := record(t, d, "platform_sandbox_apps", "a")["app_key_enc"].(string)
	if !strings.HasPrefix(enc, "v1:") {
		t.Fatal("unencrypted sandbox app key")
	}
	noSecrets(t, enc, "app-secret")
	reused, err := s.GetOrCreateSandboxApp(ctx, "a", nil)
	checkError(t, err, nil)
	if reused != winner {
		t.Fatal("wrong sandbox app on reuse")
	}
	// 不同业务不能复用同一个 sandbox_app_id。
	_, err = s.GetOrCreateSandboxApp(ctx, "b", func(context.Context) (SandboxApp, error) { return winner, nil })
	checkError(t, err, ErrAlreadyExists)
	// 损坏密文应返回 ErrInvalidCiphertext。
	_, err = s.db.ExecContext(ctx, "UPDATE platform_sandbox_apps SET app_key_enc = ? WHERE app_id = ?", "v1:bad", "a")
	checkError(t, err, nil)
	_, err = s.GetOrCreateSandboxApp(ctx, "a", nil)
	checkError(t, err, ErrInvalidCiphertext)
}

func TestSessionStoreProvider(t *testing.T) {
	s, _ := testStore(t)
	ctx := t.Context()
	provider, err := NewSessionStoreProvider(s.db)
	checkError(t, err, nil)
	mysql, ok := provider.ForRun(false).(*mysqlstore.Factory)
	if !ok {
		t.Fatal("expected MySQL factory")
	}
	ephemeral := provider.ForRun(true)
	temp, err := ephemeral.Create(ctx, store.SessionHeader{ID: "temporary"})
	checkError(t, err, nil)
	checkError(t, temp.Close(), nil)
	if _, err := provider.ForRun(true).Open(ctx, "temporary"); !errors.Is(err, store.ErrNoEntry) {
		t.Fatal("memory shared across runs")
	}
	if _, err := mysql.Open(ctx, "temporary"); err == nil {
		t.Fatal("ephemeral session persisted")
	}
}

func TestMySQLPersistentSessions(t *testing.T) {
	s, d := testStore(t)
	ctx := t.Context()
	rec := SessionRecord{SessionID: "s1", AppID: "a", UserID: "u", AgentID: "agent", Title: "first", CreatedAt: testTime}
	header := store.SessionHeader{ID: "different", Cwd: "/workspace", Profile: "agent", ParentSession: "parent"}
	_, err := s.CreatePersistentSession(ctx, rec, store.SessionHeader{Profile: "other"})
	checkError(t, err, ErrInvalidInput)
	view, err := s.CreatePersistentSession(ctx, rec, header)
	checkError(t, err, nil)
	if view.Status != SessionStatusActive || view.SessionID != "s1" || d.commits != 1 || view.CreatedAt != testTime {
		t.Fatal("incorrect persistent session")
	}
	provider, err := NewSessionStoreProvider(s.db)
	checkError(t, err, nil)
	sdk, err := provider.ForRun(false).Open(ctx, "s1")
	checkError(t, err, nil)
	h, err := sdk.Header(ctx)
	checkError(t, err, nil)
	header.ID, header.Version, header.CreatedAt = "s1", store.CurrentVersion, testTime
	if !reflect.DeepEqual(h, header) {
		t.Fatalf("SDK header = %+v", h)
	}
	leaf, ok, err := sdk.Leaf(ctx)
	checkError(t, err, nil)
	if leaf != "" || ok {
		t.Fatal("new session should be empty")
	}
	checkError(t, sdk.Close(), nil)
	_, err = s.CreatePersistentSession(ctx, rec, header)
	checkError(t, err, ErrAlreadyExists)
	_, err = s.CreatePersistentSession(ctx, SessionRecord{}, header)
	checkError(t, err, ErrInvalidInput)
	_, err = s.CreatePersistentSession(ctx, rec, store.SessionHeader{Version: store.CurrentVersion + 1})
	checkError(t, err, store.ErrUnsupportedVersion)
	// 预置平台归属冲突，使 SDK INSERT 成功但第二次 INSERT 触发唯一键错误。
	_, err = s.db.ExecContext(ctx, `INSERT INTO platform_sessions
        (session_id, app_id, user_id, agent_id, title, status, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		"conflict", "other", "user", "agent", "", "active", testTime, testTime)
	checkError(t, err, nil)
	before := d.rollbacks
	conflict := rec
	conflict.SessionID = "conflict"
	_, err = s.CreatePersistentSession(ctx, conflict, store.SessionHeader{})
	checkError(t, err, ErrAlreadyExists)
	var version int
	checkError(t, s.db.QueryRowContext(ctx, "SELECT version FROM sessions WHERE id = ?", "conflict").Scan(&version), sql.ErrNoRows)
	if d.rollbacks != before+1 {
		t.Fatal("missing transaction rollback")
	}
	for _, owner := range [][2]string{{"a", "other"}, {"b", "u"}, {"A", "u"}, {"a", "U"}} {
		_, err = s.GetSession(ctx, owner[0], owner[1], "s1")
		checkError(t, err, ErrForbidden)
		_, err = s.ArchiveSession(ctx, owner[0], owner[1], "s1", testTime)
		checkError(t, err, ErrForbidden)
	}
	_, err = s.GetSession(ctx, "a", "u", "missing")
	checkError(t, err, ErrNotFound)
	_, err = s.ArchiveSession(ctx, "a", "u", "missing", testTime)
	checkError(t, err, ErrNotFound)
	for _, v := range [][3]string{{"s2", "a", "u"}, {"s3", "a", "u2"}, {"s4", "b", "u"}} {
		r := rec
		r.SessionID, r.AppID, r.UserID = v[0], v[1], v[2]
		_, err = s.CreatePersistentSession(ctx, r, store.SessionHeader{})
		checkError(t, err, nil)
	}
	if record(t, d, "sessions", "s2")["profile"] != rec.AgentID {
		t.Fatal("missing SDK profile fallback")
	}
	list, total, err := s.ListSessions(ctx, "a", "u", "", 1, 1)
	checkError(t, err, nil)
	if len(list) != 1 || total != 2 || list[0].SessionID != "s2" {
		t.Fatal("missing session order or scope")
	}
	at := testTime.Add(time.Hour)
	checkError(t, s.TouchSession(ctx, "s1", at), nil)
	checkError(t, s.TouchSession(ctx, "unknown", at), ErrNotFound)
	saved, err := s.GetSession(ctx, "a", "u", "s1")
	checkError(t, err, nil)
	if saved.UpdatedAt != at || saved.Title != "first" || saved.Status != SessionStatusActive {
		t.Fatal("touch failed")
	}
	list, total, err = s.ListSessions(ctx, "a", "u", "", 2, 1)
	checkError(t, err, nil)
	if total != 2 || len(list) != 1 || list[0].SessionID != "s2" {
		t.Fatal("incorrect updated_at order or offset")
	}
	for _, when := range []time.Time{at, at.Add(time.Hour)} {
		archived, err := s.ArchiveSession(ctx, "a", "u", "s1", when)
		checkError(t, err, nil)
		if archived.Status != SessionStatusArchived || *archived.UpdatedAt != at {
			t.Fatal("archive not idempotent")
		}
	}
	for status, id := range map[SessionStatus]string{"": "s2", SessionStatusArchived: "s1"} {
		list, total, err = s.ListSessions(ctx, "a", "u", status, 0, 0)
		checkError(t, err, nil)
		if total != 1 || len(list) != 1 || list[0].SessionID != id {
			t.Fatal("session visibility")
		}
	}
}

func exampleRun(id string) RunRecord {
	return RunRecord{RunID: id, AppID: "a", UserID: "u", SessionID: "s1", AgentID: "agent", InstanceID: "pod-" + id, StartedAt: testTime}
}

func TestMySQLTextValidation(t *testing.T) {
	s, _ := testStore(t)
	ctx := t.Context()
	rec := SessionRecord{AppID: "a", UserID: "u", SessionID: "s", AgentID: "agent"}
	for _, bad := range []string{strings.Repeat("父", 129), "a\xff", "a/b", "a b", "a..b"} {
		_, err := s.CreatePersistentSession(ctx, rec, store.SessionHeader{ParentSession: bad})
		checkError(t, err, ErrInvalidInput)
	}
	for _, bad := range []string{strings.Repeat("题", 256), "a\xff", "a\x00b", "a\rb", "a\nb", "a\u0080b"} {
		rec.Title = bad
		_, err := s.CreatePersistentSession(ctx, rec, store.SessionHeader{})
		checkError(t, err, ErrInvalidInput)
	}
	rec.Title = strings.Repeat("题", 255)
	run := exampleRun("r")
	log := ApprovalLog{AppID: "a", UserID: "u", SessionID: "s", RunID: "r",
		ToolCallID: "call", ToolName: "tool", Decision: ApprovalDecisionApproved}
	maxText := strings.Repeat("字", 65535/3)
	for _, bad := range []string{maxText + "x", "a\xff", "a\x00b"} {
		_, err := s.CreatePersistentSession(ctx, rec, store.SessionHeader{Cwd: bad})
		checkError(t, err, ErrInvalidInput)
		run.ErrorMessage, log.Reason = bad, bad
		checkError(t, s.CreateRun(ctx, run), ErrInvalidInput)
		checkError(t, s.AppendApprovalLog(ctx, log), ErrInvalidInput)
	}
	_, err := s.CreatePersistentSession(ctx, rec, store.SessionHeader{ParentSession: strings.Repeat("父", 128), Cwd: maxText})
	checkError(t, err, nil)
	run.ErrorMessage, log.Reason = maxText, maxText
	checkError(t, s.CreateRun(ctx, run), nil)
	checkError(t, s.AppendApprovalLog(ctx, log), nil)
	log.Arguments = "{\"key\":\"\xff\"}"
	checkError(t, s.AppendApprovalLog(ctx, log), ErrInvalidInput)
}

func TestRunSettlementSanitizesErrorMessage(t *testing.T) {
	s, d := testStore(t)
	ctx := t.Context()
	prefix := "错\x00\xff误"
	want := "错\uFFFD误"
	padding := strings.Repeat("x", 65535-len(want)-2)
	for i, tc := range []struct{ input, want string }{
		{prefix, want},
		{prefix + padding + "中文", want + padding},
		{strings.Repeat("a", 65536), strings.Repeat("a", 65535)},
	} {
		finish, stale := fmt.Sprintf("finish-%d", i), fmt.Sprintf("stale-%d", i)
		checkError(t, s.CreateRun(ctx, exampleRun(finish)), nil)
		checkError(t, s.CreateRun(ctx, exampleRun(stale)), nil)
		checkError(t, s.FinishRun(ctx, finish, RunFinish{Status: RunStatusError, ErrorMessage: tc.input}), nil)
		n, err := s.ConvergeStaleRuns(ctx, tc.input, testTime)
		checkError(t, err, nil)
		if n != 1 {
			t.Fatalf("converged %d runs, want 1", n)
		}
		for _, id := range []string{finish, stale} {
			row := record(t, d, "platform_runs", id)
			got := row["error_message"].(string)
			if row["status"] != "error" || row["settled_at"] == nil || got != tc.want || !utf8.ValidString(got) || len(got) > 65535 {
				t.Fatalf("%s: status = %v, error message length = %d", id, row["status"], len(got))
			}
		}
	}
}

func TestMySQLRunLifecycle(t *testing.T) {
	s, d := testStore(t)
	ctx := t.Context()
	usage := TokenUsage{InputTokens: 11, OutputTokens: 12, CacheReadTokens: 13, CacheWriteTokens: 14}
	at := testTime.Add(time.Hour)
	for i, status := range []RunStatus{RunStatusSettled, RunStatusAborted, RunStatusError, RunStatusRunning, RunStatusRunning} {
		id := fmt.Sprint(i)
		r := exampleRun(id)
		r.Ephemeral = i == 4
		checkError(t, s.CreateRun(ctx, r), nil)
		row := record(t, d, "platform_runs", id)
		if row["status"] != "running" || row["instance_id"] != "pod-"+id || row["settled_at"] != nil ||
			row["ephemeral"] != r.Ephemeral {
			t.Fatal("incorrect initial run state")
		}
		if status == RunStatusRunning {
			continue
		}
		checkError(t, s.FinishRun(ctx, id, RunFinish{Status: status, StopReason: "finished", ErrorMessage: "original", TokenUsage: usage, SettledAt: at}), nil)
	}
	checkError(t, s.CreateRun(ctx, exampleRun("0")), ErrAlreadyExists)
	checkError(t, s.CreateRun(ctx, RunRecord{}), ErrInvalidInput)
	checkError(t, s.FinishRun(ctx, "3", RunFinish{Status: RunStatusRunning}), ErrInvalidInput)
	checkError(t, s.FinishRun(ctx, "missing", RunFinish{Status: RunStatusSettled}), ErrNotFound)
	n, err := s.ConvergeStaleRuns(ctx, "", time.Time{})
	checkError(t, err, nil)
	if n != 2 {
		t.Fatalf("converged %d, want 2", n)
	}
	for i, status := range []string{"settled", "aborted", "error", "error", "error"} {
		id := fmt.Sprint(i)
		before := record(t, d, "platform_runs", id)
		checkError(t, s.FinishRun(ctx, id, RunFinish{Status: RunStatusSettled, StopReason: "late",
			TokenUsage: TokenUsage{InputTokens: 999}, SettledAt: at.Add(time.Hour)}), ErrConflict)
		row := record(t, d, "platform_runs", id)
		if !reflect.DeepEqual(row, before) {
			t.Fatal("late finish overwrote terminal run")
		}
		if row["status"] != status {
			t.Fatalf("run %d status %v", i, row["status"])
		}
		if i < 3 {
			if row["stop_reason"] != "finished" || row["error_message"] != "original" || row["settled_at"] != at ||
				row["input_tokens"] != int64(11) || row["output_tokens"] != int64(12) ||
				row["cache_read_tokens"] != int64(13) || row["cache_write_tokens"] != int64(14) {
				t.Fatal("terminal run changed or missing usage")
			}
		} else if row["stop_reason"] != "server_restarted" || row["error_message"] != "server restarted" ||
			row["settled_at"].(time.Time).IsZero() || row["settled_at"].(time.Time).Location() != time.UTC {
			t.Fatal("missing convergence details")
		}
	}
	n, err = s.ConvergeStaleRuns(ctx, "again", at)
	checkError(t, err, nil)
	if n != 0 {
		t.Fatal("repeated convergence changed rows")
	}
	checkError(t, s.CreateRun(ctx, exampleRun("later")), nil)
	n, err = s.ConvergeStaleRuns(ctx, "restart reason", at)
	checkError(t, err, nil)
	row := record(t, d, "platform_runs", "later")
	if n != 1 || row["settled_at"] != at || row["error_message"] != "restart reason" {
		t.Fatal("custom convergence failed")
	}
}

func TestConcurrentFinishRun(t *testing.T) {
	s, d := testStore(t)
	ctx := t.Context()
	checkError(t, s.CreateRun(ctx, exampleRun("race")), nil)
	start := make(chan struct{})
	results := make([]error, 16)
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() {
			<-start
			results[i] = s.FinishRun(ctx, "race", RunFinish{Status: RunStatusSettled,
				TokenUsage: TokenUsage{InputTokens: i}, StopReason: fmt.Sprint(i)})
		})
	}
	close(start)
	wg.Wait()
	winner := -1
	for i, err := range results {
		if err != nil {
			checkError(t, err, ErrConflict)
		} else if winner != -1 {
			t.Fatal("multiple successful finishes")
		} else {
			winner = i
		}
	}
	row := record(t, d, "platform_runs", "race")
	if winner == -1 || row["input_tokens"] != int64(winner) || row["stop_reason"] != fmt.Sprint(winner) {
		t.Fatal("missing or overwritten winning finish")
	}
}

func TestDailyUsage(t *testing.T) {
	s, _ := testStore(t)
	ctx := t.Context()
	loc, err := time.LoadLocation("Asia/Shanghai")
	checkError(t, err, nil)
	midnight := time.Date(2026, 12, 25, 16, 0, 0, 0, time.UTC)
	const day = "2026-12-26"
	if StatDateInLocation(midnight, loc) != day || StatDateInLocation(midnight.Add(-time.Nanosecond), loc) != "2026-12-25" ||
		StatDateInLocation(midnight, nil) != "2026-12-25" {
		t.Fatal("quota cutover mismatch")
	}
	for _, date := range []string{"", "2026-02-29", "2026-1-01", "2026-12-26T00:00:00Z"} {
		_, err := s.AddDailyUsage(ctx, "a", date, 1, midnight)
		checkError(t, err, ErrInvalidInput)
	}
	_, err = s.AddDailyUsage(ctx, "a", day, -1, midnight)
	checkError(t, err, ErrInvalidInput)
	zero, err := s.GetDailyUsage(ctx, "a", day)
	checkError(t, err, nil)
	if zero != 0 {
		t.Fatal("missing day must read as zero")
	}
	exerciseDailyConcurrency(t, s, "a", day)
	for _, pair := range [][2]string{{"a", "2026-12-25"}, {"b", day}} {
		n, err := s.GetDailyUsage(ctx, pair[0], pair[1])
		checkError(t, err, nil)
		if n != 0 {
			t.Fatal("usage crossed tenant or day")
		}
	}
}

func exerciseDailyConcurrency(t *testing.T, s *MySQLPlatformStore, appID, day string) {
	t.Helper()
	const workers = 32
	var wg sync.WaitGroup
	results := make([]int64, workers)
	for i := range workers {
		wg.Go(func() {
			total, err := s.AddDailyUsage(t.Context(), appID, day, 3, testTime)
			if err != nil {
				t.Errorf("add usage: %v", err)
				return
			}
			results[i] = total
		})
	}
	wg.Wait()
	slices.Sort(results)
	for i, total := range results {
		if total != int64((i+1)*3) {
			t.Fatalf("incorrect increment totals %v", results)
		}
	}
	total, err := s.GetDailyUsage(t.Context(), appID, day)
	checkError(t, err, nil)
	if total != 3*workers {
		t.Fatal("lost increment")
	}
	unchanged, err := s.AddDailyUsage(t.Context(), appID, day, 0, time.Time{})
	checkError(t, err, nil)
	if unchanged != total {
		t.Fatal("zero increment changed usage")
	}
}

func TestMySQLLogs(t *testing.T) {
	s, d := testStore(t)
	ctx := t.Context()
	usage := UsageLog{RunID: "r", AppID: "a", UserID: "u", SessionID: "s", AgentID: "agent", Provider: "p", Model: "m",
		TokenUsage: TokenUsage{InputTokens: 1, OutputTokens: 2, CacheReadTokens: 3, CacheWriteTokens: 4},
		DurationMS: 500, Status: "error", TraceID: "trace", CreatedAt: testTime}
	for i, typ := range []UsageType{UsageTypeInference, UsageTypeCompaction} {
		usage.UsageType = typ
		checkError(t, s.AppendUsageLog(ctx, usage), nil)
		row := record(t, d, "platform_usage_logs", fmt.Sprint(i+1))
		if row["usage_type"] != string(typ) || row["model"] != "m" || row["provider"] != "p" ||
			row["input_tokens"] != int64(1) || row["output_tokens"] != int64(2) || row["cache_read_tokens"] != int64(3) ||
			row["cache_write_tokens"] != int64(4) || row["duration_ms"] != int64(500) || row["trace_id"] != "trace" ||
			row["status"] != "error" || row["created_at"] != testTime {
			t.Fatal("usage did not persist")
		}
	}
	for _, name := range []string{"RunID", "AppID", "UserID", "SessionID", "AgentID", "Provider", "Model", "UsageType"} {
		invalid := usage
		reflect.ValueOf(&invalid).Elem().FieldByName(name).SetString("")
		checkError(t, s.AppendUsageLog(ctx, invalid), ErrInvalidInput)
	}
	usage.UsageType = "unknown"
	checkError(t, s.AppendUsageLog(ctx, usage), ErrInvalidInput)
	approval := ApprovalLog{RunID: "r", AppID: "a", UserID: "u", SessionID: "s", ToolName: "execute", Reason: "reason",
		CreatedAt: testTime, DecidedAt: testTime.Add(time.Second)}
	for i, decision := range []ApprovalDecision{ApprovalDecisionApproved, ApprovalDecisionRejected, ApprovalDecisionTimeout, ApprovalDecisionAborted} {
		approval.Decision = decision
		approval.ToolCallID = fmt.Sprintf("tc%d", i)
		expected := "{}"
		if i > 0 {
			approval.Arguments = `{"id":2}`
			expected = approval.Arguments
		}
		checkError(t, s.AppendApprovalLog(ctx, approval), nil)
		row := record(t, d, "platform_approval_logs", fmt.Sprint(i+1))
		if row["decision"] != string(decision) || row["arguments"] != expected || row["tool_name"] != "execute" ||
			row["tool_call_id"] != approval.ToolCallID || row["reason"] != "reason" || row["decided_at"] != approval.DecidedAt {
			t.Fatal("approval did not persist")
		}
	}
	for _, name := range []string{"RunID", "AppID", "UserID", "SessionID", "ToolCallID", "ToolName", "Decision"} {
		invalid := approval
		reflect.ValueOf(&invalid).Elem().FieldByName(name).SetString("")
		checkError(t, s.AppendApprovalLog(ctx, invalid), ErrInvalidInput)
	}
	approval.Arguments = "{"
	checkError(t, s.AppendApprovalLog(ctx, approval), ErrInvalidInput)
	approval.Arguments = "{}"
	approval.Decision = "unknown"
	checkError(t, s.AppendApprovalLog(ctx, approval), ErrInvalidInput)
	if len(d.tables["platform_usage_logs"].rows) != 2 || len(d.tables["platform_approval_logs"].rows) != 4 {
		t.Fatal("invalid logs persisted")
	}
}

func TestMySQLCanceledOperations(t *testing.T) {
	s, _ := testStore(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := OpenMySQLPlatformStore(ctx, "user@tcp(localhost:3306)/test", testCipher(t))
	checkError(t, err, context.Canceled)
	_, err = s.AddDailyUsage(ctx, "a", "2026-12-26", 1, testTime)
	checkError(t, err, context.Canceled)
	_, err = s.ConvergeStaleRuns(ctx, "", testTime)
	checkError(t, err, context.Canceled)
	_, err = s.ListStaleSandboxAccounts(ctx, testTime)
	checkError(t, err, context.Canceled)
}

func TestMySQLDeadlockRetryAndTenantAAD(t *testing.T) {
	ctx := t.Context()
	s, db := testStore(t)

	// 1. AddDailyUsage 遇 InnoDB 1213 死锁自动退避重试成功。
	db.mu.Lock()
	db.deadlocksLeft = 2
	db.mu.Unlock()
	total, err := s.AddDailyUsage(ctx, "app-active", "2026-12-27", 500, testTime)
	checkError(t, err, nil)
	if total != 500 {
		t.Fatalf("AddDailyUsage after deadlock retry = %d, want 500", total)
	}

	// 2. ListStaleSandboxAccounts 零值截止时间必须被拒绝。
	_, err = s.ListStaleSandboxAccounts(ctx, time.Time{})
	checkError(t, err, ErrInvalidInput)

	// 3. 沙箱应用凭据跨业务替换密文必须被租户 AAD 拦截。
	_, err = s.GetOrCreateSandboxApp(ctx, "app-a", func(context.Context) (SandboxApp, error) {
		return SandboxApp{SandboxAppID: "app-a", AppKey: "secret-a", UpdatedAt: testTime}, nil
	})
	checkError(t, err, nil)
	_, err = s.GetOrCreateSandboxApp(ctx, "app-b", func(context.Context) (SandboxApp, error) {
		return SandboxApp{SandboxAppID: "app-b", AppKey: "secret-b", UpdatedAt: testTime}, nil
	})
	checkError(t, err, nil)
	db.mu.Lock()
	var encA any
	for _, row := range db.tables["platform_sandbox_apps"].rows {
		if row["app_id"] == "app-a" {
			encA = row["app_key_enc"]
		}
	}
	for _, row := range db.tables["platform_sandbox_apps"].rows {
		if row["app_id"] == "app-b" {
			row["app_key_enc"] = encA
		}
	}
	db.mu.Unlock()
	_, err = s.GetOrCreateSandboxApp(ctx, "app-b", func(context.Context) (SandboxApp, error) {
		t.Fatal("existing row should not re-provision")
		return SandboxApp{}, nil
	})
	if !errors.Is(err, ErrInvalidCiphertext) {
		t.Fatalf("cross-tenant ciphertext swap = %v, want ErrInvalidCiphertext", err)
	}
}

func TestListPagePreservesCallerArgsAndSkipsEmptySelect(t *testing.T) {
	ctx := t.Context()
	s, _ := testStore(t)

	// 1. 空表查询时 COUNT(*) == 0，短路返回不触发第二次 SELECT（用非法 order 证明不会执行第二条查询）。
	empty, total, err := listPage(ctx, s.DB(), 1, 20, sessionColumns, "platform_sessions WHERE "+ownerMatch,
		"nonexistent_col DESC", []any{"app-empty", "user-empty"}, scanSession)
	checkError(t, err, nil)
	if total != 0 || len(empty) != 0 {
		t.Fatalf("empty listPage = (%d, %d), want (0, 0)", len(empty), total)
	}

	// 2. 非空表查询时，listPage 不得原地覆写调用方带冗余容量的 args 底层数组。
	_, err = s.CreatePersistentSession(ctx, SessionRecord{
		SessionID: "sess-slice-1", AppID: "app-slice", UserID: "user-slice", AgentID: "agent-1",
	}, store.SessionHeader{})
	checkError(t, err, nil)

	backing := []any{"app-slice", "user-slice", "sentinel-1", "sentinel-2"}
	callerArgs := backing[:2]
	items, total, err := listPage(ctx, s.DB(), 1, 10, sessionColumns, "platform_sessions WHERE "+ownerMatch,
		"updated_at DESC, session_id DESC", callerArgs, scanSession)
	checkError(t, err, nil)
	if total != 1 || len(items) != 1 {
		t.Fatalf("listPage = (%d, %d), want (1, 1)", len(items), total)
	}
	if backing[2] != "sentinel-1" || backing[3] != "sentinel-2" {
		t.Fatalf("listPage mutated caller slice backing array: %v", backing)
	}
}

func TestParseMySQLPlatformDSNDefaultTimeout(t *testing.T) {
	cfg, err := parseMySQLPlatformDSN("user:pass@tcp(127.0.0.1:3306)/magent")
	checkError(t, err, nil)
	if cfg.Timeout != defaultMySQLDialTimeout {
		t.Fatalf("default Timeout = %v, want %v", cfg.Timeout, defaultMySQLDialTimeout)
	}
	if !cfg.ParseTime || !cfg.ClientFoundRows || cfg.Loc != time.UTC {
		t.Fatalf("unexpected forced flags: ParseTime=%v ClientFoundRows=%v Loc=%v", cfg.ParseTime, cfg.ClientFoundRows, cfg.Loc)
	}

	custom, err := parseMySQLPlatformDSN("user:pass@tcp(127.0.0.1:3306)/magent?timeout=3s")
	checkError(t, err, nil)
	if custom.Timeout != 3*time.Second {
		t.Fatalf("explicit Timeout = %v, want 3s", custom.Timeout)
	}
}
