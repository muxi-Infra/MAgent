package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	mysqldriver "github.com/go-sql-driver/mysql"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

var testEntitySeq atomic.Int64

func uniqueID(prefix string) string {
	return fmt.Sprintf("%s_%d_%d", prefix, time.Now().UnixNano(), testEntitySeq.Add(1))
}

func TestAppViewSerializesAllowedModelsWithoutShadowing(t *testing.T) {
	app := App{
		AppID: "app-view-1",
		Name:  "Demo",
		ProviderConfigs: map[string]ProviderCredential{
			"openai": {APIKey: "sk-secret", BaseURL: "https://api.deepseek.com/v1"},
		},
		MCPConfigs: map[string]MCPCredential{
			"order_api": {
				BearerToken: "mcp-secret",
				Headers:     map[string]string{"X-Z": "1", "X-A": "2"},
			},
		},
		AppPolicy: AppPolicy{
			AllowedModels:         []string{"openai/deepseek-chat"},
			AllowedNacosGroups:    []string{"app-view-1"},
			MaxQPS:                50,
			MaxConcurrentRuns:     100,
			MaxUserConcurrentRuns: 3,
			DailyTokenLimit:       1000000,
		},
		Status:    AppStatusActive,
		UpdatedAt: time.Now().UTC().Truncate(time.Millisecond),
	}

	view := app.View()
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("json.Marshal(AppView) 失败: %v", err)
	}
	if strings.Contains(string(raw), "sk-secret") || strings.Contains(string(raw), "mcp-secret") {
		t.Fatalf("AppView JSON 泄露了明文凭据: %s", raw)
	}

	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal 失败: %v", err)
	}
	models, ok := decoded["allowed_models"].([]any)
	if !ok || len(models) != 1 || models[0] != "openai/deepseek-chat" {
		t.Fatalf("allowed_models 未正确序列化（可能存在字段遮蔽）: %s", raw)
	}
	mcpView := view.MCPConfigs["order_api"]
	if !mcpView.HasBearerToken || len(mcpView.HeaderKeys) != 2 || mcpView.HeaderKeys[0] != "X-A" || mcpView.HeaderKeys[1] != "X-Z" {
		t.Fatalf("MCPCredentialView 脱敏或排序异常: %+v", mcpView)
	}
}

func TestNormalizeMySQLDSNAndGuards(t *testing.T) {
	if _, err := NormalizeMySQLDSN(""); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("空 DSN 应返回 ErrInvalidInput, got=%v", err)
	}
	if _, err := NormalizeMySQLDSN("user:SECRET_PWD@tcp(127.0.0.1:3306)"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("缺库名 DSN 应返回 ErrInvalidInput, got=%v", err)
	} else if strings.Contains(err.Error(), "SECRET_PWD") {
		t.Fatalf("DSN 错误回显了密码: %v", err)
	}
	if _, err := NormalizeMySQLDSN("user:SECRET_PWD@tcp(127.0.0.1:3306)/"); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("空库名 DSN 应返回 ErrInvalidInput, got=%v", err)
	} else if strings.Contains(err.Error(), "SECRET_PWD") {
		t.Fatalf("空库名 DSN 错误回显了密码: %v", err)
	}

	norm, err := NormalizeMySQLDSN("root:pass@tcp(127.0.0.1:3306)/magent")
	if err != nil {
		t.Fatalf("NormalizeMySQLDSN 失败: %v", err)
	}
	parsed, err := mysqldriver.ParseDSN(norm)
	if err != nil {
		t.Fatalf("ParseDSN(norm) 失败: %v", err)
	}
	if !parsed.ParseTime || parsed.Loc != time.UTC {
		t.Fatalf("DSN 未自动补齐 parseTime=true&loc=UTC: parseTime=%v loc=%v", parsed.ParseTime, parsed.Loc)
	}

	ring, err := NewKeyRing("v1", map[string][]byte{"v1": testKeyBytes(0x11)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := NewMySQLStore(nil, ring); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("NewMySQLStore(nil, ring) = %v, want ErrInvalidInput", err)
	}
	if _, err := NewMySQLStore(&sql.DB{}, nil); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("NewMySQLStore(db, nil) = %v, want ErrInvalidInput", err)
	}
}

func TestEphemeralFactoryIsStatelessAndIsolated(t *testing.T) {
	ctx := context.Background()
	f := newEphemeralSessionFactory()

	st1, err := f.Create(ctx, store.SessionHeader{
		Version:   store.CurrentVersion,
		ID:        "ephem-1",
		CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("ephemeral Create #1 失败: %v", err)
	}
	if err := st1.Append(ctx, &store.MessageEntry{
		BaseEntry: store.BaseEntry{ID: "m1", Timestamp: time.Now().UTC()},
		Role:      "user",
		Payload:   json.RawMessage(`{"content":[{"type":"text","text":"hi"}]}`),
	}); err != nil {
		t.Fatalf("ephemeral Append 失败: %v", err)
	}
	_ = st1.Close()

	// 无状态工厂不应保留已关闭会话的引用（防内存泄漏），因此 Open 返回 ErrNoEntry，重复同 ID Create 也可独立创建。
	if _, err := f.Open(ctx, "ephem-1"); !errors.Is(err, store.ErrNoEntry) {
		t.Fatalf("ephemeral Open = %v, want store.ErrNoEntry", err)
	}
	st2, err := f.Create(ctx, store.SessionHeader{
		Version:   store.CurrentVersion,
		ID:        "ephem-1",
		CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatalf("ephemeral Create #2 失败: %v", err)
	}
	entries, err := st2.Entries(ctx, "")
	if err != nil || len(entries) != 0 {
		t.Fatalf("新 ephemeral 会话应为空, len=%d err=%v", len(entries), err)
	}
	_ = st2.Close()
}

func openTestMySQLStore(t *testing.T, ring *KeyRing) (*sql.DB, *MySQLStore) {
	t.Helper()
	dsn := strings.TrimSpace(os.Getenv("MAGENT_MYSQL_DSN"))
	if dsn == "" {
		t.Skip("set MAGENT_MYSQL_DSN to run MySQL platform storage integration tests")
	}
	norm, err := NormalizeMySQLDSN(dsn)
	if err != nil {
		t.Fatalf("NormalizeMySQLDSN 失败: %v", err)
	}
	db, err := sql.Open("mysql", norm)
	if err != nil {
		t.Fatalf("sql.Open 失败: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("db.PingContext 失败: %v", err)
	}
	if ring == nil {
		ring, err = NewKeyRing("v1", map[string][]byte{"v1": testKeyBytes(0x77)})
		if err != nil {
			t.Fatal(err)
		}
	}
	st, err := NewMySQLStore(db, ring)
	if err != nil {
		t.Fatalf("NewMySQLStore 失败: %v", err)
	}
	if err := st.EnsureSchema(ctx); err != nil {
		t.Fatalf("EnsureSchema 失败: %v", err)
	}
	// 第二次调用验证幂等性。
	if err := st.EnsureSchema(ctx); err != nil {
		t.Fatalf("second EnsureSchema 失败: %v", err)
	}
	return db, st
}

func TestMySQLPlatformStoreIntegration(t *testing.T) {
	k1 := testKeyBytes(0x11)
	k2 := testKeyBytes(0x22)
	ringV1, err := NewKeyRing("v1", map[string][]byte{"v1": k1})
	if err != nil {
		t.Fatal(err)
	}
	db, st := openTestMySQLStore(t, ringV1)
	ctx := context.Background()

	appID := uniqueID("app")
	appEmptySecretsID := uniqueID("app_empty")
	tokenHash1 := uniqueID("tok1")
	tokenHash2 := uniqueID("tok2")
	tokenHashEmpty := uniqueID("tok_empty")
	userA := uniqueID("userA")
	userB := uniqueID("userB")
	sessID := uniqueID("sess")
	run1ID := uniqueID("run1")
	run2ID := uniqueID("run2")
	sbAccountID := uniqueID("sb")
	statDate := "2099-12-31"

	// 顺带验证 OpenMySQL 独立连接池创建与 Close 路径。
	openedStore, err := OpenMySQL(ctx, os.Getenv("MAGENT_MYSQL_DSN"), ringV1)
	if err != nil {
		t.Fatalf("OpenMySQL 失败: %v", err)
	}
	if err := openedStore.Ping(ctx); err != nil {
		t.Fatalf("OpenMySQL Ping 失败: %v", err)
	}
	if err := openedStore.Close(); err != nil {
		t.Fatalf("OpenMySQL Close 失败: %v", err)
	}

	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = db.ExecContext(cctx, `DELETE FROM platform_approval_logs WHERE app_id = ?`, appID)
		_, _ = db.ExecContext(cctx, `DELETE FROM platform_usage_logs WHERE app_id = ?`, appID)
		_, _ = db.ExecContext(cctx, `DELETE FROM platform_daily_usage WHERE app_id = ?`, appID)
		_, _ = db.ExecContext(cctx, `DELETE FROM platform_runs WHERE app_id = ?`, appID)
		_, _ = db.ExecContext(cctx, `DELETE FROM platform_sessions WHERE app_id = ?`, appID)
		_, _ = db.ExecContext(cctx, `DELETE FROM entries WHERE session_id = ?`, sessID)
		_, _ = db.ExecContext(cctx, `DELETE FROM sessions WHERE id = ?`, sessID)
		_, _ = db.ExecContext(cctx, `DELETE FROM platform_sandbox_accounts WHERE app_id = ?`, appID)
		_, _ = db.ExecContext(cctx, `DELETE FROM platform_app_snapshots WHERE app_id = ?`, appID)
		_, _ = db.ExecContext(cctx, `DELETE FROM platform_app_configs WHERE app_id = ?`, appID)
		_, _ = db.ExecContext(cctx, `DELETE FROM platform_apps WHERE app_id IN (?, ?)`, appID, appEmptySecretsID)
	})

	now := time.Now().UTC().Truncate(time.Millisecond)

	// 1. platform_apps CRUD + 落库密文验证 + v1 -> v2 平滑轮换。
	view, err := st.CreateApp(ctx, App{
		AppID:     appID,
		Name:      "售后客服",
		TokenHash: tokenHash1,
		ProviderConfigs: map[string]ProviderCredential{
			"openai": {APIKey: "sk-plain-secret-001", BaseURL: "https://api.deepseek.com/v1"},
		},
		MCPConfigs: map[string]MCPCredential{
			"order_api": {BearerToken: "mcp-plain-secret-001", Headers: map[string]string{"X-Caller": "magent"}},
		},
		AppPolicy: AppPolicy{
			AllowedModels:         []string{"openai/deepseek-chat"},
			AllowedNacosGroups:    []string{appID},
			MaxQPS:                50,
			MaxConcurrentRuns:     100,
			MaxUserConcurrentRuns: 3,
			DailyTokenLimit:       100000,
		},
		Status:    AppStatusActive,
		CreatedAt: now,
		UpdatedAt: now,
	})
	if err != nil {
		t.Fatalf("CreateApp 失败: %v", err)
	}
	if !view.ProviderConfigs["openai"].HasAPIKey || !view.MCPConfigs["order_api"].HasBearerToken {
		t.Fatalf("CreateApp 脱敏视图异常: %+v", view)
	}

	// 验证落库为带 v1: 前缀的密文，绝无明文。
	var rawProvEnc, rawMCPEnc string
	if err := db.QueryRowContext(ctx, `SELECT provider_configs, mcp_configs FROM platform_apps WHERE app_id = ?`, appID).Scan(&rawProvEnc, &rawMCPEnc); err != nil {
		t.Fatalf("查询原始密文列失败: %v", err)
	}
	if !strings.HasPrefix(rawProvEnc, "v1:") || strings.Contains(rawProvEnc, "sk-plain-secret-001") {
		t.Fatalf("provider_configs 未按 v1: 加密落库: %q", rawProvEnc)
	}
	if !strings.HasPrefix(rawMCPEnc, "v1:") || strings.Contains(rawMCPEnc, "mcp-plain-secret-001") {
		t.Fatalf("mcp_configs 未按 v1: 加密落库: %q", rawMCPEnc)
	}

	gotApp, err := st.GetAppByTokenHash(ctx, tokenHash1)
	if err != nil || gotApp.ProviderConfigs["openai"].APIKey != "sk-plain-secret-001" {
		t.Fatalf("GetAppByTokenHash 解密异常: app=%+v err=%v", gotApp, err)
	}
	if byID, err := st.GetApp(ctx, appID); err != nil || byID.MCPConfigs["order_api"].BearerToken != "mcp-plain-secret-001" {
		t.Fatalf("GetApp 解密异常: app=%+v err=%v", byID, err)
	}
	// 空/nil ProviderConfigs 与 MCPConfigs 仍应以 v1: 密文形式落库。
	if _, err := st.CreateApp(ctx, App{
		AppID:     appEmptySecretsID,
		Name:      "空凭据业务",
		TokenHash: tokenHashEmpty,
		CreatedAt: now,
		UpdatedAt: now,
	}); err != nil {
		t.Fatalf("CreateApp(empty secrets) 失败: %v", err)
	}
	var emptyProvEnc, emptyMCPEnc string
	if err := db.QueryRowContext(ctx, `SELECT provider_configs, mcp_configs FROM platform_apps WHERE app_id = ?`, appEmptySecretsID).Scan(&emptyProvEnc, &emptyMCPEnc); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(emptyProvEnc, "v1:") || !strings.HasPrefix(emptyMCPEnc, "v1:") {
		t.Fatalf("空凭据映射未按 v1: 密文落库: prov=%q mcp=%q", emptyProvEnc, emptyMCPEnc)
	}
	activeStatus := AppStatusActive
	appViews, appTotal, err := st.ListApps(ctx, AppFilter{Status: &activeStatus, Page: 1, PageSize: 50})
	if err != nil || appTotal < 2 || len(appViews) < 2 {
		t.Fatalf("ListApps 失败: total=%d len=%d err=%v", appTotal, len(appViews), err)
	}
	activeApps, err := st.ListActiveApps(ctx)
	if err != nil {
		t.Fatalf("ListActiveApps 失败: %v", err)
	}
	foundActive := false
	for _, a := range activeApps {
		if a.AppID == appID && a.MCPConfigs["order_api"].BearerToken == "mcp-plain-secret-001" {
			foundActive = true
		}
	}
	if !foundActive {
		t.Fatalf("ListActiveApps 未包含新创建业务线 %s", appID)
	}

	// 切换至 v2 密钥环：能读 v1 密文，PatchApp 写回后密文升级为 v2:。
	ringV2, err := NewKeyRing("v2", map[string][]byte{"v1": k1, "v2": k2})
	if err != nil {
		t.Fatal(err)
	}
	stV2, err := NewMySQLStore(db, ringV2)
	if err != nil {
		t.Fatal(err)
	}
	newLimit := int64(200000)
	patched, err := stV2.PatchApp(ctx, appID, AppPatch{DailyTokenLimit: &newLimit, UpdatedAt: now.Add(time.Second)})
	if err != nil || patched.DailyTokenLimit != 200000 {
		t.Fatalf("PatchApp(v2) 失败: view=%+v err=%v", patched, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT provider_configs FROM platform_apps WHERE app_id = ?`, appID).Scan(&rawProvEnc); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(rawProvEnc, "v2:") {
		t.Fatalf("PatchApp 后密文未升级为 v2:, got=%q", rawProvEnc)
	}
	if err := stV2.RotateAppToken(ctx, appID, tokenHash2, now.Add(2*time.Second)); err != nil {
		t.Fatalf("RotateAppToken 失败: %v", err)
	}
	if _, err := stV2.GetAppByTokenHash(ctx, tokenHash1); !errors.Is(err, ErrNotFound) {
		t.Fatalf("旧 tokenHash 应失效返回 ErrNotFound, got=%v", err)
	}

	// 2. platform_app_configs & platform_app_snapshots。
	yamlBody := "profiles:\n  default:\n    provider: openai\n    model: deepseek-chat\n"
	cfgSum, err := stV2.CreateConfig(ctx, AppConfig{
		AppID:      appID,
		Name:       "v1",
		ConfigMode: ConfigModeInline,
		ConfigYAML: &yamlBody,
		CreatedAt:  now,
	})
	if err != nil || cfgSum.ID <= 0 {
		t.Fatalf("CreateConfig 失败: sum=%+v err=%v", cfgSum, err)
	}
	if err := stV2.SetActiveConfig(ctx, appID, cfgSum.ID); err != nil {
		t.Fatalf("SetActiveConfig 失败: %v", err)
	}
	gotCfg, err := stV2.GetConfig(ctx, appID, cfgSum.ID)
	if err != nil || gotCfg.ConfigYAML == nil || *gotCfg.ConfigYAML != yamlBody {
		t.Fatalf("GetConfig 失败: cfg=%+v err=%v", gotCfg, err)
	}
	cfgList, cfgTotal, err := stV2.ListConfigs(ctx, appID, 1, 20)
	if err != nil || cfgTotal != 1 || len(cfgList) != 1 || cfgList[0].ID != cfgSum.ID {
		t.Fatalf("ListConfigs 失败: total=%d items=%+v err=%v", cfgTotal, cfgList, err)
	}
	if err := stV2.SetActiveConfig(ctx, appID, 999999999); !errors.Is(err, ErrNotFound) {
		t.Fatalf("不存在的 configID 应返回 ErrNotFound, got=%v", err)
	}
	if err := stV2.UpsertSnapshot(ctx, AppSnapshot{
		AppID:         appID,
		ConfigID:      cfgSum.ID,
		ResolvedYAML:  yamlBody,
		SkillManifest: `{"skills":[]}`,
		UpdatedAt:     now,
	}); err != nil {
		t.Fatalf("UpsertSnapshot 失败: %v", err)
	}
	updatedYAML := yamlBody + "# updated\n"
	if err := stV2.UpsertSnapshot(ctx, AppSnapshot{
		AppID:         appID,
		ConfigID:      cfgSum.ID,
		ResolvedYAML:  updatedYAML,
		SkillManifest: `{"skills":["s1"]}`,
		UpdatedAt:     now.Add(time.Second),
	}); err != nil {
		t.Fatalf("UpsertSnapshot(overwrite) 失败: %v", err)
	}
	snap, err := stV2.GetSnapshot(ctx, appID)
	if err != nil || snap.ConfigID != cfgSum.ID || snap.ResolvedYAML != updatedYAML {
		t.Fatalf("GetSnapshot 失败: snap=%+v err=%v", snap, err)
	}

	// 3. platform_sandbox_accounts 并发首次创建冲突回读。
	var wg sync.WaitGroup
	results := make(chan SandboxAccount, 4)
	errs := make(chan error, 4)
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			acc, err := stV2.GetOrCreateSandboxAccount(ctx, appID, userA, func(context.Context) (SandboxAccount, error) {
				return SandboxAccount{
					AccountID: fmt.Sprintf("%s_%d", sbAccountID, idx),
					APIKey:    fmt.Sprintf("sb-key-%d", idx),
					UpdatedAt: now,
				}, nil
			})
			if err != nil {
				errs <- err
				return
			}
			results <- acc
		}(i)
	}
	wg.Wait()
	close(results)
	close(errs)
	for err := range errs {
		t.Fatalf("并发 GetOrCreateSandboxAccount 失败: %v", err)
	}
	var winnerID string
	for acc := range results {
		if winnerID == "" {
			winnerID = acc.AccountID
		} else if acc.AccountID != winnerID {
			t.Fatalf("并发创建返回不一致 account_id: %q vs %q", acc.AccountID, winnerID)
		}
	}
	if err := stV2.TouchSandboxAccount(ctx, winnerID, now.Add(time.Minute)); err != nil {
		t.Fatalf("TouchSandboxAccount 失败: %v", err)
	}
	// 直查 api_key_enc 验证沙箱密钥已使用 v2: 加密落库且不含明文。
	var rawSBKeyEnc string
	if err := db.QueryRowContext(ctx, `SELECT api_key_enc FROM platform_sandbox_accounts WHERE account_id = ?`, winnerID).Scan(&rawSBKeyEnc); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(rawSBKeyEnc, "v2:") || strings.Contains(rawSBKeyEnc, "sb-key-") {
		t.Fatalf("platform_sandbox_accounts.api_key_enc 未按 v2: 加密落库: %q", rawSBKeyEnc)
	}
	// 另一用户若撞上同一 account_id 主键冲突，必须返回 ErrAlreadyExists 而非 ErrNotFound。
	if _, err := stV2.GetOrCreateSandboxAccount(ctx, appID, userB, func(context.Context) (SandboxAccount, error) {
		return SandboxAccount{AccountID: winnerID, APIKey: "other-key", UpdatedAt: now}, nil
	}); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("跨用户撞 account_id 主键应返回 ErrAlreadyExists, got=%v", err)
	}
	if _, err := stV2.ListStaleSandboxAccounts(ctx, time.Time{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("零值 inactiveBefore 应返回 ErrInvalidInput, got=%v", err)
	}
	stale, err := stV2.ListStaleSandboxAccounts(ctx, now.Add(2*time.Minute))
	if err != nil || len(stale) == 0 {
		t.Fatalf("ListStaleSandboxAccounts 失败: len=%d err=%v", len(stale), err)
	}
	if err := stV2.DeleteSandboxAccount(ctx, winnerID); err != nil {
		t.Fatalf("DeleteSandboxAccount 失败: %v", err)
	}

	// 4. CreatePersistentSession 同库双写 + GetSession 404/403 + 幂等 ArchiveSession。
	sessView, err := stV2.CreatePersistentSession(ctx, SessionRecord{
		SessionID: sessID,
		AppID:     appID,
		UserID:    userA,
		AgentID:   "default",
		Title:     "测试会话",
		Status:    SessionStatusActive,
		CreatedAt: now,
		UpdatedAt: now,
	}, store.SessionHeader{
		Version:   store.CurrentVersion,
		ID:        " " + sessID + " ",
		CreatedAt: now,
		Profile:   "default",
	})
	if err != nil || sessView.SessionID != sessID {
		t.Fatalf("CreatePersistentSession 失败: view=%+v err=%v", sessView, err)
	}
	// 通过 SessionStoreProvider 打开底层 SDK 会话，验证 sessions 表已同事务写入且 ID 已裁剪。
	sdkStore, err := stV2.ForRun(false).Open(ctx, sessID)
	if err != nil {
		t.Fatalf("ForRun(false).Open 失败: %v", err)
	}
	_ = sdkStore.Close()
	if err := stV2.TouchSession(ctx, sessID, now.Add(500*time.Millisecond)); err != nil {
		t.Fatalf("TouchSession 失败: %v", err)
	}
	sessList, sessTotal, err := stV2.ListSessions(ctx, appID, userA, SessionStatusActive, 1, 20)
	if err != nil || sessTotal != 1 || len(sessList) != 1 || sessList[0].SessionID != sessID {
		t.Fatalf("ListSessions 失败: total=%d items=%+v err=%v", sessTotal, sessList, err)
	}

	if _, err := stV2.GetSession(ctx, appID, userB, sessID); !errors.Is(err, ErrForbidden) {
		t.Fatalf("跨用户 GetSession 应返回 ErrForbidden, got=%v", err)
	}
	if _, err := stV2.GetSession(ctx, appID, userA, "non-existent"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("不存在会话 GetSession 应返回 ErrNotFound, got=%v", err)
	}
	arch1, err := stV2.ArchiveSession(ctx, appID, userA, sessID, now.Add(time.Second))
	if err != nil || arch1.Status != SessionStatusArchived {
		t.Fatalf("ArchiveSession #1 失败: view=%+v err=%v", arch1, err)
	}
	arch2, err := stV2.ArchiveSession(ctx, appID, userA, sessID, now.Add(2*time.Second))
	if err != nil || arch2.Status != SessionStatusArchived {
		t.Fatalf("ArchiveSession 幂等重试失败: view=%+v err=%v", arch2, err)
	}

	// 5. platform_runs + 启动僵尸 Run 收敛。
	if err := stV2.CreateRun(ctx, RunRecord{
		RunID:      run1ID,
		AppID:      appID,
		UserID:     userA,
		SessionID:  sessID,
		AgentID:    "default",
		InstanceID: "pod-old",
		Status:     RunStatusRunning,
		StartedAt:  now,
	}); err != nil {
		t.Fatalf("CreateRun #1 失败: %v", err)
	}
	if err := stV2.CreateRun(ctx, RunRecord{
		RunID:      run2ID,
		AppID:      appID,
		UserID:     userA,
		SessionID:  sessID,
		AgentID:    "default",
		InstanceID: "pod-other",
		Status:     RunStatusRunning,
		StartedAt:  now,
	}); err != nil {
		t.Fatalf("CreateRun #2 失败: %v", err)
	}
	if err := stV2.FinishRun(ctx, run1ID, RunFinish{Status: RunStatusRunning}); !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("FinishRun 传入非终态 running 应返回 ErrInvalidInput, got=%v", err)
	}
	if err := stV2.FinishRun(ctx, run1ID, RunFinish{
		Status:     RunStatusSettled,
		StopReason: "end_turn",
		TokenUsage: TokenUsage{InputTokens: 100, OutputTokens: 50},
		SettledAt:  now.Add(time.Second),
	}); err != nil {
		t.Fatalf("FinishRun 失败: %v", err)
	}
	converged, err := stV2.ConvergeStaleRuns(ctx, "server restarted", now.Add(2*time.Second))
	if err != nil || converged < 1 {
		t.Fatalf("ConvergeStaleRuns 失败: count=%d err=%v", converged, err)
	}
	var run2Status, run2Stop, run2Err string
	var run2Settled sql.NullTime
	if err := db.QueryRowContext(ctx, `SELECT status, stop_reason, error_message, settled_at FROM platform_runs WHERE run_id = ?`, run2ID).Scan(&run2Status, &run2Stop, &run2Err, &run2Settled); err != nil {
		t.Fatal(err)
	}
	if run2Status != string(RunStatusError) || run2Stop != "error" || run2Err != "server restarted" || !run2Settled.Valid {
		t.Fatalf("僵尸 Run 收敛结果异常: status=%q stop=%q err=%q settled=%v", run2Status, run2Stop, run2Err, run2Settled)
	}

	// 6. platform_daily_usage 并发原子累加 + usage_logs + approval_logs。
	var usageWG sync.WaitGroup
	usageErrs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		usageWG.Add(1)
		go func() {
			defer usageWG.Done()
			if _, err := stV2.AddDailyUsage(ctx, appID, statDate, 125, now); err != nil {
				usageErrs <- err
			}
		}()
	}
	usageWG.Wait()
	close(usageErrs)
	for err := range usageErrs {
		t.Fatalf("并发 AddDailyUsage 失败: %v", err)
	}
	totalUsed, err := stV2.GetDailyUsage(ctx, appID, statDate)
	if err != nil || totalUsed != 1000 {
		t.Fatalf("并发累加结果 = %d, want 1000 (err=%v)", totalUsed, err)
	}

	if err := stV2.AppendUsageLog(ctx, UsageLog{
		RunID:      run1ID,
		AppID:      appID,
		UserID:     userA,
		SessionID:  sessID,
		AgentID:    "default",
		UsageType:  UsageTypeInference,
		Provider:   "openai",
		Model:      "deepseek-chat",
		TokenUsage: TokenUsage{InputTokens: 100, OutputTokens: 50},
		DurationMS: 320,
		Status:     "ok",
		TraceID:    "tr_1",
		CreatedAt:  now,
	}); err != nil {
		t.Fatalf("AppendUsageLog 失败: %v", err)
	}
	if err := stV2.AppendApprovalLog(ctx, ApprovalLog{
		RunID:      run1ID,
		AppID:      appID,
		UserID:     userA,
		SessionID:  sessID,
		ToolCallID: "call_1",
		ToolName:   "order_api__refund",
		Arguments:  `{"order_id":"123"}`,
		Decision:   ApprovalDecisionApproved,
		Reason:     "confirmed",
		CreatedAt:  now,
		DecidedAt:  now.Add(time.Second),
	}); err != nil {
		t.Fatalf("AppendApprovalLog 失败: %v", err)
	}
}
