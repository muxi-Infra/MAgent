package sandbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/sandbox/sandboxtest"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

var fakeSBUserRegexp = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)

func TestShellBerthEnsureAppAutoCreateOverrideAnd409FailFast(t *testing.T) {
	gw := sandboxtest.NewGateway(t, "admin-secret")
	store := sandboxtest.NewAccountStore()
	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  gw.Server.URL,
		AdminKey: "admin-secret",
	}, store, gw.Server.Client(), WithAppOverrides(map[string]AppOverride{
		"preset-app": {SandboxAppID: "sb-preset", SandboxAppKey: "preset-key"},
	}))
	if err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	// 1. 首次自动注册并缓存至 AccountStore，再次调用不重复 POST /v1/apps。
	app1, err := p.EnsureApp(ctx, "mall")
	if err != nil {
		t.Fatalf("EnsureApp(mall) failed: %v", err)
	}
	if app1.SandboxAppID != "mall" || app1.AppKey == "" {
		t.Fatalf("unexpected app1: %+v", app1)
	}
	app1Again, err := p.EnsureApp(ctx, "mall")
	if err != nil || app1Again.AppKey != app1.AppKey {
		t.Fatalf("EnsureApp reuse mismatch: %+v, err=%v", app1Again, err)
	}
	if gw.CreateAppHits.Load() != 1 {
		t.Fatalf("POST /v1/apps hits = %d, want 1", gw.CreateAppHits.Load())
	}

	// 2. 配置了 sandboxAppKey 时优先使用覆盖值，不调用 POST /v1/apps。
	preset, err := p.EnsureApp(ctx, "preset-app")
	if err != nil || preset.SandboxAppID != "sb-preset" || preset.AppKey != "preset-key" {
		t.Fatalf("EnsureApp(preset-app) = %+v, err=%v", preset, err)
	}
	if gw.CreateAppHits.Load() != 1 {
		t.Fatalf("override should not hit POST /v1/apps, got %d", gw.CreateAppHits.Load())
	}

	// 3. 模拟 DB 丢失但 ShellBerth 已有应用（409 app_exists）-> fail-fast 且绝不调 rotate-key。
	store2 := sandboxtest.NewAccountStore()
	p2, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  gw.Server.URL,
		AdminKey: "admin-secret",
	}, store2, gw.Server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p2.EnsureApp(ctx, "mall"); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected 409 fail-fast error, got %v", err)
	}
	if gw.RotateHits.Load() != 0 {
		t.Fatalf("rotate-key must never be called automatically, got %d hits", gw.RotateHits.Load())
	}

	// 4. 非法 app_id 必须在发请求前被拒绝。
	if _, err := p.EnsureApp(ctx, "BadUpperApp"); err == nil {
		t.Fatal("expected invalid app_id rejection")
	}

	// 5. 已落库的 sandbox_app_id 与配置修改后的 sandboxAppId 不一致时必须报错，不能静默忽略。
	pMismatch, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  gw.Server.URL,
		AdminKey: "admin-secret",
	}, store, gw.Server.Client(), WithAppOverrides(map[string]AppOverride{
		"mall": {SandboxAppID: "mall-v2"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pMismatch.EnsureApp(ctx, "mall"); err == nil || !strings.Contains(err.Error(), "does not match configured") {
		t.Fatalf("expected persisted sandbox_app_id mismatch error, got %v", err)
	}
}

func TestShellBerthOpenExecReadWriteCleanAndClose(t *testing.T) {
	gw := sandboxtest.NewGateway(t, "admin-secret")
	store := sandboxtest.NewAccountStore()
	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  gw.Server.URL,
		AdminKey: "admin-secret",
		Timeout:  30 * time.Second,
	}, store, gw.Server.Client())
	if err != nil {
		t.Fatal(err)
	}
	if p.SkillSandboxDir() != "/official" {
		t.Fatalf("SkillSandboxDir = %q, want /official", p.SkillSandboxDir())
	}

	ctx := t.Context()
	// 预先为两个业务准备不同内容的 /official 文件与残留脏文件（含点文件）。
	gw.WriteOfficialFile(t, "app-a", "demo/hello.txt", []byte("from-app-a"))
	gw.WriteOfficialFile(t, "app-b", "demo/hello.txt", []byte("from-app-b"))
	dirtyUser := "2022211234@ccnu.edu.cn"
	sbUser := encodeShellBerthUserID(dirtyUser)
	if !fakeSBUserRegexp.MatchString(sbUser) || len(sbUser) != 31 {
		t.Fatalf("invalid encoded user id: %q", sbUser)
	}
	dirtyDir := gw.WorkspaceDir("app-a", sbUser)
	if err := os.WriteFile(filepath.Join(dirtyDir, ".stale"), []byte("dirty"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Open 前置清场失败必须阻断并撤销令牌。
	gw.SetFailNextClean(true)
	if _, err := p.Open(ctx, runtime.WorkspaceOpenRequest{AppID: "app-a", UserID: dirtyUser}); err == nil {
		t.Fatal("expected Open to fail when pre-clean fails")
	}
	if gw.RevokeHits.Load() != 1 {
		t.Fatalf("expected token revocation on pre-clean failure, got %d", gw.RevokeHits.Load())
	}

	// 2. 正常 Open 清空残留点文件，不影响 /official。
	wsA, err := p.Open(ctx, runtime.WorkspaceOpenRequest{AppID: "app-a", UserID: dirtyUser})
	if err != nil {
		t.Fatalf("Open(app-a) failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dirtyDir, ".stale")); !os.IsNotExist(err) {
		t.Fatal("pre-clean did not remove hidden stale file")
	}

	// 3. 跨业务同名用户独立映射与隔离。
	wsB, err := p.Open(ctx, runtime.WorkspaceOpenRequest{AppID: "app-b", UserID: dirtyUser})
	if err != nil {
		t.Fatalf("Open(app-b) failed: %v", err)
	}
	defer func() { _ = wsB.Close() }()

	// 4. ReadFile 读取 /official 验证跨业务隔离，写入 /official 与路径穿越被拦截。
	gotA, err := wsA.ReadFile(ctx, "/official/demo/hello.txt")
	if err != nil || string(gotA) != "from-app-a" {
		t.Fatalf("wsA read /official = %q, err=%v", gotA, err)
	}
	gotB, err := wsB.ReadFile(ctx, "/official/demo/hello.txt")
	if err != nil || string(gotB) != "from-app-b" {
		t.Fatalf("wsB read /official = %q, err=%v", gotB, err)
	}
	if err := wsA.WriteFile(ctx, "/official/demo/hello.txt", []byte("hack")); err == nil {
		t.Fatal("write to /official must be rejected")
	}
	if _, err := wsA.ReadFile(ctx, "/workspace/../etc/passwd"); err == nil {
		t.Fatal("path traversal must be rejected")
	}

	// 5. WriteFile / ReadFile 支持二进制内容，超过 16 MiB 直接在宿主侧拦截。
	bin := []byte{0x00, 0xff, 0x10, 0x89, 'P', 'N', 'G'}
	if err := wsA.WriteFile(ctx, "bin/data.bin", bin); err != nil {
		t.Fatalf("WriteFile binary failed: %v", err)
	}
	readBin, err := wsA.ReadFile(ctx, "/workspace/bin/data.bin")
	if err != nil || !bytes.Equal(readBin, bin) {
		t.Fatalf("ReadFile binary mismatch: got %x want %x err=%v", readBin, bin, err)
	}
	if err := wsA.WriteFile(ctx, "too-big.bin", make([]byte, shellBerthMaxWriteBytes+1)); err == nil {
		t.Fatal("expected >16MiB write to be rejected")
	}

	// 6. Exec 注入 SKILLS_DIR 并收敛超时到 30s，非零退出码如实返回。
	res, err := wsA.Exec(ctx, runtime.ExecRequest{
		Command: `printf '%s' "$(cat "$SKILLS_DIR/demo/hello.txt")"`,
		Timeout: 90 * time.Second,
	})
	if err != nil || res.ExitCode != 0 || res.Stdout != "from-app-a" {
		t.Fatalf("Exec SKILLS_DIR failed: res=%+v err=%v", res, err)
	}
	if gotSecs := gw.LastBashSecs(); gotSecs != 30 {
		t.Fatalf("timeout_seconds = %d, want clamped 30", gotSecs)
	}
	failRes, err := wsA.Exec(ctx, runtime.ExecRequest{Command: "exit 7"})
	if err != nil || failRes.ExitCode != 7 {
		t.Fatalf("non-zero exit code mismatch: res=%+v err=%v", failRes, err)
	}

	// 7. Close 清空 /workspace、撤销令牌且幂等；关闭后拒绝操作。
	if err := wsA.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if err := wsA.Close(); err != nil {
		t.Fatalf("second Close should be idempotent: %v", err)
	}
	entries, err := os.ReadDir(dirtyDir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("Close did not clean workspace: entries=%d err=%v", len(entries), err)
	}
	if _, err := wsA.Exec(ctx, runtime.ExecRequest{Command: "echo hi"}); !errors.Is(err, errShellBerthWorkspaceClosed) {
		t.Fatalf("Exec after Close = %v, want errShellBerthWorkspaceClosed", err)
	}
}

func TestShellBerthTokenAutoRefresh(t *testing.T) {
	gw := sandboxtest.NewGateway(t, "admin-secret")
	store := sandboxtest.NewAccountStore()
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  gw.Server.URL,
		AdminKey: "admin-secret",
	}, store, gw.Server.Client(), WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{AppID: "mall", UserID: "u1"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Close() }()
	if gw.IssueHits.Load() != 1 {
		t.Fatalf("issueHits after Open = %d, want 1", gw.IssueHits.Load())
	}

	// 推进时钟至距离过期不足 2 分钟，触发自动续签；旧令牌延迟到 Close() 统一撤销，避免并发在途调用收到 401。
	mu.Lock()
	now = now.Add(14 * time.Minute)
	mu.Unlock()

	res, err := ws.Exec(ctx, runtime.ExecRequest{Command: "printf ok"})
	if err != nil || res.Stdout != "ok" {
		t.Fatalf("Exec after token refresh failed: %+v err=%v", res, err)
	}
	if gw.IssueHits.Load() != 2 || gw.RevokeHits.Load() != 0 {
		t.Fatalf("expected deferred revoke on refresh (issue=2, revoke=0), got issue=%d revoke=%d", gw.IssueHits.Load(), gw.RevokeHits.Load())
	}

	// Close 遇到清场失败时仍须返回错误并同时撤销新旧两枚令牌。
	gw.SetFailNextClean(true)
	if err := ws.Close(); err == nil {
		t.Fatal("expected Close to return error when clean fails")
	}
	if gw.RevokeHits.Load() != 2 {
		t.Fatalf("Close must revoke both active and retired tokens even when clean fails, got %d revokes", gw.RevokeHits.Load())
	}
	if remaining := gw.ActiveTokenCount(); remaining != 0 {
		t.Fatalf("expected 0 active tokens after Close, got %d", remaining)
	}
}

func TestShellBerthChunkedWriteOver1MiB(t *testing.T) {
	gw := sandboxtest.NewGateway(t, "admin-secret")
	store := sandboxtest.NewAccountStore()
	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  gw.Server.URL,
		AdminKey: "admin-secret",
	}, store, gw.Server.Client())
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{AppID: "mall", UserID: "u1"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Close() }()

	payload := make([]byte, 2*shellBerthMaxChunkBytes+512*1024)
	if _, err := rand.Read(payload); err != nil {
		t.Fatal(err)
	}
	if err := ws.WriteFile(ctx, "/workspace/nested/big.bin", payload); err != nil {
		t.Fatalf("chunked WriteFile failed: %v", err)
	}

	wsDir := gw.WorkspaceDir("mall", encodeShellBerthUserID("u1"))
	got, err := os.ReadFile(filepath.Join(wsDir, "nested", "big.bin"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("merged file mismatch: len(got)=%d want=%d err=%v", len(got), len(payload), err)
	}
	entries, err := os.ReadDir(wsDir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), ".magent-stage-") {
			t.Fatalf("stale stage dir left behind: %s", entry.Name())
		}
	}
}

func TestShellBerthSyncAppSkillsIncrementalAndMarkerProtected(t *testing.T) {
	gw := sandboxtest.NewGateway(t, "admin-secret")
	store := sandboxtest.NewAccountStore()
	s3 := gw.S3
	// 模拟 ShellBerth POST /v1/apps 创建的空目录标记对象及历史陈旧文件。
	s3.Objects["mall/official/"] = nil
	s3.Objects["mall/official/legacy/old.txt"] = []byte("old")

	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:     gw.Server.URL,
		AdminKey:    "admin-secret",
		OfficialDir: "/custom-skills", // 自定义容器内挂载目录，S3 键前缀仍应固定为 <app_id>/official/
	}, store, gw.Server.Client(), WithAppsS3Client(s3, ""))
	if err != nil {
		t.Fatal(err)
	}
	if p.SkillSandboxDir() != "/custom-skills" {
		t.Fatalf("SkillSandboxDir = %q, want /custom-skills", p.SkillSandboxDir())
	}

	pubDir := t.TempDir()
	privDir := t.TempDir()
	mustWrite := func(root, rel, content string) {
		t.Helper()
		full := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mustWrite(pubDir, "pdf-parse/SKILL.md", "# pdf")
	mustWrite(privDir, "order-report/SKILL.md", "# order")
	mustWrite(privDir, "order-report/scripts/gen.py", "print('ok')")

	ctx := t.Context()
	if err := p.SyncAppSkills(ctx, "mall", []string{pubDir, privDir}); err != nil {
		t.Fatalf("SyncAppSkills failed: %v", err)
	}
	// 验证上传全部先于删除，旧文件被清理，根目录标记被保留。
	if _, ok := s3.Objects["mall/official/"]; !ok {
		t.Fatal("root directory marker mall/official/ must be preserved")
	}
	if _, ok := s3.Objects["mall/official/legacy/old.txt"]; ok {
		t.Fatal("stale skill file was not deleted")
	}
	if string(s3.Objects["mall/official/pdf-parse/SKILL.md"]) != "# pdf" ||
		string(s3.Objects["mall/official/order-report/scripts/gen.py"]) != "print('ok')" {
		t.Fatalf("unexpected synced objects: %v", s3.Objects)
	}
	lastPut, firstDel := -1, len(s3.Ops)
	for i, op := range s3.Ops {
		if strings.HasPrefix(op, "put:") {
			lastPut = i
		}
		if strings.HasPrefix(op, "del:") && firstDel == len(s3.Ops) {
			firstDel = i
		}
	}
	if lastPut >= firstDel {
		t.Fatalf("expected all puts before deletes, ops=%v", s3.Ops)
	}

	// 文件内容未变化时重复同步应命中本地指纹直接跳过 S3 读写，避免非 Skill 变更反复重传。
	s3.Ops = nil
	if err := p.SyncAppSkills(ctx, "mall", []string{pubDir, privDir}); err != nil {
		t.Fatalf("second unchanged SyncAppSkills failed: %v", err)
	}
	if len(s3.Ops) != 0 {
		t.Fatalf("expected unchanged SyncAppSkills to skip S3 writes, got ops=%v", s3.Ops)
	}
	// 修改任一文件内容后应重新触发上传并更新远端对象。
	mustWrite(privDir, "order-report/scripts/gen.py", "print('v2')")
	if err := p.SyncAppSkills(ctx, "mall", []string{pubDir, privDir}); err != nil {
		t.Fatalf("SyncAppSkills after content change failed: %v", err)
	}
	if string(s3.Objects["mall/official/order-report/scripts/gen.py"]) != "print('v2')" {
		t.Fatalf("updated skill content not synced: %q", string(s3.Objects["mall/official/order-report/scripts/gen.py"]))
	}

	// 上传失败时不得提前删除任何已有文件。
	s3.FailPutKey = "mall/official/order-report/SKILL.md"
	s3.FailPutErr = errors.New("s3 write error")
	s3.DeletedKeys = nil
	if err := p.SyncAppSkills(ctx, "mall", []string{privDir}); err == nil {
		t.Fatal("expected SyncAppSkills error on put failure")
	}
	if len(s3.DeletedKeys) != 0 {
		t.Fatalf("must not delete stale keys when upload fails: %v", s3.DeletedKeys)
	}
	s3.FailPutKey = ""

	// 同步空目录清单时删掉业务文件，但根目录标记依然保留。
	if err := p.SyncAppSkills(ctx, "mall", nil); err != nil {
		t.Fatalf("SyncAppSkills(empty) failed: %v", err)
	}
	if _, ok := s3.Objects["mall/official/"]; !ok || len(s3.Objects) != 1 {
		t.Fatalf("expected only root marker left, got %v", s3.Objects)
	}
}

func TestShellBerthCleanupStaleAccountsIsNoOp(t *testing.T) {
	gw := sandboxtest.NewGateway(t, "admin-secret")
	store := sandboxtest.NewAccountStore()
	_, _ = store.GetOrCreateSandboxAccount(t.Context(), "mall", "u1", func(context.Context) (storage.SandboxAccount, error) {
		return storage.SandboxAccount{AccountID: "mall:u_1", UpdatedAt: time.Now().AddDate(0, 0, -60)}, nil
	})
	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  gw.Server.URL,
		AdminKey: "admin-secret",
	}, store, gw.Server.Client())
	if err != nil {
		t.Fatal(err)
	}
	removed, err := p.CleanupStaleAccounts(t.Context(), time.Now().AddDate(0, 0, -30))
	if err != nil || removed != 0 || len(store.Deleted) != 0 {
		t.Fatalf("CleanupStaleAccounts = (%d, %v), deleted=%v, want safe no-op", removed, err, store.Deleted)
	}
}

func TestShellBerthOpenRejectsAccountSandboxAppMismatch(t *testing.T) {
	gw := sandboxtest.NewGateway(t, "admin-secret")
	gw.PreRegisterApp("mall_v2", "key-mall-v2")

	store := sandboxtest.NewAccountStore()
	_, _ = store.GetOrCreateSandboxAccount(t.Context(), "mall", "u1", func(context.Context) (storage.SandboxAccount, error) {
		return storage.SandboxAccount{
			AccountID: "mall_v1:" + encodeShellBerthUserID("u1"),
			UpdatedAt: time.Now().UTC(),
		}, nil
	})

	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL: gw.Server.URL,
	}, store, gw.Server.Client(), WithAppOverrides(map[string]AppOverride{
		"mall": {SandboxAppID: "mall_v2", SandboxAppKey: "key-mall-v2"},
	}))
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.Open(t.Context(), runtime.WorkspaceOpenRequest{AppID: "mall", UserID: "u1"})
	if err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("expected account sandbox_app_id mismatch error, got %v", err)
	}
	if gw.IssueHits.Load() != 0 {
		t.Fatalf("should fail before calling issueToken, got %d hits", gw.IssueHits.Load())
	}
}

func TestShellBerthShortTokenTTLNoThrash(t *testing.T) {
	gw := sandboxtest.NewGateway(t, "admin-secret")
	gw.SetTokenTTLSeconds(60)

	store := sandboxtest.NewAccountStore()
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  gw.Server.URL,
		AdminKey: "admin-secret",
	}, store, gw.Server.Client(), WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{AppID: "mall", UserID: "u1"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Close() }()

	if _, err := ws.Exec(ctx, runtime.ExecRequest{Command: "printf 1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := ws.Exec(ctx, runtime.ExecRequest{Command: "printf 2"}); err != nil {
		t.Fatal(err)
	}
	if gw.IssueHits.Load() != 1 {
		t.Fatalf("short TTL (60s) should not re-issue token on every call, got issueHits=%d", gw.IssueHits.Load())
	}

	// 推进超过一半 TTL（35s）后应触发续签。
	mu.Lock()
	now = now.Add(35 * time.Second)
	mu.Unlock()
	if _, err := ws.Exec(ctx, runtime.ExecRequest{Command: "printf 3"}); err != nil {
		t.Fatal(err)
	}
	if gw.IssueHits.Load() != 2 {
		t.Fatalf("expected token refresh after half of short TTL, got issueHits=%d", gw.IssueHits.Load())
	}
}
