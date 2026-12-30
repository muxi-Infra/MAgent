package storage

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"
)

const (
	sandboxAppColumns = "app_id, sandbox_app_id, app_key_enc, updated_at"
	accountColumns    = "account_id, app_id, user_id, updated_at"
	ownerMatch        = appMatch + " AND user_id = ?"
)

type sandboxLock struct {
	held chan struct{}
	refs int // 持锁者和等待者，均由 sandboxMu 保护
}

func acquireSandboxLock[K comparable](ctx context.Context, mu *sync.Mutex, locks map[K]*sandboxLock, key K) (func(), error) {
	mu.Lock()
	lock := locks[key]
	if lock == nil {
		lock = &sandboxLock{held: make(chan struct{}, 1)}
		locks[key] = lock
	}
	lock.refs++
	mu.Unlock()

	unref := func() {
		mu.Lock()
		lock.refs--
		if lock.refs == 0 {
			delete(locks, key)
		}
		mu.Unlock()
	}
	select {
	case <-ctx.Done():
		unref()
		return nil, ctx.Err()
	case lock.held <- struct{}{}:
		return func() {
			<-lock.held
			unref()
		}, nil
	}
}

func (s *MySQLPlatformStore) lockSandbox(ctx context.Context, key [2]string) (func(), error) {
	return acquireSandboxLock(ctx, &s.sandboxMu, s.sandboxLocks, key)
}

func (s *MySQLPlatformStore) lockSandboxApp(ctx context.Context, appID string) (func(), error) {
	return acquireSandboxLock(ctx, &s.sandboxMu, s.sandboxAppLocks, appID)
}

func (s *MySQLPlatformStore) scanSandboxApp(row scanner) (SandboxApp, error) {
	var app SandboxApp
	var encrypted string
	if err := row.Scan(&app.AppID, &app.SandboxAppID, &encrypted, &app.UpdatedAt); err != nil {
		return SandboxApp{}, dbError(err)
	}
	key, err := s.cipher.DecryptStringWithAAD(aadSandboxAppKey(app.AppID, app.SandboxAppID), encrypted)
	if err != nil {
		return SandboxApp{}, err
	}
	app.AppKey = key
	return app, nil
}

// GetOrCreateSandboxApp 按业务 appID 获取或首次注册并加密持久化 ShellBerth 应用凭据。
func (s *MySQLPlatformStore) GetOrCreateSandboxApp(ctx context.Context, appID string,
	initFn func(context.Context) (SandboxApp, error)) (SandboxApp, error) {
	if !validSafeIDs(64, appID) {
		return SandboxApp{}, ErrInvalidInput
	}
	lookup := func() (SandboxApp, error) {
		return s.scanSandboxApp(s.db.QueryRowContext(ctx, "SELECT "+sandboxAppColumns+
			" FROM platform_sandbox_apps WHERE "+appMatch, appID))
	}
	app, err := lookup()
	if !errors.Is(err, ErrNotFound) {
		return app, err
	}
	unlock, err := s.lockSandboxApp(ctx, appID)
	if err != nil {
		return SandboxApp{}, err
	}
	defer unlock()
	// 等待期间同一 Store 的前一个请求可能已完成应用注册。
	app, err = lookup()
	if !errors.Is(err, ErrNotFound) {
		return app, err
	}
	if initFn == nil {
		return SandboxApp{}, ErrInvalidInput
	}
	app, err = initFn(ctx)
	if err != nil {
		return SandboxApp{}, err
	}
	if !validSafeIDs(64, app.SandboxAppID) || strings.TrimSpace(app.AppKey) == "" {
		return SandboxApp{}, ErrInvalidInput
	}
	app.AppID = appID
	app.UpdatedAt = platformTime(app.UpdatedAt)
	encrypted, err := s.cipher.EncryptStringWithAAD(aadSandboxAppKey(appID, app.SandboxAppID), app.AppKey)
	if err != nil {
		return SandboxApp{}, err
	}
	_, err = s.db.ExecContext(ctx, "INSERT INTO platform_sandbox_apps ("+sandboxAppColumns+") VALUES (?, ?, ?, ?)",
		appID, app.SandboxAppID, encrypted, app.UpdatedAt)
	if errors.Is(dbError(err), ErrAlreadyExists) {
		// 只按业务归属重读并发胜者，禁止按冲突的 sandbox_app_id 读取其他业务线的凭据。
		winner, lookupErr := lookup()
		if errors.Is(lookupErr, ErrNotFound) {
			return SandboxApp{}, ErrAlreadyExists
		}
		return winner, lookupErr
	}
	if err != nil {
		return SandboxApp{}, err
	}
	return app, nil
}

func (s *MySQLPlatformStore) scanAccount(row scanner) (SandboxAccount, error) {
	var account SandboxAccount
	if err := row.Scan(&account.AccountID, &account.AppID, &account.UserID, &account.UpdatedAt); err != nil {
		return SandboxAccount{}, dbError(err)
	}
	return account, nil
}

func (s *MySQLPlatformStore) GetOrCreateSandboxAccount(ctx context.Context, appID, userID string,
	initFn func(context.Context) (SandboxAccount, error)) (SandboxAccount, error) {
	if !validSafeIDs(64, appID) || !validSafeIDs(128, userID) {
		return SandboxAccount{}, ErrInvalidInput
	}
	lookup := func() (SandboxAccount, error) {
		return s.scanAccount(s.db.QueryRowContext(ctx, "SELECT "+accountColumns+
			" FROM platform_sandbox_accounts WHERE "+ownerMatch, appID, userID))
	}
	account, err := lookup()
	if !errors.Is(err, ErrNotFound) {
		return account, err
	}
	unlock, err := s.lockSandbox(ctx, [2]string{appID, userID})
	if err != nil {
		return SandboxAccount{}, err
	}
	defer unlock()
	// 等待期间同一 Store 的前一个请求可能已完成开户。
	account, err = lookup()
	if !errors.Is(err, ErrNotFound) {
		return account, err
	}
	if initFn == nil {
		return SandboxAccount{}, ErrInvalidInput
	}
	// 远程开户不占用事务，归属由入参决定。
	account, err = initFn(ctx)
	if err != nil {
		return SandboxAccount{}, err
	}
	if !validSafeIDs(128, account.AccountID) {
		return SandboxAccount{}, ErrInvalidInput
	}
	account.AppID, account.UserID = appID, userID
	account.UpdatedAt = platformTime(account.UpdatedAt)
	_, err = s.db.ExecContext(ctx, "INSERT INTO platform_sandbox_accounts ("+accountColumns+") VALUES (?, ?, ?, ?)",
		account.AccountID, appID, userID, account.UpdatedAt)
	if errors.Is(dbError(err), ErrAlreadyExists) {
		// 只按归属重读并发胜者，禁止按冲突的 account_id 读取其他租户记录。
		winner, lookupErr := lookup()
		if errors.Is(lookupErr, ErrNotFound) {
			return SandboxAccount{}, ErrAlreadyExists
		}
		return winner, lookupErr
	}
	if err != nil {
		return SandboxAccount{}, err
	}
	return account, nil
}

func (s *MySQLPlatformStore) TouchSandboxAccount(ctx context.Context, accountID string, at time.Time) error {
	if !validSafeIDs(128, accountID) {
		return ErrInvalidInput
	}
	result, err := s.db.ExecContext(ctx, `UPDATE platform_sandbox_accounts SET updated_at = ?
        WHERE account_id = ?`, platformTime(at), accountID)
	return s.checkUpdated(ctx, result, err, "SELECT account_id FROM platform_sandbox_accounts WHERE account_id = ?", accountID)
}

func (s *MySQLPlatformStore) ListStaleSandboxAccounts(ctx context.Context, inactiveBefore time.Time) ([]SandboxAccount, error) {
	if inactiveBefore.IsZero() {
		return nil, ErrInvalidInput
	}
	rows, err := s.db.QueryContext(ctx, "SELECT "+accountColumns+` FROM platform_sandbox_accounts
        WHERE updated_at < ? ORDER BY updated_at ASC, account_id ASC`, inactiveBefore.UTC())
	if err != nil {
		return nil, err
	}
	return collectRows(rows, s.scanAccount)
}

func (s *MySQLPlatformStore) DeleteSandboxAccount(ctx context.Context, accountID string) error {
	if !validSafeIDs(128, accountID) {
		return ErrInvalidInput
	}
	n, err := affectedRows(s.db.ExecContext(ctx, "DELETE FROM platform_sandbox_accounts WHERE account_id = ?", accountID))
	if err == nil && n == 0 {
		return ErrNotFound
	}
	return err
}
