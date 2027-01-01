// Package sandbox 对接 ShellBerth 云端沙箱服务，直接实现 pkg/runtime.WorkspaceProvider。
//
// 接口不变量：
//   - Open 在首次打开前必须确保当前用户的 /workspace 目录已全量清场（保留只读 /official）；
//   - Workspace.Close 在释放句柄前必须全量清空 /workspace 并撤销本次短期 Bearer 令牌，
//     配合 runtime.NewLazyWorkspace 实现纯问答轮次零开销、沙箱轮次结算即清场；
//   - ReadFile / WriteFile 在宿主边界做路径规范化与前缀校验，拦截 ".." 穿越与越界写入。
package sandbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

const (
	shellBerthAdminHeader  = "X-Sandbox-Admin-Key"
	shellBerthAppKeyHeader = "X-Sandbox-App-Key"

	shellBerthMaxCommandBytes = 32 << 10 // ShellBerth 单次 bash 命令上限 32 KiB
	shellBerthMaxChunkBytes   = 1 << 20  // ShellBerth 单次 file/write 上限 1 MiB
	shellBerthMaxWriteBytes   = 16 << 20 // ShellBerth 会话内 RLIMIT_FSIZE 单文件上限 16 MiB
	shellBerthMaxTimeoutSecs  = 30       // ShellBerth 单次 bash 执行超时上限 30s
	shellBerthCleanTimeout    = 10       // 工作区清场命令超时（秒）
	shellBerthCloseTimeout    = 15 * time.Second
	shellBerthRevokeTimeout   = 5 * time.Second
	shellBerthHTTPHeadroom    = 15 * time.Second // HTTP 客户端超时须高于单次 30s 命令超时，避免截断 ShellBerth 返回的结构化超时响应
	shellBerthRefreshMargin   = 2 * time.Minute  // 令牌剩余不足 2 分钟时主动续签
	shellBerthDefaultTokenTTL = 15 * time.Minute
	shellBerthMaxRespBytes    = 4 << 20 // 限制网关响应体读取上限，防止异常响应撑爆内存
)

var errShellBerthWorkspaceClosed = errors.New("sandbox: shellberth workspace closed")

// AccountStore 声明 sandbox 所需的最小沙箱应用与用户映射持久化方法（由 storage.PlatformStore 满足）。
type AccountStore interface {
	GetOrCreateSandboxApp(ctx context.Context, appID string, initFn func(ctx context.Context) (storage.SandboxApp, error)) (storage.SandboxApp, error)
	GetOrCreateSandboxAccount(ctx context.Context, appID, userID string, initFn func(ctx context.Context) (storage.SandboxAccount, error)) (storage.SandboxAccount, error)
	TouchSandboxAccount(ctx context.Context, accountID string, at time.Time) error
	ListStaleSandboxAccounts(ctx context.Context, inactiveBefore time.Time) ([]storage.SandboxAccount, error)
	DeleteSandboxAccount(ctx context.Context, accountID string) error
}

// AppOverride 描述业务线在 server.yaml 中显式指定的 ShellBerth 应用标识与密钥覆盖。
type AppOverride struct {
	SandboxAppID  string
	SandboxAppKey string
}

// ShellBerthOption 配置 ShellBerthProvider 的可选依赖。
type ShellBerthOption func(*ShellBerthProvider)

// WithAppOverrides 注入 server.yaml 中声明的业务级 ShellBerth 别名与密钥覆盖。
func WithAppOverrides(overrides map[string]AppOverride) ShellBerthOption {
	return func(p *ShellBerthProvider) {
		p.overrides = maps.Clone(overrides)
	}
}

// WithAppsS3Client 注入用于向 ShellBerth 应用桶同步 /official 技能文件的对象存储客户端（常用于测试或自定义传输层）。
func WithAppsS3Client(client storage.ObjectClient, prefix string) ShellBerthOption {
	return func(p *ShellBerthProvider) {
		p.s3Client = client
		p.s3Prefix = strings.Trim(strings.TrimSpace(prefix), "/")
	}
}

// WithLogger 注入结构化日志记录器。
func WithLogger(logger *slog.Logger) ShellBerthOption {
	return func(p *ShellBerthProvider) {
		if logger != nil {
			p.logger = logger
		}
	}
}

// WithClock 注入时钟函数（用于令牌过期续签确定性测试）。
func WithClock(now func() time.Time) ShellBerthOption {
	return func(p *ShellBerthProvider) {
		if now != nil {
			p.nowFn = now
		}
	}
}

// ShellBerthProvider 对接 ShellBerth v3 Gateway 实现 runtime.WorkspaceProvider 与 /official S3 技能同步。
// 注意：ShellBerth 属于受控内部基础设施，调用它必须使用内网客户端（禁止使用屏蔽内网基础设施的 SSRF 拨号器）。
type ShellBerthProvider struct {
	baseURL     string
	adminKey    string
	officialDir string
	timeout     time.Duration
	accounts    AccountStore
	httpClient  *http.Client
	overrides   map[string]AppOverride
	s3Client    storage.ObjectClient
	s3Prefix    string
	logger      *slog.Logger
	nowFn       func() time.Time

	syncMu         sync.Mutex
	lastSyncDigest map[string]string // sandbox_app_id -> 最近一次成功同步至 S3 /official 的内容指纹

	staleWarnOnce sync.Once
}

var (
	_ runtime.WorkspaceProvider = (*ShellBerthProvider)(nil)
	_ runtime.Workspace         = (*shellBerthWorkspace)(nil)
	_ runtime.WorkspaceCleaner  = (*shellBerthWorkspace)(nil)
)

// NewShellBerthProvider 构造 ShellBerth 沙箱工作区提供者（httpClient 为空时按 ShellBerth.Timeout 构造默认客户端）。
func NewShellBerthProvider(cfg config.ShellBerthConfig, accounts AccountStore, httpClient *http.Client, opts ...ShellBerthOption) (*ShellBerthProvider, error) {
	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		return nil, errors.New("sandbox: shellBerth baseUrl is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	if httpClient == nil {
		// 默认 HTTP 超时在命令超时基础上额外预留会话启停与传输余量，防止截断 ShellBerth 自身 30s 超时回包。
		httpClient = &http.Client{Timeout: max(timeout+shellBerthHTTPHeadroom, 45*time.Second)}
	}

	p := &ShellBerthProvider{
		baseURL:     baseURL,
		adminKey:    strings.TrimSpace(cfg.AdminKey),
		officialDir: cfg.EffectiveOfficialDir(),
		timeout:     timeout,
		accounts:    accounts,
		httpClient:  httpClient,
		s3Prefix:    strings.Trim(strings.TrimSpace(cfg.AppsS3.Prefix), "/"),
		logger:      slog.Default(),
		nowFn:       time.Now,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	if p.s3Client == nil && cfg.HasAppsS3() {
		client, err := storage.NewS3ObjectClient(cfg.AppsS3, nil)
		if err != nil {
			return nil, fmt.Errorf("sandbox: init shellberth appsS3 client: %w", err)
		}
		p.s3Client = client
	}
	return p, nil
}

// SkillSandboxDir 返回沙箱内只读 Skill 挂载目录（供 Runtime 在 load_skill 与系统提示词中动态注入路径）。
func (p *ShellBerthProvider) SkillSandboxDir() string {
	return p.officialDir
}

// Ping 校验 ShellBerth Gateway（GET /healthz）及已配置的 appsS3 桶连通性，供服务启动期 fail-fast 探活。
func (p *ShellBerthProvider) Ping(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.baseURL+"/healthz", nil)
	if err != nil {
		return fmt.Errorf("sandbox: build shellberth healthz request: %w", err)
	}
	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("sandbox: shellberth healthz unreachable: %w", err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
	_ = resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("sandbox: shellberth healthz returned HTTP %d", resp.StatusCode)
	}
	if p.s3Client != nil {
		if pinger, ok := p.s3Client.(interface{ Ping(context.Context) error }); ok {
			if err := pinger.Ping(ctx); err != nil {
				return fmt.Errorf("sandbox: shellberth appsS3 health check failed: %w", err)
			}
		} else if _, err := p.s3Client.ListKeysPage(ctx, p.s3Prefix, "", 1); err != nil {
			return fmt.Errorf("sandbox: shellberth appsS3 health check failed: %w", err)
		}
	}
	return nil
}

// EnsureApp 确保业务线在 ShellBerth 中已注册应用并取得有效 app_key（优先使用配置覆盖，其次读库，缺失时用 adminKey 自动创建）。
// 遇 409 app_exists 绝不自动调用 rotate-key，避免误踢其他环境或在途令牌。
func (p *ShellBerthProvider) EnsureApp(ctx context.Context, appID string) (storage.SandboxApp, error) {
	if err := ctx.Err(); err != nil {
		return storage.SandboxApp{}, err
	}
	appID = strings.TrimSpace(appID)
	if appID == "" {
		return storage.SandboxApp{}, errors.New("sandbox: appID is required")
	}

	ov := p.overrides[appID]
	sandboxAppID := strings.TrimSpace(ov.SandboxAppID)
	if sandboxAppID == "" {
		sandboxAppID = appID
	}
	if !config.ValidShellBerthAppID(sandboxAppID) {
		return storage.SandboxApp{}, fmt.Errorf("sandbox: app %q resolved shellberth app_id %q does not match ^[a-z][a-z0-9_-]{0,30}$", appID, sandboxAppID)
	}
	if key := strings.TrimSpace(ov.SandboxAppKey); key != "" {
		return storage.SandboxApp{
			AppID:        appID,
			SandboxAppID: sandboxAppID,
			AppKey:       key,
		}, nil
	}
	if p.accounts == nil {
		return storage.SandboxApp{}, errors.New("sandbox: account store is required when sandboxAppKey is not configured")
	}

	sbApp, err := p.accounts.GetOrCreateSandboxApp(ctx, appID, func(initCtx context.Context) (storage.SandboxApp, error) {
		if p.adminKey == "" {
			return storage.SandboxApp{}, fmt.Errorf("sandbox: missing shellberth adminKey and apps.%s.sandboxAppKey", appID)
		}
		appKey, err := p.createShellBerthApp(initCtx, sandboxAppID)
		if err != nil {
			return storage.SandboxApp{}, err
		}
		return storage.SandboxApp{
			AppID:        appID,
			SandboxAppID: sandboxAppID,
			AppKey:       appKey,
			UpdatedAt:    p.nowFn().UTC(),
		}, nil
	})
	if err != nil {
		return storage.SandboxApp{}, err
	}
	if sbApp.SandboxAppID != sandboxAppID {
		return storage.SandboxApp{}, fmt.Errorf("sandbox: persisted shellberth app_id %q for app %q does not match configured %q", sbApp.SandboxAppID, appID, sandboxAppID)
	}
	return sbApp, nil
}

// Open 按 (app_id, user_id) 映射隔离用户、签发短期 Bearer 令牌并前置清场后返回工作区实例。
func (p *ShellBerthProvider) Open(ctx context.Context, req runtime.WorkspaceOpenRequest) (runtime.Workspace, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	appID := strings.TrimSpace(req.AppID)
	userID := strings.TrimSpace(req.UserID)
	if appID == "" || userID == "" {
		return nil, errors.New("sandbox: appID and userID are required")
	}

	sbApp, err := p.EnsureApp(ctx, appID)
	if err != nil {
		return nil, err
	}

	sbUserID := encodeShellBerthUserID(userID)
	accountID := sbApp.SandboxAppID + ":" + sbUserID
	if p.accounts != nil {
		acct, err := p.accounts.GetOrCreateSandboxAccount(ctx, appID, userID, func(initCtx context.Context) (storage.SandboxAccount, error) {
			if err := p.createShellBerthUser(initCtx, sbApp.AppKey, sbUserID); err != nil {
				return storage.SandboxAccount{}, err
			}
			return storage.SandboxAccount{
				AccountID: accountID,
				AppID:     appID,
				UserID:    userID,
				UpdatedAt: p.nowFn().UTC(),
			}, nil
		})
		if err != nil {
			return nil, err
		}
		accountID = acct.AccountID
		expectedAccountID := sbApp.SandboxAppID + ":" + sbUserID
		if accountID != expectedAccountID {
			return nil, fmt.Errorf("sandbox: persisted sandbox account %q for app %q does not match configured sandbox_app_id %q", accountID, appID, sbApp.SandboxAppID)
		}
		if touchErr := p.accounts.TouchSandboxAccount(ctx, accountID, p.nowFn().UTC()); touchErr != nil && !errors.Is(touchErr, storage.ErrNotFound) {
			p.logger.Warn("touch sandbox account failed", "app_id", appID, "account_id", accountID, "error", touchErr)
		}
	} else {
		if err := p.createShellBerthUser(ctx, sbApp.AppKey, sbUserID); err != nil {
			return nil, err
		}
	}

	tok, refreshAt, err := p.issueToken(ctx, sbApp.AppKey, sbUserID)
	if err != nil {
		return nil, err
	}

	ws := &shellBerthWorkspace{
		provider:  p,
		appKey:    sbApp.AppKey,
		sbUserID:  sbUserID,
		token:     tok,
		refreshAt: refreshAt,
	}

	// 首次打开前必须全量清空 /workspace，防止跨会话残留脏文件；失败直接撤销令牌并阻断运行。
	if err := ws.Clean(ctx); err != nil {
		revokeCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = p.revokeToken(revokeCtx, tok)
		cancel()
		return nil, fmt.Errorf("sandbox: pre-clean workspace failed: %w", err)
	}
	return ws, nil
}

// CleanupStaleAccounts 在 ShellBerth 提供 DELETE /v1/users/{user_id} 之前保持安全 no-op，
// 严禁单方面删除 MAgent 本地映射而留存 ShellBerth 侧孤儿账号。
func (p *ShellBerthProvider) CleanupStaleAccounts(ctx context.Context, _ time.Time) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	p.staleWarnOnce.Do(func() {
		p.logger.Info("shellberth does not yet expose user deletion API; stale account cleanup is currently a no-op")
	})
	return 0, nil
}

// encodeShellBerthUserID 将任意业务 user_id 映射为 31 位确定性 ShellBerth 用户标识（^[a-z][a-z0-9_]{0,30}$）。
func encodeShellBerthUserID(userID string) string {
	sum := sha256.Sum256([]byte(userID))
	return "u_" + hex.EncodeToString(sum[:])[:29]
}

type shellBerthErrorResp struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func (p *ShellBerthProvider) createShellBerthApp(ctx context.Context, sandboxAppID string) (string, error) {
	var resp struct {
		AppID  string `json:"app_id"`
		AppKey string `json:"app_key"`
	}
	status, apiErr, err := p.doJSON(ctx, http.MethodPost, "/v1/apps", shellBerthAdminHeader, p.adminKey, map[string]string{
		"app_id": sandboxAppID,
	}, &resp)
	if err != nil {
		return "", err
	}
	if status == http.StatusConflict {
		return "", fmt.Errorf("sandbox: shellberth app %q already exists (409); configure apps[].sandboxAppKey to reuse it instead of rotating automatically", sandboxAppID)
	}
	if status != http.StatusCreated && status != http.StatusOK {
		return "", formatShellBerthHTTPError("create app", status, apiErr)
	}
	if strings.TrimSpace(resp.AppKey) == "" {
		return "", errors.New("sandbox: shellberth create app returned empty app_key")
	}
	return resp.AppKey, nil
}

func (p *ShellBerthProvider) createShellBerthUser(ctx context.Context, appKey, sbUserID string) error {
	status, apiErr, err := p.doJSON(ctx, http.MethodPost, "/v1/users", shellBerthAppKeyHeader, appKey, map[string]string{
		"user_id": sbUserID,
	}, nil)
	if err != nil {
		return err
	}
	// 409 user_exists 视为幂等成功，兼容重建 MAgent 数据库后复连已有 ShellBerth 用户。
	if status == http.StatusCreated || status == http.StatusOK || status == http.StatusConflict {
		return nil
	}
	return formatShellBerthHTTPError("create user", status, apiErr)
}

func (p *ShellBerthProvider) issueToken(ctx context.Context, appKey, sbUserID string) (string, time.Time, error) {
	var resp struct {
		AccessToken string `json:"access_token"`
		ExpiresIn   int    `json:"expires_in"`
	}
	status, apiErr, err := p.doJSON(ctx, http.MethodPost, "/v1/auth/token", shellBerthAppKeyHeader, appKey, map[string]any{
		"user_id": sbUserID,
		"scopes":  []string{"bash", "file_read", "file_write"},
	}, &resp)
	if err != nil {
		return "", time.Time{}, err
	}
	if status != http.StatusOK {
		return "", time.Time{}, formatShellBerthHTTPError("issue token", status, apiErr)
	}
	if strings.TrimSpace(resp.AccessToken) == "" {
		return "", time.Time{}, errors.New("sandbox: shellberth issue token returned empty access_token")
	}
	ttl := shellBerthDefaultTokenTTL
	if resp.ExpiresIn > 0 {
		ttl = time.Duration(resp.ExpiresIn) * time.Second
	}
	// 短 TTL 环境下将续签提前量收敛至 ttl/2，避免每次工具调用都触发重复签发。
	refreshMargin := min(shellBerthRefreshMargin, ttl/2)
	return resp.AccessToken, p.nowFn().Add(ttl - refreshMargin), nil
}

func (p *ShellBerthProvider) revokeToken(ctx context.Context, token string) error {
	if strings.TrimSpace(token) == "" {
		return nil
	}
	status, apiErr, err := p.doJSON(ctx, http.MethodDelete, "/v1/auth/token", "Authorization", "Bearer "+token, nil, nil)
	if err != nil {
		return err
	}
	// 204 撤销成功；401 表示令牌已过期或已撤销，按幂等成功处理。
	if status == http.StatusNoContent || status == http.StatusOK || status == http.StatusUnauthorized {
		return nil
	}
	return formatShellBerthHTTPError("revoke token", status, apiErr)
}

func (p *ShellBerthProvider) doJSON(
	ctx context.Context,
	method, endpoint, authHeader, authValue string,
	payload any,
	out any,
) (int, shellBerthErrorResp, error) {
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return 0, shellBerthErrorResp{}, fmt.Errorf("sandbox: marshal request: %w", err)
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, p.baseURL+endpoint, body)
	if err != nil {
		return 0, shellBerthErrorResp{}, fmt.Errorf("sandbox: build request: %w", err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if authHeader != "" && authValue != "" {
		req.Header.Set(authHeader, authValue)
	}
	res, err := p.httpClient.Do(req)
	if err != nil {
		return 0, shellBerthErrorResp{}, fmt.Errorf("sandbox: shellberth %s %s: %w", method, endpoint, err)
	}
	defer func() { _ = res.Body.Close() }()

	rawResp, err := io.ReadAll(io.LimitReader(res.Body, shellBerthMaxRespBytes+1))
	if err != nil {
		return res.StatusCode, shellBerthErrorResp{}, fmt.Errorf("sandbox: read shellberth response: %w", err)
	}
	if len(rawResp) > shellBerthMaxRespBytes {
		return res.StatusCode, shellBerthErrorResp{}, errors.New("sandbox: shellberth response exceeds size limit")
	}
	if res.StatusCode >= 200 && res.StatusCode < 300 {
		if out != nil && len(bytes.TrimSpace(rawResp)) > 0 {
			if err := json.Unmarshal(rawResp, out); err != nil {
				return res.StatusCode, shellBerthErrorResp{}, fmt.Errorf("sandbox: decode shellberth response: %w", err)
			}
		}
		return res.StatusCode, shellBerthErrorResp{}, nil
	}
	var apiErr shellBerthErrorResp
	_ = json.Unmarshal(rawResp, &apiErr)
	return res.StatusCode, apiErr, nil
}

func formatShellBerthHTTPError(action string, status int, apiErr shellBerthErrorResp) error {
	if apiErr.Code != "" && apiErr.Message != "" {
		return fmt.Errorf("sandbox: shellberth %s failed (HTTP %d %s: %s)", action, status, apiErr.Code, apiErr.Message)
	}
	if apiErr.Code != "" {
		return fmt.Errorf("sandbox: shellberth %s failed (HTTP %d %s)", action, status, apiErr.Code)
	}
	return fmt.Errorf("sandbox: shellberth %s failed (HTTP %d)", action, status)
}

type shellBerthWorkspace struct {
	provider *ShellBerthProvider
	appKey   string
	sbUserID string

	mu     sync.RWMutex
	closed bool

	tokenMu       sync.Mutex
	token         string
	refreshAt     time.Time
	retiredTokens []string // 轮换出的旧令牌延迟到 Close() 统一吊销，避免并发在途工具调用收到 401
}

func (w *shellBerthWorkspace) activeToken(ctx context.Context) (string, error) {
	w.tokenMu.Lock()
	defer w.tokenMu.Unlock()

	now := w.provider.nowFn()
	if w.token != "" && now.Before(w.refreshAt) {
		return w.token, nil
	}
	oldToken := w.token
	tok, refreshAt, err := w.provider.issueToken(ctx, w.appKey, w.sbUserID)
	if err != nil {
		return "", err
	}
	if oldToken != "" {
		w.retiredTokens = append(w.retiredTokens, oldToken)
	}
	w.token = tok
	w.refreshAt = refreshAt
	return tok, nil
}

// Exec 在 ShellBerth 会话中执行 Bash 命令，自动注入 SKILLS_DIR 并将超时收敛到 ShellBerth 30s 上限。
func (w *shellBerthWorkspace) Exec(ctx context.Context, req runtime.ExecRequest) (runtime.ExecResult, error) {
	if err := ctx.Err(); err != nil {
		return runtime.ExecResult{}, err
	}
	if strings.TrimSpace(req.Command) == "" || strings.ContainsRune(req.Command, 0) {
		return runtime.ExecResult{}, errors.New("sandbox: command must be non-empty and contain no NUL bytes")
	}

	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return runtime.ExecResult{}, errShellBerthWorkspaceClosed
	}

	fullCmd := fmt.Sprintf("export SKILLS_DIR=%s\n%s", shellSingleQuote(w.provider.officialDir), req.Command)
	if len(fullCmd) > shellBerthMaxCommandBytes {
		return runtime.ExecResult{}, fmt.Errorf("sandbox: command exceeds %d bytes limit", shellBerthMaxCommandBytes)
	}
	secs := resolveShellBerthTimeoutSeconds(req.Timeout, w.provider.timeout)
	return w.execRaw(ctx, fullCmd, secs)
}

func (w *shellBerthWorkspace) execRaw(ctx context.Context, command string, timeoutSeconds int) (runtime.ExecResult, error) {
	tok, err := w.activeToken(ctx)
	if err != nil {
		return runtime.ExecResult{}, err
	}
	var resp struct {
		Output    string `json:"output"`
		ExitCode  int    `json:"exit_code"`
		Truncated bool   `json:"truncated"`
	}
	status, apiErr, err := w.provider.doJSON(ctx, http.MethodPost, "/v1/tools/bash", "Authorization", "Bearer "+tok, map[string]any{
		"command":         command,
		"timeout_seconds": timeoutSeconds,
	}, &resp)
	if err != nil {
		return runtime.ExecResult{}, err
	}
	if status != http.StatusOK {
		return runtime.ExecResult{}, formatShellBerthHTTPError("bash", status, apiErr)
	}
	return runtime.ExecResult{
		Stdout:   resp.Output,
		ExitCode: resp.ExitCode,
	}, nil
}

// ReadFile 读取 /workspace 或只读技能目录中的普通文件，统一走 base64 传输以兼容文本与二进制。
func (w *shellBerthWorkspace) ReadFile(ctx context.Context, rawPath string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return nil, errShellBerthWorkspaceClosed
	}

	cleanPath, err := normalizeShellBerthPath(rawPath, w.provider.officialDir, false)
	if err != nil {
		return nil, err
	}
	tok, err := w.activeToken(ctx)
	if err != nil {
		return nil, err
	}
	var resp struct {
		Content string `json:"content"`
	}
	status, apiErr, err := w.provider.doJSON(ctx, http.MethodPost, "/v1/tools/file/read", "Authorization", "Bearer "+tok, map[string]string{
		"path":     cleanPath,
		"encoding": "base64",
	}, &resp)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, formatShellBerthHTTPError("file/read", status, apiErr)
	}
	data, err := base64.StdEncoding.DecodeString(resp.Content)
	if err != nil {
		return nil, fmt.Errorf("sandbox: decode shellberth file/read base64: %w", err)
	}
	return data, nil
}

// WriteFile 仅允许向 /workspace 内写入普通文件；超过 1 MiB 自动分片写入并在会话内原子合并。
func (w *shellBerthWorkspace) WriteFile(ctx context.Context, rawPath string, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(data) > shellBerthMaxWriteBytes {
		return fmt.Errorf("sandbox: write size %d exceeds max write size (%d bytes)", len(data), shellBerthMaxWriteBytes)
	}

	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return errShellBerthWorkspaceClosed
	}

	cleanPath, err := normalizeShellBerthPath(rawPath, w.provider.officialDir, true)
	if err != nil {
		return err
	}
	if len(data) <= shellBerthMaxChunkBytes {
		return w.writeChunk(ctx, cleanPath, data)
	}
	return w.writeChunked(ctx, cleanPath, data)
}

func (w *shellBerthWorkspace) writeChunk(ctx context.Context, cleanPath string, data []byte) error {
	tok, err := w.activeToken(ctx)
	if err != nil {
		return err
	}
	status, apiErr, err := w.provider.doJSON(ctx, http.MethodPost, "/v1/tools/file/write", "Authorization", "Bearer "+tok, map[string]string{
		"path":     cleanPath,
		"encoding": "base64",
		"content":  base64.StdEncoding.EncodeToString(data),
	}, nil)
	if err != nil {
		return err
	}
	if status != http.StatusOK {
		return formatShellBerthHTTPError("file/write", status, apiErr)
	}
	return nil
}

func (w *shellBerthWorkspace) writeChunked(ctx context.Context, cleanPath string, data []byte) error {
	stageDir := "/workspace/.magent-stage-" + randomHex(8)
	var parts []string
	for idx, offset := 0, 0; offset < len(data); idx, offset = idx+1, offset+shellBerthMaxChunkBytes {
		end := min(offset+shellBerthMaxChunkBytes, len(data))
		partPath := fmt.Sprintf("%s/part-%04d", stageDir, idx)
		if err := w.writeChunk(ctx, partPath, data[offset:end]); err != nil {
			cleanCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, _ = w.execRaw(cleanCtx, "rm -rf -- "+shellSingleQuote(stageDir), shellBerthCleanTimeout)
			cancel()
			return fmt.Errorf("sandbox: upload chunk %d: %w", idx, err)
		}
		parts = append(parts, partPath)
	}

	// 逐级检查目标路径防止软链逃逸，再将分片合并至同目录临时文件后原子替换目标并清理分片目录。
	var cmd strings.Builder
	cmd.WriteString("set -eu\n")
	cmd.WriteString("stage=")
	cmd.WriteString(shellSingleQuote(stageDir))
	cmd.WriteString("\ntarget=")
	cmd.WriteString(shellSingleQuote(cleanPath))
	cmd.WriteString("\ntmp=''\n")
	cmd.WriteString("trap 'rm -rf -- \"$stage\" ${tmp:+\"$tmp\"}' EXIT\n")
	cmd.WriteString(`cd /
part=${target#/}
while [[ $part == */* ]]; do
    dir=./${part%%/*}
    part=${part#*/}
    [[ ! -L $dir ]] || exit 4
    if [[ ! -e $dir ]]; then
        mkdir -- "$dir" || exit 4
    fi
    [[ -d $dir ]] || exit 6
    cd -P -- "$dir" || exit 4
done
file=./$part
[[ ! -L $file ]] || exit 4
[[ ! -e $file || -f $file ]] || exit 6
tmp=$(mktemp ./.magent-merge-XXXXXXXXXX)
cat --`)
	for _, part := range parts {
		cmd.WriteByte(' ')
		cmd.WriteString(shellSingleQuote(part))
	}
	cmd.WriteString(" > \"$tmp\"\nmv -fT -- \"$tmp\" \"$file\"\ntmp=''\n")

	res, err := w.execRaw(ctx, cmd.String(), shellBerthMaxTimeoutSecs)
	if err != nil {
		return fmt.Errorf("sandbox: merge chunked file %q: %w", cleanPath, err)
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("sandbox: merge chunked file %q exited with code %d: %s", cleanPath, res.ExitCode, strings.TrimSpace(res.Stdout))
	}
	return nil
}

// Clean 全量清空当前用户的 /workspace 内容（含点文件与子目录），不影响 /official 只读目录。
func (w *shellBerthWorkspace) Clean(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return errShellBerthWorkspaceClosed
	}
	return w.cleanLocked(ctx)
}

func (w *shellBerthWorkspace) cleanLocked(ctx context.Context) error {
	res, err := w.execRaw(ctx, "find /workspace -mindepth 1 -delete", shellBerthCleanTimeout)
	if err != nil {
		return err
	}
	if res.ExitCode != 0 {
		return fmt.Errorf("sandbox: clean /workspace exited with code %d: %s", res.ExitCode, strings.TrimSpace(res.Stdout))
	}
	return nil
}

// Close 幂等关闭工作区：先清空 /workspace，再在独立超时预算内主动撤销当前及历史轮换出的全部短期 Bearer 令牌。
func (w *shellBerthWorkspace) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	w.mu.Unlock()

	cleanCtx, cancelClean := context.WithTimeout(context.Background(), shellBerthCloseTimeout)
	cleanErr := w.cleanLocked(cleanCtx)
	cancelClean()

	w.tokenMu.Lock()
	tokensToRevoke := make([]string, 0, len(w.retiredTokens)+1)
	if w.token != "" {
		tokensToRevoke = append(tokensToRevoke, w.token)
		w.token = ""
	}
	tokensToRevoke = append(tokensToRevoke, w.retiredTokens...)
	w.retiredTokens = nil
	w.tokenMu.Unlock()

	// 吊销令牌使用独立超时上下文，确保即使清场耗时用尽 cleanCtx 也不会漏掉令牌撤销。
	revokeCtx, cancelRevoke := context.WithTimeout(context.Background(), shellBerthRevokeTimeout)
	defer cancelRevoke()
	var revokeErrs []error
	for _, tok := range tokensToRevoke {
		if err := w.provider.revokeToken(revokeCtx, tok); err != nil {
			revokeErrs = append(revokeErrs, err)
		}
	}
	return errors.Join(append([]error{cleanErr}, revokeErrs...)...)
}

func resolveShellBerthTimeoutSeconds(requested, fallback time.Duration) int {
	d := requested
	if d <= 0 {
		d = fallback
	}
	if d <= 0 {
		return shellBerthMaxTimeoutSecs
	}
	secs := int(math.Ceil(d.Seconds()))
	if secs < 1 {
		return 1
	}
	if secs > shellBerthMaxTimeoutSecs {
		return shellBerthMaxTimeoutSecs
	}
	return secs
}

// normalizeShellBerthPath 对齐 ShellBerth Gateway 的路径校验规则，在发出 HTTP 请求前先拦下非法与越界路径。
func normalizeShellBerthPath(raw, officialDir string, write bool) (string, error) {
	if raw == "" || len(raw) > 1024 || !utf8.ValidString(raw) ||
		strings.ContainsRune(raw, '\\') || strings.IndexFunc(raw, unicode.IsControl) >= 0 {
		return "", fmt.Errorf("sandbox: invalid path %q", raw)
	}
	parts := strings.Split(strings.TrimPrefix(raw, "/"), "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." || len(part) > 255 {
			return "", fmt.Errorf("sandbox: invalid path %q", raw)
		}
	}
	if !strings.HasPrefix(raw, "/") {
		return virtualWorkspaceRoot + "/" + raw, nil
	}
	if len(parts) > 1 && parts[0] == "workspace" {
		return raw, nil
	}
	if !write && strings.HasPrefix(raw, officialDir+"/") && len(raw) > len(officialDir)+1 {
		return raw, nil
	}
	if write {
		return "", fmt.Errorf("sandbox: write path %q is outside /workspace", raw)
	}
	return "", fmt.Errorf("sandbox: path %q is outside /workspace and %s", raw, officialDir)
}

func shellSingleQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

func randomHex(bytesLen int) string {
	buf := make([]byte, bytesLen)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}
