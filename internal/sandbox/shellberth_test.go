package sandbox

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
)

// fakeAccountStore 模拟 platform_sandbox_apps 与 platform_sandbox_accounts 的最小持久化存储。
type fakeAccountStore struct {
	mu       sync.Mutex
	apps     map[string]storage.SandboxApp
	accounts map[[2]string]storage.SandboxAccount
	byID     map[string][2]string
	touched  []string
	deleted  []string
}

func newFakeAccountStore() *fakeAccountStore {
	return &fakeAccountStore{
		apps:     make(map[string]storage.SandboxApp),
		accounts: make(map[[2]string]storage.SandboxAccount),
		byID:     make(map[string][2]string),
	}
}

func (s *fakeAccountStore) GetOrCreateSandboxApp(ctx context.Context, appID string, initFn func(context.Context) (storage.SandboxApp, error)) (storage.SandboxApp, error) {
	s.mu.Lock()
	if app, ok := s.apps[appID]; ok {
		s.mu.Unlock()
		return app, nil
	}
	s.mu.Unlock()

	if initFn == nil {
		return storage.SandboxApp{}, storage.ErrInvalidInput
	}
	created, err := initFn(ctx)
	if err != nil {
		return storage.SandboxApp{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.apps[appID]; ok {
		return existing, nil
	}
	created.AppID = appID
	s.apps[appID] = created
	return created, nil
}

func (s *fakeAccountStore) GetOrCreateSandboxAccount(ctx context.Context, appID, userID string, initFn func(context.Context) (storage.SandboxAccount, error)) (storage.SandboxAccount, error) {
	key := [2]string{appID, userID}
	s.mu.Lock()
	if acct, ok := s.accounts[key]; ok {
		s.mu.Unlock()
		return acct, nil
	}
	s.mu.Unlock()

	if initFn == nil {
		return storage.SandboxAccount{}, storage.ErrInvalidInput
	}
	created, err := initFn(ctx)
	if err != nil {
		return storage.SandboxAccount{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.accounts[key]; ok {
		return existing, nil
	}
	if _, dup := s.byID[created.AccountID]; dup {
		return storage.SandboxAccount{}, storage.ErrAlreadyExists
	}
	created.AppID, created.UserID = appID, userID
	s.accounts[key] = created
	s.byID[created.AccountID] = key
	return created, nil
}

func (s *fakeAccountStore) TouchSandboxAccount(_ context.Context, accountID string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key, ok := s.byID[accountID]
	if !ok {
		return storage.ErrNotFound
	}
	acct := s.accounts[key]
	acct.UpdatedAt = at
	s.accounts[key] = acct
	s.touched = append(s.touched, accountID)
	return nil
}

func (s *fakeAccountStore) ListStaleSandboxAccounts(_ context.Context, inactiveBefore time.Time) ([]storage.SandboxAccount, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []storage.SandboxAccount
	for _, acct := range s.accounts {
		if acct.UpdatedAt.Before(inactiveBefore) {
			out = append(out, acct)
		}
	}
	return out, nil
}

func (s *fakeAccountStore) DeleteSandboxAccount(_ context.Context, accountID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key, ok := s.byID[accountID]
	if !ok {
		return storage.ErrNotFound
	}
	delete(s.byID, accountID)
	delete(s.accounts, key)
	s.deleted = append(s.deleted, accountID)
	return nil
}

// fakeS3Client 实现 storage.ObjectClient 用于验证 /official 增量同步顺序与错误保护。
type fakeS3Client struct {
	mu          sync.Mutex
	objects     map[string][]byte
	ops         []string
	failPutKey  string
	failPutErr  error
	deletedKeys []string
}

func newFakeS3Client() *fakeS3Client {
	return &fakeS3Client{objects: make(map[string][]byte)}
}

func (c *fakeS3Client) PutObject(_ context.Context, key string, body io.Reader, _ int64) error {
	raw, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.ops = append(c.ops, "put:"+key)
	if c.failPutKey != "" && key == c.failPutKey {
		return c.failPutErr
	}
	c.objects[key] = raw
	return nil
}

func (c *fakeS3Client) GetObject(_ context.Context, key string) (io.ReadCloser, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	raw, ok := c.objects[key]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(raw)), nil
}

func (c *fakeS3Client) ListKeysPage(_ context.Context, prefix, continuationToken string, maxKeys int) (storage.ListKeysResult, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	var keys []string
	for k := range c.objects {
		if strings.HasPrefix(k, prefix) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	start := 0
	if continuationToken != "" {
		for i, k := range keys {
			if k > continuationToken {
				start = i
				break
			}
			start = len(keys)
		}
	}
	if maxKeys <= 0 {
		maxKeys = 1000
	}
	end := min(start+maxKeys, len(keys))
	res := storage.ListKeysResult{Keys: keys[start:end]}
	if end < len(keys) {
		res.IsTruncated = true
		res.NextContinuationToken = keys[end-1]
	}
	return res, nil
}

func (c *fakeS3Client) DeleteKeys(_ context.Context, keys []string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, k := range keys {
		c.ops = append(c.ops, "del:"+k)
		c.deletedKeys = append(c.deletedKeys, k)
		delete(c.objects, k)
	}
	return nil
}

// fakeShellBerthGateway 严格对齐 ShellBerth v3 OpenAPI 契约（三层鉴权、互斥请求头、1 MiB 限制、令牌吊销与真实目录执行）。
type fakeShellBerthGateway struct {
	t        *testing.T
	adminKey string
	rootDir  string

	mu            sync.Mutex
	apps          map[string]string            // app_id -> app_key
	appByKey      map[string]string            // app_key -> app_id
	users         map[string]map[string]bool   // app_id -> user_id -> exists
	tokens        map[string]fakeShellBerthTok // token -> grant
	tokenSeq      int
	createAppHits atomic.Int32
	rotateHits    atomic.Int32
	issueHits     atomic.Int32
	revokeHits    atomic.Int32
	lastBashSecs  int
	failNextClean bool
}

type fakeShellBerthTok struct {
	appID  string
	userID string
	scopes map[string]bool
}

var fakeSBUserRegexp = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)

func newFakeShellBerthGateway(t *testing.T, adminKey string) (*fakeShellBerthGateway, *httptest.Server) {
	t.Helper()
	gw := &fakeShellBerthGateway{
		t:        t,
		adminKey: adminKey,
		rootDir:  t.TempDir(),
		apps:     make(map[string]string),
		appByKey: make(map[string]string),
		users:    make(map[string]map[string]bool),
		tokens:   make(map[string]fakeShellBerthTok),
	}
	srv := httptest.NewServer(http.HandlerFunc(gw.serveHTTP))
	t.Cleanup(srv.Close)
	return gw, srv
}

func (g *fakeShellBerthGateway) workspaceDir(appID, userID string) string {
	dir := filepath.Join(g.rootDir, "workspaces", appID, userID)
	_ = os.MkdirAll(dir, 0o700)
	return dir
}

func (g *fakeShellBerthGateway) officialDir(appID string) string {
	dir := filepath.Join(g.rootDir, "official", appID)
	_ = os.MkdirAll(dir, 0o755)
	return dir
}

func (g *fakeShellBerthGateway) writeOfficialFile(appID, rel string, content []byte) {
	g.t.Helper()
	full := filepath.Join(g.officialDir(appID), filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		g.t.Fatal(err)
	}
	if err := os.WriteFile(full, content, 0o644); err != nil {
		g.t.Fatal(err)
	}
}

func (g *fakeShellBerthGateway) serveHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/apps":
		g.handleCreateApp(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/apps/rotate-key":
		g.rotateHits.Add(1)
		http.Error(w, `{"code":"forbidden","message":"rotate-key must not be called"}`, http.StatusForbidden)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/users":
		g.handleCreateUser(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/auth/token":
		g.handleIssueToken(w, r)
	case r.Method == http.MethodDelete && r.URL.Path == "/v1/auth/token":
		g.handleRevokeToken(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/tools/bash":
		g.handleBash(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/tools/file/read":
		g.handleFileRead(w, r)
	case r.Method == http.MethodPost && r.URL.Path == "/v1/tools/file/write":
		g.handleFileWrite(w, r)
	default:
		http.NotFound(w, r)
	}
}

func (g *fakeShellBerthGateway) authCount(r *http.Request) int {
	n := 0
	for _, h := range []string{shellBerthAdminHeader, shellBerthAppKeyHeader, "Authorization"} {
		n += len(r.Header.Values(h))
	}
	return n
}

func (g *fakeShellBerthGateway) handleCreateApp(w http.ResponseWriter, r *http.Request) {
	g.createAppHits.Add(1)
	if g.authCount(r) != 1 || r.Header.Get(shellBerthAdminHeader) != g.adminKey {
		writeFakeErr(w, http.StatusUnauthorized, "unauthorized", "invalid admin key")
		return
	}
	var in struct {
		AppID string `json:"app_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || !config.ValidShellBerthAppID(in.AppID) {
		writeFakeErr(w, http.StatusBadRequest, "invalid_app", "invalid app_id")
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, exists := g.apps[in.AppID]; exists {
		writeFakeErr(w, http.StatusConflict, "app_exists", "app exists")
		return
	}
	key := fmt.Sprintf("appkey-%s-%d", in.AppID, len(g.apps)+1)
	g.apps[in.AppID] = key
	g.appByKey[key] = in.AppID
	g.users[in.AppID] = make(map[string]bool)
	_ = g.officialDir(in.AppID)
	writeFakeJSON(w, http.StatusCreated, map[string]string{"app_id": in.AppID, "app_key": key})
}

func (g *fakeShellBerthGateway) authApp(w http.ResponseWriter, r *http.Request) (string, bool) {
	if g.authCount(r) != 1 {
		writeFakeErr(w, http.StatusUnauthorized, "unauthorized", "mixed auth headers")
		return "", false
	}
	key := r.Header.Get(shellBerthAppKeyHeader)
	g.mu.Lock()
	appID, ok := g.appByKey[key]
	g.mu.Unlock()
	if !ok {
		writeFakeErr(w, http.StatusUnauthorized, "unauthorized", "invalid app key")
		return "", false
	}
	return appID, true
}

func (g *fakeShellBerthGateway) handleCreateUser(w http.ResponseWriter, r *http.Request) {
	appID, ok := g.authApp(w, r)
	if !ok {
		return
	}
	var in struct {
		UserID string `json:"user_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || !fakeSBUserRegexp.MatchString(in.UserID) {
		writeFakeErr(w, http.StatusBadRequest, "invalid_user", "invalid user_id")
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.users[appID] == nil {
		g.users[appID] = make(map[string]bool)
	}
	if g.users[appID][in.UserID] {
		writeFakeErr(w, http.StatusConflict, "user_exists", "user exists")
		return
	}
	g.users[appID][in.UserID] = true
	_ = g.workspaceDir(appID, in.UserID)
	writeFakeJSON(w, http.StatusCreated, map[string]string{"app_id": appID, "user_id": in.UserID})
}

func (g *fakeShellBerthGateway) handleIssueToken(w http.ResponseWriter, r *http.Request) {
	g.issueHits.Add(1)
	appID, ok := g.authApp(w, r)
	if !ok {
		return
	}
	var in struct {
		UserID string   `json:"user_id"`
		Scopes []string `json:"scopes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || !fakeSBUserRegexp.MatchString(in.UserID) {
		writeFakeErr(w, http.StatusBadRequest, "invalid_user", "invalid user_id")
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.users[appID][in.UserID] {
		writeFakeErr(w, http.StatusNotFound, "user_not_found", "user not found")
		return
	}
	scopes := make(map[string]bool, len(in.Scopes))
	for _, sc := range in.Scopes {
		scopes[sc] = true
	}
	g.tokenSeq++
	tok := fmt.Sprintf("bearer-%s-%d", appID, g.tokenSeq)
	g.tokens[tok] = fakeShellBerthTok{appID: appID, userID: in.UserID, scopes: scopes}
	writeFakeJSON(w, http.StatusOK, map[string]any{
		"access_token": tok,
		"token_type":   "Bearer",
		"expires_in":   900,
		"app_id":       appID,
		"user_id":      in.UserID,
		"scopes":       in.Scopes,
	})
}

func (g *fakeShellBerthGateway) authBearer(w http.ResponseWriter, r *http.Request, scope string) (string, fakeShellBerthTok, bool) {
	if g.authCount(r) != 1 {
		writeFakeErr(w, http.StatusUnauthorized, "unauthorized", "mixed auth headers")
		return "", fakeShellBerthTok{}, false
	}
	raw := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if raw == r.Header.Get("Authorization") || raw == "" {
		writeFakeErr(w, http.StatusUnauthorized, "unauthorized", "missing bearer")
		return "", fakeShellBerthTok{}, false
	}
	g.mu.Lock()
	grant, ok := g.tokens[raw]
	g.mu.Unlock()
	if !ok {
		writeFakeErr(w, http.StatusUnauthorized, "unauthorized", "unknown token")
		return "", fakeShellBerthTok{}, false
	}
	if scope != "" && !grant.scopes[scope] {
		writeFakeErr(w, http.StatusForbidden, "insufficient_scope", "missing scope")
		return "", fakeShellBerthTok{}, false
	}
	return raw, grant, true
}

func (g *fakeShellBerthGateway) handleRevokeToken(w http.ResponseWriter, r *http.Request) {
	g.revokeHits.Add(1)
	raw, _, ok := g.authBearer(w, r, "")
	if !ok {
		return
	}
	g.mu.Lock()
	delete(g.tokens, raw)
	g.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (g *fakeShellBerthGateway) handleBash(w http.ResponseWriter, r *http.Request) {
	_, grant, ok := g.authBearer(w, r, "bash")
	if !ok {
		return
	}
	var in struct {
		Command        string `json:"command"`
		TimeoutSeconds int    `json:"timeout_seconds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.TimeoutSeconds < 1 || in.TimeoutSeconds > 30 || len(in.Command) > shellBerthMaxCommandBytes {
		writeFakeErr(w, http.StatusBadRequest, "invalid_command", "bad command or timeout")
		return
	}
	g.mu.Lock()
	g.lastBashSecs = in.TimeoutSeconds
	failClean := g.failNextClean && strings.Contains(in.Command, "find /workspace -mindepth 1 -delete")
	if failClean {
		g.failNextClean = false
	}
	g.mu.Unlock()
	if failClean {
		writeFakeErr(w, http.StatusServiceUnavailable, "workspace_unavailable", "simulated clean failure")
		return
	}

	wsDir := g.workspaceDir(grant.appID, grant.userID)
	offDir := g.officialDir(grant.appID)

	// 在测试临时目录中模拟 /workspace 与 /official 语义，兼容 macOS/Linux 本地 Bash。
	if strings.TrimSpace(in.Command) == "find /workspace -mindepth 1 -delete" {
		entries, err := os.ReadDir(wsDir)
		if err != nil {
			writeFakeErr(w, http.StatusBadGateway, "execution_failed", err.Error())
			return
		}
		for _, entry := range entries {
			_ = os.RemoveAll(filepath.Join(wsDir, entry.Name()))
		}
		writeFakeJSON(w, http.StatusOK, map[string]any{"output": "", "exit_code": 0, "truncated": false})
		return
	}
	// 处理大文件分片合并脚本（将虚拟路径重映射到测试 workspaceDir，不依赖 GNU mv -T）。
	if strings.Contains(in.Command, ".magent-stage-") && strings.Contains(in.Command, "cat --") {
		if err := emulateChunkMerge(wsDir, in.Command); err != nil {
			writeFakeJSON(w, http.StatusOK, map[string]any{"output": err.Error(), "exit_code": 1, "truncated": false})
			return
		}
		writeFakeJSON(w, http.StatusOK, map[string]any{"output": "", "exit_code": 0, "truncated": false})
		return
	}

	rewritten := strings.ReplaceAll(in.Command, "/workspace", wsDir)
	rewritten = strings.ReplaceAll(rewritten, "/official", offDir)
	cmd := exec.CommandContext(r.Context(), "/bin/bash", "--noprofile", "--norc", "-c", rewritten)
	cmd.Dir = wsDir
	out, err := cmd.CombinedOutput()
	exitCode := 0
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			writeFakeErr(w, http.StatusBadGateway, "execution_failed", err.Error())
			return
		}
	}
	writeFakeJSON(w, http.StatusOK, map[string]any{"output": string(out), "exit_code": exitCode, "truncated": false})
}

func emulateChunkMerge(wsDir, script string) error {
	var stageVirtual, targetVirtual string
	var partVirtuals []string
	for line := range strings.Lines(script) {
		line = strings.TrimSpace(line)
		if rest, ok := strings.CutPrefix(line, "stage="); ok {
			stageVirtual = strings.Trim(rest, "'")
		}
		if rest, ok := strings.CutPrefix(line, "target="); ok {
			targetVirtual = strings.Trim(rest, "'")
		}
		if rest, ok := strings.CutPrefix(line, "cat -- "); ok {
			before, _, _ := strings.Cut(rest, " > ")
			for field := range strings.FieldsSeq(before) {
				partVirtuals = append(partVirtuals, strings.Trim(field, "'"))
			}
		}
	}
	toHost := func(v string) string {
		return filepath.Join(wsDir, filepath.FromSlash(strings.TrimPrefix(v, "/workspace/")))
	}
	defer func() {
		if stageVirtual != "" {
			_ = os.RemoveAll(toHost(stageVirtual))
		}
	}()
	var buf bytes.Buffer
	for _, pv := range partVirtuals {
		raw, err := os.ReadFile(toHost(pv))
		if err != nil {
			return err
		}
		buf.Write(raw)
	}
	dst := toHost(targetVirtual)
	if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
		return err
	}
	return os.WriteFile(dst, buf.Bytes(), 0o600)
}

func (g *fakeShellBerthGateway) handleFileRead(w http.ResponseWriter, r *http.Request) {
	_, grant, ok := g.authBearer(w, r, "file_read")
	if !ok {
		return
	}
	var in struct {
		Path     string `json:"path"`
		Encoding string `json:"encoding"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeFakeErr(w, http.StatusBadRequest, "invalid_json", "bad json")
		return
	}
	var hostPath string
	switch {
	case strings.HasPrefix(in.Path, "/workspace/"):
		hostPath = filepath.Join(g.workspaceDir(grant.appID, grant.userID), filepath.FromSlash(strings.TrimPrefix(in.Path, "/workspace/")))
	case strings.HasPrefix(in.Path, "/official/"):
		hostPath = filepath.Join(g.officialDir(grant.appID), filepath.FromSlash(strings.TrimPrefix(in.Path, "/official/")))
	default:
		writeFakeErr(w, http.StatusForbidden, "forbidden_path", "forbidden")
		return
	}
	raw, err := os.ReadFile(hostPath)
	if err != nil {
		if os.IsNotExist(err) {
			writeFakeErr(w, http.StatusNotFound, "file_not_found", "not found")
			return
		}
		writeFakeErr(w, http.StatusBadGateway, "execution_failed", err.Error())
		return
	}
	content := string(raw)
	if in.Encoding == "base64" {
		content = base64.StdEncoding.EncodeToString(raw)
	}
	writeFakeJSON(w, http.StatusOK, map[string]any{"path": in.Path, "encoding": in.Encoding, "content": content, "bytes": len(raw)})
}

func (g *fakeShellBerthGateway) handleFileWrite(w http.ResponseWriter, r *http.Request) {
	_, grant, ok := g.authBearer(w, r, "file_write")
	if !ok {
		return
	}
	var in struct {
		Path     string `json:"path"`
		Encoding string `json:"encoding"`
		Content  string `json:"content"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeFakeErr(w, http.StatusBadRequest, "invalid_json", "bad json")
		return
	}
	if !strings.HasPrefix(in.Path, "/workspace/") {
		writeFakeErr(w, http.StatusForbidden, "forbidden_path", "write only allowed under /workspace")
		return
	}
	var data []byte
	var err error
	if in.Encoding == "base64" {
		data, err = base64.StdEncoding.Strict().DecodeString(in.Content)
		if err != nil {
			writeFakeErr(w, http.StatusBadRequest, "invalid_content", "bad base64")
			return
		}
	} else {
		data = []byte(in.Content)
	}
	if len(data) > shellBerthMaxChunkBytes {
		writeFakeErr(w, http.StatusRequestEntityTooLarge, "payload_too_large", "exceeds 1 MiB")
		return
	}
	hostPath := filepath.Join(g.workspaceDir(grant.appID, grant.userID), filepath.FromSlash(strings.TrimPrefix(in.Path, "/workspace/")))
	if err := os.MkdirAll(filepath.Dir(hostPath), 0o700); err != nil {
		writeFakeErr(w, http.StatusBadGateway, "execution_failed", err.Error())
		return
	}
	if err := os.WriteFile(hostPath, data, 0o600); err != nil {
		writeFakeErr(w, http.StatusBadGateway, "execution_failed", err.Error())
		return
	}
	writeFakeJSON(w, http.StatusOK, map[string]any{"path": in.Path, "bytes": len(data)})
}

func writeFakeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeFakeErr(w http.ResponseWriter, status int, code, msg string) {
	writeFakeJSON(w, status, map[string]string{"code": code, "message": msg})
}

func TestShellBerthEnsureAppAutoCreateOverrideAnd409FailFast(t *testing.T) {
	gw, srv := newFakeShellBerthGateway(t, "admin-secret")
	store := newFakeAccountStore()
	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  srv.URL,
		AdminKey: "admin-secret",
	}, store, srv.Client(), WithAppOverrides(map[string]AppOverride{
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
	if gw.createAppHits.Load() != 1 {
		t.Fatalf("POST /v1/apps hits = %d, want 1", gw.createAppHits.Load())
	}

	// 2. 配置了 sandboxAppKey 时优先使用覆盖值，不调用 POST /v1/apps。
	preset, err := p.EnsureApp(ctx, "preset-app")
	if err != nil || preset.SandboxAppID != "sb-preset" || preset.AppKey != "preset-key" {
		t.Fatalf("EnsureApp(preset-app) = %+v, err=%v", preset, err)
	}
	if gw.createAppHits.Load() != 1 {
		t.Fatalf("override should not hit POST /v1/apps, got %d", gw.createAppHits.Load())
	}

	// 3. 模拟 DB 丢失但 ShellBerth 已有应用（409 app_exists）-> fail-fast 且绝不调 rotate-key。
	store2 := newFakeAccountStore()
	p2, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  srv.URL,
		AdminKey: "admin-secret",
	}, store2, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p2.EnsureApp(ctx, "mall"); err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("expected 409 fail-fast error, got %v", err)
	}
	if gw.rotateHits.Load() != 0 {
		t.Fatalf("rotate-key must never be called automatically, got %d hits", gw.rotateHits.Load())
	}

	// 4. 非法 app_id 必须在发请求前被拒绝。
	if _, err := p.EnsureApp(ctx, "BadUpperApp"); err == nil {
		t.Fatal("expected invalid app_id rejection")
	}

	// 5. 已落库的 sandbox_app_id 与配置修改后的 sandboxAppId 不一致时必须报错，不能静默忽略。
	pMismatch, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  srv.URL,
		AdminKey: "admin-secret",
	}, store, srv.Client(), WithAppOverrides(map[string]AppOverride{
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
	gw, srv := newFakeShellBerthGateway(t, "admin-secret")
	store := newFakeAccountStore()
	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  srv.URL,
		AdminKey: "admin-secret",
		Timeout:  30 * time.Second,
	}, store, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	if p.SkillSandboxDir() != "/official" {
		t.Fatalf("SkillSandboxDir = %q, want /official", p.SkillSandboxDir())
	}

	ctx := t.Context()
	// 预先为两个业务准备不同内容的 /official 文件与残留脏文件（含点文件）。
	gw.writeOfficialFile("app-a", "demo/hello.txt", []byte("from-app-a"))
	gw.writeOfficialFile("app-b", "demo/hello.txt", []byte("from-app-b"))
	dirtyUser := "2022211234@ccnu.edu.cn"
	sbUser := encodeShellBerthUserID(dirtyUser)
	if !fakeSBUserRegexp.MatchString(sbUser) || len(sbUser) != 31 {
		t.Fatalf("invalid encoded user id: %q", sbUser)
	}
	dirtyDir := gw.workspaceDir("app-a", sbUser)
	if err := os.WriteFile(filepath.Join(dirtyDir, ".stale"), []byte("dirty"), 0o600); err != nil {
		t.Fatal(err)
	}

	// 1. Open 前置清场失败必须阻断并撤销令牌。
	gw.mu.Lock()
	gw.failNextClean = true
	gw.mu.Unlock()
	if _, err := p.Open(ctx, runtime.WorkspaceOpenRequest{AppID: "app-a", UserID: dirtyUser}); err == nil {
		t.Fatal("expected Open to fail when pre-clean fails")
	}
	if gw.revokeHits.Load() != 1 {
		t.Fatalf("expected token revocation on pre-clean failure, got %d", gw.revokeHits.Load())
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
	gw.mu.Lock()
	gotSecs := gw.lastBashSecs
	gw.mu.Unlock()
	if gotSecs != 30 {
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
	gw, srv := newFakeShellBerthGateway(t, "admin-secret")
	store := newFakeAccountStore()
	now := time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	clock := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return now
	}
	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  srv.URL,
		AdminKey: "admin-secret",
	}, store, srv.Client(), WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	ws, err := p.Open(ctx, runtime.WorkspaceOpenRequest{AppID: "mall", UserID: "u1"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = ws.Close() }()
	if gw.issueHits.Load() != 1 {
		t.Fatalf("issueHits after Open = %d, want 1", gw.issueHits.Load())
	}

	// 推进时钟至距离过期不足 2 分钟，触发自动续签；旧令牌延迟到 Close() 统一撤销，避免并发在途调用收到 401。
	mu.Lock()
	now = now.Add(14 * time.Minute)
	mu.Unlock()

	res, err := ws.Exec(ctx, runtime.ExecRequest{Command: "printf ok"})
	if err != nil || res.Stdout != "ok" {
		t.Fatalf("Exec after token refresh failed: %+v err=%v", res, err)
	}
	if gw.issueHits.Load() != 2 || gw.revokeHits.Load() != 0 {
		t.Fatalf("expected deferred revoke on refresh (issue=2, revoke=0), got issue=%d revoke=%d", gw.issueHits.Load(), gw.revokeHits.Load())
	}

	// Close 遇到清场失败时仍须返回错误并同时撤销新旧两枚令牌。
	gw.mu.Lock()
	gw.failNextClean = true
	gw.mu.Unlock()
	if err := ws.Close(); err == nil {
		t.Fatal("expected Close to return error when clean fails")
	}
	if gw.revokeHits.Load() != 2 {
		t.Fatalf("Close must revoke both active and retired tokens even when clean fails, got %d revokes", gw.revokeHits.Load())
	}
	gw.mu.Lock()
	remainingTokens := len(gw.tokens)
	gw.mu.Unlock()
	if remainingTokens != 0 {
		t.Fatalf("expected 0 active tokens after Close, got %d", remainingTokens)
	}
}

func TestShellBerthChunkedWriteOver1MiB(t *testing.T) {
	gw, srv := newFakeShellBerthGateway(t, "admin-secret")
	store := newFakeAccountStore()
	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  srv.URL,
		AdminKey: "admin-secret",
	}, store, srv.Client())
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

	wsDir := gw.workspaceDir("mall", encodeShellBerthUserID("u1"))
	got, err := os.ReadFile(filepath.Join(wsDir, "nested", "big.bin"))
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("merged file mismatch: len(got)=%d want=%d err=%v", len(got), len(payload), err)
	}
	// 验证临时分片目录已清理。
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
	_, srv := newFakeShellBerthGateway(t, "admin-secret")
	store := newFakeAccountStore()
	s3 := newFakeS3Client()
	// 模拟 ShellBerth POST /v1/apps 创建的空目录标记对象及历史陈旧文件。
	s3.objects["mall/official/"] = nil
	s3.objects["mall/official/legacy/old.txt"] = []byte("old")

	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:     srv.URL,
		AdminKey:    "admin-secret",
		OfficialDir: "/custom-skills", // 自定义容器内挂载目录，S3 键前缀仍应固定为 <app_id>/official/
	}, store, srv.Client(), WithAppsS3Client(s3, ""))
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
	if _, ok := s3.objects["mall/official/"]; !ok {
		t.Fatal("root directory marker mall/official/ must be preserved")
	}
	if _, ok := s3.objects["mall/official/legacy/old.txt"]; ok {
		t.Fatal("stale skill file was not deleted")
	}
	if string(s3.objects["mall/official/pdf-parse/SKILL.md"]) != "# pdf" ||
		string(s3.objects["mall/official/order-report/scripts/gen.py"]) != "print('ok')" {
		t.Fatalf("unexpected synced objects: %v", s3.objects)
	}
	lastPut, firstDel := -1, len(s3.ops)
	for i, op := range s3.ops {
		if strings.HasPrefix(op, "put:") {
			lastPut = i
		}
		if strings.HasPrefix(op, "del:") && firstDel == len(s3.ops) {
			firstDel = i
		}
	}
	if lastPut >= firstDel {
		t.Fatalf("expected all puts before deletes, ops=%v", s3.ops)
	}

	// 上传失败时不得提前删除任何已有文件。
	s3.failPutKey = "mall/official/order-report/SKILL.md"
	s3.failPutErr = errors.New("s3 write error")
	s3.deletedKeys = nil
	if err := p.SyncAppSkills(ctx, "mall", []string{privDir}); err == nil {
		t.Fatal("expected SyncAppSkills error on put failure")
	}
	if len(s3.deletedKeys) != 0 {
		t.Fatalf("must not delete stale keys when upload fails: %v", s3.deletedKeys)
	}
	s3.failPutKey = ""

	// 同步空目录清单时删掉业务文件，但根目录标记依然保留。
	if err := p.SyncAppSkills(ctx, "mall", nil); err != nil {
		t.Fatalf("SyncAppSkills(empty) failed: %v", err)
	}
	if _, ok := s3.objects["mall/official/"]; !ok || len(s3.objects) != 1 {
		t.Fatalf("expected only root marker left, got %v", s3.objects)
	}
}

func TestShellBerthCleanupStaleAccountsIsNoOp(t *testing.T) {
	_, srv := newFakeShellBerthGateway(t, "admin-secret")
	store := newFakeAccountStore()
	_, _ = store.GetOrCreateSandboxAccount(t.Context(), "mall", "u1", func(context.Context) (storage.SandboxAccount, error) {
		return storage.SandboxAccount{AccountID: "mall:u_1", UpdatedAt: time.Now().AddDate(0, 0, -60)}, nil
	})
	p, err := NewShellBerthProvider(config.ShellBerthConfig{
		BaseURL:  srv.URL,
		AdminKey: "admin-secret",
	}, store, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	removed, err := p.CleanupStaleAccounts(t.Context(), time.Now().AddDate(0, 0, -30))
	if err != nil || removed != 0 || len(store.deleted) != 0 {
		t.Fatalf("CleanupStaleAccounts = (%d, %v), deleted=%v, want safe no-op", removed, err, store.deleted)
	}
}
