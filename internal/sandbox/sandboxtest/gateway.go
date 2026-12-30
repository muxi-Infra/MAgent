// Package sandboxtest 提供符合 ShellBerth v3 OpenAPI 契约的测试假网关、目录映射型 S3 桶与账号存储替身，
// 供 internal/sandbox 单元测试与 test/ 端到端集成测试共同复用。
package sandboxtest

import (
	"bytes"
	"context"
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
)

const (
	adminHeader     = "X-Sandbox-Admin-Key"
	appKeyHeader    = "X-Sandbox-App-Key"
	maxCommandBytes = 32 << 10
	maxChunkBytes   = 1 << 20
)

var validUserRegexp = regexp.MustCompile(`^[a-z][a-z0-9_]{0,30}$`)

type tokenGrant struct {
	appID  string
	userID string
	scopes map[string]bool
}

// Gateway 模拟 ShellBerth v3 Gateway（三层鉴权、互斥请求头、1 MiB 写入上限、令牌吊销与本地目录执行）。
type Gateway struct {
	Server *httptest.Server
	S3     *DirS3

	adminKey string
	rootDir  string

	CreateAppHits atomic.Int32
	RotateHits    atomic.Int32
	IssueHits     atomic.Int32
	RevokeHits    atomic.Int32

	mu              sync.Mutex
	apps            map[string]string
	appByKey        map[string]string
	users           map[string]map[string]bool
	tokens          map[string]tokenGrant
	tokenSeq        int
	lastBashSecs    int
	failNextClean   bool
	tokenTTLSeconds int
}

// NewGateway 创建并启动一个绑定到 t.TempDir() 与 t.Cleanup 的 ShellBerth v3 测试网关。
func NewGateway(t *testing.T, adminKey string) *Gateway {
	t.Helper()
	rootDir := t.TempDir()
	g := &Gateway{
		adminKey: adminKey,
		rootDir:  rootDir,
		S3:       newDirS3(filepath.Join(rootDir, "apps")),
		apps:     make(map[string]string),
		appByKey: make(map[string]string),
		users:    make(map[string]map[string]bool),
		tokens:   make(map[string]tokenGrant),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /v1/apps", g.handleCreateApp)
	mux.HandleFunc("POST /v1/apps/rotate-key", g.handleRotateKey)
	mux.HandleFunc("POST /v1/users", g.handleCreateUser)
	mux.HandleFunc("POST /v1/auth/token", g.handleIssueToken)
	mux.HandleFunc("DELETE /v1/auth/token", g.handleRevokeToken)
	mux.HandleFunc("POST /v1/tools/bash", g.handleBash)
	mux.HandleFunc("POST /v1/tools/file/read", g.handleFileRead)
	mux.HandleFunc("POST /v1/tools/file/write", g.handleFileWrite)

	g.Server = httptest.NewServer(mux)
	t.Cleanup(g.Server.Close)
	return g
}

// PreRegisterApp 在网关中预先注册一个已存在的 ShellBerth 应用（用于测试 409 与 sandboxAppKey 覆盖复用）。
func (g *Gateway) PreRegisterApp(appID, appKey string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.apps[appID] = appKey
	g.appByKey[appKey] = appID
	_ = os.MkdirAll(filepath.Join(g.rootDir, "apps", appID, "official"), 0o700)
}

// SetFailNextClean 控制下一次工作区清场 bash 命令返回 503。
func (g *Gateway) SetFailNextClean(v bool) {
	g.mu.Lock()
	g.failNextClean = v
	g.mu.Unlock()
}

// SetTokenTTLSeconds 设置 /v1/auth/token 返回的 expires_in 秒数（<=0 时默认 900）。
func (g *Gateway) SetTokenTTLSeconds(secs int) {
	g.mu.Lock()
	g.tokenTTLSeconds = secs
	g.mu.Unlock()
}

// LastBashSecs 返回最近一次 bash 工具请求的 timeout_seconds。
func (g *Gateway) LastBashSecs() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.lastBashSecs
}

// ActiveTokenCount 返回当前未吊销的 Bearer 令牌数。
func (g *Gateway) ActiveTokenCount() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.tokens)
}

// AppUsers 返回指定应用下已创建的所有 ShellBerth user_id。
func (g *Gateway) AppUsers(appID string) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	out := make([]string, 0, len(g.users[appID]))
	for u := range g.users[appID] {
		out = append(out, u)
	}
	return out
}

// WorkspaceDir 返回指定应用与用户在宿主机临时目录中的物理 /workspace 路径。
func (g *Gateway) WorkspaceDir(appID, userID string) string {
	dir := filepath.Join(g.rootDir, "workspaces", appID, userID)
	_ = os.MkdirAll(dir, 0o700)
	return dir
}

// OfficialDir 返回指定应用在宿主机临时目录中的物理 /official 路径。
func (g *Gateway) OfficialDir(appID string) string {
	dir := filepath.Join(g.rootDir, "apps", appID, "official")
	_ = os.MkdirAll(dir, 0o700)
	return dir
}

// WriteOfficialFile 直接向测试网关指定应用的 /official 目录写入只读技能测试文件。
func (g *Gateway) WriteOfficialFile(t *testing.T, appID, rel string, content []byte) {
	t.Helper()
	full := filepath.Join(g.OfficialDir(appID), filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, content, 0o600); err != nil {
		t.Fatal(err)
	}
}

func authCount(r *http.Request) int {
	n := 0
	if r.Header.Get(adminHeader) != "" {
		n++
	}
	if r.Header.Get(appKeyHeader) != "" {
		n++
	}
	if r.Header.Get("Authorization") != "" {
		n++
	}
	return n
}

func (g *Gateway) handleCreateApp(w http.ResponseWriter, r *http.Request) {
	g.CreateAppHits.Add(1)
	if authCount(r) != 1 || r.Header.Get(adminHeader) != g.adminKey {
		writeErr(w, http.StatusUnauthorized, "unauthorized", "invalid admin key")
		return
	}
	var in struct {
		AppID string `json:"app_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || !config.ValidShellBerthAppID(in.AppID) {
		writeErr(w, http.StatusBadRequest, "invalid_app", "invalid app_id")
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if _, exists := g.apps[in.AppID]; exists {
		writeErr(w, http.StatusConflict, "app_exists", "app already exists")
		return
	}
	key := "sb-app-key-" + in.AppID
	g.apps[in.AppID] = key
	g.appByKey[key] = in.AppID
	_ = os.MkdirAll(filepath.Join(g.rootDir, "apps", in.AppID, "official"), 0o700)
	writeJSON(w, http.StatusCreated, map[string]string{"app_id": in.AppID, "app_key": key})
}

func (g *Gateway) handleRotateKey(w http.ResponseWriter, _ *http.Request) {
	g.RotateHits.Add(1)
	writeErr(w, http.StatusInternalServerError, "unexpected_rotate", "rotate-key must never be called automatically")
}

func (g *Gateway) authApp(w http.ResponseWriter, r *http.Request) (string, bool) {
	if authCount(r) != 1 {
		writeErr(w, http.StatusUnauthorized, "unauthorized", "mixed auth headers")
		return "", false
	}
	key := r.Header.Get(appKeyHeader)
	g.mu.Lock()
	appID, ok := g.appByKey[key]
	g.mu.Unlock()
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized", "invalid app key")
		return "", false
	}
	return appID, true
}

func (g *Gateway) handleCreateUser(w http.ResponseWriter, r *http.Request) {
	appID, ok := g.authApp(w, r)
	if !ok {
		return
	}
	var in struct {
		UserID string `json:"user_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || !validUserRegexp.MatchString(in.UserID) {
		writeErr(w, http.StatusBadRequest, "invalid_user", "invalid user_id")
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.users[appID] == nil {
		g.users[appID] = make(map[string]bool)
	}
	if g.users[appID][in.UserID] {
		writeErr(w, http.StatusConflict, "user_exists", "user exists")
		return
	}
	g.users[appID][in.UserID] = true
	_ = g.WorkspaceDir(appID, in.UserID)
	writeJSON(w, http.StatusCreated, map[string]string{"app_id": appID, "user_id": in.UserID})
}

func (g *Gateway) handleIssueToken(w http.ResponseWriter, r *http.Request) {
	g.IssueHits.Add(1)
	appID, ok := g.authApp(w, r)
	if !ok {
		return
	}
	var in struct {
		UserID string   `json:"user_id"`
		Scopes []string `json:"scopes"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || !validUserRegexp.MatchString(in.UserID) {
		writeErr(w, http.StatusBadRequest, "invalid_user", "invalid user_id")
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.users[appID][in.UserID] {
		writeErr(w, http.StatusNotFound, "user_not_found", "user not found")
		return
	}
	scopes := make(map[string]bool, len(in.Scopes))
	for _, sc := range in.Scopes {
		scopes[sc] = true
	}
	g.tokenSeq++
	tok := fmt.Sprintf("bearer-%s-%d", appID, g.tokenSeq)
	g.tokens[tok] = tokenGrant{appID: appID, userID: in.UserID, scopes: scopes}
	ttl := g.tokenTTLSeconds
	if ttl <= 0 {
		ttl = 900
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token": tok,
		"token_type":   "Bearer",
		"expires_in":   ttl,
		"app_id":       appID,
		"user_id":      in.UserID,
		"scopes":       in.Scopes,
	})
}

func (g *Gateway) authBearer(w http.ResponseWriter, r *http.Request, scope string) (string, tokenGrant, bool) {
	if authCount(r) != 1 {
		writeErr(w, http.StatusUnauthorized, "unauthorized", "mixed auth headers")
		return "", tokenGrant{}, false
	}
	raw := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
	if raw == r.Header.Get("Authorization") || raw == "" {
		writeErr(w, http.StatusUnauthorized, "unauthorized", "missing bearer")
		return "", tokenGrant{}, false
	}
	g.mu.Lock()
	grant, ok := g.tokens[raw]
	g.mu.Unlock()
	if !ok {
		writeErr(w, http.StatusUnauthorized, "unauthorized", "unknown token")
		return "", tokenGrant{}, false
	}
	if scope != "" && !grant.scopes[scope] {
		writeErr(w, http.StatusForbidden, "insufficient_scope", "missing scope")
		return "", tokenGrant{}, false
	}
	return raw, grant, true
}

func (g *Gateway) handleRevokeToken(w http.ResponseWriter, r *http.Request) {
	g.RevokeHits.Add(1)
	raw, _, ok := g.authBearer(w, r, "")
	if !ok {
		return
	}
	g.mu.Lock()
	delete(g.tokens, raw)
	g.mu.Unlock()
	w.WriteHeader(http.StatusNoContent)
}

func (g *Gateway) handleBash(w http.ResponseWriter, r *http.Request) {
	_, grant, ok := g.authBearer(w, r, "bash")
	if !ok {
		return
	}
	var in struct {
		Command        string `json:"command"`
		TimeoutSeconds int    `json:"timeout_seconds"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.TimeoutSeconds < 1 || in.TimeoutSeconds > 30 || len(in.Command) > maxCommandBytes {
		writeErr(w, http.StatusBadRequest, "invalid_command", "bad command or timeout")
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
		writeErr(w, http.StatusServiceUnavailable, "workspace_unavailable", "simulated clean failure")
		return
	}

	wsDir := g.WorkspaceDir(grant.appID, grant.userID)
	offDir := g.OfficialDir(grant.appID)

	if strings.TrimSpace(in.Command) == "find /workspace -mindepth 1 -delete" {
		entries, err := os.ReadDir(wsDir)
		if err != nil {
			writeErr(w, http.StatusBadGateway, "execution_failed", err.Error())
			return
		}
		for _, entry := range entries {
			_ = os.RemoveAll(filepath.Join(wsDir, entry.Name()))
		}
		writeJSON(w, http.StatusOK, map[string]any{"output": "", "exit_code": 0, "truncated": false})
		return
	}
	if strings.Contains(in.Command, ".magent-stage-") && strings.Contains(in.Command, "cat --") {
		if err := emulateChunkMerge(wsDir, in.Command); err != nil {
			writeJSON(w, http.StatusOK, map[string]any{"output": err.Error(), "exit_code": 1, "truncated": false})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"output": "", "exit_code": 0, "truncated": false})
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
			writeErr(w, http.StatusBadGateway, "execution_failed", err.Error())
			return
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"output": string(out), "exit_code": exitCode, "truncated": false})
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

func (g *Gateway) handleFileRead(w http.ResponseWriter, r *http.Request) {
	_, grant, ok := g.authBearer(w, r, "file_read")
	if !ok {
		return
	}
	var in struct {
		Path     string `json:"path"`
		Encoding string `json:"encoding"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid_json", "bad json")
		return
	}
	var hostPath string
	switch {
	case strings.HasPrefix(in.Path, "/workspace/"):
		hostPath = filepath.Join(g.WorkspaceDir(grant.appID, grant.userID), filepath.FromSlash(strings.TrimPrefix(in.Path, "/workspace/")))
	case strings.HasPrefix(in.Path, "/official/"):
		hostPath = filepath.Join(g.OfficialDir(grant.appID), filepath.FromSlash(strings.TrimPrefix(in.Path, "/official/")))
	default:
		writeErr(w, http.StatusForbidden, "forbidden_path", "forbidden")
		return
	}
	raw, err := os.ReadFile(hostPath)
	if err != nil {
		if os.IsNotExist(err) {
			writeErr(w, http.StatusNotFound, "file_not_found", "not found")
			return
		}
		writeErr(w, http.StatusBadGateway, "execution_failed", err.Error())
		return
	}
	content := string(raw)
	if in.Encoding == "base64" {
		content = base64.StdEncoding.EncodeToString(raw)
	}
	writeJSON(w, http.StatusOK, map[string]any{"path": in.Path, "encoding": in.Encoding, "content": content, "bytes": len(raw)})
}

func (g *Gateway) handleFileWrite(w http.ResponseWriter, r *http.Request) {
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
		writeErr(w, http.StatusBadRequest, "invalid_json", "bad json")
		return
	}
	if !strings.HasPrefix(in.Path, "/workspace/") {
		writeErr(w, http.StatusForbidden, "forbidden_path", "write only allowed under /workspace")
		return
	}
	var data []byte
	var err error
	if in.Encoding == "base64" {
		data, err = base64.StdEncoding.Strict().DecodeString(in.Content)
		if err != nil {
			writeErr(w, http.StatusBadRequest, "invalid_content", "bad base64")
			return
		}
	} else {
		data = []byte(in.Content)
	}
	if len(data) > maxChunkBytes {
		writeErr(w, http.StatusRequestEntityTooLarge, "payload_too_large", "exceeds 1 MiB")
		return
	}
	hostPath := filepath.Join(g.WorkspaceDir(grant.appID, grant.userID), filepath.FromSlash(strings.TrimPrefix(in.Path, "/workspace/")))
	if err := os.MkdirAll(filepath.Dir(hostPath), 0o700); err != nil {
		writeErr(w, http.StatusBadGateway, "execution_failed", err.Error())
		return
	}
	if err := os.WriteFile(hostPath, data, 0o600); err != nil {
		writeErr(w, http.StatusBadGateway, "execution_failed", err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"path": in.Path, "bytes": len(data)})
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeErr(w http.ResponseWriter, status int, code, msg string) {
	writeJSON(w, status, map[string]string{"code": code, "message": msg})
}

// DirS3 实现 storage.ObjectClient，同时记录内存对象/操作序列并将非目录标记对象落盘到 Gateway 的 apps 目录。
type DirS3 struct {
	rootDir string

	mu          sync.Mutex
	Objects     map[string][]byte
	Ops         []string
	FailPutKey  string
	FailPutErr  error
	DeletedKeys []string
}

func newDirS3(rootDir string) *DirS3 {
	return &DirS3{
		rootDir: rootDir,
		Objects: make(map[string][]byte),
	}
}

func (s *DirS3) PutObject(_ context.Context, key string, body io.Reader, _ int64) error {
	raw, err := io.ReadAll(body)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Ops = append(s.Ops, "put:"+key)
	if s.FailPutKey != "" && key == s.FailPutKey {
		return s.FailPutErr
	}
	s.Objects[key] = raw
	if s.rootDir != "" && !strings.HasSuffix(key, "/") {
		dst := filepath.Join(s.rootDir, filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(dst), 0o700); err != nil {
			return err
		}
		if err := os.WriteFile(dst, raw, 0o600); err != nil {
			return err
		}
	}
	return nil
}

func (s *DirS3) GetObject(_ context.Context, key string) (io.ReadCloser, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, ok := s.Objects[key]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return io.NopCloser(bytes.NewReader(raw)), nil
}

func (s *DirS3) ListKeysPage(_ context.Context, prefix, continuationToken string, maxKeys int) (storage.ListKeysResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys []string
	for k := range s.Objects {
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

func (s *DirS3) DeleteKeys(_ context.Context, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, k := range keys {
		s.Ops = append(s.Ops, "del:"+k)
		s.DeletedKeys = append(s.DeletedKeys, k)
		delete(s.Objects, k)
		if s.rootDir != "" && !strings.HasSuffix(k, "/") {
			_ = os.Remove(filepath.Join(s.rootDir, filepath.FromSlash(k)))
		}
	}
	return nil
}

// AccountStore 模拟 platform_sandbox_apps 与 platform_sandbox_accounts 的最小内存持久层。
type AccountStore struct {
	mu       sync.Mutex
	apps     map[string]storage.SandboxApp
	accounts map[[2]string]storage.SandboxAccount
	byID     map[string][2]string
	Touched  []string
	Deleted  []string
}

// NewAccountStore 创建内存版沙箱应用与账号映射存储替身。
func NewAccountStore() *AccountStore {
	return &AccountStore{
		apps:     make(map[string]storage.SandboxApp),
		accounts: make(map[[2]string]storage.SandboxAccount),
		byID:     make(map[string][2]string),
	}
}

func (s *AccountStore) GetOrCreateSandboxApp(ctx context.Context, appID string, initFn func(context.Context) (storage.SandboxApp, error)) (storage.SandboxApp, error) {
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

func (s *AccountStore) GetOrCreateSandboxAccount(ctx context.Context, appID, userID string, initFn func(context.Context) (storage.SandboxAccount, error)) (storage.SandboxAccount, error) {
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

func (s *AccountStore) TouchSandboxAccount(_ context.Context, accountID string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key, ok := s.byID[accountID]
	if !ok {
		return storage.ErrNotFound
	}
	acct := s.accounts[key]
	acct.UpdatedAt = at
	s.accounts[key] = acct
	s.Touched = append(s.Touched, accountID)
	return nil
}

func (s *AccountStore) ListStaleSandboxAccounts(_ context.Context, inactiveBefore time.Time) ([]storage.SandboxAccount, error) {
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

func (s *AccountStore) DeleteSandboxAccount(_ context.Context, accountID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	key, ok := s.byID[accountID]
	if !ok {
		return storage.ErrNotFound
	}
	delete(s.byID, accountID)
	delete(s.accounts, key)
	s.Deleted = append(s.Deleted, accountID)
	return nil
}
