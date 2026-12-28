package registry

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/internal/config"
)

const (
	defaultSkillHTTPTimeout    = 15 * time.Second
	maxSkillDownloadBytes      = 50 << 20  // 50 MiB 压缩包下载上限
	maxSkillExtractedBytes     = 100 << 20 // 100 MiB 解压后总大小上限（防 zip bomb）
	maxSkillExtractedFiles     = 1024
	skillAuthTokenRefreshSkew  = 30 * time.Second
	defaultSkillTokenTTLSecond = 18000
)

type cachedSkillToken struct {
	token  string
	expiry time.Time
}

// Nacos3xSkillClient 基于 net/http 对接 Nacos 3.2+ Skill Registry Open API，
// 支持按节点缓存登录鉴权令牌与 401/403 自动刷新、多节点故障转移、版本查询与防 zip-slip 安全解压下载。
type Nacos3xSkillClient struct {
	baseURLs   []string
	defaultNS  string
	username   string
	password   string
	httpClient *http.Client
	nowFn      func() time.Time

	tokenMu sync.Mutex
	tokens  map[string]cachedSkillToken
}

var _ SkillRegistryClient = (*Nacos3xSkillClient)(nil)

// NewNacos3xSkillClient 构造 Nacos 3.2+ Skill Registry HTTP 客户端。
func NewNacos3xSkillClient(cfg config.NacosConfig, httpClient *http.Client) (*Nacos3xSkillClient, error) {
	baseURLs, err := parseNacosHTTPBaseURLs(cfg.ServerAddr)
	if err != nil {
		return nil, err
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultSkillHTTPTimeout}
	}
	return &Nacos3xSkillClient{
		baseURLs:   baseURLs,
		defaultNS:  strings.TrimSpace(cfg.Namespace),
		username:   strings.TrimSpace(cfg.Username),
		password:   cfg.Password,
		httpClient: httpClient,
		nowFn:      time.Now,
		tokens:     make(map[string]cachedSkillToken, len(baseURLs)),
	}, nil
}

func (c *Nacos3xSkillClient) now() time.Time {
	if c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

func (c *Nacos3xSkillClient) resolveNS(namespace string) string {
	ns := strings.TrimSpace(namespace)
	if ns != "" {
		return ns
	}
	return c.defaultNS
}

// ResolveVersion 查询 Nacos 3.2+ Skill 详情接口并返回版本哈希标识。
func (c *Nacos3xSkillClient) ResolveVersion(ctx context.Context, namespace, group, skillName string) (string, error) {
	skillName = strings.TrimSpace(skillName)
	if skillName == "" {
		return "", fmt.Errorf("%w: skillName is required", ErrInvalidArgument)
	}
	q := url.Values{}
	if ns := c.resolveNS(namespace); ns != "" {
		q.Set("namespaceId", ns)
	}
	q.Set("name", skillName)
	if g := strings.TrimSpace(group); g != "" {
		q.Set("group", g)
	}

	body, status, err := c.doAuthedGET(ctx, "/v3/ai/skill/detail", q)
	if err != nil {
		return "", err
	}
	if status == http.StatusNotFound {
		return "", fmt.Errorf("%w: skill %q", ErrNotFound, skillName)
	}
	if status < 200 || status >= 300 {
		return "", fmt.Errorf("registry: nacos skill detail HTTP %d: %s", status, truncateSnippet(body, 256))
	}

	ver, found, err := extractSkillVersionFromJSON(body)
	if err != nil {
		return "", err
	}
	if !found {
		return "", fmt.Errorf("%w: skill %q", ErrNotFound, skillName)
	}
	return ver, nil
}

// DownloadSkill 下载指定版本的 Skill 包并安全解压至 destDir（防 zip-slip 与 zip bomb）。
func (c *Nacos3xSkillClient) DownloadSkill(ctx context.Context, namespace, group, skillName, versionHash, destDir string) error {
	skillName = strings.TrimSpace(skillName)
	if skillName == "" || strings.TrimSpace(destDir) == "" {
		return fmt.Errorf("%w: skillName and destDir are required", ErrInvalidArgument)
	}
	q := url.Values{}
	if ns := c.resolveNS(namespace); ns != "" {
		q.Set("namespaceId", ns)
	}
	q.Set("name", skillName)
	if g := strings.TrimSpace(group); g != "" {
		q.Set("group", g)
	}
	if v := strings.TrimSpace(versionHash); v != "" {
		q.Set("version", v)
	}

	body, status, err := c.doAuthedGET(ctx, "/v3/ai/skill/download", q)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound {
		return fmt.Errorf("%w: skill %q version %q", ErrNotFound, skillName, versionHash)
	}
	if status < 200 || status >= 300 {
		return fmt.Errorf("registry: nacos skill download HTTP %d: %s", status, truncateSnippet(body, 256))
	}
	if len(body) == 0 {
		return fmt.Errorf("registry: nacos skill download returned empty body for %q", skillName)
	}

	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return fmt.Errorf("registry: mkdir skill destDir: %w", err)
	}

	// 1. 若响应为标准 Zip 压缩包（PK 魔数），执行带 zip-slip 与体积上限校验的安全解压。
	if len(body) >= 4 && body[0] == 'P' && body[1] == 'K' && body[2] == 0x03 && body[3] == 0x04 {
		return extractZipSafely(body, destDir)
	}

	// 2. 兼容返回 JSON（含 skillMd / content 字段）或纯 Markdown 文本的简化服务端实现；
	// 若为 JSON 信封，必须先校验 Nacos 业务错误码且存在 Markdown 内容字段，禁止将错误 JSON 静默写入 SKILL.md。
	content := body
	if trimmed := bytes.TrimSpace(body); len(trimmed) > 0 && trimmed[0] == '{' {
		md, err := parseSkillDownloadJSON(trimmed, skillName)
		if err != nil {
			return err
		}
		content = []byte(md)
	}
	return os.WriteFile(filepath.Join(destDir, "SKILL.md"), content, 0o644)
}

func (c *Nacos3xSkillClient) doAuthedGET(ctx context.Context, apiPath string, q url.Values) ([]byte, int, error) {
	var (
		lastBody   []byte
		lastStatus int
		lastErr    error
	)
	for _, baseURL := range c.baseURLs {
		body, status, err := c.doSingleBaseGET(ctx, baseURL, apiPath, q)
		if err == nil && status < http.StatusInternalServerError {
			return body, status, nil
		}
		lastBody, lastStatus, lastErr = body, status, err
		if ctx.Err() != nil {
			return nil, 0, ctx.Err()
		}
	}
	if lastErr != nil {
		return nil, 0, lastErr
	}
	return lastBody, lastStatus, nil
}

func (c *Nacos3xSkillClient) doSingleBaseGET(ctx context.Context, baseURL, apiPath string, q url.Values) ([]byte, int, error) {
	for attempt := 0; attempt < 2; attempt++ {
		token, err := c.getAccessToken(ctx, baseURL, attempt > 0)
		if err != nil {
			return nil, 0, err
		}
		reqURL := baseURL + apiPath
		params := make(url.Values, len(q)+1)
		for k, v := range q {
			params[k] = append([]string(nil), v...)
		}
		if token != "" {
			params.Set("accessToken", token)
		}
		if encoded := params.Encode(); encoded != "" {
			reqURL += "?" + encoded
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			return nil, 0, err
		}
		if token != "" {
			req.Header.Set("accessToken", token)
		}

		resp, err := c.httpClient.Do(req)
		if err != nil {
			return nil, 0, fmt.Errorf("registry: nacos skill http request: %w", sanitizeURLError(err, baseURL+apiPath))
		}
		body, readErr := readBodyWithLimit(resp.Body, maxSkillDownloadBytes)
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, resp.StatusCode, readErr
		}

		// 若开启鉴权且遇到 401/403，刷新一次 accessToken 后重试。
		if (resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden) && c.username != "" && attempt == 0 {
			c.invalidateToken(baseURL)
			continue
		}
		return body, resp.StatusCode, nil
	}
	return nil, http.StatusUnauthorized, fmt.Errorf("registry: nacos skill auth failed after token refresh")
}

func (c *Nacos3xSkillClient) invalidateToken(baseURL string) {
	c.tokenMu.Lock()
	delete(c.tokens, baseURL)
	c.tokenMu.Unlock()
}

func (c *Nacos3xSkillClient) getAccessToken(ctx context.Context, baseURL string, forceRefresh bool) (string, error) {
	if c.username == "" {
		return "", nil
	}
	now := c.now()
	c.tokenMu.Lock()
	if cached, ok := c.tokens[baseURL]; !forceRefresh && ok && cached.token != "" && now.Add(skillAuthTokenRefreshSkew).Before(cached.expiry) {
		c.tokenMu.Unlock()
		return cached.token, nil
	}
	c.tokenMu.Unlock()

	form := url.Values{}
	form.Set("username", c.username)
	form.Set("password", c.password)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/v1/auth/login", strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("registry: nacos login request: %w", sanitizeURLError(err, baseURL+"/v1/auth/login"))
	}
	body, readErr := readBodyWithLimit(resp.Body, 1<<20)
	_ = resp.Body.Close()
	if readErr != nil {
		return "", readErr
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("registry: nacos login HTTP %d", resp.StatusCode)
	}

	var loginResp struct {
		AccessToken string `json:"accessToken"`
		TokenTTL    int64  `json:"tokenTtl"`
	}
	if err := json.Unmarshal(body, &loginResp); err != nil || strings.TrimSpace(loginResp.AccessToken) == "" {
		return "", fmt.Errorf("registry: nacos login response missing accessToken")
	}
	ttlSec := loginResp.TokenTTL
	if ttlSec <= 0 {
		ttlSec = defaultSkillTokenTTLSecond
	}

	c.tokenMu.Lock()
	c.tokens[baseURL] = cachedSkillToken{
		token:  loginResp.AccessToken,
		expiry: c.now().Add(time.Duration(ttlSec) * time.Second),
	}
	c.tokenMu.Unlock()
	return loginResp.AccessToken, nil
}

// sanitizeURLError 脱敏 *url.Error 中的 URL 查询串，防止 accessToken 泄漏至日志或 RuntimeStatus 接口。
func sanitizeURLError(err error, safeURL string) error {
	var ue *url.Error
	if errors.As(err, &ue) && ue != nil {
		return &url.Error{
			Op:  ue.Op,
			URL: safeURL,
			Err: ue.Err,
		}
	}
	return err
}

func extractSkillVersionFromJSON(raw []byte) (version string, found bool, err error) {
	var envelope map[string]any
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return "", false, fmt.Errorf("registry: decode nacos skill detail json: %w", err)
	}
	if codeVal, ok := envelope["code"].(float64); ok && int(codeVal) != 0 && int(codeVal) != 200 {
		if int(codeVal) == 404 || int(codeVal) == 20004 {
			return "", false, nil
		}
		msg, _ := envelope["message"].(string)
		return "", false, fmt.Errorf("registry: nacos skill detail error code=%d msg=%s", int(codeVal), msg)
	}

	target := envelope
	if dataRaw, hasData := envelope["data"]; hasData {
		if dataRaw == nil {
			return "", false, nil
		}
		if m, ok := dataRaw.(map[string]any); ok {
			target = m
		}
	}

	for _, key := range []string{"versionHash", "version_hash", "version", "md5", "contentHash", "latestVersion", "updateTime"} {
		if v, ok := target[key]; ok && v != nil {
			s := strings.TrimSpace(fmt.Sprint(v))
			if s != "" && s != "<nil>" {
				return s, true, nil
			}
		}
	}
	// 若响应存在 data 但未提供显式版本字段，则以规范化内容 SHA-256 兜底生成稳定版本哈希。
	if len(target) == 0 {
		return "", false, nil
	}
	sum := sha256.Sum256(raw)
	return "sha256-" + hex.EncodeToString(sum[:8]), true, nil
}

func parseSkillDownloadJSON(raw []byte, skillName string) (string, error) {
	var envelope map[string]any
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return "", fmt.Errorf("registry: invalid json skill download response for %q: %w", skillName, err)
	}
	if codeVal, ok := envelope["code"].(float64); ok && int(codeVal) != 0 && int(codeVal) != 200 {
		if int(codeVal) == 404 || int(codeVal) == 20004 {
			return "", fmt.Errorf("%w: skill %q", ErrNotFound, skillName)
		}
		msg, _ := envelope["message"].(string)
		return "", fmt.Errorf("registry: nacos skill download error code=%d msg=%s", int(codeVal), msg)
	}
	target := envelope
	if dataRaw, hasData := envelope["data"]; hasData {
		if dataRaw == nil {
			return "", fmt.Errorf("%w: skill %q", ErrNotFound, skillName)
		}
		if m, ok := dataRaw.(map[string]any); ok {
			target = m
		}
	}
	for _, key := range []string{"skillMd", "content", "markdown"} {
		if s, ok := target[key].(string); ok && strings.TrimSpace(s) != "" {
			return s, nil
		}
	}
	return "", fmt.Errorf("registry: nacos skill download json for %q missing markdown content", skillName)
}

// extractZipSafely 解压 Skill zip 包，严格拦截 zip-slip 路径穿越、符号链接、绝对路径与 zip bomb。
func extractZipSafely(data []byte, destDir string) error {
	zr, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return fmt.Errorf("registry: open skill zip: %w", err)
	}
	if len(zr.File) > maxSkillExtractedFiles {
		return fmt.Errorf("%w: skill zip exceeds max file count (%d)", ErrConfigValidation, maxSkillExtractedFiles)
	}

	cleanDest, err := filepath.Abs(destDir)
	if err != nil {
		return err
	}
	destPrefix := cleanDest + string(os.PathSeparator)

	var totalBytes int64
	for _, f := range zr.File {
		if f.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: skill zip contains forbidden symlink %q", ErrConfigValidation, f.Name)
		}
		if strings.Contains(f.Name, "\\") || filepath.IsAbs(f.Name) || strings.HasPrefix(f.Name, "/") {
			return fmt.Errorf("%w: skill zip contains illegal path %q", ErrConfigValidation, f.Name)
		}

		targetPath := filepath.Clean(filepath.Join(cleanDest, f.Name))
		if targetPath != cleanDest && !strings.HasPrefix(targetPath, destPrefix) {
			return fmt.Errorf("%w: skill zip entry %q escapes destination directory", ErrConfigValidation, f.Name)
		}

		if f.FileInfo().IsDir() {
			if err := os.MkdirAll(targetPath, 0o755); err != nil {
				return err
			}
			continue
		}

		if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
			return err
		}
		rc, err := f.Open()
		if err != nil {
			return err
		}
		remaining := maxSkillExtractedBytes - totalBytes
		if remaining < 0 {
			_ = rc.Close()
			return fmt.Errorf("%w: skill zip exceeds max extracted size", ErrConfigValidation)
		}
		out, err := os.OpenFile(targetPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
		if err != nil {
			_ = rc.Close()
			return err
		}
		n, copyErr := io.Copy(out, io.LimitReader(rc, remaining+1))
		closeOutErr := out.Close()
		_ = rc.Close()
		if copyErr != nil {
			return copyErr
		}
		if closeOutErr != nil {
			return closeOutErr
		}
		totalBytes += n
		if totalBytes > maxSkillExtractedBytes {
			return fmt.Errorf("%w: skill zip exceeds max extracted size (%d bytes)", ErrConfigValidation, maxSkillExtractedBytes)
		}
	}
	return nil
}

func readBodyWithLimit(r io.Reader, maxBytes int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("registry: response body exceeds limit (%d bytes)", maxBytes)
	}
	return data, nil
}

func parseNacosHTTPBaseURLs(serverAddr string) ([]string, error) {
	servers, err := parseNacosServerConfigs(serverAddr)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(servers))
	for _, s := range servers {
		ctxPath := strings.TrimRight(s.ContextPath, "/")
		if ctxPath == "" {
			ctxPath = "/nacos"
		}
		out = append(out, fmt.Sprintf("%s://%s%s", s.Scheme, net.JoinHostPort(s.IpAddr, strconv.FormatUint(s.Port, 10)), ctxPath))
	}
	if len(out) == 0 {
		return nil, errors.New("registry: empty nacos server list")
	}
	return out, nil
}

func truncateSnippet(data []byte, limit int) string {
	s := strings.TrimSpace(string(data))
	if len(s) > limit {
		return s[:limit] + "..."
	}
	return s
}
