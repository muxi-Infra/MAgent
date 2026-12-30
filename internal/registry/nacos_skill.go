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
	nacosClientSkillAPIPath    = "/v3/client/ai/skills"
)

type cachedSkillToken struct {
	token  string
	expiry time.Time
}

// Nacos3xSkillClient 基于 net/http 对接 Nacos 3.2+ Skill Registry Open API，
// 支持按节点缓存登录鉴权令牌与 401/403 自动刷新、多节点故障转移、版本查询与防 zip-slip 安全解压下载。
type Nacos3xSkillClient struct {
	baseURLs      []string
	defaultNS     string
	username      string
	password      string
	identityKey   string
	identityValue string
	httpClient    *http.Client
	nowFn         func() time.Time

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
		baseURLs:      baseURLs,
		defaultNS:     strings.TrimSpace(cfg.Namespace),
		username:      strings.TrimSpace(cfg.Username),
		password:      cfg.Password,
		identityKey:   strings.TrimSpace(cfg.IdentityKey),
		identityValue: cfg.IdentityValue,
		httpClient:    httpClient,
		nowFn:         time.Now,
		tokens:        make(map[string]cachedSkillToken, len(baseURLs)),
	}, nil
}

func (c *Nacos3xSkillClient) now() time.Time {
	if c.nowFn != nil {
		return c.nowFn()
	}
	return time.Now()
}

func (c *Nacos3xSkillClient) getSkillAPI(ctx context.Context, apiPath, op, namespace, group, skillName, version string) ([]byte, http.Header, error) {
	skillName = strings.TrimSpace(skillName)
	if skillName == "" {
		return nil, nil, fmt.Errorf("%w: skillName is required", ErrInvalidArgument)
	}
	q := url.Values{"name": {skillName}}
	if ns := firstNonEmpty(namespace, c.defaultNS); ns != "" {
		q.Set("namespaceId", ns)
	}
	if g := strings.TrimSpace(group); g != "" {
		q.Set("group", g)
	}
	if v := strings.TrimSpace(version); v != "" {
		q.Set("version", v)
	}

	body, hdr, status, err := c.doAuthedGET(ctx, apiPath, q)
	if err != nil {
		return nil, nil, err
	}
	if status == http.StatusNotFound {
		return nil, nil, fmt.Errorf("%w: skill %q", ErrNotFound, skillName)
	}
	if status < 200 || status >= 300 {
		return nil, nil, fmt.Errorf("registry: nacos skill %s HTTP %d: %s", op, status, truncateSnippet(body, 256))
	}
	return body, hdr, nil
}

// ResolveVersion 调用 Nacos 3.2+ Client Skill 接口（/v3/client/ai/skills）解析当前在线版本或内容摘要。
func (c *Nacos3xSkillClient) ResolveVersion(ctx context.Context, namespace, group, skillName string) (string, error) {
	body, hdr, err := c.getSkillAPI(ctx, nacosClientSkillAPIPath, "resolve", namespace, group, skillName, "")
	if err != nil {
		return "", err
	}
	// Nacos 3.2+ 客户端接口在正常时返回 ZIP 包体，但异常或定制网关可能返回 JSON 信封。
	if trimmed := bytes.TrimSpace(body); len(trimmed) > 0 && trimmed[0] == '{' {
		target, err := decodeNacosEnvelope(trimmed, skillName, "resolve")
		if err != nil {
			return "", err
		}
		for _, key := range []string{"versionHash", "version_hash", "version", "md5", "contentHash", "latestVersion", "updateTime"} {
			if v, ok := target[key]; ok && v != nil {
				if s := strings.TrimSpace(fmt.Sprint(v)); s != "" && s != "<nil>" {
					return s, nil
				}
			}
		}
		if len(target) == 0 {
			return "", fmt.Errorf("%w: skill %q", ErrNotFound, skillName)
		}
	}
	if ver := strings.TrimSpace(hdr.Get("X-Nacos-Skill-Resolved-Version")); ver != "" {
		return ver, nil
	}
	if md5Val := strings.TrimSpace(hdr.Get("X-Nacos-Skill-Md5")); md5Val != "" {
		return "md5-" + md5Val, nil
	}
	if etag := strings.Trim(strings.TrimPrefix(strings.TrimSpace(hdr.Get("ETag")), "W/"), "\""); etag != "" {
		return "md5-" + etag, nil
	}
	if len(body) == 0 {
		return "", fmt.Errorf("%w: skill %q", ErrNotFound, skillName)
	}
	// Nacos 3.2.0 默认不附带版本响应头，直接对下载包体取 SHA-256 作为稳定内容版本标识。
	sum := sha256.Sum256(body)
	return "sha256-" + hex.EncodeToString(sum[:8]), nil
}

// DownloadSkill 下载指定版本的 Skill 包并安全解压至 destDir（防 zip-slip 与 zip bomb）。
func (c *Nacos3xSkillClient) DownloadSkill(ctx context.Context, namespace, group, skillName, versionHash, destDir string) error {
	if strings.TrimSpace(destDir) == "" {
		return fmt.Errorf("%w: skillName and destDir are required", ErrInvalidArgument)
	}
	// 本地内容摘要（sha256-/md5-）并非 Nacos 版本号，透传为 version 参数会触发 404，需省略以拉取在线版本。
	queryVer := strings.TrimSpace(versionHash)
	if strings.HasPrefix(queryVer, "sha256-") || strings.HasPrefix(queryVer, "md5-") {
		queryVer = ""
	}
	body, _, err := c.getSkillAPI(ctx, nacosClientSkillAPIPath, "download", namespace, group, skillName, queryVer)
	if err != nil {
		return err
	}
	if len(body) == 0 {
		return fmt.Errorf("registry: nacos skill download returned empty body for %q", skillName)
	}
	if err := os.MkdirAll(destDir, 0o755); err != nil {
		return fmt.Errorf("registry: mkdir skill destDir: %w", err)
	}

	// 1. 标准 Zip 压缩包（PK 魔数）执行防 zip-slip 与体积上限校验的安全解压。
	if len(body) >= 4 && body[0] == 'P' && body[1] == 'K' && body[2] == 0x03 && body[3] == 0x04 {
		return extractZipSafely(body, destDir)
	}

	// 2. 兼容返回 JSON（含 skillMd/content/markdown）或纯 Markdown；JSON 错误信封不得静默落盘。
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

func (c *Nacos3xSkillClient) doAuthedGET(ctx context.Context, apiPath string, q url.Values) ([]byte, http.Header, int, error) {
	var (
		lastBody   []byte
		lastHeader http.Header
		lastStatus int
		lastErr    error
	)
	for _, baseURL := range c.baseURLs {
		body, hdr, status, err := c.doSingleBaseGET(ctx, baseURL, apiPath, q)
		if err == nil && status < http.StatusInternalServerError {
			return body, hdr, status, nil
		}
		lastBody, lastHeader, lastStatus, lastErr = body, hdr, status, err
		if ctx.Err() != nil {
			return nil, nil, 0, ctx.Err()
		}
	}
	if lastErr != nil {
		return nil, nil, 0, lastErr
	}
	return lastBody, lastHeader, lastStatus, nil
}

func (c *Nacos3xSkillClient) doSingleBaseGET(ctx context.Context, baseURL, apiPath string, q url.Values) ([]byte, http.Header, int, error) {
	for attempt := range 2 {
		token, err := c.getAccessToken(ctx, baseURL, attempt > 0)
		if err != nil {
			return nil, nil, 0, err
		}
		params := make(url.Values, len(q)+1)
		for k, v := range q {
			params[k] = append([]string(nil), v...)
		}
		if token != "" {
			params.Set("accessToken", token)
		}
		reqURL := baseURL + apiPath
		if encoded := params.Encode(); encoded != "" {
			reqURL += "?" + encoded
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			return nil, nil, 0, err
		}
		if token != "" {
			req.Header.Set("accessToken", token)
		}
		if c.identityKey != "" && c.identityValue != "" {
			req.Header.Set(c.identityKey, c.identityValue)
		}

		body, hdr, status, err := c.doHTTP(req, baseURL+apiPath, "nacos skill http request", maxSkillDownloadBytes)
		if err != nil {
			return nil, nil, status, err
		}

		// 开启鉴权且遇到 401/403 时，刷新一次该节点 accessToken 后重试。
		if (status == http.StatusUnauthorized || status == http.StatusForbidden) && c.username != "" && attempt == 0 {
			c.tokenMu.Lock()
			delete(c.tokens, baseURL)
			c.tokenMu.Unlock()
			continue
		}
		return body, hdr, status, nil
	}
	return nil, nil, http.StatusUnauthorized, fmt.Errorf("registry: nacos skill auth failed after token refresh")
}

func (c *Nacos3xSkillClient) getAccessToken(ctx context.Context, baseURL string, forceRefresh bool) (string, error) {
	if c.username == "" {
		return "", nil
	}
	c.tokenMu.Lock()
	if cached, ok := c.tokens[baseURL]; !forceRefresh && ok && cached.token != "" && c.now().Add(skillAuthTokenRefreshSkew).Before(cached.expiry) {
		c.tokenMu.Unlock()
		return cached.token, nil
	}
	c.tokenMu.Unlock()

	form := url.Values{"username": {c.username}, "password": {c.password}}
	loginURL := baseURL + "/v1/auth/login"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, loginURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	body, _, status, err := c.doHTTP(req, loginURL, "nacos login request", 1<<20)
	if err != nil {
		return "", err
	}
	if status < 200 || status >= 300 {
		return "", fmt.Errorf("registry: nacos login HTTP %d", status)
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

func (c *Nacos3xSkillClient) doHTTP(req *http.Request, safeURL, errLabel string, maxBytes int64) ([]byte, http.Header, int, error) {
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, nil, 0, fmt.Errorf("registry: %s: %w", errLabel, sanitizeURLError(err, safeURL))
	}
	body, readErr := readBodyWithLimit(resp.Body, maxBytes)
	_ = resp.Body.Close()
	return body, resp.Header.Clone(), resp.StatusCode, readErr
}

// sanitizeURLError 脱敏 *url.Error 中的 URL 查询串，防止 accessToken 泄漏至日志或 RuntimeStatus 接口。
func sanitizeURLError(err error, safeURL string) error {
	var ue *url.Error
	if errors.As(err, &ue) && ue != nil {
		return &url.Error{Op: ue.Op, URL: safeURL, Err: ue.Err}
	}
	return err
}

// decodeNacosEnvelope 统一解包 Nacos Open API JSON 信封并校验业务错误码与 data 字段。
func decodeNacosEnvelope(raw []byte, skillName, op string) (map[string]any, error) {
	var envelope map[string]any
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return nil, fmt.Errorf("registry: decode nacos skill %s json: %w", op, err)
	}
	if codeVal, ok := envelope["code"].(float64); ok && int(codeVal) != 0 && int(codeVal) != 200 {
		if int(codeVal) == 404 || int(codeVal) == 20004 {
			return nil, fmt.Errorf("%w: skill %q", ErrNotFound, skillName)
		}
		msg, _ := envelope["message"].(string)
		return nil, fmt.Errorf("registry: nacos skill %s error code=%d msg=%s", op, int(codeVal), msg)
	}
	if dataRaw, hasData := envelope["data"]; hasData {
		if dataRaw == nil {
			return nil, fmt.Errorf("%w: skill %q", ErrNotFound, skillName)
		}
		if m, ok := dataRaw.(map[string]any); ok {
			return m, nil
		}
	}
	return envelope, nil
}

func parseSkillDownloadJSON(raw []byte, skillName string) (string, error) {
	target, err := decodeNacosEnvelope(raw, skillName, "download")
	if err != nil {
		return "", err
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

	// 先全量校验原始条目路径合法性，再检测是否存在 Nacos 3.2+ 单层 <skillName>/ 外壳目录并剥离。
	for _, f := range zr.File {
		if f.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: skill zip contains forbidden symlink %q", ErrConfigValidation, f.Name)
		}
		if strings.Contains(f.Name, "\\") || filepath.IsAbs(f.Name) || strings.HasPrefix(f.Name, "/") {
			return fmt.Errorf("%w: skill zip contains illegal path %q", ErrConfigValidation, f.Name)
		}
		rawTarget := filepath.Clean(filepath.Join(cleanDest, f.Name))
		if rawTarget != cleanDest && !strings.HasPrefix(rawTarget, destPrefix) {
			return fmt.Errorf("%w: skill zip entry %q escapes destination directory", ErrConfigValidation, f.Name)
		}
	}
	stripPrefix := detectSingleSkillRootPrefix(zr.File)

	var totalBytes int64
	for _, f := range zr.File {
		relName := strings.TrimPrefix(f.Name, stripPrefix)
		if relName == "" || relName == "." {
			continue
		}
		targetPath := filepath.Clean(filepath.Join(cleanDest, relName))
		if targetPath != cleanDest && !strings.HasPrefix(targetPath, destPrefix) {
			return fmt.Errorf("%w: skill zip entry %q escapes destination directory", ErrConfigValidation, f.Name)
		}
		if f.FileInfo().IsDir() {
			if err := os.MkdirAll(targetPath, 0o755); err != nil {
				return err
			}
			continue
		}
		n, err := extractZipEntry(f, targetPath, maxSkillExtractedBytes-totalBytes)
		if err != nil {
			return err
		}
		totalBytes += n
		if totalBytes > maxSkillExtractedBytes {
			return fmt.Errorf("%w: skill zip exceeds max extracted size (%d bytes)", ErrConfigValidation, maxSkillExtractedBytes)
		}
	}
	return nil
}

// detectSingleSkillRootPrefix 在压缩包全部条目归属单一顶层目录且含 <top>/SKILL.md 时返回 "<top>/"，
// 用于把 Nacos 3.2+ 打包的 "<skillName>/SKILL.md" 归一化解压到缓存根目录。
func detectSingleSkillRootPrefix(files []*zip.File) string {
	var top string
	hasWrappedSkillMD := false
	for _, f := range files {
		cleaned := strings.TrimSuffix(f.Name, "/")
		if cleaned == "" || cleaned == "." {
			continue
		}
		if cleaned == "SKILL.md" {
			return ""
		}
		seg, rest, ok := strings.Cut(cleaned, "/")
		if !ok {
			if f.FileInfo().IsDir() {
				if top == "" {
					top = seg
				} else if top != seg {
					return ""
				}
				continue
			}
			return ""
		}
		if top == "" {
			top = seg
		} else if top != seg {
			return ""
		}
		if rest == "SKILL.md" {
			hasWrappedSkillMD = true
		}
	}
	if top == "" || !hasWrappedSkillMD {
		return ""
	}
	return top + "/"
}

func extractZipEntry(f *zip.File, targetPath string, remaining int64) (int64, error) {
	if remaining < 0 {
		return 0, fmt.Errorf("%w: skill zip exceeds max extracted size", ErrConfigValidation)
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o755); err != nil {
		return 0, err
	}
	rc, err := f.Open()
	if err != nil {
		return 0, err
	}
	defer func() { _ = rc.Close() }()

	out, err := os.OpenFile(targetPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return 0, err
	}
	n, copyErr := io.Copy(out, io.LimitReader(rc, remaining+1))
	closeErr := out.Close()
	if copyErr != nil {
		return n, copyErr
	}
	return n, closeErr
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
	// Skill Registry 仅使用 HTTP Open API，不受 Nacos Config gRPC (+1000) 端口偏移上限限制。
	servers, err := parseNacosEndpointConfigs(serverAddr, false)
	if err != nil {
		return nil, err
	}
	out := make([]string, 0, len(servers))
	for _, s := range servers {
		ctxPath := firstNonEmpty(strings.TrimRight(s.ContextPath, "/"), "/nacos")
		out = append(out, fmt.Sprintf("%s://%s%s", s.Scheme, net.JoinHostPort(s.IpAddr, strconv.FormatUint(s.Port, 10)), ctxPath))
	}
	return out, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func truncateSnippet(data []byte, limit int) string {
	s := strings.TrimSpace(string(data))
	if len(s) > limit {
		return s[:limit] + "..."
	}
	return s
}
