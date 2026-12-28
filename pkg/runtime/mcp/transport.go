package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

type toolCallScopeKey struct{}

func withToolCallScope(ctx context.Context) context.Context {
	return context.WithValue(ctx, toolCallScopeKey{}, true)
}

func isToolCallScope(ctx context.Context) bool {
	v, _ := ctx.Value(toolCallScopeKey{}).(bool)
	return v
}

type transportFactory func(name string, cfg ServerConfig) (sdkmcp.Transport, error)

func defaultTransportFactory(name string, cfg ServerConfig) (sdkmcp.Transport, error) {
	switch cfg.Transport {
	case TransportStdio:
		cmd := exec.Command(cfg.Command, cfg.Args...)
		if cfg.Cwd != "" {
			cmd.Dir = cfg.Cwd
		}
		if len(cfg.Env) > 0 {
			cmd.Env = mergeProcessEnv(os.Environ(), cfg.Env)
		}
		return &sdkmcp.CommandTransport{Command: cmd}, nil

	case TransportHTTP, TransportSSE:
		client, err := newAuthHTTPClient(cfg)
		if err != nil {
			return nil, fmt.Errorf("%w: server %q: %v", ErrServerConnect, name, err)
		}
		if cfg.Transport == TransportHTTP {
			return &sdkmcp.StreamableClientTransport{
				Endpoint:   cfg.URL,
				HTTPClient: client,
			}, nil
		}
		return &sdkmcp.SSEClientTransport{
			Endpoint:   cfg.URL,
			HTTPClient: client,
		}, nil

	default:
		return nil, fmt.Errorf("%w: unsupported transport %q", ErrInvalidConfig, cfg.Transport)
	}
}

func mergeProcessEnv(base []string, extra map[string]string) []string {
	merged := make(map[string]string, len(base)+len(extra))
	for _, kv := range base {
		if k, v, ok := strings.Cut(kv, "="); ok {
			merged[k] = v
		}
	}
	maps.Copy(merged, extra)

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, k+"="+merged[k])
	}
	return out
}

func newAuthHTTPClient(cfg ServerConfig) (*http.Client, error) {
	token, err := cfg.resolveBearerToken()
	if err != nil {
		return nil, err
	}
	var client http.Client
	if cfg.HTTPClient != nil {
		client = *cfg.HTTPClient
	}
	base := client.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	client.Transport = &authRoundTripper{
		base:             base,
		headers:          maps.Clone(cfg.Headers),
		token:            token,
		provider:         cfg.HeaderProvider,
		maxResponseBytes: cfg.MaxResponseBytes,
	}
	return &client, nil
}

type authRoundTripper struct {
	base             http.RoundTripper
	headers          map[string]string
	token            string
	provider         HeaderProvider
	maxResponseBytes int64
}

func (rt *authRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	reqID, err := extractToolCallRequestID(req, cloned)
	if err != nil {
		return nil, err
	}
	if err := rt.injectHeaders(cloned); err != nil {
		return nil, err
	}
	base := rt.base
	if base == nil {
		base = http.DefaultTransport
	}
	resp, err := base.RoundTrip(cloned)
	if err != nil {
		return nil, err
	}
	if wrapped, ok := wrapBusinessErrorResponse(cloned, resp, reqID); ok {
		return wrapped, nil
	}
	return limitResponseBody(cloned, resp, rt.maxResponseBytes), nil
}

const maxToolCallInspectBytes = 1 << 20

// extractToolCallRequestID 在 tools/call 作用域下无损检查 <= 1 MiB 的出站请求体以提取 JSON-RPC id；
// 若超过 1 MiB 则原样拼回剩余流，绝不截断请求体。
func extractToolCallRequestID(orig, cloned *http.Request) (json.RawMessage, error) {
	if !isToolCallScope(orig.Context()) || orig.Method != http.MethodPost || orig.Body == nil {
		return nil, nil
	}
	head, err := io.ReadAll(io.LimitReader(orig.Body, maxToolCallInspectBytes+1))
	if err != nil {
		return nil, err
	}
	if len(head) > maxToolCallInspectBytes {
		cloned.Body = struct {
			io.Reader
			io.Closer
		}{
			Reader: io.MultiReader(bytes.NewReader(head), orig.Body),
			Closer: orig.Body,
		}
		return nil, nil
	}
	_ = orig.Body.Close()
	cloned.Body = io.NopCloser(bytes.NewReader(head))
	cloned.GetBody = func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(head)), nil
	}
	var rpc struct {
		ID json.RawMessage `json:"id"`
	}
	if json.Unmarshal(head, &rpc) == nil && len(rpc.ID) > 0 && string(rpc.ID) != "null" {
		return rpc.ID, nil
	}
	return nil, nil
}

func (rt *authRoundTripper) injectHeaders(cloned *http.Request) error {
	for k, v := range rt.headers {
		cloned.Header.Set(k, v)
	}
	if rt.token != "" {
		cloned.Header.Set("Authorization", "Bearer "+rt.token)
	}
	if rt.provider != nil {
		dynHeaders, err := rt.provider(cloned.Context())
		if err != nil {
			return err
		}
		for k, vals := range dynHeaders {
			cloned.Header.Del(k)
			for _, v := range vals {
				cloned.Header.Add(k, v)
			}
		}
	}
	// Propagate W3C traceparent/tracestate to downstream HTTP MCP servers.
	otel.GetTextMapPropagator().Inject(cloned.Context(), propagation.HeaderCarrier(cloned.Header))
	return nil
}

// wrapBusinessErrorResponse 隔离单次用户 tools/call 的 4xx 业务错误（放行 404 会话过期），转为 JSON-RPC error 返回模型。
func wrapBusinessErrorResponse(req *http.Request, resp *http.Response, reqID json.RawMessage) (*http.Response, bool) {
	if len(reqID) == 0 || resp.StatusCode < 400 || resp.StatusCode >= 500 || resp.StatusCode == http.StatusNotFound {
		return nil, false
	}
	snippet := readLimitedSnippet(resp.Body, 4096)
	_ = resp.Body.Close()
	msg := fmt.Sprintf("HTTP %d", resp.StatusCode)
	if snippet != "" {
		msg += ": " + snippet
	}
	payload, _ := json.Marshal(struct {
		JSONRPC string          `json:"jsonrpc"`
		ID      json.RawMessage `json:"id"`
		Error   struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}{
		JSONRPC: "2.0",
		ID:      reqID,
		Error: struct {
			Code    int    `json:"code"`
			Message string `json:"message"`
		}{Code: -32000, Message: msg},
	})
	return &http.Response{
		StatusCode:    http.StatusOK,
		Status:        "200 OK",
		Proto:         resp.Proto,
		ProtoMajor:    resp.ProtoMajor,
		ProtoMinor:    resp.ProtoMinor,
		Header:        http.Header{"Content-Type": []string{"application/json"}},
		Body:          io.NopCloser(bytes.NewReader(payload)),
		ContentLength: int64(len(payload)),
		Request:       req,
	}, true
}

// limitResponseBody 对单次 HTTP 响应体施加硬性字节上限，仅放行 GET 建立的后台异步 SSE 通知长连接。
func limitResponseBody(req *http.Request, resp *http.Response, maxBytes int64) *http.Response {
	if resp.Body == nil || maxBytes <= 0 {
		return resp
	}
	isSSE := strings.Contains(strings.ToLower(resp.Header.Get("Content-Type")), "text/event-stream")
	if isSSE && req.Method == http.MethodGet {
		return resp
	}
	resp.Body = &limitedReadCloser{
		rc:    resp.Body,
		limit: maxBytes,
	}
	return resp
}

func readLimitedSnippet(body io.ReadCloser, limit int64) string {
	if body == nil {
		return ""
	}
	raw, _ := io.ReadAll(io.LimitReader(body, limit))
	return strings.TrimSpace(string(raw))
}

type limitedReadCloser struct {
	rc    io.ReadCloser
	limit int64
	read  int64
}

func (l *limitedReadCloser) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if l.read >= l.limit {
		var probe [1]byte
		n, err := l.rc.Read(probe[:])
		if n > 0 {
			return 0, fmt.Errorf("mcp: response body exceeds limit (%d bytes)", l.limit)
		}
		return 0, err
	}
	remain := l.limit - l.read
	if int64(len(p)) > remain {
		p = p[:remain]
	}
	n, err := l.rc.Read(p)
	l.read += int64(n)
	return n, err
}

func (l *limitedReadCloser) Close() error {
	return l.rc.Close()
}
