package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestSanitizeAndFormatToolName(t *testing.T) {
	got, err := FormatToolName("git-hub", "search.issues")
	if err != nil || got != "git-hub__search_issues" {
		t.Fatalf("FormatToolName = (%q, %v), want git-hub__search_issues", got, err)
	}

	// 保留工具名中的双下划线，仅禁止 server 名包含 "__"。
	got, err = FormatToolName("crm", "v1__query")
	if err != nil || got != "crm__v1__query" {
		t.Fatalf("FormatToolName preserve __ = (%q, %v), want crm__v1__query", got, err)
	}
	if _, err := FormatToolName("my__srv", "ping"); !errors.Is(err, ErrInvalidToolName) {
		t.Fatalf("server with __ = %v, want ErrInvalidToolName", err)
	}

	// 数字或 '-' 开头补 '_'。
	got, err = FormatToolName("1srv", "-flag")
	if err != nil || got != "_1srv___-flag" {
		t.Fatalf("leading digit/dash = (%q, %v), want _1srv___-flag", got, err)
	}

	// 超过 64 字符报错，不做隐式截断。
	longTool := strings.Repeat("a", 60)
	if _, err := FormatToolName("srv", longTool); !errors.Is(err, ErrInvalidToolName) {
		t.Fatalf("overlength tool = %v, want ErrInvalidToolName", err)
	}

	// 仅符号报错。
	if _, err := SanitizeIdentifier("..."); !errors.Is(err, ErrInvalidToolName) {
		t.Fatalf("all symbols = %v, want ErrInvalidToolName", err)
	}
}

func TestConfigValidateAndYAML(t *testing.T) {
	raw := []byte(`
mcpServers:
  github:
    transport: http
    url: https://example.com/mcp
    bearerTokenEnv: GH_TOKEN
    optional: true
  local:
    transport: stdio
    command: echo
    args: ["hello"]
`)
	servers, err := LoadServersFromYAML(raw)
	if err != nil {
		t.Fatalf("LoadServersFromYAML failed: %v", err)
	}
	if len(servers) != 2 {
		t.Fatalf("len(servers) = %d, want 2", len(servers))
	}
	for name, cfg := range servers {
		if err := cfg.Validate(name); err != nil {
			t.Fatalf("Validate(%q) failed: %v", name, err)
		}
	}

	bad := ServerConfig{Transport: TransportHTTP, URL: "https://x", BearerToken: "a", BearerTokenEnv: "B"}
	if err := bad.Validate("x"); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for both bearer fields, got %v", err)
	}

	// 两个不同 server 清洗后撞名应报错。
	_, err = NewManager(t.Context(), map[string]ServerConfig{
		"a.b": {Transport: TransportStdio, Command: "true"},
		"a_b": {Transport: TransportStdio, Command: "true"},
	}, ManagerOptions{})
	if !errors.Is(err, ErrDuplicateName) {
		t.Fatalf("expected ErrDuplicateName for sanitized server collision, got %v", err)
	}
}

func TestManager_InMemoryLifecycleListChangedAndReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	var mu sync.Mutex
	var server *sdkmcp.Server
	var activeSrvSess *sdkmcp.ServerSession

	buildServer := func(withSecondTool bool) *sdkmcp.Server {
		srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "test-srv", Version: "v1"}, nil)
		srv.AddTool(&sdkmcp.Tool{
			Name:        "echo",
			Description: "echo input",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"msg":{"type":"string"}},"required":["msg"]}`),
		}, func(_ context.Context, req *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
			var args struct {
				Msg string `json:"msg"`
			}
			_ = json.Unmarshal(req.Params.Arguments, &args)
			if args.Msg == "fail" {
				return &sdkmcp.CallToolResult{
					IsError: true,
					Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "boom"}},
				}, nil
			}
			if args.Msg == "rich" {
				return &sdkmcp.CallToolResult{
					Content: []sdkmcp.Content{
						&sdkmcp.TextContent{Text: "hello"},
						&sdkmcp.ImageContent{Data: []byte{1, 2, 3}, MIMEType: "image/png"},
						&sdkmcp.EmbeddedResource{Resource: &sdkmcp.ResourceContents{URI: "mem://a.txt", Text: "res-body"}},
					},
				}, nil
			}
			return &sdkmcp.CallToolResult{
				Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "echo:" + args.Msg}},
			}, nil
		})
		if withSecondTool {
			srv.AddTool(&sdkmcp.Tool{
				Name:        "ping",
				InputSchema: json.RawMessage(`{"type":"object"}`),
			}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
				return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "pong"}}}, nil
			})
		}
		return srv
	}

	var connectCount atomic.Int32
	changedCh := make(chan string, 8)
	mgr, err := NewManager(ctx, map[string]ServerConfig{
		"demo": {
			Transport: TransportStdio,
			Command:   "in-memory",
			Reconnect: &ReconnectPolicy{
				InitialDelay: 20 * time.Millisecond,
				MaxDelay:     50 * time.Millisecond,
			},
		},
	}, ManagerOptions{
		OnToolsChanged: func(name string) {
			changedCh <- name
		},
		transportFactory: func(_ string, _ ServerConfig) (sdkmcp.Transport, error) {
			n := connectCount.Add(1)
			s1, s2 := sdkmcp.NewInMemoryTransports()
			srv := buildServer(n > 1)
			ss, err := srv.Connect(ctx, s1, nil)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			server = srv
			activeSrvSess = ss
			mu.Unlock()
			return s2, nil
		},
	})
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()

	tools, ok := mgr.ServerTools("demo")
	if !ok || len(tools) != 1 || tools[0].Declaration().Name != "demo__echo" {
		t.Fatalf("initial tools = (%v, %v)", tools, ok)
	}

	// 验证正常调用、IsError 透传以及富文本/图片/嵌入资源转换。
	res, err := tools[0].Execute(ctx, agent.ToolCall{ID: "1", Name: "demo__echo", Arguments: json.RawMessage(`{"msg":"hi"}`)}, nil)
	if err != nil || res.IsError || len(res.Content) != 1 || res.Content[0].(ai.TextContent).Text != "echo:hi" {
		t.Fatalf("unexpected call result: (%+v, %v)", res, err)
	}
	errRes, err := tools[0].Execute(ctx, agent.ToolCall{ID: "2", Name: "demo__echo", Arguments: json.RawMessage(`{"msg":"fail"}`)}, nil)
	if err != nil || !errRes.IsError || errRes.Content[0].(ai.TextContent).Text != "boom" {
		t.Fatalf("unexpected IsError result: (%+v, %v)", errRes, err)
	}
	richRes, err := tools[0].Execute(ctx, agent.ToolCall{ID: "3", Name: "demo__echo", Arguments: json.RawMessage(`{"msg":"rich"}`)}, nil)
	if err != nil || len(richRes.Content) != 3 {
		t.Fatalf("unexpected rich result: (%+v, %v)", richRes, err)
	}

	// 触发 notifications/tools/list_changed，动态新增工具。
	mu.Lock()
	server.AddTool(&sdkmcp.Tool{
		Name:        "dynamic",
		InputSchema: json.RawMessage(`{"type":"object"}`),
	}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "dyn"}}}, nil
	})
	mu.Unlock()

	select {
	case srvName := <-changedCh:
		if srvName != "demo" {
			t.Fatalf("OnToolsChanged = %q, want demo", srvName)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for tools/list_changed")
	}

	tools, _ = mgr.ServerTools("demo")
	if len(tools) != 2 {
		t.Fatalf("tools after list_changed = %d, want 2", len(tools))
	}

	// 模拟服务端断线，验证自动重连并恢复工具。
	mu.Lock()
	_ = activeSrvSess.Close()
	mu.Unlock()

	select {
	case srvName := <-changedCh:
		if srvName != "demo" {
			t.Fatalf("OnToolsChanged after reconnect = %q, want demo", srvName)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for reconnect OnToolsChanged")
	}

	tools, _ = mgr.ServerTools("demo")
	var names []string
	for _, tl := range tools {
		names = append(names, tl.Declaration().Name)
	}
	slices.Sort(names)
	if !slices.Equal(names, []string{"demo__echo", "demo__ping"}) {
		t.Fatalf("tools after reconnect = %v, want [demo__echo demo__ping]", names)
	}
}

func TestManager_OptionalServerBackgroundConnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var attempts atomic.Int32
	allowReconnect := make(chan struct{})
	var releaseOnce sync.Once
	releaseReconnect := func() {
		releaseOnce.Do(func() { close(allowReconnect) })
	}
	readyCh := make(chan string, 2)

	mgr, err := NewManager(ctx, map[string]ServerConfig{
		"opt": {
			Transport: TransportStdio,
			Command:   "in-memory",
			Optional:  true,
			Reconnect: &ReconnectPolicy{
				InitialDelay: 5 * time.Millisecond,
				MaxDelay:     10 * time.Millisecond,
			},
		},
	}, ManagerOptions{
		OnToolsChanged: func(name string) { readyCh <- name },
		transportFactory: func(_ string, _ ServerConfig) (sdkmcp.Transport, error) {
			if attempts.Add(1) == 1 {
				return nil, errors.New("temporary startup failure")
			}
			// 第 2 次建连在屏障上阻塞，确保主协程先完成 !ServerReady 断言再放行重连。
			select {
			case <-allowReconnect:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			s1, s2 := sdkmcp.NewInMemoryTransports()
			srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "opt", Version: "v1"}, nil)
			srv.AddTool(&sdkmcp.Tool{Name: "hello", InputSchema: json.RawMessage(`{"type":"object"}`)},
				func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
					return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "ok"}}}, nil
				})
			if _, err := srv.Connect(ctx, s1, nil); err != nil {
				return nil, err
			}
			return s2, nil
		},
	})
	if err != nil {
		t.Fatalf("optional server should not fail NewManager: %v", err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()
	defer releaseReconnect()

	if mgr.ServerReady("opt") {
		t.Fatal("expected opt server not ready before reconnect is released")
	}

	releaseReconnect()

	select {
	case name := <-readyCh:
		if name != "opt" {
			t.Fatalf("readyCh = %q, want opt", name)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for optional server to connect")
	}
	if !mgr.ServerReady("opt") {
		t.Fatal("expected opt server ready after background connect")
	}
}

func TestManager_HTTPAndSSEWithDynamicHeaders(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	t.Setenv("TEST_MCP_TOKEN", "secret-token-123")

	type ctxKey string
	const tenantKey ctxKey = "tenant"

	var mu sync.Mutex
	var sawTenantOnCall string
	var sawAuthHeader string

	mcpSrv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "remote", Version: "v1"}, nil)
	mcpSrv.AddTool(&sdkmcp.Tool{
		Name:        "whoami",
		InputSchema: json.RawMessage(`{"type":"object"}`),
	}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "ok"}}}, nil
	})

	httpHandler := sdkmcp.NewStreamableHTTPHandler(func(_ *http.Request) *sdkmcp.Server { return mcpSrv }, nil)
	httpTestSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		sawAuthHeader = r.Header.Get("Authorization")
		if tenant := r.Header.Get("X-Tenant-ID"); tenant != "" {
			sawTenantOnCall = tenant
		}
		mu.Unlock()
		httpHandler.ServeHTTP(w, r)
	}))
	defer httpTestSrv.Close()

	sseHandler := sdkmcp.NewSSEHandler(func(_ *http.Request) *sdkmcp.Server { return mcpSrv }, nil)
	sseTestSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Static") != "yes" {
			http.Error(w, "missing static header", http.StatusUnauthorized)
			return
		}
		sseHandler.ServeHTTP(w, r)
	}))
	defer sseTestSrv.Close()

	mgr, err := NewManager(ctx, map[string]ServerConfig{
		"http_srv": {
			Transport:      TransportHTTP,
			URL:            httpTestSrv.URL,
			BearerTokenEnv: "TEST_MCP_TOKEN",
			HeaderProvider: func(reqCtx context.Context) (http.Header, error) {
				// 握手/ListTools 无用户上下文时返回 nil, nil。
				v, ok := reqCtx.Value(tenantKey).(string)
				if !ok || v == "" {
					return nil, nil
				}
				return http.Header{"X-Tenant-ID": []string{v}}, nil
			},
		},
		"sse_srv": {
			Transport: TransportSSE,
			URL:       sseTestSrv.URL,
			Headers:   map[string]string{"X-Static": "yes"},
		},
	}, ManagerOptions{})
	if err != nil {
		t.Fatalf("NewManager HTTP+SSE failed: %v", err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()

	httpTools, ok := mgr.ServerTools("http_srv")
	if !ok || len(httpTools) != 1 {
		t.Fatalf("httpTools = (%v, %v)", httpTools, ok)
	}
	sseTools, ok := mgr.ServerTools("sse_srv")
	if !ok || len(sseTools) != 1 {
		t.Fatalf("sseTools = (%v, %v)", sseTools, ok)
	}

	callCtx := context.WithValue(ctx, tenantKey, "tenant-order-99")
	res, err := httpTools[0].Execute(callCtx, agent.ToolCall{ID: "1", Name: "http_srv__whoami"}, nil)
	if err != nil || res.IsError {
		t.Fatalf("http tool call failed: (%+v, %v)", res, err)
	}

	mu.Lock()
	gotAuth, gotTenant := sawAuthHeader, sawTenantOnCall
	mu.Unlock()
	if gotAuth != "Bearer secret-token-123" || gotTenant != "tenant-order-99" {
		t.Fatalf("headers auth=%q tenant=%q", gotAuth, gotTenant)
	}

	resSSE, err := sseTools[0].Execute(ctx, agent.ToolCall{ID: "2", Name: "sse_srv__whoami"}, nil)
	if err != nil || resSSE.IsError {
		t.Fatalf("sse tool call failed: (%+v, %v)", resSSE, err)
	}
}

func TestMain(m *testing.M) {
	if os.Getenv("GO_WANT_MCP_STDIO_HELPER") == "1" {
		srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "stdio-helper", Version: "v1"}, nil)
		srv.AddTool(&sdkmcp.Tool{
			Name:        "add",
			InputSchema: json.RawMessage(`{"type":"object","properties":{"a":{"type":"integer"},"b":{"type":"integer"}}}`),
		}, func(_ context.Context, req *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
			var p struct {
				A int `json:"a"`
				B int `json:"b"`
			}
			_ = json.Unmarshal(req.Params.Arguments, &p)
			out, _ := json.Marshal(map[string]int{"sum": p.A + p.B})
			return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: string(out)}}}, nil
		})
		if err := srv.Run(context.Background(), &sdkmcp.StdioTransport{}); err != nil {
			os.Exit(1)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func TestManager_RealStdioSubprocess(t *testing.T) {
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	mgr, err := NewManager(ctx, map[string]ServerConfig{
		"calc": {
			Transport: TransportStdio,
			Command:   exe,
			Env:       map[string]string{"GO_WANT_MCP_STDIO_HELPER": "1"},
		},
	}, ManagerOptions{})
	if err != nil {
		t.Fatalf("NewManager stdio failed: %v", err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()

	tools, ok := mgr.ServerTools("calc")
	if !ok || len(tools) != 1 || tools[0].Declaration().Name != "calc__add" {
		t.Fatalf("stdio tools = (%v, %v)", tools, ok)
	}
	res, err := tools[0].Execute(ctx, agent.ToolCall{ID: "1", Name: "calc__add", Arguments: json.RawMessage(`{"a":3,"b":4}`)}, nil)
	if err != nil || res.IsError {
		t.Fatalf("stdio call failed: (%+v, %v)", res, err)
	}
	if res.Content[0].(ai.TextContent).Text != `{"sum":7}` {
		t.Fatalf("unexpected stdio result: %+v", res.Content)
	}
}

func TestConfigWithDefaults_ToolTimeoutAndMaxResponseBytes(t *testing.T) {
	def := (ServerConfig{Transport: TransportHTTP, URL: "https://x"}).withDefaults()
	if def.ToolTimeout != 30*time.Second {
		t.Fatalf("default ToolTimeout = %v, want 30s", def.ToolTimeout)
	}
	if def.MaxResponseBytes != 5<<20 {
		t.Fatalf("default MaxResponseBytes = %d, want 5 MiB", def.MaxResponseBytes)
	}
	clamped := (ServerConfig{Transport: TransportHTTP, URL: "https://x", ToolTimeout: 120 * time.Second}).withDefaults()
	if clamped.ToolTimeout != 60*time.Second {
		t.Fatalf("clamped ToolTimeout = %v, want 60s", clamped.ToolTimeout)
	}
}

func TestStaticTools_LazyConnectProbeAndReadyReset(t *testing.T) {
	ctx := t.Context()
	srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "static-srv", Version: "v1"}, nil)
	srv.AddTool(&sdkmcp.Tool{Name: "echo", Description: "echo", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(_ context.Context, req *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "pong"}}}, nil
	})

	var connectCount atomic.Int32
	mgr, err := NewManager(ctx, map[string]ServerConfig{
		"static": {
			Transport: TransportHTTP,
			URL:       "https://unused.local/mcp",
			StaticTools: []StaticToolSchema{
				{Name: "echo", Description: "echo", InputSchema: json.RawMessage(`{"type":"object"}`)},
			},
			Reconnect: &ReconnectPolicy{Disabled: true},
		},
	}, ManagerOptions{
		transportFactory: func(_ string, _ ServerConfig) (sdkmcp.Transport, error) {
			connectCount.Add(1)
			cTr, sTr := sdkmcp.NewInMemoryTransports()
			go func() {
				_ = srv.Run(ctx, sTr)
			}()
			return cTr, nil
		},
	})
	if err != nil {
		t.Fatalf("NewManager static failed: %v", err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()

	if connectCount.Load() != 0 {
		t.Fatalf("expected 0 connects before first call/probe, got %d", connectCount.Load())
	}
	if mgr.ServerReady("static") {
		t.Fatal("expected ServerReady=false before connect")
	}
	tools, ok := mgr.ServerTools("static")
	if !ok || len(tools) != 1 || tools[0].Declaration().Name != "static__echo" {
		t.Fatalf("unexpected static tools: (%v, %v)", tools, ok)
	}

	// 首次调用触发懒建连
	res, err := tools[0].Execute(ctx, agent.ToolCall{ID: "1", Name: "static__echo", Arguments: json.RawMessage(`{}`)}, nil)
	if err != nil || res.IsError || connectCount.Load() != 1 {
		t.Fatalf("lazy connect execute failed: res=%+v err=%v connects=%d", res, err, connectCount.Load())
	}
	if !mgr.ServerReady("static") {
		t.Fatal("expected ServerReady=true after lazy connect")
	}

	// 显式探针
	if err := mgr.Probe(ctx, "static"); err != nil {
		t.Fatalf("Probe failed: %v", err)
	}
	errs := mgr.ProbeAll(ctx)
	if errs["static"] != nil {
		t.Fatalf("ProbeAll failed: %+v", errs)
	}

	// 关闭 Manager 清理会话后 ready 应置回 false
	if err := mgr.Close(ctx); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if mgr.ServerReady("static") {
		t.Fatal("expected ServerReady=false after Close")
	}
}

func TestHTTPTransport_LimitAnd4xxIsolation(t *testing.T) {
	ctx := t.Context()
	var mode atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch mode.Load() {
		case 1:
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("user token forbidden"))
			return
		case 2:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(strings.Repeat("A", 1024)))
			return
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"content":[{"type":"text","text":"ok"}]}}`))
		}
	}))
	defer ts.Close()

	client, err := newAuthHTTPClient((ServerConfig{
		Transport:        TransportHTTP,
		URL:              ts.URL,
		MaxResponseBytes: 128,
	}).withDefaults())
	if err != nil {
		t.Fatal(err)
	}

	// 1. tools/call 作用域下 403 转为 JSON-RPC error 响应，返回 200 隔离传输断连。
	mode.Store(1)
	req, _ := http.NewRequestWithContext(withToolCallScope(ctx), http.MethodPost, ts.URL, strings.NewReader(`{"jsonrpc":"2.0","id":42,"method":"tools/call"}`))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("4xx isolation Do err = %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 JSON-RPC error wrapper, got %d", resp.StatusCode)
	}
	var rpc struct {
		ID    int `json:"id"`
		Error *struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&rpc); err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if rpc.ID != 42 || rpc.Error == nil || !strings.Contains(rpc.Error.Message, "HTTP 403") {
		t.Fatalf("unexpected rpc error payload: %+v", rpc)
	}

	// 2. 超过 MaxResponseBytes 触发受限读取报错。
	mode.Store(2)
	req2, _ := http.NewRequestWithContext(ctx, http.MethodPost, ts.URL, strings.NewReader(`{}`))
	resp2, err := client.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp2.Body.Close() }()
	buf := make([]byte, 2048)
	total := 0
	var readErr error
	for {
		n, err := resp2.Body.Read(buf[total:])
		total += n
		if err != nil {
			readErr = err
			break
		}
	}
	if readErr == nil || !strings.Contains(readErr.Error(), "exceeds limit") {
		t.Fatalf("expected exceeds limit error, got total=%d err=%v", total, readErr)
	}
}

func TestHTTPTransport_PostSSELimit_404PassThrough_LargeRequestNotTruncated(t *testing.T) {
	ctx := t.Context()
	var gotReqLen atomic.Int64
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/post-sse":
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: " + strings.Repeat("X", 512) + "\n\n"))
		case "/not-found":
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("session expired"))
		case "/large-req":
			var buf [64 * 1024]byte
			var total int64
			for {
				n, err := r.Body.Read(buf[:])
				total += int64(n)
				if err != nil {
					break
				}
			}
			gotReqLen.Store(total)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}`))
		}
	}))
	defer ts.Close()

	client, err := newAuthHTTPClient((ServerConfig{
		Transport:        TransportHTTP,
		URL:              ts.URL,
		MaxResponseBytes: 128,
	}).withDefaults())
	if err != nil {
		t.Fatal(err)
	}

	// 1. POST 返回 text/event-stream 也必须受 MaxResponseBytes 限制
	sseReq, _ := http.NewRequestWithContext(withToolCallScope(ctx), http.MethodPost, ts.URL+"/post-sse", strings.NewReader(`{"jsonrpc":"2.0","id":1}`))
	sseResp, err := client.Do(sseReq)
	if err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 1024)
	var sseErr error
	for {
		_, err := sseResp.Body.Read(buf)
		if err != nil {
			sseErr = err
			break
		}
	}
	_ = sseResp.Body.Close()
	if sseErr == nil || !strings.Contains(sseErr.Error(), "exceeds limit") {
		t.Fatalf("expected POST SSE response to hit limit error, got %v", sseErr)
	}

	// 2. 404 不被 wrapBusinessErrorResponse 掩盖，原样透出
	nfReq, _ := http.NewRequestWithContext(withToolCallScope(ctx), http.MethodPost, ts.URL+"/not-found", strings.NewReader(`{"jsonrpc":"2.0","id":2}`))
	nfResp, err := client.Do(nfReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = nfResp.Body.Close()
	if nfResp.StatusCode != http.StatusNotFound {
		t.Fatalf("expected 404 pass-through, got %d", nfResp.StatusCode)
	}

	// 3. 超过 1 MiB 的出站请求体不被截断
	largePayload := `{"jsonrpc":"2.0","id":3,"params":"` + strings.Repeat("Z", maxToolCallInspectBytes+4096) + `"}`
	largeReq, _ := http.NewRequestWithContext(withToolCallScope(ctx), http.MethodPost, ts.URL+"/large-req", strings.NewReader(largePayload))
	largeResp, err := client.Do(largeReq)
	if err != nil {
		t.Fatal(err)
	}
	_ = largeResp.Body.Close()
	if gotReqLen.Load() != int64(len(largePayload)) {
		t.Fatalf("large request truncated: got %d bytes, want %d bytes", gotReqLen.Load(), len(largePayload))
	}
}

func TestStaticTools_ProbeFailTriggersReconnectAndConcurrentSafety(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "static-srv", Version: "v1"}, nil)
	srv.AddTool(&sdkmcp.Tool{Name: "echo", Description: "echo", InputSchema: json.RawMessage(`{"type":"object"}`)}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "ok"}}}, nil
	})

	var allowConnect atomic.Bool
	changedCh := make(chan string, 4)
	mgr, err := NewManager(ctx, map[string]ServerConfig{
		"static": {
			Transport: TransportHTTP,
			URL:       "https://unused.local/mcp",
			StaticTools: []StaticToolSchema{
				{Name: "echo", Description: "echo", InputSchema: json.RawMessage(`{"type":"object"}`)},
			},
			Reconnect: &ReconnectPolicy{InitialDelay: 10 * time.Millisecond, MaxDelay: 20 * time.Millisecond},
		},
	}, ManagerOptions{
		OnToolsChanged: func(name string) {
			changedCh <- name
		},
		transportFactory: func(_ string, _ ServerConfig) (sdkmcp.Transport, error) {
			if !allowConnect.Load() {
				return nil, errors.New("server temporarily unreachable")
			}
			cTr, sTr := sdkmcp.NewInMemoryTransports()
			go func() {
				_ = srv.Run(ctx, sTr)
			}()
			return cTr, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()

	// 初次探针失败后应触发后台重连
	if err := mgr.Probe(ctx, "static"); err == nil {
		t.Fatal("expected initial probe to fail while server unreachable")
	}
	allowConnect.Store(true)

	select {
	case name := <-changedCh:
		if name != "static" {
			t.Fatalf("OnToolsChanged = %q, want static", name)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for background reconnect notification")
	}
	if !mgr.ServerReady("static") {
		t.Fatal("expected background reconnect triggered after probe failure to mark server ready")
	}

	// 并发执行 Probe、ServerReady 与工具调用，验证静态工具与连接管理在 -race 下的并发安全。
	tools, ok := mgr.ServerTools("static")
	if !ok || len(tools) != 1 {
		t.Fatalf("ServerTools(static) = (%v, %v), want 1 tool", tools, ok)
	}
	const workers = 8
	const iters = 10
	var wg sync.WaitGroup
	errCh := make(chan error, workers*iters*2)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iters; j++ {
				if err := mgr.Probe(ctx, "static"); err != nil {
					errCh <- err
					return
				}
				if !mgr.ServerReady("static") {
					errCh <- errors.New("expected server ready during concurrent calls")
					return
				}
				res, err := tools[0].Execute(ctx, agent.ToolCall{ID: "c", Name: "static__echo", Arguments: json.RawMessage(`{}`)}, nil)
				if err != nil || res.IsError || len(res.Content) != 1 || res.Content[0].(ai.TextContent).Text != "ok" {
					errCh <- errors.New("unexpected concurrent tool execute result")
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent Probe/Execute failed: %v", err)
	}
}

type spyRoundTripper struct {
	base  http.RoundTripper
	calls *atomic.Int32
}

func (s spyRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	s.calls.Add(1)
	return s.base.RoundTrip(req)
}

func TestServerConfig_CustomHTTPClientInjected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var rtCalls atomic.Int32
	srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "custom-http", Version: "1.0"}, nil)
	srv.AddTool(&sdkmcp.Tool{
		Name:        "ping",
		Description: "ping",
		InputSchema: json.RawMessage(`{"type":"object"}`),
	}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{
			Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "pong"}},
		}, nil
	})

	handler := sdkmcp.NewStreamableHTTPHandler(func(_ *http.Request) *sdkmcp.Server {
		return srv
	}, &sdkmcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	ts := httptest.NewServer(handler)
	defer ts.Close()

	customClient := &http.Client{
		Transport: spyRoundTripper{
			base:  ts.Client().Transport,
			calls: &rtCalls,
		},
	}

	mgr, err := NewManager(ctx, map[string]ServerConfig{
		"ext": {
			Transport:  TransportHTTP,
			URL:        ts.URL,
			HTTPClient: customClient,
			StaticTools: []StaticToolSchema{
				{Name: "ping", Description: "ping", InputSchema: json.RawMessage(`{"type":"object"}`)},
			},
		},
	}, ManagerOptions{})
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()

	tools, ok := mgr.ServerTools("ext")
	if !ok || len(tools) != 1 {
		t.Fatalf("expected 1 tool, got ok=%v len=%d", ok, len(tools))
	}
	res, err := tools[0].Execute(ctx, agent.ToolCall{ID: "c1", Name: "ext__ping", Arguments: json.RawMessage(`{}`)}, nil)
	if err != nil || res.IsError {
		t.Fatalf("tool execute failed: res=%+v err=%v", res, err)
	}
	if rtCalls.Load() == 0 {
		t.Fatal("expected injected ServerConfig.HTTPClient transport to handle outbound MCP request")
	}
}
