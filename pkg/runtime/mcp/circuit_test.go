package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestCircuitBreaker_OpenHalfOpenAndRecover(t *testing.T) {
	var failConnect atomic.Bool
	failConnect.Store(true)

	srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "cb-test", Version: "1.0"}, nil)
	srv.AddTool(&sdkmcp.Tool{Name: "ping", InputSchema: map[string]any{"type": "object"}}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "pong"}}}, nil
	})
	ts := httptest.NewServer(sdkmcp.NewStreamableHTTPHandler(func(_ *http.Request) *sdkmcp.Server {
		return srv
	}, nil))
	defer ts.Close()

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	mgr, err := NewManager(context.Background(), map[string]ServerConfig{
		"svc": {
			Transport: TransportHTTP,
			URL:       ts.URL,
			StaticTools: []StaticToolSchema{{
				Name:        "ping",
				InputSchema: json.RawMessage(`{"type":"object"}`),
			}},
			CircuitBreaker: &CircuitBreakerPolicy{
				FailureThreshold: 2,
				Cooldown:         30 * time.Second,
			},
		},
	}, ManagerOptions{
		nowFn: nowFn,
		transportFactory: func(name string, cfg ServerConfig) (sdkmcp.Transport, error) {
			if failConnect.Load() {
				return nil, ErrServerConnect
			}
			return defaultTransportFactory(name, cfg)
		},
	})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()

	tools, _ := mgr.ServerTools("svc")
	tool := tools[0]

	// 第 1、2 次连接失败触发熔断 OPEN。
	for i := 0; i < 2; i++ {
		res, err := tool.Execute(context.Background(), agent.ToolCall{Name: "svc__ping"}, nil)
		if err != nil || !res.IsError {
			t.Fatalf("attempt %d: expected tool error result, got res=%+v err=%v", i+1, res, err)
		}
	}
	h := mgr.ServerHealth("svc")
	if h.CircuitState != CircuitOpen || h.ConsecutiveFailures != 2 {
		t.Fatalf("expected OPEN with 2 failures, got %+v", h)
	}

	// 熔断期内直接快速失败，返回 circuit open。
	res, err := tool.Execute(context.Background(), agent.ToolCall{Name: "svc__ping"}, nil)
	if err != nil || !res.IsError || !strings.Contains(fmtToolText(res), "circuit open") {
		t.Fatalf("expected circuit open fast-fail, got res=%+v err=%v", res, err)
	}

	// 推进时钟越过冷却期，恢复后端，半开探活成功后恢复 CLOSED。
	advance(31 * time.Second)
	if st := mgr.ServerHealth("svc").CircuitState; st != CircuitHalfOpen {
		t.Fatalf("expected HALF_OPEN after cooldown, got %s", st)
	}

	failConnect.Store(false)
	res, err = tool.Execute(context.Background(), agent.ToolCall{Name: "svc__ping"}, nil)
	if err != nil || res.IsError || fmtToolText(res) != "pong" {
		t.Fatalf("expected recovered pong, got res=%+v err=%v", res, err)
	}
	h = mgr.ServerHealth("svc")
	if h.CircuitState != CircuitClosed || h.ConsecutiveFailures != 0 || !h.Ready {
		t.Fatalf("expected CLOSED/ready after recovery, got %+v", h)
	}
}

func TestCircuitBreaker_MultiEndpointFailoverAnd4xxIgnored(t *testing.T) {
	// 节点 A 正常返回，但在参数 bad=true 时返回 HTTP 400（业务错误不触发熔断）。
	var hitsA atomic.Int32
	srvA := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "node-a", Version: "1.0"}, nil)
	srvA.AddTool(&sdkmcp.Tool{Name: "echo", InputSchema: map[string]any{"type": "object"}}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		hitsA.Add(1)
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "from-a"}}}, nil
	})
	handlerA := sdkmcp.NewStreamableHTTPHandler(func(_ *http.Request) *sdkmcp.Server { return srvA }, nil)
	var return400 atomic.Bool
	tsA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if return400.Load() && r.Method == http.MethodPost {
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte("invalid biz param"))
			return
		}
		handlerA.ServeHTTP(w, r)
	}))
	defer tsA.Close()

	// 节点 B 始终连接失败。
	tsB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	tsB.Close() // 关闭端口使其连接拒绝

	mgr, err := NewManager(context.Background(), map[string]ServerConfig{
		"multi": {
			Transport: TransportHTTP,
			Endpoints: []string{tsB.URL, tsA.URL},
			StaticTools: []StaticToolSchema{{
				Name:        "echo",
				InputSchema: json.RawMessage(`{"type":"object"}`),
			}},
			CircuitBreaker: &CircuitBreakerPolicy{
				FailureThreshold: 1,
				Cooldown:         time.Minute,
			},
		},
	}, ManagerOptions{})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()

	tools, _ := mgr.ServerTools("multi")
	tool := tools[0]

	// 首次调用先命中故障节点 B，自动故障转移到健康节点 A 并成功返回。
	res, err := tool.Execute(context.Background(), agent.ToolCall{Name: "multi__echo"}, nil)
	if err != nil || res.IsError || fmtToolText(res) != "from-a" {
		t.Fatalf("expected failover to node A, got res=%+v err=%v", res, err)
	}
	if h := mgr.ServerHealth("multi"); h.CircuitState != CircuitClosed {
		t.Fatalf("expected aggregate CLOSED while node A healthy, got %+v", h)
	}

	// 节点 A 连续返回 HTTP 400 业务错误，绝不触发熔断。
	return400.Store(true)
	for i := 0; i < 3; i++ {
		res, err := tool.Execute(context.Background(), agent.ToolCall{Name: "multi__echo"}, nil)
		if err != nil || !res.IsError || !strings.Contains(fmtToolText(res), "HTTP 400") {
			t.Fatalf("400 attempt %d: expected HTTP 400 tool error, got res=%+v err=%v", i+1, res, err)
		}
	}
	if h := mgr.ServerHealth("multi"); h.CircuitState != CircuitClosed {
		t.Fatalf("4xx business error must not trip circuit breaker, got %+v", h)
	}
}

func fmtToolText(res agent.ToolResult) string {
	var parts []string
	for _, c := range res.Content {
		if tc, ok := c.(ai.TextContent); ok {
			parts = append(parts, tc.Text)
		}
	}
	return strings.Join(parts, "\n")
}

// Finding 1 回归测试：半开探活时握手成功但 tools/call 发生 500 传输故障，必须立刻重回 OPEN。
func TestCircuitBreaker_HalfOpenCallFailureReopensImmediately(t *testing.T) {
	srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "half-open-fail", Version: "1.0"}, nil)
	srv.AddTool(&sdkmcp.Tool{Name: "ping", InputSchema: map[string]any{"type": "object"}}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "pong"}}}, nil
	})
	handler := sdkmcp.NewStreamableHTTPHandler(func(_ *http.Request) *sdkmcp.Server { return srv }, nil)

	var failCalls atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failCalls.Load() && r.Method == http.MethodPost && r.Body != nil {
			raw, _ := io.ReadAll(r.Body)
			r.Body = io.NopCloser(bytes.NewReader(raw))
			var body struct {
				Method string `json:"method"`
			}
			if json.Unmarshal(raw, &body) == nil && body.Method == "tools/call" {
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("upstream crashed"))
				return
			}
		}
		handler.ServeHTTP(w, r)
	}))
	defer ts.Close()

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	mgr, err := NewManager(context.Background(), map[string]ServerConfig{
		"svc": {
			Transport: TransportHTTP,
			URL:       ts.URL,
			StaticTools: []StaticToolSchema{{
				Name:        "ping",
				InputSchema: json.RawMessage(`{"type":"object"}`),
			}},
			CircuitBreaker: &CircuitBreakerPolicy{
				FailureThreshold: 2,
				Cooldown:         30 * time.Second,
			},
		},
	}, ManagerOptions{nowFn: nowFn})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()

	tools, _ := mgr.ServerTools("svc")
	tool := tools[0]

	failCalls.Store(true)
	// 连续 2 次 tools/call 500 触发 OPEN。
	for i := 0; i < 2; i++ {
		res, _ := tool.Execute(context.Background(), agent.ToolCall{Name: "svc__ping"}, nil)
		if !res.IsError {
			t.Fatalf("attempt %d: expected error", i+1)
		}
	}
	if h := mgr.ServerHealth("svc"); h.CircuitState != CircuitOpen {
		t.Fatalf("expected OPEN, got %+v", h)
	}

	// 推进时钟越过冷却期进入 HALF_OPEN；本次建连握手成功，但 tools/call 仍 500 -> 必须立刻重回 OPEN。
	advance(31 * time.Second)
	res, _ := tool.Execute(context.Background(), agent.ToolCall{Name: "svc__ping"}, nil)
	if !res.IsError {
		t.Fatalf("expected half-open probe call to fail")
	}
	if h := mgr.ServerHealth("svc"); h.CircuitState != CircuitOpen {
		t.Fatalf("expected immediate reopen to OPEN after half-open call failure, got %+v", h)
	}
}

// Finding 2 回归测试：无 StaticTools 的动态发现模式下，熔断冷却进入 HALF_OPEN 必须自动重连并恢复。
func TestCircuitBreaker_DynamicToolsHalfOpenReconnects(t *testing.T) {
	srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "dyn-cb", Version: "1.0"}, nil)
	srv.AddTool(&sdkmcp.Tool{Name: "ping", InputSchema: map[string]any{"type": "object"}}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "pong"}}}, nil
	})
	handler := sdkmcp.NewStreamableHTTPHandler(func(_ *http.Request) *sdkmcp.Server { return srv }, nil)

	var failCalls atomic.Bool
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failCalls.Load() && r.Method == http.MethodPost && r.Header.Get("Mcp-Session-Id") != "" {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer ts.Close()

	var clockMu sync.Mutex
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		now = now.Add(d)
		clockMu.Unlock()
	}

	mgr, err := NewManager(context.Background(), map[string]ServerConfig{
		"dyn": {
			Transport: TransportHTTP,
			URL:       ts.URL,
			Reconnect: &ReconnectPolicy{Disabled: true},
			CircuitBreaker: &CircuitBreakerPolicy{
				FailureThreshold: 1,
				Cooldown:         30 * time.Second,
			},
		},
	}, ManagerOptions{nowFn: nowFn})
	if err != nil {
		t.Fatalf("NewManager: %v", err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()

	tools, _ := mgr.ServerTools("dyn")
	tool := tools[0]

	// 触发 1 次 500 -> 关闭旧会话并进入 OPEN。
	failCalls.Store(true)
	res, _ := tool.Execute(context.Background(), agent.ToolCall{Name: "dyn__ping"}, nil)
	if !res.IsError {
		t.Fatal("expected error on 500")
	}
	if h := mgr.ServerHealth("dyn"); h.CircuitState != CircuitOpen {
		t.Fatalf("expected OPEN, got %+v (tool output=%q)", h, fmtToolText(res))
	}

	// 恢复后端并越过冷却期，HALF_OPEN 必须自动重连成功。
	failCalls.Store(false)
	advance(31 * time.Second)
	res, err = tool.Execute(context.Background(), agent.ToolCall{Name: "dyn__ping"}, nil)
	if err != nil || res.IsError || fmtToolText(res) != "pong" {
		t.Fatalf("expected HALF_OPEN auto reconnect and pong, got res=%+v err=%v", res, err)
	}
	if h := mgr.ServerHealth("dyn"); h.CircuitState != CircuitClosed || !h.Ready {
		t.Fatalf("expected CLOSED/ready after dynamic half-open recovery, got %+v", h)
	}
}

// Finding 3 回归测试：验证 TransportSSE（mcp-sse）真实建连与工具调用链路。
func TestTransportSSE_RealCall(t *testing.T) {
	srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "sse-srv", Version: "1.0"}, nil)
	srv.AddTool(&sdkmcp.Tool{Name: "greet", InputSchema: map[string]any{"type": "object"}}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "hello-sse"}}}, nil
	})
	ts := httptest.NewServer(sdkmcp.NewSSEHandler(func(_ *http.Request) *sdkmcp.Server {
		return srv
	}, nil))
	defer ts.Close()

	mgr, err := NewManager(context.Background(), map[string]ServerConfig{
		"legacy": {
			Transport: TransportSSE,
			URL:       ts.URL,
			StaticTools: []StaticToolSchema{{
				Name:        "greet",
				InputSchema: json.RawMessage(`{"type":"object"}`),
			}},
		},
	}, ManagerOptions{})
	if err != nil {
		t.Fatalf("NewManager(SSE): %v", err)
	}
	defer func() { _ = mgr.Close(context.Background()) }()

	tools, _ := mgr.ServerTools("legacy")
	res, err := tools[0].Execute(context.Background(), agent.ToolCall{Name: "legacy__greet"}, nil)
	if err != nil || res.IsError || fmtToolText(res) != "hello-sse" {
		t.Fatalf("expected hello-sse, got res=%+v err=%v", res, err)
	}
}
