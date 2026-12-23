package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/runtime/mcp"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type localEchoTool struct{ name string }

func (l localEchoTool) Declaration() ai.Tool {
	return ai.Tool{Name: l.name, Parameters: json.RawMessage(`{"type":"object"}`)}
}

func (l localEchoTool) Execute(context.Context, agent.ToolCall, func(agent.PartialResult)) (agent.ToolResult, error) {
	return agent.ToolResult{Content: []ai.Content{ai.TextContent{Text: "local"}}}, nil
}

func TestRuntime_ApprovalWildcardMatchingAndValidation(t *testing.T) {
	bad := ApprovalPolicy{
		Default: ApprovalAllow,
		Rules:   map[string]ApprovalAction{"bad*": ApprovalAsk},
	}
	if err := bad.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("invalid wildcard Validate = %v, want ErrInvalidConfig", err)
	}

	policy := ApprovalPolicy{
		Default: ApprovalDeny,
		Rules: map[string]ApprovalAction{
			"github__*":        ApprovalAsk,
			"github__get_repo": ApprovalAllow,
		},
	}
	var prompted []string
	approver, err := policy.buildApprover(func(_ context.Context, req session.ApprovalRequest) (session.Approval, error) {
		prompted = append(prompted, req.ToolName)
		return session.Approval{Allow: true}, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx := t.Context()
	// 精确匹配优先于前缀通配。
	res, err := approver.Approve(ctx, session.ApprovalRequest{ToolName: "github__get_repo"})
	if err != nil || !res.Allow {
		t.Fatalf("exact rule failed: (%+v, %v)", res, err)
	}
	// 前缀通配优先于 default。
	res, err = approver.Approve(ctx, session.ApprovalRequest{ToolName: "github__create_issue"})
	if err != nil || !res.Allow {
		t.Fatalf("wildcard rule failed: (%+v, %v)", res, err)
	}
	if !slices.Equal(prompted, []string{"github__create_issue"}) {
		t.Fatalf("prompted = %v, want [github__create_issue]", prompted)
	}
	// 未命中回退 default (deny)。
	res, err = approver.Approve(ctx, session.ApprovalRequest{ToolName: "local_tool"})
	if err != nil || res.Allow {
		t.Fatalf("default deny failed: (%+v, %v)", res, err)
	}
}

func TestRuntime_MCPIntegrationAndListChangedRefresh(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	mcpSrv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "order-mcp", Version: "v1"}, nil)
	mcpSrv.AddTool(&sdkmcp.Tool{
		Name:        "query_order",
		InputSchema: json.RawMessage(`{"type":"object"}`),
	}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "order-ok"}}}, nil
	})

	handler := sdkmcp.NewStreamableHTTPHandler(func(_ *http.Request) *sdkmcp.Server { return mcpSrv }, nil)
	httpSrv := httptest.NewServer(handler)
	defer httpSrv.Close()

	rt, err := NewWithContext(ctx, Config{
		Models:       runtimeTestModels(),
		Tools:        []agent.Tool{localEchoTool{name: "local_ping"}},
		StoreFactory: jsonl.NewFactory(t.TempDir(), jsonl.Options{}),
		MCPServers: map[string]mcp.ServerConfig{
			"order": {
				Transport: mcp.TransportHTTP,
				URL:       httpSrv.URL,
			},
		},
		Profiles: []AgentProfile{
			{
				Name:     "order-agent",
				Provider: "stub",
				Model:    "m1",
				Tools:    []string{"local_ping", "order__*"},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewWithContext failed: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	// 验证 ProfileTools 与 Runtime.Tool 查找。
	ptools, ok := rt.ProfileTools("order-agent")
	if !ok || len(ptools) != 2 {
		t.Fatalf("ProfileTools = (%v, %v), want 2 tools", ptools, ok)
	}
	if _, ok := rt.Tool("order__query_order"); !ok {
		t.Fatal("Runtime.Tool(order__query_order) expected true")
	}

	// 打开会话并通过 OpenOption 追加自定义工具。
	sess, err := rt.CreateSession(ctx, "order-agent", SessionCreateOptions{}, func(o *session.Options) {
		o.Tools = append(o.Tools, localEchoTool{name: "session_extra"})
	})
	if err != nil {
		t.Fatalf("CreateSession failed: %v", err)
	}
	defer func() { _ = sess.Close(context.Background()) }()

	toolsChanged := make(chan []string, 4)
	sess.Subscribe(func(_ context.Context, ev session.Event) {
		if tc, ok := ev.(session.ToolsChanged); ok {
			toolsChanged <- tc.Tools
		}
	})

	// 动态往 MCP server 新增工具并触发 list_changed，验证会话无感刷新且保留 session_extra。
	mcpSrv.AddTool(&sdkmcp.Tool{
		Name:        "cancel_order",
		InputSchema: json.RawMessage(`{"type":"object"}`),
	}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "canceled"}}}, nil
	})

	select {
	case updated := <-toolsChanged:
		want := []string{"local_ping", "order__cancel_order", "order__query_order", "session_extra"}
		sorted := slices.Clone(updated)
		slices.Sort(sorted)
		if !slices.Equal(sorted, want) {
			t.Fatalf("ToolsChanged = %v, want %v", sorted, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for session ToolsChanged after MCP list_changed")
	}

	// 验证新开会话也能立刻看到更新后的工具列表。
	ptoolsAfter, _ := rt.ProfileTools("order-agent")
	if len(ptoolsAfter) != 3 {
		t.Fatalf("ProfileTools after list_changed = %d, want 3", len(ptoolsAfter))
	}
}

func TestRuntime_MCPSanitizedServerNameLookup(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	mcpSrv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "git-srv", Version: "v1"}, nil)
	mcpSrv.AddTool(&sdkmcp.Tool{
		Name:        "search",
		InputSchema: json.RawMessage(`{"type":"object"}`),
	}, func(_ context.Context, _ *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		return &sdkmcp.CallToolResult{Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: "ok"}}}, nil
	})
	httpSrv := httptest.NewServer(sdkmcp.NewStreamableHTTPHandler(func(_ *http.Request) *sdkmcp.Server { return mcpSrv }, nil))
	defer httpSrv.Close()

	rt, err := NewWithContext(ctx, Config{
		Models: runtimeTestModels(),
		MCPServers: map[string]mcp.ServerConfig{
			"git.hub": {
				Transport: mcp.TransportHTTP,
				URL:       httpSrv.URL,
			},
		},
		Profiles: []AgentProfile{
			{
				Name:     "by-sanitized",
				Provider: "stub",
				Model:    "m1",
				Tools:    []string{"git_hub__search"},
			},
			{
				Name:     "by-raw-wildcard",
				Provider: "stub",
				Model:    "m1",
				Tools:    []string{"git.hub__*"},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewWithContext failed: %v", err)
	}
	defer func() { _ = rt.Close(context.Background()) }()

	if _, ok := rt.Tool("git_hub__search"); !ok {
		t.Fatal("Runtime.Tool(git_hub__search) expected true")
	}
	if p1, ok := rt.ProfileTools("by-sanitized"); !ok || len(p1) != 1 {
		t.Fatalf("by-sanitized tools = (%v, %v)", p1, ok)
	}
	if p2, ok := rt.ProfileTools("by-raw-wildcard"); !ok || len(p2) != 1 {
		t.Fatalf("by-raw-wildcard tools = (%v, %v)", p2, ok)
	}
}
