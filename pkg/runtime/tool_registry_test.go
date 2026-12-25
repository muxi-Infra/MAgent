package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type stubTool struct {
	name string
}

func (s *stubTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        s.name,
		Description: "stub " + s.name,
		Parameters:  json.RawMessage(`{"type":"object"}`),
	}
}

func (s *stubTool) Execute(context.Context, agent.ToolCall, func(agent.PartialResult)) (agent.ToolResult, error) {
	return agent.ToolResult{}, nil
}

func TestNewToolRegistry_Validation(t *testing.T) {
	t.Run("nil tool returns ErrInvalidConfig", func(t *testing.T) {
		_, err := NewToolRegistry(&stubTool{name: "read"}, nil)
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig, got %v", err)
		}
	})

	t.Run("empty tool name returns ErrInvalidConfig", func(t *testing.T) {
		_, err := NewToolRegistry(&stubTool{name: "   "})
		if !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("expected ErrInvalidConfig, got %v", err)
		}
	})

	t.Run("duplicate tool returns ErrDuplicateTool", func(t *testing.T) {
		_, err := NewToolRegistry(&stubTool{name: "bash"}, &stubTool{name: "bash"})
		if !errors.Is(err, ErrDuplicateTool) {
			t.Fatalf("expected ErrDuplicateTool, got %v", err)
		}
	})
}

func TestToolRegistry_GetAndSelect(t *testing.T) {
	readTool := &stubTool{name: "read"}
	writeTool := &stubTool{name: "write"}
	bashTool := &stubTool{name: "bash"}

	reg, err := NewToolRegistry(readTool, writeTool, bashTool)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if got, ok := reg.Get("write"); !ok || got != writeTool {
		t.Fatalf("Get(write) = (%v, %v), want (%v, true)", got, ok, writeTool)
	}
	if _, ok := reg.Get("missing"); ok {
		t.Fatalf("expected missing tool to return false")
	}

	// 验证白名单按声明顺序返回且自动去重
	selected, err := reg.Select([]string{"bash", "read", "bash"})
	if err != nil {
		t.Fatalf("Select failed: %v", err)
	}
	if len(selected) != 2 || selected[0] != bashTool || selected[1] != readTool {
		t.Fatalf("Select returned %v, want [bash, read]", selected)
	}

	// 验证 ["*"] 按注册顺序全选
	all, err := reg.Select([]string{"*"})
	if err != nil {
		t.Fatalf("Select(*) failed: %v", err)
	}
	if len(all) != 3 || all[0] != readTool || all[1] != writeTool || all[2] != bashTool {
		t.Fatalf("Select(*) returned %v, want [read, write, bash]", all)
	}

	// 验证空名单
	empty, err := reg.Select(nil)
	if err != nil || len(empty) != 0 {
		t.Fatalf("Select(nil) = (%v, %v), want (nil, nil)", empty, err)
	}

	// 验证未注册工具名返回 ErrUnknownTool
	if _, err := reg.Select([]string{"read", "unknown"}); !errors.Is(err, ErrUnknownTool) {
		t.Fatalf("expected ErrUnknownTool, got %v", err)
	}
}

func TestToolRegistry_NilReceiver(t *testing.T) {
	var reg *ToolRegistry
	if _, ok := reg.Get("read"); ok {
		t.Fatalf("expected false from nil ToolRegistry.Get")
	}
	if _, err := reg.Select([]string{"read"}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig from nil ToolRegistry.Select, got %v", err)
	}
	if err := reg.Close(context.Background()); err != nil {
		t.Fatalf("expected nil from nil ToolRegistry.Close, got %v", err)
	}
}

func TestToolRegistry_ConcurrentRead(t *testing.T) {
	reg, err := NewToolRegistry(
		&stubTool{name: "read"},
		&stubTool{name: "write"},
		&stubTool{name: "bash"},
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				if _, ok := reg.Get("read"); !ok {
					t.Errorf("Get(read) failed")
				}
				if got, err := reg.Select([]string{"*"}); err != nil || len(got) != 3 {
					t.Errorf("Select(*) = (%v, %v)", len(got), err)
				}
				if got, err := reg.Select([]string{"bash", "read"}); err != nil || len(got) != 2 {
					t.Errorf("Select(subset) = (%v, %v)", len(got), err)
				}
			}
		}()
	}
	wg.Wait()
}

type stubDynamicToolSource struct {
	order    []string
	tools    map[string][]agent.Tool
	ready    map[string]bool
	prefixes map[string][]string
	closed   bool
}

func (s *stubDynamicToolSource) ServerNames() []string {
	return s.order
}

func (s *stubDynamicToolSource) ServerTools(server string) ([]agent.Tool, bool) {
	list, ok := s.tools[server]
	return list, ok
}

func (s *stubDynamicToolSource) ServerReady(server string) bool {
	return s.ready[server]
}

func (s *stubDynamicToolSource) ServerPrefixes(server string) []string {
	if p, ok := s.prefixes[server]; ok {
		return p
	}
	return []string{server + "__"}
}

func (s *stubDynamicToolSource) Probe(context.Context, string) error {
	return nil
}

func (s *stubDynamicToolSource) ProbeAll(context.Context) map[string]error {
	return nil
}

func (s *stubDynamicToolSource) Close(context.Context) error {
	s.closed = true
	return nil
}

func TestToolRegistry_DynamicSource_GetSelectAndClose(t *testing.T) {
	localTool := &stubTool{name: "read"}
	orderQuery := &stubTool{name: "order__query"}
	orderRefund := &stubTool{name: "order__refund"}

	reg, err := NewToolRegistry(localTool)
	if err != nil {
		t.Fatalf("NewToolRegistry failed: %v", err)
	}
	if reg.hasDynamicSource() {
		t.Fatal("expected hasDynamicSource() == false before attach")
	}

	dyn := &stubDynamicToolSource{
		order: []string{"order", "opt"},
		tools: map[string][]agent.Tool{
			"order": {orderQuery, orderRefund},
			"opt":   nil,
		},
		ready: map[string]bool{
			"order": true,
			"opt":   false,
		},
		prefixes: map[string][]string{
			"order.api": {"order.api__", "order_api__"},
		},
	}
	reg.attachDynamicSource(dyn)
	if !reg.hasDynamicSource() {
		t.Fatal("expected hasDynamicSource() == true after attach")
	}

	// Get 统一覆盖本地与动态工具
	if got, ok := reg.Get("read"); !ok || got != localTool {
		t.Fatalf("Get(read) = (%v, %v), want localTool", got, ok)
	}
	if got, ok := reg.Get("order__refund"); !ok || got != orderRefund {
		t.Fatalf("Get(order__refund) = (%v, %v), want orderRefund", got, ok)
	}

	// Select("*") 返回本地 + 已就绪动态工具
	all, err := reg.Select([]string{"*"})
	if err != nil {
		t.Fatalf("Select(*) failed: %v", err)
	}
	if len(all) != 3 || all[0] != localTool || all[1] != orderQuery || all[2] != orderRefund {
		t.Fatalf("Select(*) = %v, want [read, order__query, order__refund]", all)
	}

	// Select("<server>__*") 与精确名（含未就绪可选 server 跳过）
	selected, err := reg.Select([]string{"order__*", "opt__ping", "read"})
	if err != nil {
		t.Fatalf("Select(wildcard+optional+local) failed: %v", err)
	}
	if len(selected) != 3 || selected[0] != orderQuery || selected[1] != orderRefund || selected[2] != localTool {
		t.Fatalf("Select returned %v", selected)
	}

	// 未知动态前缀报错
	if _, err := reg.Select([]string{"missing__*"}); !errors.Is(err, ErrUnknownTool) {
		t.Fatalf("expected ErrUnknownTool for unknown server wildcard, got %v", err)
	}

	// usesDynamicServer 覆盖原始名称与清洗后名称
	if !reg.usesDynamicServer([]string{"order.api__ping"}, "order.api") {
		t.Fatal("expected usesDynamicServer to match exact prefix")
	}
	if !reg.usesDynamicServer([]string{"order_api__*"}, "order.api") {
		t.Fatal("expected usesDynamicServer to match sanitized prefix")
	}
	if reg.usesDynamicServer([]string{"read"}, "order.api") {
		t.Fatal("expected usesDynamicServer == false for unrelated tools")
	}

	if err := reg.Close(context.Background()); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if !dyn.closed {
		t.Fatal("expected dynamic source to be closed")
	}
}

func TestToolRegistry_DynamicSource_DuplicateConflict(t *testing.T) {
	reg, err := NewToolRegistry(&stubTool{name: "order__query"})
	if err != nil {
		t.Fatalf("NewToolRegistry failed: %v", err)
	}
	reg.attachDynamicSource(&stubDynamicToolSource{
		order: []string{"order"},
		tools: map[string][]agent.Tool{
			"order": {&stubTool{name: "order__query"}},
		},
		ready: map[string]bool{"order": true},
	})

	if _, err := reg.Select([]string{"*"}); !errors.Is(err, ErrDuplicateTool) {
		t.Fatalf("expected ErrDuplicateTool from Select(*), got %v", err)
	}
	if _, err := reg.Select([]string{"order__*"}); !errors.Is(err, ErrDuplicateTool) {
		t.Fatalf("expected ErrDuplicateTool from Select(order__*), got %v", err)
	}
}
