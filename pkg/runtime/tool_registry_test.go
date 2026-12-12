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
