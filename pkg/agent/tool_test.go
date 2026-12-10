package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type stubTool struct {
	name string
	desc string
	mode agent.ExecutionMode
	ann  agent.ToolAnnotations
}

func (s *stubTool) Decl() ai.ToolDecl {
	return ai.ToolDecl{
		Name:        s.name,
		Description: s.desc,
		Parameters:  json.RawMessage(`{"type":"object"}`),
	}
}

func (s *stubTool) ExecutionMode() agent.ExecutionMode {
	return s.mode
}

func (s *stubTool) Annotations() agent.ToolAnnotations {
	return s.ann
}

func (s *stubTool) Execute(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
	return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: s.name}}}, nil
}

func TestApplyToolMiddlewareOrder(t *testing.T) {
	t.Run("按声明顺序从外到内执行并透传返回值与错误", func(t *testing.T) {
		var trace []string
		wantErr := errors.New("boom")

		makeMW := func(tag string) agent.ToolMiddleware {
			return func(next agent.ToolExecutor) agent.ToolExecutor {
				return func(ctx context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
					trace = append(trace, tag+":before")
					res, err := next(ctx, call)
					trace = append(trace, tag+":after")
					return res, err
				}
			}
		}

		base := func(_ context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
			trace = append(trace, "base:"+call.ToolName)
			return agent.ToolResult{
				Content: []ai.Block{ai.TextBlock{Text: "ok"}},
				IsError: true,
			}, wantErr
		}

		exec := agent.ApplyToolMiddleware(base, nil, makeMW("mw1"), nil, makeMW("mw2"), nil)
		gotRes, gotErr := exec(context.Background(), agent.ToolCallRequest{ToolName: "echo"})

		wantTrace := []string{"mw1:before", "mw2:before", "base:echo", "mw2:after", "mw1:after"}
		if !reflect.DeepEqual(trace, wantTrace) {
			t.Fatalf("执行轨迹 = %v，期望 %v", trace, wantTrace)
		}
		if !errors.Is(gotErr, wantErr) {
			t.Fatalf("返回错误 = %v，期望 %v", gotErr, wantErr)
		}
		if !gotRes.IsError || len(gotRes.Content) != 1 {
			t.Fatalf("返回结果未完整透传: %+v", gotRes)
		}
	})

	t.Run("空中间件列表直接透传基础执行器", func(t *testing.T) {
		base := func(_ context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
			return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: call.ToolCallID}}}, nil
		}

		exec := agent.ApplyToolMiddleware(base)
		res, err := exec(context.Background(), agent.ToolCallRequest{ToolCallID: "call-1"})
		if err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if len(res.Content) != 1 || res.Content[0].(ai.TextBlock).Text != "call-1" {
			t.Fatalf("返回值不符合预期: %+v", res)
		}
	})
}

func TestToolRegistryRegisterAndGet(t *testing.T) {
	t.Run("合法注册、查询与未命中", func(t *testing.T) {
		t1 := &stubTool{name: "read_file", desc: "read"}
		t2 := &stubTool{name: "search", desc: "search"}

		reg, err := agent.NewToolRegistry(t1)
		if err != nil {
			t.Fatalf("创建注册表失败: %v", err)
		}
		if err := reg.Register(t2); err != nil {
			t.Fatalf("注册第二个工具失败: %v", err)
		}

		got, ok := reg.Get("read_file")
		if !ok || got != t1 {
			t.Fatalf("Get(read_file) = (%v, %v)，期望 (%v, true)", got, ok, t1)
		}

		missing, ok := reg.Get("unknown")
		if ok || missing != nil {
			t.Fatalf("未注册工具应返回 (nil, false)，实际 (%v, %v)", missing, ok)
		}
	})

	t.Run("拒绝 nil 与空名称工具", func(t *testing.T) {
		reg, err := agent.NewToolRegistry()
		if err != nil {
			t.Fatalf("创建空注册表失败: %v", err)
		}

		if err := reg.Register(nil); !errors.Is(err, agent.ErrInvalidTool) {
			t.Fatalf("注册 nil 应返回 ErrInvalidTool，实际: %v", err)
		}
		if err := reg.Register(&stubTool{name: ""}); !errors.Is(err, agent.ErrInvalidTool) {
			t.Fatalf("注册空名称应返回 ErrInvalidTool，实际: %v", err)
		}
		if _, err := agent.NewToolRegistry(&stubTool{name: ""}); !errors.Is(err, agent.ErrInvalidTool) {
			t.Fatalf("NewToolRegistry 传入非法工具应返回 ErrInvalidTool，实际: %v", err)
		}
	})

	t.Run("拒绝重名工具且不破坏已有注册", func(t *testing.T) {
		first := &stubTool{name: "dup", desc: "first"}
		second := &stubTool{name: "dup", desc: "second"}

		reg, err := agent.NewToolRegistry(first)
		if err != nil {
			t.Fatalf("创建注册表失败: %v", err)
		}
		if err := reg.Register(second); !errors.Is(err, agent.ErrDuplicateTool) {
			t.Fatalf("重复注册应返回 ErrDuplicateTool，实际: %v", err)
		}

		got, ok := reg.Get("dup")
		if !ok || got != first {
			t.Fatalf("重名失败后原有工具被污染: (%v, %v)", got, ok)
		}

		if _, err := agent.NewToolRegistry(first, second); !errors.Is(err, agent.ErrDuplicateTool) {
			t.Fatalf("NewToolRegistry 传入重名工具应返回 ErrDuplicateTool，实际: %v", err)
		}
	})
}

func TestToolRegistryOrderStabilityAndIsolation(t *testing.T) {
	const total = 12
	var wantNames []string
	var initial []agent.Tool
	for i := range total {
		name := fmt.Sprintf("tool_%02d", i)
		wantNames = append(wantNames, name)
		initial = append(initial, &stubTool{name: name, desc: name})
	}

	reg, err := agent.NewToolRegistry(initial[:6]...)
	if err != nil {
		t.Fatalf("初始化注册表失败: %v", err)
	}
	for _, tl := range initial[6:] {
		if err := reg.Register(tl); err != nil {
			t.Fatalf("增量注册失败: %v", err)
		}
	}

	// 多次读取均须保持严格一致的注册顺序，保证模型 Prompt Cache 稳定。
	for round := range 5 {
		list := reg.List()
		if len(list) != total {
			t.Fatalf("第 %d 次 List() 长度 = %d，期望 %d", round, len(list), total)
		}
		for i, tl := range list {
			if tl.Decl().Name != wantNames[i] {
				t.Fatalf("第 %d 次 List()[%d] = %q，期望 %q", round, i, tl.Decl().Name, wantNames[i])
			}
		}

		decls := reg.Decls()
		if len(decls) != total {
			t.Fatalf("第 %d 次 Decls() 长度 = %d，期望 %d", round, len(decls), total)
		}
		for i, d := range decls {
			if d.Name != wantNames[i] {
				t.Fatalf("第 %d 次 Decls()[%d] = %q，期望 %q", round, i, d.Name, wantNames[i])
			}
		}
	}

	// 篡改返回切片不应影响注册表内部状态。
	listCopy := reg.List()
	listCopy[0] = nil
	_ = append(listCopy, &stubTool{name: "extra"})
	if got := reg.List(); got[0] == nil || got[0].Decl().Name != wantNames[0] || len(got) != total {
		t.Fatalf("修改 List() 返回切片影响了注册表内部状态")
	}

	declsCopy := reg.Decls()
	declsCopy[0].Name = "tampered"
	if got := reg.Decls(); got[0].Name != wantNames[0] || len(got) != total {
		t.Fatalf("修改 Decls() 返回切片影响了注册表内部状态")
	}
}

func TestToolRegistryConcurrentAccess(t *testing.T) {
	reg, err := agent.NewToolRegistry(&stubTool{name: "seed"})
	if err != nil {
		t.Fatalf("初始化注册表失败: %v", err)
	}

	const workers = 16
	const opsPerWorker = 20

	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range opsPerWorker {
				name := fmt.Sprintf("w%d_t%d", id, i)
				_ = reg.Register(&stubTool{name: name})
				_, _ = reg.Get("seed")
				_, _ = reg.Get(name)
				_ = reg.List()
				_ = reg.Decls()
			}
		}(w)
	}
	wg.Wait()

	wantCount := 1 + workers*opsPerWorker
	if got := len(reg.List()); got != wantCount {
		t.Fatalf("并发注册后工具总数 = %d，期望 %d", got, wantCount)
	}
}
