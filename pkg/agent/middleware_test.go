package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type schemaStubTool struct {
	name   string
	schema json.RawMessage
}

func (s *schemaStubTool) Decl() ai.ToolDecl {
	return ai.ToolDecl{
		Name:        s.name,
		Description: "schema stub",
		Parameters:  s.schema,
	}
}

func (s *schemaStubTool) ExecutionMode() agent.ExecutionMode { return "" }
func (s *schemaStubTool) Annotations() agent.ToolAnnotations { return agent.ToolAnnotations{} }
func (s *schemaStubTool) Execute(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
	return agent.ToolResult{}, nil
}

func TestSchemaValidatorValidAndValidatedField(t *testing.T) {
	tl := &schemaStubTool{
		name:   "read",
		schema: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"limit":{"type":"integer"}},"required":["path"],"additionalProperties":false}`),
	}
	reg, err := agent.NewToolRegistry(tl)
	if err != nil {
		t.Fatalf("创建注册表失败: %v", err)
	}

	var seenValidated json.RawMessage
	base := func(_ context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
		seenValidated = call.Validated
		return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: "ok"}}}, nil
	}

	exec := agent.ApplyToolMiddleware(base, agent.NewSchemaValidator(reg.Get))
	rawArgs := json.RawMessage(`{"path":"main.go","limit":10}`)
	res, err := exec(context.Background(), agent.ToolCallRequest{
		ToolCallID: "c1",
		ToolName:   "read",
		Arguments:  rawArgs,
	})
	if err != nil {
		t.Fatalf("合法参数不应返回 Go error，实际: %v", err)
	}
	if res.IsError {
		t.Fatalf("合法参数不应标记 IsError: %+v", res)
	}
	if string(seenValidated) != string(rawArgs) {
		t.Fatalf("call.Validated = %s，期望 %s", seenValidated, rawArgs)
	}
}

func TestSchemaValidatorInvalidReturnsErrorToolResult(t *testing.T) {
	tl := &schemaStubTool{
		name:   "read",
		schema: json.RawMessage(`{"type":"object","properties":{"path":{"type":"string"},"limit":{"type":"integer"}},"required":["path"]}`),
	}
	reg, err := agent.NewToolRegistry(tl)
	if err != nil {
		t.Fatalf("创建注册表失败: %v", err)
	}

	cases := []struct {
		name string
		args json.RawMessage
	}{
		{name: "缺少必填字段", args: json.RawMessage(`{"limit":10}`)},
		{name: "字段类型错误", args: json.RawMessage(`{"path":123}`)},
		{name: "非法 JSON 语法", args: json.RawMessage(`{"path":`)},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			nextCalled := false
			base := func(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
				nextCalled = true
				return agent.ToolResult{}, nil
			}
			exec := agent.ApplyToolMiddleware(base, agent.NewSchemaValidator(reg.Get))
			res, err := exec(context.Background(), agent.ToolCallRequest{
				ToolCallID: "c1",
				ToolName:   "read",
				Arguments:  tc.args,
			})
			if err != nil {
				t.Fatalf("校验失败应编码为 ToolResult 而非 Go error，实际: %v", err)
			}
			if nextCalled {
				t.Fatal("校验失败时不应调用下游执行器")
			}
			if !res.IsError || len(res.Content) == 0 {
				t.Fatalf("校验失败应返回 IsError=true 且含可读提示，实际: %+v", res)
			}
			tb, ok := res.Content[0].(ai.TextBlock)
			if !ok || strings.TrimSpace(tb.Text) == "" {
				t.Fatalf("错误内容应为非空 TextBlock，实际: %#v", res.Content[0])
			}
		})
	}

	t.Run("非法 Schema 编译失败", func(t *testing.T) {
		broken := &schemaStubTool{
			name:   "broken",
			schema: json.RawMessage(`{"type":123}`),
		}
		brokenReg, err := agent.NewToolRegistry(broken)
		if err != nil {
			t.Fatalf("创建注册表失败: %v", err)
		}

		nextCalled := false
		base := func(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
			nextCalled = true
			return agent.ToolResult{}, nil
		}
		exec := agent.ApplyToolMiddleware(base, agent.NewSchemaValidator(brokenReg.Get))
		res, err := exec(context.Background(), agent.ToolCallRequest{
			ToolCallID: "c-broken",
			ToolName:   "broken",
			Arguments:  json.RawMessage(`{}`),
		})
		if err != nil {
			t.Fatalf("Schema 编译失败应编码为 ToolResult 而非 Go error，实际: %v", err)
		}
		if nextCalled {
			t.Fatal("Schema 编译失败时不应调用下游执行器")
		}
		if !res.IsError || len(res.Content) == 0 {
			t.Fatalf("Schema 编译失败应返回 IsError=true 且含可读提示，实际: %+v", res)
		}
		tb, ok := res.Content[0].(ai.TextBlock)
		if !ok || strings.TrimSpace(tb.Text) == "" {
			t.Fatalf("错误内容应为非空 TextBlock，实际: %#v", res.Content[0])
		}
	})
}

func TestSchemaValidatorEmptySchemaAndConcurrency(t *testing.T) {
	t.Run("无 Schema 工具与未命中工具直接透传", func(t *testing.T) {
		noSchema := &schemaStubTool{name: "ping", schema: nil}
		reg, err := agent.NewToolRegistry(noSchema)
		if err != nil {
			t.Fatalf("创建注册表失败: %v", err)
		}

		var gotValidated json.RawMessage
		base := func(_ context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
			gotValidated = call.Validated
			return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: call.ToolName}}}, nil
		}

		exec := agent.ApplyToolMiddleware(base, agent.NewSchemaValidator(reg.Get))
		args := json.RawMessage(`{"x":1}`)
		if _, err := exec(context.Background(), agent.ToolCallRequest{ToolName: "ping", Arguments: args}); err != nil {
			t.Fatalf("空 Schema 透传失败: %v", err)
		}
		if string(gotValidated) != string(args) {
			t.Fatalf("空 Schema 应填充 Validated，实际: %s", gotValidated)
		}

		// 未找到工具、lookup == nil 或 lookup 返回 (nil, true) 时均安全透传
		execNil := agent.ApplyToolMiddleware(base, agent.NewSchemaValidator(nil))
		if _, err := execNil(context.Background(), agent.ToolCallRequest{ToolName: "missing"}); err != nil {
			t.Fatalf("nil lookup 透传失败: %v", err)
		}
		execNilTool := agent.ApplyToolMiddleware(base, agent.NewSchemaValidator(func(string) (agent.Tool, bool) {
			return nil, true
		}))
		if _, err := execNilTool(context.Background(), agent.ToolCallRequest{ToolName: "nil-tool"}); err != nil {
			t.Fatalf("lookup 返回 nil tool 时透传失败: %v", err)
		}
		if _, err := exec(context.Background(), agent.ToolCallRequest{ToolName: "missing"}); err != nil {
			t.Fatalf("未知工具透传失败: %v", err)
		}
	})

	t.Run("并发校验同一 Schema 保持并发安全", func(t *testing.T) {
		tl := &schemaStubTool{
			name:   "search",
			schema: json.RawMessage(`{"type":"object","properties":{"q":{"type":"string"}},"required":["q"]}`),
		}
		reg, err := agent.NewToolRegistry(tl)
		if err != nil {
			t.Fatalf("创建注册表失败: %v", err)
		}

		base := func(_ context.Context, call agent.ToolCallRequest) (agent.ToolResult, error) {
			return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: string(call.Validated)}}}, nil
		}
		exec := agent.ApplyToolMiddleware(base, agent.NewSchemaValidator(reg.Get))

		var wg sync.WaitGroup
		for i := range 16 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				raw := json.RawMessage(fmt.Sprintf(`{"q":"item-%d"}`, idx))
				res, err := exec(context.Background(), agent.ToolCallRequest{
					ToolCallID: fmt.Sprintf("c-%d", idx),
					ToolName:   "search",
					Arguments:  raw,
				})
				if err != nil || res.IsError {
					t.Errorf("并发校验失败: res=%+v err=%v", res, err)
				}
			}(i)
		}
		wg.Wait()
	})
}

func TestTimeoutAndTruncateTimeout(t *testing.T) {
	base := func(ctx context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
		<-ctx.Done()
		return agent.ToolResult{}, ctx.Err()
	}

	exec := agent.ApplyToolMiddleware(base, agent.TimeoutAndTruncate(25*time.Millisecond, 100))
	_, err := exec(context.Background(), agent.ToolCallRequest{ToolName: "slow"})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("超时应触发 context.DeadlineExceeded，实际: %v", err)
	}
}

func TestTimeoutAndTruncateUTF8Safe(t *testing.T) {
	const suffix = "\n... (truncated)"
	// 混合 3 字节中文与 4 字节 Emoji：每个「你」3B，「🚀」4B
	longText := strings.Repeat("你好🚀世界", 20)
	img := ai.ImageBlock{Data: "aGk=", MIMEType: "image/png"}

	for _, maxBytes := range []int{10, 11, 13, 20} {
		t.Run(fmt.Sprintf("maxBytes=%d", maxBytes), func(t *testing.T) {
			origContent := []ai.Block{
				ai.TextBlock{Text: longText},
				img,
			}
			base := func(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
				return agent.ToolResult{
					Content: origContent,
				}, nil
			}

			exec := agent.ApplyToolMiddleware(base, agent.TimeoutAndTruncate(0, maxBytes))
			res, err := exec(context.Background(), agent.ToolCallRequest{ToolName: "read"})
			if err != nil {
				t.Fatalf("期望无错误，实际: %v", err)
			}
			if len(res.Content) != 2 {
				t.Fatalf("内容块数量 = %d，期望 2", len(res.Content))
			}

			gotText := res.Content[0].(ai.TextBlock).Text
			if !utf8.ValidString(gotText) {
				t.Fatalf("截断后破坏了 UTF-8 编码: %q", gotText)
			}
			if !strings.HasSuffix(gotText, suffix) {
				t.Fatalf("截断后应附加提示后缀 %q，实际: %q", suffix, gotText)
			}
			prefix := strings.TrimSuffix(gotText, suffix)
			if len(prefix) > maxBytes || len(prefix) == 0 {
				t.Fatalf("截断前缀字节数 = %d，应在 (0, %d] 区间内: %q", len(prefix), maxBytes, prefix)
			}

			gotImg, ok := res.Content[1].(ai.ImageBlock)
			if !ok || gotImg != img {
				t.Fatalf("非文本 ImageBlock 不应被修改: %#v", res.Content[1])
			}
			if origContent[0].(ai.TextBlock).Text != longText {
				t.Fatal("原 Content 切片不应被原地篡改")
			}
		})
	}

	t.Run("未超过上限时原样保留", func(t *testing.T) {
		short := "短文本ok"
		base := func(_ context.Context, _ agent.ToolCallRequest) (agent.ToolResult, error) {
			return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: short}}}, nil
		}
		exec := agent.ApplyToolMiddleware(base, agent.TimeoutAndTruncate(0, 64))
		res, err := exec(context.Background(), agent.ToolCallRequest{ToolName: "echo"})
		if err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if got := res.Content[0].(ai.TextBlock).Text; got != short {
			t.Fatalf("未超限文本不应改动: got=%q want=%q", got, short)
		}
	})
}
