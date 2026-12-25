package tools

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func resultText(res agent.ToolResult) string {
	var sb strings.Builder
	for _, c := range res.Content {
		if tc, ok := c.(ai.TextContent); ok {
			sb.WriteString(tc.Text)
		}
	}
	return sb.String()
}

func TestLoadSkillTool(t *testing.T) {
	ctx := context.Background()
	tool := NewLoadSkillTool(func(_ context.Context, name string) (string, error) {
		if name == "repo-helper" {
			return "skill body content", nil
		}
		return "", errors.New("not found")
	}, "repo-helper")

	res, err := tool.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"name":"repo-helper"}`)}, nil)
	if err != nil || res.IsError || resultText(res) != "skill body content" {
		t.Fatalf("unexpected load_skill result: (%+v, %v)", res, err)
	}

	denied, err := tool.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"name":"other-skill"}`)}, nil)
	if err != nil || !denied.IsError {
		t.Fatalf("expected IsError for unmounted skill, got (%+v, %v)", denied, err)
	}

	empty, err := tool.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"name":""}`)}, nil)
	if err != nil || !empty.IsError {
		t.Fatalf("expected IsError for empty name, got (%+v, %v)", empty, err)
	}

	// 传入全空白 allowedSkills 不应启用空拦截名单
	unrestricted := NewLoadSkillTool(func(_ context.Context, name string) (string, error) {
		return "loaded:" + name, nil
	}, "  ", "")
	openRes, err := unrestricted.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"name":"any-skill"}`)}, nil)
	if err != nil || openRes.IsError || resultText(openRes) != "loaded:any-skill" {
		t.Fatalf("expected unrestricted load_skill to succeed, got (%+v, %v)", openRes, err)
	}
}

type stubOffloadReader struct {
	fn func(ctx context.Context, ref string, offset, limit int) (string, error)
}

func (s stubOffloadReader) Read(ctx context.Context, ref string, offset, limit int) (string, error) {
	return s.fn(ctx, ref, offset, limit)
}

func TestReadOffloadTool(t *testing.T) {
	ctx := context.Background()
	tool := NewReadOffloadTool(stubOffloadReader{
		fn: func(_ context.Context, ref string, offset, limit int) (string, error) {
			if ref == "offload/a.txt" && offset == 2 && limit == 10 {
				return "[lines 2-2 of 5]\nline2", nil
			}
			return "", errors.New("not found")
		},
	})
	if tool.Declaration().Name != "read_offload" {
		t.Fatalf("unexpected tool name: %s", tool.Declaration().Name)
	}

	okRes, err := tool.Execute(ctx, agent.ToolCall{
		Arguments: json.RawMessage(`{"ref":"offload/a.txt","offset":2,"limit":10}`),
	}, nil)
	if err != nil || okRes.IsError || !strings.Contains(resultText(okRes), "line2") {
		t.Fatalf("unexpected read_offload result: (%+v, %v)", okRes, err)
	}

	emptyRef, err := tool.Execute(ctx, agent.ToolCall{
		Arguments: json.RawMessage(`{"ref":"  "}`),
	}, nil)
	if err != nil || !emptyRef.IsError {
		t.Fatalf("expected IsError for empty ref, got (%+v, %v)", emptyRef, err)
	}

	readErr, err := tool.Execute(ctx, agent.ToolCall{
		Arguments: json.RawMessage(`{"ref":"missing"}`),
	}, nil)
	if err != nil || !readErr.IsError {
		t.Fatalf("expected IsError when reader fails, got (%+v, %v)", readErr, err)
	}

	nilReader := NewReadOffloadTool(nil)
	nilRes, err := nilReader.Execute(ctx, agent.ToolCall{
		Arguments: json.RawMessage(`{"ref":"offload/a.txt"}`),
	}, nil)
	if err != nil || !nilRes.IsError {
		t.Fatalf("expected IsError for nil reader, got (%+v, %v)", nilRes, err)
	}
}

func TestBuiltInToolsRegisteredAsReserved(t *testing.T) {
	// 契约测试：pkg/runtime/tools 中每个公开的内置工具构造器产物名称都必须登记在 ReservedNames() 或 SandboxToolNames() 中。
	builtIns := []agent.Tool{
		NewLoadSkillTool(nil),
		NewReadOffloadTool(nil),
		NewGrepOffloadTool(nil),
		NewBashTool(nil),
		NewReadFileTool(nil),
		NewWriteFileTool(nil),
		NewStageOffloadTool(nil),
	}
	for _, tl := range builtIns {
		name := tl.Declaration().Name
		if !IsReservedName(name) && !IsSandboxToolName(name) {
			t.Fatalf("built-in tool %q is not registered in ReservedNames() or SandboxToolNames()", name)
		}
	}

	// 通过 AST 扫描 pkg/runtime/tools/*.go，防止新增 New*Tool 时遗漏登记。
	matches, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var exportedConstructors []string
	fset := token.NewFileSet()
	for _, file := range matches {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || !fn.Name.IsExported() {
				continue
			}
			if strings.HasPrefix(fn.Name.Name, "New") && strings.HasSuffix(fn.Name.Name, "Tool") {
				exportedConstructors = append(exportedConstructors, fn.Name.Name)
			}
		}
	}
	slices.Sort(exportedConstructors)
	registeredCount := len(ReservedNames()) + len(SandboxToolNames())
	if len(exportedConstructors) != len(builtIns) || registeredCount != len(builtIns) {
		t.Fatalf("built-in tool constructors %v, builtIns=%d, ReservedNames=%v, SandboxToolNames=%v",
			exportedConstructors, len(builtIns), ReservedNames(), SandboxToolNames())
	}
}

func TestWorkspaceTools(t *testing.T) {
	ctx := context.Background()
	files := map[string][]byte{}

	bash := NewBashTool(func(_ context.Context, cmd string, _ time.Duration) (string, string, int, error) {
		if cmd == "fail" {
			return "", "boom", 2, nil
		}
		if cmd == "timeout" {
			return "partial", "timed out", -1, errors.New("deadline exceeded")
		}
		return "ok:" + cmd, "", 0, nil
	})
	read := NewReadFileTool(func(_ context.Context, path string) ([]byte, error) {
		data, ok := files[path]
		if !ok {
			return nil, fmt.Errorf("not found")
		}
		return data, nil
	})
	write := NewWriteFileTool(func(_ context.Context, path string, data []byte) error {
		files[path] = data
		return nil
	})

	if res, err := write.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"path":"a.txt","content":"hello"}`)}, nil); err != nil || res.IsError {
		t.Fatalf("write failed: (%+v, %v)", res, err)
	}
	if res, err := read.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"path":"a.txt"}`)}, nil); err != nil || res.IsError || res.Content[0].(ai.TextContent).Text != "hello" {
		t.Fatalf("read unexpected: (%+v, %v)", res, err)
	}
	if res, err := bash.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"command":"ls"}`)}, nil); err != nil || res.IsError {
		t.Fatalf("bash unexpected: (%+v, %v)", res, err)
	}
	if res, err := bash.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"command":"fail"}`)}, nil); err != nil || !res.IsError {
		t.Fatalf("bash nonzero exit should set IsError: (%+v, %v)", res, err)
	}
	if res, err := bash.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"command":""}`)}, nil); err != nil || !res.IsError {
		t.Fatalf("empty command should set IsError: (%+v, %v)", res, err)
	}
	if res, err := bash.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"command":"timeout"}`)}, nil); err != nil || !res.IsError || !strings.Contains(resultText(res), "partial") {
		t.Fatalf("error with output should preserve stdout/stderr: (%+v, %v)", res, err)
	}
}

type stubOffloadSearcher struct {
	fn func(ctx context.Context, ref, pattern string, maxMatches int) (string, error)
}

func (s stubOffloadSearcher) Search(ctx context.Context, ref, pattern string, maxMatches int) (string, error) {
	return s.fn(ctx, ref, pattern, maxMatches)
}

func TestGrepAndStageOffloadTools(t *testing.T) {
	ctx := context.Background()
	grepTool := NewGrepOffloadTool(stubOffloadSearcher{
		fn: func(_ context.Context, ref, pattern string, maxMatches int) (string, error) {
			if ref == "s1/c1.txt" && pattern == "err" && maxMatches == 5 {
				return "[matches 1-1 of 1]\nL1: err line", nil
			}
			return "", errors.New("unexpected")
		},
	})
	res, err := grepTool.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"ref":"s1/c1.txt","pattern":"err","max_matches":5}`)}, nil)
	if err != nil || res.IsError || !strings.Contains(resultText(res), "L1: err line") {
		t.Fatalf("grep_offload unexpected: (%+v, %v)", res, err)
	}

	stageTool := NewStageOffloadTool(func(_ context.Context, ref, destPath string) (string, error) {
		return fmt.Sprintf("staged %s -> %s", ref, destPath), nil
	})
	stageRes, err := stageTool.Execute(ctx, agent.ToolCall{Arguments: json.RawMessage(`{"ref":"s1/c1.txt","dest_path":"/workspace/in.txt"}`)}, nil)
	if err != nil || stageRes.IsError || !strings.Contains(resultText(stageRes), "staged s1/c1.txt -> /workspace/in.txt") {
		t.Fatalf("stage_offload unexpected: (%+v, %v)", stageRes, err)
	}
}
