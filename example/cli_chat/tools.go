package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// newWorkspaceTools 返回示例应用自备的工作区只读工具集。
func newWorkspaceTools(rootDir string) []agent.Tool {
	return []agent.Tool{
		&currentTimeTool{},
		&listDirTool{rootDir: rootDir},
		&readFileTool{rootDir: rootDir},
		&grepSearchTool{rootDir: rootDir},
	}
}

type currentTimeTool struct{}

func (t *currentTimeTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        "get_current_time",
		Description: "Get the current local date and time.",
		Parameters:  json.RawMessage(`{"type":"object","properties":{}}`),
	}
}

func (t *currentTimeTool) Execute(context.Context, agent.ToolCall, func(agent.PartialResult)) (agent.ToolResult, error) {
	return textToolResult(time.Now().Format("2006-01-02 15:04:05 MST")), nil
}

type listDirTool struct {
	rootDir string
}

func (t *listDirTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        "list_dir",
		Description: "List files and subdirectories under a relative workspace directory.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"path": {"type": "string", "description": "Relative directory path; leave empty or '.' for workspace root."}
			}
		}`),
	}
}

func (t *listDirTool) Execute(_ context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	args, err := decodeToolArgs[struct {
		Path string `json:"path"`
	}](call.Arguments)
	if err != nil {
		return errToolResult("参数解析失败: %v", err), nil
	}

	target, err := resolveWorkspacePath(t.rootDir, args.Path, true)
	if err != nil {
		return errToolResult("%v", err), nil
	}

	entries, err := os.ReadDir(target)
	if err != nil {
		return errToolResult("读取目录失败: %v", err), nil
	}

	var sb strings.Builder
	for _, entry := range entries {
		kind := "file"
		if entry.IsDir() {
			kind = "dir"
		}
		fmt.Fprintf(&sb, "[%s] %s\n", kind, entry.Name())
	}
	if sb.Len() == 0 {
		return textToolResult("(空目录)"), nil
	}
	return textToolResult(strings.TrimSpace(sb.String())), nil
}

type readFileTool struct {
	rootDir string
}

func (t *readFileTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        "read_file",
		Description: "Read a text file in the workspace with line numbers.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"path": {"type": "string", "description": "File path relative to the workspace root."}
			},
			"required": ["path"]
		}`),
	}
}

func (t *readFileTool) Execute(_ context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	args, err := decodeToolArgs[struct {
		Path string `json:"path"`
	}](call.Arguments)
	if err != nil {
		return errToolResult("参数解析失败: %v", err), nil
	}

	target, err := resolveWorkspacePath(t.rootDir, args.Path, false)
	if err != nil {
		return errToolResult("%v", err), nil
	}

	data, err := os.ReadFile(target)
	if err != nil {
		return errToolResult("读取文件失败: %v", err), nil
	}
	if len(data) == 0 {
		return textToolResult("(空文件)"), nil
	}

	const maxBytes = 32 * 1024
	truncated := len(data) > maxBytes
	if truncated {
		data = truncateUTF8(data, maxBytes)
	}

	lines := strings.Split(string(data), "\n")
	var sb strings.Builder
	for i, line := range lines {
		fmt.Fprintf(&sb, "%d: %s\n", i+1, line)
	}
	if truncated {
		sb.WriteString("... (内容超过 32KB，已截断)")
	}
	return textToolResult(strings.TrimSpace(sb.String())), nil
}

type grepSearchTool struct {
	rootDir string
}

func (t *grepSearchTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        "grep_search",
		Description: "Search for a case-sensitive substring across text files in the workspace.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"query": {"type": "string", "description": "Substring to search for."},
				"path": {"type": "string", "description": "Optional relative file or directory path to scope the search."}
			},
			"required": ["query"]
		}`),
	}
}

func (t *grepSearchTool) Execute(ctx context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	args, err := decodeToolArgs[struct {
		Query string `json:"query"`
		Path  string `json:"path"`
	}](call.Arguments)
	if err != nil {
		return errToolResult("参数解析失败: %v", err), nil
	}
	query := strings.TrimSpace(args.Query)
	if query == "" {
		return errToolResult("query 不能为空"), nil
	}

	target, err := resolveWorkspacePath(t.rootDir, args.Path, true)
	if err != nil {
		return errToolResult("%v", err), nil
	}

	const maxMatches = 40
	var matches []string
	var scanWarnings []string
	err = filepath.WalkDir(target, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			scanWarnings = append(scanWarnings, fmt.Sprintf("跳过不可访问路径 %s: %v", p, walkErr))
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		info, err := d.Info()
		if err != nil || info.Size() > 512*1024 {
			return nil
		}
		f, err := os.Open(p)
		if err != nil {
			scanWarnings = append(scanWarnings, fmt.Sprintf("打开文件失败 %s: %v", p, err))
			return nil
		}
		defer func() { _ = f.Close() }()

		rel, _ := filepath.Rel(t.rootDir, p)
		scanner := bufio.NewScanner(f)
		scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
		lineNo := 0
		for scanner.Scan() {
			lineNo++
			line := scanner.Text()
			if strings.Contains(line, query) {
				matches = append(matches, fmt.Sprintf("%s:%d: %s", rel, lineNo, strings.TrimSpace(line)))
				if len(matches) >= maxMatches {
					return filepath.SkipAll
				}
			}
		}
		if scanErr := scanner.Err(); scanErr != nil {
			scanWarnings = append(scanWarnings, fmt.Sprintf("读取文件中断 %s: %v", rel, scanErr))
		}
		return nil
	})
	if err != nil && !errors.Is(err, filepath.SkipAll) {
		return errToolResult("搜索失败: %v", err), nil
	}
	if len(matches) == 0 {
		if len(scanWarnings) > 0 {
			return textToolResult("未找到匹配内容。\n注意：\n" + strings.Join(scanWarnings, "\n")), nil
		}
		return textToolResult("未找到匹配内容。"), nil
	}
	return textToolResult(strings.Join(matches, "\n")), nil
}

func decodeToolArgs[T any](raw json.RawMessage) (T, error) {
	var args T
	if len(bytes.TrimSpace(raw)) == 0 {
		return args, nil
	}
	if err := json.Unmarshal(raw, &args); err != nil {
		return args, err
	}
	return args, nil
}

// truncateUTF8 在 maxBytes 范围内截断字节切片，并回退到最近的完整 UTF-8 字符边界。
func truncateUTF8(data []byte, maxBytes int) []byte {
	if len(data) <= maxBytes {
		return data
	}
	cut := data[:maxBytes]
	for len(cut) > 0 && !utf8.Valid(cut) {
		cut = cut[:len(cut)-1]
	}
	return cut
}

func textToolResult(text string) agent.ToolResult {
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: text}},
	}
}

func errToolResult(format string, args ...any) agent.ToolResult {
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: fmt.Sprintf(format, args...)}},
		IsError: true,
	}
}

func resolveWorkspacePath(rootDir, relPath string, allowEmpty bool) (string, error) {
	base := strings.TrimSpace(rootDir)
	if base == "" {
		return "", errors.New("工作区根目录未配置")
	}
	absBase, err := filepath.Abs(base)
	if err != nil {
		return "", fmt.Errorf("解析工作区路径失败: %w", err)
	}

	trimmed := strings.TrimSpace(relPath)
	if trimmed == "" {
		if allowEmpty {
			return absBase, nil
		}
		return "", errors.New("path 不能为空")
	}
	if filepath.IsAbs(trimmed) {
		return "", fmt.Errorf("禁止访问绝对路径: %s", trimmed)
	}

	joined := filepath.Clean(filepath.Join(absBase, trimmed))
	rel, err := filepath.Rel(absBase, joined)
	if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("路径超出工作区范围: %s", trimmed)
	}
	return joined, nil
}
