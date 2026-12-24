package tools

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// BashFunc 在隔离工作区中执行 Shell 命令，避免 tools 子包反向依赖 runtime 包。
type BashFunc func(ctx context.Context, command string, timeout time.Duration) (stdout, stderr string, exitCode int, err error)

// FileReadFunc 从隔离工作区读取文件内容。
type FileReadFunc func(ctx context.Context, path string) ([]byte, error)

// FileWriteFunc 向隔离工作区写入文件内容。
type FileWriteFunc func(ctx context.Context, path string, data []byte) error

// NewBashTool 创建用于在会话沙箱中执行命令的内置 bash 工具。
func NewBashTool(exec BashFunc) agent.Tool {
	return &bashTool{exec: exec}
}

// NewReadFileTool 创建用于在会话沙箱中读取文件的内置 read_file 工具。
func NewReadFileTool(read FileReadFunc) agent.Tool {
	return &readFileTool{read: read}
}

// NewWriteFileTool 创建用于在会话沙箱中写入文件的内置 write_file 工具。
func NewWriteFileTool(write FileWriteFunc) agent.Tool {
	return &writeFileTool{write: write}
}

type bashTool struct {
	exec BashFunc
}

func (t *bashTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        BashToolName,
		Description: "Execute a shell command inside the isolated session workspace.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"command": {"type": "string", "description": "Shell command to execute."},
				"timeout_seconds": {"type": "integer", "description": "Optional timeout in seconds."}
			},
			"required": ["command"]
		}`),
	}
}

func (t *bashTool) Execute(ctx context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	args, err := decodeToolArgs[struct {
		Command        string `json:"command"`
		TimeoutSeconds int    `json:"timeout_seconds"`
	}](call.Arguments)
	if err != nil {
		return errorResult("参数解析失败: %v", err), nil
	}
	cmd := strings.TrimSpace(args.Command)
	if cmd == "" {
		return errorResult("command 不能为空"), nil
	}
	if args.TimeoutSeconds < 0 {
		return errorResult("timeout_seconds 不能为负数"), nil
	}
	if t.exec == nil {
		return errorResult("工作区命令执行器未配置"), nil
	}

	var timeout time.Duration
	if args.TimeoutSeconds > 0 {
		timeout = time.Duration(args.TimeoutSeconds) * time.Second
	}
	stdout, stderr, exitCode, err := t.exec(ctx, cmd, timeout)
	if err != nil {
		var msg strings.Builder
		fmt.Fprintf(&msg, "执行命令失败: %v", err)
		if stdout != "" {
			fmt.Fprintf(&msg, "\nstdout:\n%s", stdout)
		}
		if stderr != "" {
			fmt.Fprintf(&msg, "\nstderr:\n%s", stderr)
		}
		return errorResult("%s", msg.String()), nil
	}

	var out strings.Builder
	fmt.Fprintf(&out, "exit_code: %d\n", exitCode)
	if stdout != "" {
		fmt.Fprintf(&out, "stdout:\n%s\n", stdout)
	}
	if stderr != "" {
		fmt.Fprintf(&out, "stderr:\n%s\n", stderr)
	}
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: strings.TrimSpace(out.String())}},
		IsError: exitCode != 0,
	}, nil
}

type readFileTool struct {
	read FileReadFunc
}

func (t *readFileTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        ReadFileToolName,
		Description: "Read a file from the isolated session workspace.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"path": {"type": "string", "description": "File path inside the workspace."}
			},
			"required": ["path"]
		}`),
	}
}

func (t *readFileTool) Execute(ctx context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	args, err := decodeToolArgs[struct {
		Path string `json:"path"`
	}](call.Arguments)
	if err != nil {
		return errorResult("参数解析失败: %v", err), nil
	}
	p := strings.TrimSpace(args.Path)
	if p == "" {
		return errorResult("path 不能为空"), nil
	}
	if t.read == nil {
		return errorResult("工作区文件读取器未配置"), nil
	}
	data, err := t.read(ctx, p)
	if err != nil {
		return errorResult("读取文件 %q 失败: %v", p, err), nil
	}
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: string(data)}},
	}, nil
}

type writeFileTool struct {
	write FileWriteFunc
}

func (t *writeFileTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        WriteFileToolName,
		Description: "Write content to a file inside the isolated session workspace.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"path": {"type": "string", "description": "Target file path inside the workspace."},
				"content": {"type": "string", "description": "UTF-8 file content to write."}
			},
			"required": ["path", "content"]
		}`),
	}
}

func (t *writeFileTool) Execute(ctx context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	args, err := decodeToolArgs[struct {
		Path    string `json:"path"`
		Content string `json:"content"`
	}](call.Arguments)
	if err != nil {
		return errorResult("参数解析失败: %v", err), nil
	}
	p := strings.TrimSpace(args.Path)
	if p == "" {
		return errorResult("path 不能为空"), nil
	}
	if t.write == nil {
		return errorResult("工作区文件写入器未配置"), nil
	}
	if err := t.write(ctx, p, []byte(args.Content)); err != nil {
		return errorResult("写入文件 %q 失败: %v", p, err), nil
	}
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: fmt.Sprintf("wrote %d bytes to %s", len(args.Content), p)}},
	}, nil
}
