package tools

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// OffloadReader 抽象卸载输出的只读分页读取能力，遵循最小权限原则，不暴露写入接口。
type OffloadReader interface {
	Read(ctx context.Context, ref string, offset, limit int) (string, error)
}

// NewReadOffloadTool 创建用于按行分页回读卸载工具输出的内置工具。
func NewReadOffloadTool(reader OffloadReader) agent.Tool {
	return &readOffloadTool{reader: reader}
}

type readOffloadTool struct {
	reader OffloadReader
}

func (t *readOffloadTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        ReadOffloadToolName,
		Description: "Read offloaded tool output by reference with 1-based line pagination.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"ref": {"type": "string", "description": "The offload reference returned in the truncated tool output."},
				"offset": {"type": "integer", "minimum": 1, "description": "1-based start line number (defaults to 1)."},
				"limit": {"type": "integer", "minimum": 1, "description": "Maximum number of lines to return (defaults to 200)."}
			},
			"required": ["ref"]
		}`),
	}
}

func (t *readOffloadTool) Execute(ctx context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	args, err := decodeToolArgs[struct {
		Ref    string `json:"ref"`
		Offset int    `json:"offset"`
		Limit  int    `json:"limit"`
	}](call.Arguments)
	if err != nil {
		return errorResult("参数解析失败: %v", err), nil
	}

	ref := strings.TrimSpace(args.Ref)
	if ref == "" {
		return errorResult("卸载引用 ref 不能为空"), nil
	}
	if t.reader == nil {
		return errorResult("卸载读取器未配置"), nil
	}

	content, err := t.reader.Read(ctx, ref, args.Offset, args.Limit)
	if err != nil {
		return errorResult("读取卸载输出 %q 失败: %v", ref, err), nil
	}
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: content}},
	}, nil
}
