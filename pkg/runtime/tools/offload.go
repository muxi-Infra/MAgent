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

// OffloadSearcher 抽象卸载输出的只读关键字/正则检索能力，不暴露写入接口。
type OffloadSearcher interface {
	Search(ctx context.Context, ref, pattern string, maxMatches int) (string, error)
}

// NewGrepOffloadTool 创建用于在卸载输出中按正则或关键字检索的内置工具。
func NewGrepOffloadTool(searcher OffloadSearcher) agent.Tool {
	return &grepOffloadTool{searcher: searcher}
}

type grepOffloadTool struct {
	searcher OffloadSearcher
}

func (t *grepOffloadTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        GrepOffloadToolName,
		Description: "Search offloaded tool output by regex or keyword pattern without loading the full content.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"ref": {"type": "string", "description": "The offload reference returned in the truncated tool output."},
				"pattern": {"type": "string", "description": "Regex or keyword pattern to search for."},
				"max_matches": {"type": "integer", "minimum": 1, "description": "Maximum number of matched lines to return (defaults to 50)."}
			},
			"required": ["ref", "pattern"]
		}`),
	}
}

func (t *grepOffloadTool) Execute(ctx context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	args, err := decodeToolArgs[struct {
		Ref        string `json:"ref"`
		Pattern    string `json:"pattern"`
		MaxMatches int    `json:"max_matches"`
	}](call.Arguments)
	if err != nil {
		return errorResult("参数解析失败: %v", err), nil
	}

	ref := strings.TrimSpace(args.Ref)
	pattern := strings.TrimSpace(args.Pattern)
	if ref == "" || pattern == "" {
		return errorResult("参数 ref 与 pattern 均不能为空"), nil
	}
	if t.searcher == nil {
		return errorResult("卸载检索器未配置"), nil
	}

	content, err := t.searcher.Search(ctx, ref, pattern, args.MaxMatches)
	if err != nil {
		return errorResult("检索卸载输出 %q 失败: %v", ref, err), nil
	}
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: content}},
	}, nil
}

// OffloadStager 抽象由宿主直接将卸载输出读取并写入沙箱工作区的能力，不经模型上下文搬运。
type OffloadStager func(ctx context.Context, ref, destPath string) (string, error)

// NewStageOffloadTool 创建将卸载输出直接导入沙箱 /workspace 的内置工具（仅在 sandbox: true 时生效）。
func NewStageOffloadTool(stager OffloadStager) agent.Tool {
	return &stageOffloadTool{stager: stager}
}

type stageOffloadTool struct {
	stager OffloadStager
}

func (t *stageOffloadTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        StageOffloadToolName,
		Description: "Stage offloaded tool output directly into a sandbox workspace file without passing content through model context.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"ref": {"type": "string", "description": "The offload reference returned in the truncated tool output."},
				"dest_path": {"type": "string", "description": "Destination file path inside /workspace (e.g. /workspace/data.txt)."}
			},
			"required": ["ref", "dest_path"]
		}`),
	}
}

func (t *stageOffloadTool) Execute(ctx context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	args, err := decodeToolArgs[struct {
		Ref      string `json:"ref"`
		DestPath string `json:"dest_path"`
	}](call.Arguments)
	if err != nil {
		return errorResult("参数解析失败: %v", err), nil
	}

	ref := strings.TrimSpace(args.Ref)
	destPath := strings.TrimSpace(args.DestPath)
	if ref == "" || destPath == "" {
		return errorResult("参数 ref 与 dest_path 均不能为空"), nil
	}
	if t.stager == nil {
		return errorResult("卸载导入器未配置"), nil
	}

	msg, err := t.stager(ctx, ref, destPath)
	if err != nil {
		return errorResult("导入卸载输出 %q 到 %q 失败: %v", ref, destPath, err), nil
	}
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: msg}},
	}, nil
}
