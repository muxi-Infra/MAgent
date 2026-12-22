// Package tools 提供可直接接入 MAgent Runtime 的 SDK 内置元工具。
package tools

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// SkillLoadFunc 按技能名称按需加载完整技能正文，避免 tools 子包反向依赖 runtime 包。
type SkillLoadFunc func(ctx context.Context, name string) (string, error)

// NewLoadSkillTool 创建用于渐进式加载技能正文的内置工具。
// 若传入非空的 allowedSkills，则仅允许加载白名单内的技能。
func NewLoadSkillTool(load SkillLoadFunc, allowedSkills ...string) agent.Tool {
	var allowed map[string]struct{}
	for _, name := range allowedSkills {
		if trimmed := strings.TrimSpace(name); trimmed != "" {
			if allowed == nil {
				allowed = make(map[string]struct{}, len(allowedSkills))
			}
			allowed[trimmed] = struct{}{}
		}
	}
	return &loadSkillTool{
		load:    load,
		allowed: allowed,
	}
}

type loadSkillTool struct {
	load    SkillLoadFunc
	allowed map[string]struct{}
}

func (t *loadSkillTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        LoadSkillToolName,
		Description: "Load the full instructions for an enabled skill by name.",
		Parameters: json.RawMessage(`{
			"type": "object",
			"properties": {
				"name": {"type": "string", "description": "The name of the skill to load."}
			},
			"required": ["name"]
		}`),
	}
}

func (t *loadSkillTool) Execute(ctx context.Context, call agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	args, err := decodeToolArgs[struct {
		Name string `json:"name"`
	}](call.Arguments)
	if err != nil {
		return errorResult("参数解析失败: %v", err), nil
	}

	name := strings.TrimSpace(args.Name)
	if name == "" {
		return errorResult("技能名称不能为空"), nil
	}
	if t.allowed != nil {
		if _, ok := t.allowed[name]; !ok {
			return errorResult("技能 %q 未挂载到当前会话", name), nil
		}
	}
	if t.load == nil {
		return errorResult("技能加载器未配置"), nil
	}

	content, err := t.load(ctx, name)
	if err != nil {
		return errorResult("加载技能 %q 失败: %v", name, err), nil
	}
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: content}},
	}, nil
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

func errorResult(format string, args ...any) agent.ToolResult {
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: fmt.Sprintf(format, args...)}},
		IsError: true,
	}
}
