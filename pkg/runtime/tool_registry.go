package runtime

import (
	"fmt"
	"slices"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/agent"
)

// ToolRegistry 维护按名称索引的预注册工具池。
// 构建完成后仅提供只读访问，天然支持并发读取。
type ToolRegistry struct {
	byName map[string]agent.Tool
	order  []string
}

// NewToolRegistry 创建工具注册表，校验非空工具、非空名称与重名冲突，并保留注册顺序。
func NewToolRegistry(tools ...agent.Tool) (*ToolRegistry, error) {
	byName := make(map[string]agent.Tool, len(tools))
	order := make([]string, 0, len(tools))

	for _, t := range tools {
		if t == nil {
			return nil, fmt.Errorf("%w: nil tool", ErrInvalidConfig)
		}
		name := t.Declaration().Name
		if strings.TrimSpace(name) == "" {
			return nil, fmt.Errorf("%w: empty tool name", ErrInvalidConfig)
		}
		if _, exists := byName[name]; exists {
			return nil, fmt.Errorf("%w: %s", ErrDuplicateTool, name)
		}
		byName[name] = t
		order = append(order, name)
	}

	return &ToolRegistry{
		byName: byName,
		order:  order,
	}, nil
}

// Get 按名称查找工具。
func (tr *ToolRegistry) Get(name string) (agent.Tool, bool) {
	if tr == nil {
		return nil, false
	}
	t, ok := tr.byName[name]
	return t, ok
}

// Select 根据白名单名称选择工具集合。
// 支持 ["*"] 通配全选（按注册顺序返回）以及按声明顺序筛选并自动去重。
func (tr *ToolRegistry) Select(names []string) ([]agent.Tool, error) {
	if tr == nil {
		return nil, fmt.Errorf("%w: nil tool registry", ErrInvalidConfig)
	}
	if len(names) == 0 {
		return nil, nil
	}

	// ["*"] 表示按注册顺序全选所有已注册工具。
	if len(names) == 1 && names[0] == "*" {
		out := make([]agent.Tool, 0, len(tr.order))
		for _, name := range tr.order {
			out = append(out, tr.byName[name])
		}
		return out, nil
	}

	out := make([]agent.Tool, 0, len(names))
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		t, ok := tr.byName[name]
		if !ok {
			return nil, fmt.Errorf("%w: %s", ErrUnknownTool, name)
		}
		if _, dup := seen[name]; dup {
			continue
		}
		seen[name] = struct{}{}
		out = append(out, t)
	}
	return slices.Clip(out), nil
}
