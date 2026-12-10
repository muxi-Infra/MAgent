package runtime

import "github.com/muxi-Infra/MAgent/pkg/agent"

// ToolRegistry 维护按名称索引的预注册工具池。
type ToolRegistry struct {
	byName map[string]agent.Tool
}

// NewToolRegistry 创建工具注册表（暂未实现，保留 Schema 签名）。
func NewToolRegistry(tools ...agent.Tool) (*ToolRegistry, error) {
	return nil, ErrNotImplemented
}

// Get 按名称查找工具（暂未实现，保留 Schema 签名）。
func (tr *ToolRegistry) Get(name string) (agent.Tool, bool) {
	return nil, false
}

// Select 根据白名单名称选择工具集合（暂未实现，保留 Schema 签名）。
func (tr *ToolRegistry) Select(names []string) ([]agent.Tool, error) {
	return nil, ErrNotImplemented
}
