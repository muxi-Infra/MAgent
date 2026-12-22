package tools

import "slices"

const (
	// LoadSkillToolName 为技能按需加载内置工具的保留名称。
	LoadSkillToolName = "load_skill"
	// ReadOffloadToolName 为卸载内容分页回读内置工具的保留名称。
	ReadOffloadToolName = "read_offload"
)

var reservedNames = map[string]struct{}{
	LoadSkillToolName:   {},
	ReadOffloadToolName: {},
}

// IsReservedName 报告给定工具名是否属于 Runtime 内置元工具保留名称。
func IsReservedName(name string) bool {
	_, ok := reservedNames[name]
	return ok
}

// ReservedNames 返回按字典序排列的全部内置保留工具名称列表。
func ReservedNames() []string {
	out := make([]string, 0, len(reservedNames))
	for name := range reservedNames {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}
