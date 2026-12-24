package tools

import "slices"

const (
	// LoadSkillToolName 为技能按需加载内置工具的保留名称。
	LoadSkillToolName = "load_skill"
	// ReadOffloadToolName 为卸载内容分页回读内置工具的保留名称。
	ReadOffloadToolName = "read_offload"
	// BashToolName 为会话沙箱命令执行内置工具的保留名称。
	BashToolName = "bash"
	// ReadFileToolName 为会话沙箱文件读取内置工具的保留名称。
	ReadFileToolName = "read_file"
	// WriteFileToolName 为会话沙箱文件写入内置工具的保留名称。
	WriteFileToolName = "write_file"
)

var reservedNames = map[string]struct{}{
	LoadSkillToolName:   {},
	ReadOffloadToolName: {},
}

var sandboxToolNames = map[string]struct{}{
	BashToolName:      {},
	ReadFileToolName:  {},
	WriteFileToolName: {},
}

// IsReservedName 报告给定工具名是否属于 Runtime 全局内置元工具保留名称。
func IsReservedName(name string) bool {
	_, ok := reservedNames[name]
	return ok
}

// IsSandboxToolName 报告给定工具名是否属于会话沙箱内置标准工具名称。
func IsSandboxToolName(name string) bool {
	_, ok := sandboxToolNames[name]
	return ok
}

// ReservedNames 返回按字典序排列的全部全局内置元工具保留名称列表。
func ReservedNames() []string {
	out := make([]string, 0, len(reservedNames))
	for name := range reservedNames {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}

// SandboxToolNames 返回按字典序排列的全部沙箱内置工具名称列表。
func SandboxToolNames() []string {
	out := make([]string, 0, len(sandboxToolNames))
	for name := range sandboxToolNames {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}
