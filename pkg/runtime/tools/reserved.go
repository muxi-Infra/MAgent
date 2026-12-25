package tools

import "slices"

const (
	// LoadSkillToolName 为技能按需加载内置工具的保留名称。
	LoadSkillToolName = "load_skill"
	// ReadOffloadToolName 为卸载内容分页回读内置工具的保留名称。
	ReadOffloadToolName = "read_offload"
	// GrepOffloadToolName 为卸载内容检索内置工具的保留名称。
	GrepOffloadToolName = "grep_offload"
	// BashToolName 为会话沙箱命令执行内置工具的保留名称。
	BashToolName = "bash"
	// ReadFileToolName 为会话沙箱文件读取内置工具的保留名称。
	ReadFileToolName = "read_file"
	// WriteFileToolName 为会话沙箱文件写入内置工具的保留名称。
	WriteFileToolName = "write_file"
	// StageOffloadToolName 为将卸载内容直接导入沙箱工作区的内置工具保留名称。
	StageOffloadToolName = "stage_offload"
)

var reservedNames = map[string]struct{}{
	LoadSkillToolName:   {},
	ReadOffloadToolName: {},
	GrepOffloadToolName: {},
}

var sandboxToolNames = map[string]struct{}{
	BashToolName:         {},
	ReadFileToolName:     {},
	WriteFileToolName:    {},
	StageOffloadToolName: {},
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
	return sortedKeys(reservedNames)
}

// SandboxToolNames 返回按字典序排列的全部沙箱内置工具名称列表。
func SandboxToolNames() []string {
	return sortedKeys(sandboxToolNames)
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for name := range m {
		out = append(out, name)
	}
	slices.Sort(out)
	return out
}
