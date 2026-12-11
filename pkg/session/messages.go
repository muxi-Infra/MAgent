package session

import "github.com/muxi-Infra/MAgent/pkg/session/transcript"

// 内置非标准 AgentMessage 角色常量。
const (
	RoleCompactionSummary = transcript.RoleCompactionSummary
	RoleBranchSummary     = transcript.RoleBranchSummary
	RoleCustom            = transcript.RoleCustom
)

// 内置非标准 AgentMessage 类型别名导出，避免循环依赖。
type (
	CompactionSummaryMessage = transcript.CompactionSummaryMessage
	BranchSummaryMessage     = transcript.BranchSummaryMessage
	CustomAgentMessage       = transcript.CustomAgentMessage
)
