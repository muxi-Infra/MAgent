// Package runtime 为可选组装层，负责 Profile 加载、工具与技能注册以及 session.Options 自动装配。
package runtime

import (
	"context"
	"errors"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

var (
	ErrInvalidConfig    = errors.New("runtime: invalid config")
	ErrProfileNotFound  = errors.New("runtime: profile not found")
	ErrDuplicateProfile = errors.New("runtime: duplicate profile")
	ErrDuplicateTool    = errors.New("runtime: duplicate tool")
	ErrUnknownTool      = errors.New("runtime: unknown tool")
	ErrUnknownSkill     = errors.New("runtime: unknown skill")
	ErrUnknownModel     = errors.New("runtime: unknown model")
	ErrNotImplemented   = errors.New("runtime: not implemented")
)

// OpenOption 允许在 OpenSession 时按需覆盖装配出的 session.Options。
type OpenOption func(*session.Options)

// Runtime 是启动期资源校验与会话装配的统一门面。
type Runtime struct {
	models   *ai.Models
	tools    *ToolRegistry
	skills   SkillRegistry
	profiles map[string]*AgentProfile
}

// Config 定义初始化 Runtime 所需的模型目录、工具池、Profile 与技能注册表。
type Config struct {
	Models        *ai.Models
	Tools         []agent.Tool
	ProfileDirs   []string
	Profiles      []AgentProfile
	Skills        SkillRegistry
	PromptHandler ApprovalPromptHandler
}

// New 构建 ToolRegistry、拉取 SkillRegistry 元数据索引并加载交叉校验所有 Profile（暂未实现，保留 Schema 签名）。
func New(cfg Config) (*Runtime, error) {
	return nil, ErrNotImplemented
}

// OpenSession 根据 Profile 或已有 SessionHeader.Profile 打开并装配会话（暂未实现，保留 Schema 签名）。
func (r *Runtime) OpenSession(ctx context.Context, st store.Store, profileName string, overrides ...OpenOption) (*session.Session, error) {
	return nil, ErrNotImplemented
}

// Profile 按名称查找已加载的 AgentProfile（暂未实现，保留 Schema 签名）。
func (r *Runtime) Profile(name string) (*AgentProfile, bool) {
	return nil, false
}

// Profiles 返回全部已加载的 AgentProfile（暂未实现，保留 Schema 签名）。
func (r *Runtime) Profiles() []*AgentProfile {
	return nil
}

// Skill 按名称按需加载完整技能定义（暂未实现，保留 Schema 签名）。
func (r *Runtime) Skill(ctx context.Context, name string) (Skill, error) {
	return Skill{}, ErrNotImplemented
}

// Tool 按名称查找已注册的工具（暂未实现，保留 Schema 签名）。
func (r *Runtime) Tool(name string) (agent.Tool, bool) {
	return nil, false
}
