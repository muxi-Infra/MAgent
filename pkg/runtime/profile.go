package runtime

import (
	"context"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

// AgentProfile 描述声明式的 Agent 配置，用于装配 session.Options。
type AgentProfile struct {
	Name          string                    `yaml:"name"`
	Description   string                    `yaml:"description"`
	Provider      ai.ProviderID             `yaml:"provider"`
	Model         ai.ModelID                `yaml:"model"`
	ThinkingLevel ai.ThinkingLevel          `yaml:"thinkingLevel"`
	Tools         []string                  `yaml:"tools"`
	Skills        []string                  `yaml:"skills"`
	Approval      ApprovalPolicy            `yaml:"approval"`
	Compaction    *session.CompactionPolicy `yaml:"compaction"`
	Retry         *session.RetryPolicy      `yaml:"retry"`
	SystemPrompt  string                    `yaml:"systemPrompt"`
}

// ApprovalAction 定义工具调用审批策略动作。
type ApprovalAction string

const (
	ApprovalAllow ApprovalAction = "allow"
	ApprovalAsk   ApprovalAction = "ask"
	ApprovalDeny  ApprovalAction = "deny"
)

// ApprovalPolicy 配置默认审批动作及按工具名覆盖的规则。
type ApprovalPolicy struct {
	Default ApprovalAction            `yaml:"default"`
	Rules   map[string]ApprovalAction `yaml:"rules"`
}

// ApprovalPromptHandler 在规则为 ask 时向宿主发起交互式审批回调。
type ApprovalPromptHandler func(ctx context.Context, req session.ApprovalRequest) (session.Approval, error)
