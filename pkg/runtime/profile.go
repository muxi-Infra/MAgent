package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

// AgentProfile 描述声明式的 Agent 配置，用于装配 session.Options。
type AgentProfile struct {
	Name                 string                     `yaml:"name"`
	Description          string                     `yaml:"description"`
	Provider             ai.ProviderID              `yaml:"provider"`
	Model                ai.ModelID                 `yaml:"model"`
	ThinkingLevel        ai.ThinkingLevel           `yaml:"thinkingLevel"`
	Temperature          *float64                   `yaml:"temperature"`
	MaxTokens            int                        `yaml:"maxTokens"`
	CacheRetention       ai.CacheRetention          `yaml:"cacheRetention"`
	SamplingParams       map[string]json.RawMessage `yaml:"samplingParams"`
	Tools                []string                   `yaml:"tools"`
	Skills               []string                   `yaml:"skills"`
	Sandbox              bool                       `yaml:"sandbox"`
	Approval             *ApprovalPolicy            `yaml:"approval"`
	Compaction           *session.CompactionPolicy  `yaml:"compaction"`
	Retry                *session.RetryPolicy       `yaml:"retry"`
	ToolExecution        agent.ToolExecutionMode    `yaml:"toolExecution"`
	MaxTurns             int                        `yaml:"maxTurns"`
	MaxToolCalls         int                        `yaml:"maxToolCalls"`
	MaxRepeatedToolCalls int                        `yaml:"maxRepeatedToolCalls"`
	ToolTimeout          time.Duration              `yaml:"toolTimeout"`
	SystemPrompt         string                     `yaml:"systemPrompt"`
	SystemPromptFile     string                     `yaml:"systemPromptFile"`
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

func isValidApprovalAction(action ApprovalAction) bool {
	switch action {
	case "", ApprovalAllow, ApprovalAsk, ApprovalDeny:
		return true
	default:
		return false
	}
}

// Validate 校验 ApprovalPolicy 中的默认动作与工具规则动作合法性。
// 支持精确工具名或 <server>__* 前缀通配规则。
func (p ApprovalPolicy) Validate() error {
	if !isValidApprovalAction(p.Default) {
		return fmt.Errorf("%w: invalid approval default action %q", ErrInvalidConfig, p.Default)
	}
	for toolName, action := range p.Rules {
		trimmed := strings.TrimSpace(toolName)
		if trimmed == "" {
			return fmt.Errorf("%w: empty tool name in approval rules", ErrInvalidConfig)
		}
		if strings.Contains(trimmed, "*") {
			prefix, ok := strings.CutSuffix(trimmed, "__*")
			if !ok || strings.TrimSpace(prefix) == "" || strings.Contains(prefix, "*") || strings.Contains(prefix, "__") {
				return fmt.Errorf("%w: invalid approval wildcard rule %q (want <server>__*)", ErrInvalidConfig, toolName)
			}
		}
		if !isValidApprovalAction(action) {
			return fmt.Errorf("%w: invalid approval action %q for tool %q", ErrInvalidConfig, action, toolName)
		}
	}
	return nil
}

// normalizedDefault 返回规范化后的默认动作：空值统一按 fail-closed 的 ask 处理。
func (p ApprovalPolicy) normalizedDefault() ApprovalAction {
	if p.Default == "" {
		return ApprovalAsk
	}
	return p.Default
}

// buildApprover 校验并将 ApprovalPolicy 编译为 session.Approver。
func (p ApprovalPolicy) buildApprover(handler ApprovalPromptHandler) (session.Approver, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	return &policyApprover{
		defaultAction: p.normalizedDefault(),
		rules:         maps.Clone(p.Rules),
		handler:       handler,
	}, nil
}

type policyApprover struct {
	defaultAction ApprovalAction
	rules         map[string]ApprovalAction
	handler       ApprovalPromptHandler
}

func (a *policyApprover) Approve(ctx context.Context, req session.ApprovalRequest) (session.Approval, error) {
	action := a.defaultAction
	if rule, ok := a.rules[req.ToolName]; ok && rule != "" {
		action = rule
	} else if server, _, hasPrefix := strings.Cut(req.ToolName, "__"); hasPrefix && server != "" {
		if rule, ok := a.rules[server+"__*"]; ok && rule != "" {
			action = rule
		}
	}

	switch action {
	case ApprovalAllow:
		return session.Approval{Allow: true}, nil
	case ApprovalDeny:
		return session.Approval{
			Allow:  false,
			Reason: fmt.Sprintf("tool %q denied by approval policy", req.ToolName),
		}, nil
	case ApprovalAsk:
		if a.handler == nil {
			// 未配置交互式审批回调时严格 fail-closed 拒绝。
			return session.Approval{
				Allow:  false,
				Reason: fmt.Sprintf("tool %q requires approval, but no prompt handler is configured", req.ToolName),
			}, nil
		}
		approval, err := a.handler(ctx, req)
		if err != nil {
			// 回调异常时严格 fail-closed 拒绝，并向上透传错误。
			return session.Approval{
				Allow:  false,
				Reason: err.Error(),
			}, err
		}
		return approval, nil
	default:
		return session.Approval{
			Allow:  false,
			Reason: fmt.Sprintf("unknown approval action %q", action),
		}, fmt.Errorf("%w: unknown approval action %q", ErrInvalidConfig, action)
	}
}
