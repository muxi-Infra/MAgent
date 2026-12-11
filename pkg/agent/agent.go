// Package agent 负责单次无状态 run 的 turn 循环、工具编排与事件驱动。
// 该层仅通过共享类型、StreamFn 与 schema 校验与模型层交互，不接触 Provider 细节，也不持有跨 run 状态。
package agent

import (
	"context"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// RunRequest 定义单次无状态执行的完整入参，分为当次运行上下文、转换、钩子与事件、执行与队列拉取、透传五组。
type RunRequest struct {
	// 当次运行上下文（由调用方传入；Agent 不保存也不回写）
	System        ai.SystemState
	Model         *ai.Model
	ThinkingLevel ai.ThinkingLevel
	Tools         []Tool
	Messages      []AgentMessage

	// 转换，ConvertToLlm 必填
	ConvertToLlm     func(messages []AgentMessage) []ai.Message
	TransformContext func(ctx context.Context, messages []AgentMessage) ([]AgentMessage, error)

	// 钩子与事件回调，全部可选
	BeforeToolCall  func(ctx context.Context, call ToolCall) (ToolCallDecision, error)
	AfterToolCall   func(ctx context.Context, call ToolCall, result ToolResult) (ToolResult, error)
	PrepareRequest  func(ctx context.Context, req RequestSnapshot) (RequestSnapshot, error)
	PrepareNextTurn func(ctx context.Context, turn TurnSnapshot) (NextTurnSnapshot, error)
	FinishTurn      func(ctx context.Context, turn TurnSnapshot) (TurnDecision, error)
	OnEvent         func(ctx context.Context, event AgentEvent) error

	// 执行与外部队列拉取（Agent 不持有队列，在检查点向调用方拉取；出队数量由回调实现方决定）
	ToolExecution        ToolExecutionMode
	MaxParallelToolCalls int // 单批工具并发度上限，<=0 表示不限。超出上限的调用等待执行。
	PollSteering         func() []AgentMessage
	PollFollowUp         func() []AgentMessage

	// 透传
	StreamFn       StreamFn
	StreamDefaults StreamDefaults
	GetAPIKey      func(ctx context.Context, provider ai.ProviderID) (string, error)
}

// RunResult 返回本轮执行产生的新增消息与结束状态。
type RunResult struct {
	AddedMessages  []AgentMessage // 本轮新生成的消息序列（不含调用前已有的历史上下文）
	FinalAssistant *ai.AssistantMessage
	Aborted        bool
}

// Run 的上下文与未配对事件均属于本次调用，以便多个会话共用同一组回调。
func Run(ctx context.Context, req RunRequest) (RunResult, error) {
	if req.Model == nil || req.StreamFn == nil || req.ConvertToLlm == nil || !validTools(req.Tools) {
		return RunResult{}, ErrInvalidRequest
	}
	state := newRunState(ctx, req)
	err := state.loop()
	if err != nil {
		state.closeOpenEvents(err)
	}
	if state.agentOpen {
		endErr := state.emit(AgentEnd{Messages: state.result.AddedMessages})
		if err == nil {
			err = endErr
		}
	}
	if canceled := state.canceled(); canceled != nil {
		state.result.Aborted = true
		if err == nil {
			err = canceled
		}
	}
	return state.result, err
}
