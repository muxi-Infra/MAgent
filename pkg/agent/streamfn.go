package agent

import "github.com/muxi-Infra/MAgent/pkg/ai"

// StreamFn 是 Agent 层向模型层发起流式请求的唯一函数契约，可由 (*ai.Models).StreamSimple 满足。
type StreamFn func(model *ai.Model, context ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream

// StreamDefaults 保存应用启动时设定一次的默认模型调用选项，与 ai.StreamOptions 共用分组结构。
// 每次请求由循环将其与当前 run 状态、PrepareRequest 结果合并为 ai.StreamOptions。
// Generation.ThinkingLevel 不用于初始化首轮思考档位，首轮档位由 RunRequest.ThinkingLevel 决定。
// APIKey 与 Transport.Headers 仅用于与 RunRequest.Model 相同的 Provider 和 BaseURL，切换目标端点时自动隔离清空。
type StreamDefaults struct {
	APIKey     string // 仅用于与 RunRequest.Model 相同的 Provider 和 BaseURL。
	SessionID  string
	Generation ai.GenerationOptions
	Cache      ai.CacheOptions
	Transport  ai.TransportOptions
	Hooks      ai.StreamHooks
}
