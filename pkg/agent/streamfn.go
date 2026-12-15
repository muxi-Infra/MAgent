package agent

import (
	"encoding/json"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// StreamFn 是 Agent 层向模型层发起流式请求的唯一函数契约，可由 (*ai.Models).StreamSimple 满足。
type StreamFn func(model *ai.Model, context ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream

// StreamDefaults 保存应用启动时设定一次的默认模型调用选项。
// 每次请求由循环将其与当前 run 状态、PrepareRequest 结果合并为 ai.StreamOptions。
type StreamDefaults struct {
	APIKey                string // 仅用于与 RunRequest.Model 相同的 Provider 和 BaseURL。
	SessionID             string
	ThinkingBudgets       map[ai.ThinkingLevel]int
	Temperature           *float64
	MaxTokens             int
	Transport             ai.Transport
	CacheRetention        ai.CacheRetention
	SamplingParams        map[string]json.RawMessage
	Env                   map[string]string
	MaxRetryDelayMs       int
	MaxTransportRetries   *int
	Identity              ai.ClientIdentity
	OnPayload             func(json.RawMessage)
	OnResponse            func(json.RawMessage)
	OnProviderStreamEvent func(json.RawMessage)
}
