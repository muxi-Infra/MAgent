package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"sync"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/schema"
)

// Tool 是业务与扩展能力接入 Agent 的唯一可执行契约。
// 声明与展示在模型层（ai.Tool）与会话层各自承载，可选能力通过扩展接口表达。
type Tool interface {
	Declaration() ai.Tool
	// onUpdate 推送局部执行进度（转为 tool_execution_update），保证非 nil；Execute 返回后延迟回调会被丢弃。
	Execute(ctx context.Context, call ToolCall, onUpdate func(PartialResult)) (ToolResult, error)
}

// ArgumentPreparer 是 Schema 校验前的参数兼容接口，用于处理已知的模型参数怪癖。
type ArgumentPreparer interface {
	PrepareArguments(raw json.RawMessage) (json.RawMessage, error)
}

// SequentialTool 声明该工具需要串行执行；批内任一工具返回 true 时整批退化为串行。
type SequentialTool interface {
	Sequential() bool
}

// StructuredOutputTool 声明工具产出的结构化结果 Schema，供产品层消费。
type StructuredOutputTool interface {
	OutputSchema() json.RawMessage
}

// ToolCall 是经过 PrepareArguments 与 Declaration().Parameters 校验后的可执行调用入参，
// 区别于模型流中未校验的原始 ai.ToolCall。
type ToolCall struct {
	ID        string
	Name      string
	Arguments json.RawMessage
}

// ToolResult 表示单次工具执行的输出结果。
// Details 编码进 ai.ToolResultMessage，StructuredContent 仅留在内存事件供控制流与产品消费。
type ToolResult struct {
	Content           []ai.Content
	Details           any
	StructuredContent any
	Usage             *ai.Usage
	IsError           bool
	Terminate         bool
}

// PartialResult 表示工具执行期间汇报的流式部分结果。
type PartialResult struct {
	Content []ai.Content
	Details any
}

// schemaValidator 缓存工具入参的编译后 JSON Schema，供五步管道第 2 步校验使用。
type schemaValidator struct {
	mu    sync.RWMutex
	cache map[string]*schema.Schema
}

func newSchemaValidator() *schemaValidator {
	return &schemaValidator{
		cache: make(map[string]*schema.Schema),
	}
}

func (v *schemaValidator) validate(tool Tool, raw json.RawMessage) error {
	if tool == nil {
		return nil
	}
	params := bytes.TrimSpace(tool.Declaration().Parameters)
	if len(params) == 0 {
		return nil
	}
	key := string(params)
	v.mu.RLock()
	compiled, ok := v.cache[key]
	v.mu.RUnlock()
	if !ok {
		var err error
		compiled, err = schema.Compile(params)
		if err != nil {
			return err
		}
		v.mu.Lock()
		v.cache[key] = compiled
		v.mu.Unlock()
	}
	return compiled.Validate(raw)
}
