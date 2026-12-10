package agent

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

var (
	// ErrInvalidTool 表示工具为空或声明名称非法。
	ErrInvalidTool = errors.New("agent: invalid tool")
	// ErrDuplicateTool 表示注册表中已存在同名工具。
	ErrDuplicateTool = errors.New("agent: duplicate tool")
	// ErrToolNotFound 表示未找到指定名称的工具。
	ErrToolNotFound = errors.New("agent: tool not found")
)

// ExecutionMode 定义工具批次的调度模式。
type ExecutionMode string

const (
	// ExecParallel 表示允许同一批次内的工具并发执行。
	ExecParallel ExecutionMode = "parallel"
	// ExecSequential 表示同一批次内的工具按声明顺序串行执行。
	ExecSequential ExecutionMode = "sequential"
)

// ToolAnnotations 描述工具的只读、破坏性、幂等与开放世界等语义标签。
type ToolAnnotations struct {
	ReadOnly    bool
	Destructive bool
	Idempotent  bool
	OpenWorld   bool
}

// ToolResult 表示单次工具执行的输出结果。
// Details 留给 UI/日志展示，StructuredContent 供内存态程序消费，两者均只属于执行结果边界。
// Terminate 参与批次提前终止规则：仅当同批次全部工具结果的 Terminate 均为 true 时循环才提前收尾。
type ToolResult struct {
	Content           []ai.Block      `json:"content"`
	Details           json.RawMessage `json:"details,omitempty"`            // 供 UI 与日志消费
	StructuredContent json.RawMessage `json:"structured_content,omitempty"` // 供程序化调用消费
	Usage             *ai.Usage       `json:"usage,omitempty"`
	IsError           bool            `json:"is_error,omitempty"`
	Terminate         bool            `json:"terminate,omitempty"` // 批次全为 true 时提前终止本轮
}

// ToolCallRequest 表示单次工具调用请求。
// Validated 由 Schema 校验中间件填充，供后续 Interceptor.BeforeToolCall 检查合法参数。
// ParentID 非空表示由另一个工具内部发起嵌套调用（走 Runner.RunToolCall）。
type ToolCallRequest struct {
	ToolCallID string
	ToolName   string
	Arguments  json.RawMessage
	Validated  json.RawMessage // 通过工具 JSON Schema 校验后的参数；拦截器看到的是它
	ParentID   string          // 非空表示由另一个工具发起（嵌套调用）
	// OnUpdate 用于流式汇报工具执行期间的局部进度（可选）。
	OnUpdate func(partial ToolResult)
}

// Tool 是业务与扩展能力接入 Agent 的唯一标准接口。
// ExecutionMode 返回空字符串时默认跟随 Runner 配置；批次内任一工具声明 ExecSequential 时整批串行。
type Tool interface {
	Decl() ai.ToolDecl
	ExecutionMode() ExecutionMode // 空字符串默认跟随 Runner 配置
	Annotations() ToolAnnotations
	Execute(ctx context.Context, call ToolCallRequest) (ToolResult, error)
}

// ToolExecutor 表示一次工具调用的执行函数，便于嵌套中间件。
type ToolExecutor func(ctx context.Context, call ToolCallRequest) (ToolResult, error)

// ToolMiddleware 围绕一次工具执行做横切增强（Schema 校验、超时、输出截断、观测等）。
// 它只负责围绕 Execute 的横切增强，拦截放行与循环终止决策统一由后续 Interceptor 承担。
// 若需改写 Arguments，应在调用 next 前完成；Runner 会校验改写后的参数。
type ToolMiddleware func(next ToolExecutor) ToolExecutor

// ApplyToolMiddleware 按声明顺序组合中间件：middlewares[0] 在最外层先执行。
// 跳过值为 nil 的中间件。
func ApplyToolMiddleware(base ToolExecutor, middlewares ...ToolMiddleware) ToolExecutor {
	exec := base
	for i := len(middlewares) - 1; i >= 0; i-- {
		if middlewares[i] == nil {
			continue
		}
		exec = middlewares[i](exec)
	}
	return exec
}

// ToolRegistry 维护并发安全且按注册顺序稳定排列的工具集合。
type ToolRegistry struct {
	mu     sync.RWMutex
	byName map[string]Tool
	order  []Tool
}

// NewToolRegistry 创建工具注册表并按传入顺序注册全部初始工具。
func NewToolRegistry(tools ...Tool) (*ToolRegistry, error) {
	r := &ToolRegistry{
		byName: make(map[string]Tool, len(tools)),
		order:  make([]Tool, 0, len(tools)),
	}
	for _, t := range tools {
		if err := r.Register(t); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// Register 向注册表中添加一个工具；若工具为 nil、名称为空或重名则返回对应错误。
func (r *ToolRegistry) Register(tool Tool) error {
	if tool == nil {
		return ErrInvalidTool
	}
	name := tool.Decl().Name
	if name == "" {
		return ErrInvalidTool
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.byName == nil {
		r.byName = make(map[string]Tool)
	}
	if _, ok := r.byName[name]; ok {
		return ErrDuplicateTool
	}
	r.byName[name] = tool
	r.order = append(r.order, tool)
	return nil
}

// Get 按工具名查找已注册工具。
func (r *ToolRegistry) Get(name string) (Tool, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	tool, ok := r.byName[name]
	return tool, ok
}

// List 按注册顺序返回已注册工具的切片副本。
func (r *ToolRegistry) List() []Tool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Tool, len(r.order))
	copy(out, r.order)
	return out
}

// Decls 按注册顺序返回所有工具的模型声明切片副本，保证 Prompt Cache 前缀稳定。
func (r *ToolRegistry) Decls() []ai.ToolDecl {
	tools := r.List()
	out := make([]ai.ToolDecl, 0, len(tools))
	for _, t := range tools {
		out = append(out, t.Decl())
	}
	return out
}
