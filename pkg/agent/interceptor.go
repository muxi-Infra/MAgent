package agent

import (
	"context"
	"log/slog"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// Decision 表示 BeforeToolCall 的拦截决策，零值表示放行。
type Decision struct {
	Block     bool   // true 时阻止执行工具，由核心循环生成 IsError 的 ToolResult
	Reason    string // Block 为 true 时写入错误结果正文的原因说明
	Terminate bool   // 参与批次提前终止规则（同批全部结果均为 true 时提前结束）
}

// TurnDecision 决定本轮工具结果落定后循环是否继续，零值表示按正常调度继续。
type TurnDecision struct {
	End bool
}

// TurnSnapshot 是轮间拦截点可见的只读运行快照。
type TurnSnapshot struct {
	TurnIndex int
	System    string
	Tools     []Tool
	Messages  []ai.Message
	Model     ai.ModelSpec
}

// TurnPatch 允许 BeforeTurn 替换下一轮使用的工具集、权威消息历史或模型规格。
// System 由装配层独占，避免与 SessionManager.Project 的投影结果冲突。
type TurnPatch struct {
	Tools    []Tool
	Messages []ai.Message // 非 nil 时整体替换为最新权威上下文（例如 Compaction 压缩后）
	Model    *ai.ModelSpec
}

// Interceptor 封装 Runner 循环中的五个固定决策点。
// 多拦截器的合并与短路规则统一收敛在 Chain 中，循环调用点直接依赖单一 Interceptor 即可。
type Interceptor interface {
	// BeforeToolCall 在参数校验通过后、工具执行前调用。
	// call 及其参数是只读的；要改写参数，应在校验前使用 ToolMiddleware。
	BeforeToolCall(ctx context.Context, call *ToolCallRequest) (Decision, error)
	// AfterToolCall 在工具执行返回后、生成 ToolResultMessage 前调用，可整体改写结果。
	AfterToolCall(ctx context.Context, call *ToolCallRequest, res ToolResult) (ToolResult, error)
	// BeforeRequest 在每次请求模型前调用（含首轮），可整体替换请求。
	BeforeRequest(ctx context.Context, req *ai.Request) (*ai.Request, error)
	// BeforeTurn 在每轮推理开始前调用，用于轮间压缩、换模型或动态增补工具集。
	BeforeTurn(ctx context.Context, snap TurnSnapshot) (*TurnPatch, error)
	// FinishTurn 在本轮助手消息与工具结果落定后调用，决定是否无条件结束本次运行。
	FinishTurn(ctx context.Context, snap TurnSnapshot) (TurnDecision, error)
}

// BaseInterceptor 提供五个决策点的空默认实现（零值放行、无修改）。
// 具体拦截器可直接嵌入该结构体，仅覆写关心的决策点。
type BaseInterceptor struct{}

// BeforeToolCall 默认放行工具调用。
func (BaseInterceptor) BeforeToolCall(context.Context, *ToolCallRequest) (Decision, error) {
	return Decision{}, nil
}

// AfterToolCall 默认保留原工具结果不做修改。
func (BaseInterceptor) AfterToolCall(context.Context, *ToolCallRequest, ToolResult) (ToolResult, error) {
	return ToolResult{}, nil
}

// BeforeRequest 默认保留原模型请求不做修改。
func (BaseInterceptor) BeforeRequest(context.Context, *ai.Request) (*ai.Request, error) {
	return nil, nil
}

// BeforeTurn 默认不对下一轮上下文、工具集或模型做修改。
func (BaseInterceptor) BeforeTurn(context.Context, TurnSnapshot) (*TurnPatch, error) {
	return nil, nil
}

// FinishTurn 默认不提前终止循环。
func (BaseInterceptor) FinishTurn(context.Context, TurnSnapshot) (TurnDecision, error) {
	return TurnDecision{}, nil
}

// Chain 按注册顺序将多个 Interceptor 折叠为单一 Interceptor。
// 跳过值为 nil 的拦截器；空链返回无副作用的默认拦截器。
func Chain(interceptors ...Interceptor) Interceptor {
	valid := make([]Interceptor, 0, len(interceptors))
	for _, interceptor := range interceptors {
		if interceptor != nil {
			valid = append(valid, interceptor)
		}
	}
	return chainInterceptor{interceptors: valid}
}

type chainInterceptor struct {
	interceptors []Interceptor
}

func (c chainInterceptor) BeforeToolCall(ctx context.Context, call *ToolCallRequest) (Decision, error) {
	if len(c.interceptors) == 0 {
		return Decision{}, nil
	}
	// 拦截器只读：进入链时记录调用快照，链内任何改写都按拦截处理。
	tracked := call != nil
	var toolName, arguments, validated string
	if tracked {
		toolName = call.ToolName
		arguments = string(call.Arguments)
		validated = string(call.Validated)
	}
	tampered := func() bool {
		return tracked && (call.ToolName != toolName ||
			string(call.Arguments) != arguments ||
			(validated != "" && string(call.Validated) != validated))
	}

	terminate := false
	for _, interceptor := range c.interceptors {
		d, err := interceptor.BeforeToolCall(ctx, call)
		terminate = terminate || d.Terminate
		if err != nil {
			// 先保留原始错误，避免改写检查覆盖它。
			if d.Reason == "" {
				d.Reason = err.Error()
			}
			return Decision{Block: true, Reason: d.Reason, Terminate: terminate}, err
		}
		if tampered() {
			return Decision{Block: true, Reason: "agent: before_tool_call modified the validated tool call", Terminate: terminate}, nil
		}
		if d.Block {
			d.Terminate = terminate
			return d, nil
		}
	}
	return Decision{Terminate: terminate}, nil
}

func isZeroToolResult(res ToolResult) bool {
	return res.Content == nil &&
		res.Details == nil &&
		res.StructuredContent == nil &&
		res.Usage == nil &&
		!res.IsError &&
		!res.Terminate
}

func (c chainInterceptor) AfterToolCall(ctx context.Context, call *ToolCallRequest, res ToolResult) (ToolResult, error) {
	current := res
	for _, interceptor := range c.interceptors {
		nextRes, err := interceptor.AfterToolCall(ctx, call, current)
		if err != nil {
			slog.WarnContext(ctx, "agent: after_tool_call interceptor failed", "error", err)
			continue
		}
		if !isZeroToolResult(nextRes) {
			current = nextRes
		}
	}
	return current, nil
}

func (c chainInterceptor) BeforeRequest(ctx context.Context, req *ai.Request) (*ai.Request, error) {
	current := req
	for _, interceptor := range c.interceptors {
		nextReq, err := interceptor.BeforeRequest(ctx, current)
		if err != nil {
			slog.WarnContext(ctx, "agent: before_request interceptor failed", "error", err)
			continue
		}
		if nextReq != nil {
			current = nextReq
		}
	}
	return current, nil
}

func (c chainInterceptor) BeforeTurn(ctx context.Context, snap TurnSnapshot) (*TurnPatch, error) {
	curPatch := &TurnPatch{}
	changed := false
	for _, interceptor := range c.interceptors {
		patch, err := interceptor.BeforeTurn(ctx, snap)
		if err != nil {
			slog.WarnContext(ctx, "agent: before_turn interceptor failed", "error", err)
			continue
		}
		if patch == nil {
			continue
		}
		if patch.Messages != nil {
			changed = true
			curPatch.Messages = patch.Messages
			snap.Messages = patch.Messages
		}
		if patch.Tools != nil {
			changed = true
			curPatch.Tools = patch.Tools
			snap.Tools = patch.Tools
		}
		if patch.Model != nil {
			changed = true
			curPatch.Model = patch.Model
			snap.Model = *patch.Model
		}
	}
	if changed {
		return curPatch, nil
	}
	return nil, nil
}

func (c chainInterceptor) FinishTurn(ctx context.Context, snap TurnSnapshot) (TurnDecision, error) {
	for _, interceptor := range c.interceptors {
		d, err := interceptor.FinishTurn(ctx, snap)
		if err != nil {
			slog.WarnContext(ctx, "agent: finish_turn interceptor failed", "error", err)
			continue
		}
		if d.End {
			return TurnDecision{End: true}, nil
		}
	}
	return TurnDecision{}, nil
}
