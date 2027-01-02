package session

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// 类型别名：pkg/session 不建立第二套工具、思考级别、错误或视图契约。
type (
	ThinkingLevel   = ai.ThinkingLevel
	Tool            = agent.Tool
	ToolCall        = agent.ToolCall
	ToolResult      = agent.ToolResult
	PartialResult   = agent.PartialResult
	RequestSnapshot = agent.RequestSnapshot
	RunErrorKind    = agent.RunErrorKind
	RunError        = agent.RunError
	Entries         = store.Entries
	TreeNode        = store.TreeNode
)

// Options 定义创建或恢复 Session 所需的配置与扩展插槽。
type Options struct {
	// 必填（缺失返回 ErrInvalidOptions）
	Models *ai.Models
	Model  *ai.Model
	Store  store.Store

	// 可选运行时配置
	ThinkingLevel         ThinkingLevel
	OverrideRestoredModel bool // 打开已有会话时用 Model 覆盖历史记录恢复出的模型
	Tools                 []Tool
	SystemPromptBuilder   SystemPromptBuilder
	Summarizer            compaction.Summarizer
	Compaction            *CompactionPolicy
	Context               *ContextPolicy
	Retry                 *RetryPolicy
	Extensions            []Extension
	Approver              Approver
	MessageRoles          []MessageRole
	BeforeNextTurn        func(ctx context.Context, turn agent.TurnSnapshot) error                // 进入下一轮前的外部检查点（如日配额熔断）
	PrepareRequest        func(ctx context.Context, req RequestSnapshot) (RequestSnapshot, error) // 单次模型请求前覆盖参数（如缓存策略）

	// 模型调用默认参数与凭证
	StreamDefaults agent.StreamDefaults
	TraceConfig    agent.TraceConfig
	GetAPIKey      func(ctx context.Context, provider ai.ProviderID) (string, error)
	ProviderEnv    map[string]string

	// 执行与限额配置
	ToolExecution        agent.ToolExecutionMode
	SteeringMode         agent.QueueMode
	FollowUpMode         agent.QueueMode
	MaxTurns             int
	MaxToolCalls         int
	MaxParallel          int
	MaxRepeatedToolCalls int
	ToolTimeout          time.Duration

	// 宿主交互
	Host Host
}

// Host 抽象扩展交互与审批提示所需的宿主能力。
type Host interface {
	Select(ctx context.Context, title string, options []string) (int, error)
	Confirm(ctx context.Context, title, message string) (bool, error)
	PromptInput(ctx context.Context, title, placeholder string) (string, error)
	Notify(level, message string)
}

// normalizeOptions 在配置副本上填充默认值，保留调用方显式设置的零次重试。
func normalizeOptions(opts Options) (Options, error) {
	if opts.Models == nil || opts.Model == nil || opts.Store == nil {
		return Options{}, fmt.Errorf("%w: Models, Model and Store are required", ErrInvalidOptions)
	}
	if opts.ThinkingLevel == "" {
		opts.ThinkingLevel = ai.ThinkingOff
	}
	if opts.SystemPromptBuilder == nil {
		opts.SystemPromptBuilder = StaticSystemPrompt("")
	}

	var policy CompactionPolicy
	if opts.Compaction != nil {
		policy = *opts.Compaction
	}
	if policy.ReserveTokens < 0 || policy.KeepRecentTokens < 0 {
		return Options{}, fmt.Errorf("%w: negative compaction token count", ErrInvalidOptions)
	}
	if policy.ReserveTokens == 0 {
		policy.ReserveTokens = 16384
	}
	if policy.KeepRecentTokens == 0 {
		policy.KeepRecentTokens = 20000
	}
	opts.Compaction = &policy

	ctxPolicy, err := normalizeContextPolicy(opts.Context)
	if err != nil {
		return Options{}, err
	}
	opts.Context = ctxPolicy

	transport, runs := 2, 1
	if opts.StreamDefaults.Transport.MaxTransportRetries != nil {
		transport = *opts.StreamDefaults.Transport.MaxTransportRetries
	}
	if opts.Retry != nil {
		if opts.Retry.MaxTransportRetries != nil {
			transport = *opts.Retry.MaxTransportRetries
		}
		if opts.Retry.MaxRunRetries != nil {
			runs = *opts.Retry.MaxRunRetries
		}
	}
	if transport < 0 || runs < 0 {
		return Options{}, fmt.Errorf("%w: negative retry count", ErrInvalidOptions)
	}
	opts.Retry = &RetryPolicy{MaxTransportRetries: &transport, MaxRunRetries: &runs}
	if opts.ToolTimeout == 0 {
		opts.ToolTimeout = 60 * time.Second
	}
	if opts.MaxRepeatedToolCalls == 0 {
		opts.MaxRepeatedToolCalls = 5
	}
	if opts.MaxRepeatedToolCalls == 1 {
		return Options{}, fmt.Errorf("%w: max repeated tool calls must not be 1", ErrInvalidOptions)
	}
	if opts.MaxTurns < 0 || opts.MaxToolCalls < 0 || opts.MaxParallel < 0 {
		return Options{}, fmt.Errorf("%w: negative limit", ErrInvalidOptions)
	}
	switch opts.ToolExecution {
	case "", agent.ExecParallel, agent.ExecSequential:
	default:
		return Options{}, fmt.Errorf("%w: invalid tool execution mode %q", ErrInvalidOptions, opts.ToolExecution)
	}
	switch opts.SteeringMode {
	case "", agent.QueueAll, agent.QueueOneAtATime:
	default:
		return Options{}, fmt.Errorf("%w: invalid steering mode %q", ErrInvalidOptions, opts.SteeringMode)
	}
	switch opts.FollowUpMode {
	case "", agent.QueueAll, agent.QueueOneAtATime:
	default:
		return Options{}, fmt.Errorf("%w: invalid follow-up mode %q", ErrInvalidOptions, opts.FollowUpMode)
	}
	if !ai.ValidCacheRetention(opts.StreamDefaults.Cache.Retention) {
		return Options{}, fmt.Errorf("%w: invalid cache retention %q", ErrInvalidOptions, opts.StreamDefaults.Cache.Retention)
	}
	opts.StreamDefaults = cloneStreamDefaults(opts.StreamDefaults)
	opts.ProviderEnv = maps.Clone(opts.ProviderEnv)
	opts.Model = ai.CloneModel(opts.Model)
	opts.Tools = slices.Clone(opts.Tools)
	return opts, nil
}

func cloneStreamDefaults(in agent.StreamDefaults) agent.StreamDefaults {
	out := in
	out.Generation = in.Generation.Clone()
	out.Transport = in.Transport.Clone()
	return out
}

// normalizedRepeatLimit 把 Session 层语义映射为 Agent 层参数：<=0 禁用，其余原样。
func normalizedRepeatLimit(v int) int {
	if v <= 0 {
		return 0
	}
	return v
}

// CompactionPolicy 配置自动上下文压缩的开关、阈值与额外提示指令。
type CompactionPolicy struct {
	Disabled           bool
	ReserveTokens      int
	KeepRecentTokens   int
	CustomInstructions string
}

// OffloadStore 抽象大工具输出的外部持久化存储，支持写入卸载与按行分页回读。
type OffloadStore interface {
	Save(ctx context.Context, sessionID, toolCallID, content string) (string, error)
	Read(ctx context.Context, ref string, offset, limit int) (string, error)
}

// OffloadSearcher 是 OffloadStore 的可选只读检索扩展，供 grep_offload 按正则或关键字检索卸载内容。
type OffloadSearcher interface {
	Search(ctx context.Context, ref, pattern string, maxMatches int) (string, error)
}

// OffloadRawReader 是 OffloadStore 的可选只读原始字节读取扩展，供 stage_offload 无损搬运到沙箱工作区。
type OffloadRawReader interface {
	ReadRaw(ctx context.Context, ref string) ([]byte, error)
}

// ContextPolicy 配置分层上下文卸载（L0）与投影期裁剪（L1）策略。
type ContextPolicy struct {
	// L0：高体积工具输出卸载（可选传入 NewFileOffloadStore 或自定义实现；为空时仅截断预览）
	OffloadStore          OffloadStore
	OffloadThresholdChars int

	// L1：摘要前投影期确定性裁剪
	DisablePruning        bool
	PruneTriggerRatio     float64
	PruneTriggerTokens    int
	KeepRecentToolResults int
}

func normalizeContextPolicy(in *ContextPolicy) (*ContextPolicy, error) {
	var p ContextPolicy
	if in != nil {
		p = *in
	}
	if p.OffloadThresholdChars < 0 || p.PruneTriggerTokens < 0 || p.KeepRecentToolResults < 0 {
		return nil, fmt.Errorf("%w: negative context policy value", ErrInvalidOptions)
	}
	if p.PruneTriggerRatio < 0 || p.PruneTriggerRatio >= 1 {
		return nil, fmt.Errorf("%w: prune trigger ratio must be in [0, 1)", ErrInvalidOptions)
	}
	if p.OffloadThresholdChars == 0 {
		p.OffloadThresholdChars = 30000
	}
	if p.PruneTriggerRatio == 0 {
		p.PruneTriggerRatio = 0.65
	}
	if p.KeepRecentToolResults == 0 {
		p.KeepRecentToolResults = 3
	}
	return &p, nil
}

// RetryPolicy 配置传输层与会话恢复轮的重试策略。
type RetryPolicy struct {
	MaxTransportRetries *int
	MaxRunRetries       *int
}

// RewindOptions 配置分支回退时的摘要生成行为。
type RewindOptions struct {
	SummarizeBranch    bool
	CustomInstructions string
}

// CompactOptions 配置手动触发压缩时的可选指令。
type CompactOptions struct {
	CustomInstructions string
}

// CompactionReason 标识触发上下文压缩的原因。
type CompactionReason string

const (
	CompactionThreshold CompactionReason = "threshold"
	CompactionOverflow  CompactionReason = "overflow"
	CompactionManual    CompactionReason = "manual"
	CompactionNextTurn  CompactionReason = "next_turn"
)

// CompactionResult 描述一次压缩完成后产出的条目与 token 统计。
type CompactionResult struct {
	EntryID          store.EntryID
	Summary          string
	FirstKeptEntryID store.EntryID
	TokensBefore     int
	TokensAfter      int
	Usage            *ai.Usage
	Details          any
}

// 1. 同步 API 误用与存储/恢复哨兵错误
var (
	ErrBusy               = errors.New("session: busy")
	ErrClosed             = errors.New("session: closed")
	ErrNotRunning         = errors.New("session: not running")
	ErrInvalidOptions     = errors.New("session: invalid options")
	ErrInvalidInput       = errors.New("session: invalid input")
	ErrInvalidState       = errors.New("session: cannot continue from current transcript")
	ErrNoEntry            = store.ErrNoEntry
	ErrUnknownRole        = store.ErrUnknownRole
	ErrLocked             = store.ErrLocked
	ErrUnsupportedVersion = store.ErrUnsupportedVersion
	ErrNotImplemented     = errors.New("session: not implemented")
	ErrModelUnavailable   = errors.New("session: model unavailable")
)

// CorruptSessionError 表示持久化会话文件中存在损坏记录。
type CorruptSessionError = store.CorruptSessionError

// 2. Run 结算错误分类（直接复用 agent.RunErrorKind 并补充会话层新增 3 类）
const (
	RunErrorModel        RunErrorKind = agent.RunErrorModel
	RunErrorAborted      RunErrorKind = agent.RunErrorAborted
	RunErrorListener     RunErrorKind = agent.RunErrorListener
	RunErrorHook         RunErrorKind = agent.RunErrorHook
	RunErrorTransform    RunErrorKind = agent.RunErrorTransform
	RunErrorSystemPrompt RunErrorKind = "system_prompt"
	RunErrorStorage      RunErrorKind = "storage"
	RunErrorCompaction   RunErrorKind = "compaction"
	RunErrorLimit        RunErrorKind = agent.RunErrorLimit
	RunErrorAuth         RunErrorKind = agent.RunErrorAuth
	RunErrorQueue        RunErrorKind = agent.RunErrorQueue
)
