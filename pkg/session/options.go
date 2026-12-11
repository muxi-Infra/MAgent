package session

import (
	"errors"
	"fmt"
	"slices"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// 类型别名：pkg/session 不建立第二套工具、思考级别、错误或视图契约。
type (
	ThinkingLevel = ai.ThinkingLevel
	Tool          = agent.Tool
	ToolCall      = agent.ToolCall
	ToolResult    = agent.ToolResult
	PartialResult = agent.PartialResult
	RunErrorKind  = agent.RunErrorKind
	RunError      = agent.RunError
	Entries       = store.Entries
	TreeNode      = store.TreeNode
)

// Options 定义创建或恢复 Session 所需的配置与扩展插槽。
type Options struct {
	// 必填（缺失返回 ErrInvalidOptions）
	Models *ai.Models
	Model  *ai.Model
	Store  store.Store

	// 可选运行时配置
	ThinkingLevel       ThinkingLevel
	Tools               []Tool
	SystemPromptBuilder SystemPromptBuilder
	Summarizer          compaction.Summarizer
	Compaction          *CompactionPolicy
	Retry               *RetryPolicy
	Extensions          []Extension
	Approver            Approver
	MessageRoles        []MessageRole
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

	transport, runs := 2, 1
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
	opts.Tools = slices.Clone(opts.Tools)
	return opts, nil
}

// CompactionPolicy 配置自动上下文压缩的开关、阈值与额外提示指令。
type CompactionPolicy struct {
	Disabled           bool
	ReserveTokens      int
	KeepRecentTokens   int
	CustomInstructions string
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
	ErrNoEntry            = errors.New("session: entry not found")
	ErrUnknownRole        = errors.New("session: unknown message role")
	ErrLocked             = errors.New("session: store locked")
	ErrUnsupportedVersion = errors.New("session: unsupported session version")
	ErrNotImplemented     = errors.New("session: not implemented")
)

// CorruptSessionError 表示持久化会话文件中存在损坏记录。
type CorruptSessionError struct {
	Line int
	Err  error
}

// Error 返回包含行号与底层错误的描述。
func (e *CorruptSessionError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("session: corrupt entry at line %d: %v", e.Line, e.Err)
}

// Unwrap 返回底层解析或校验错误。
func (e *CorruptSessionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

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
)
