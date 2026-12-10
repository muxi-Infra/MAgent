// Package agent 负责单次 run 的 turn 循环、工具编排与事件驱动。
// 该层仅通过共享类型、StreamFn 与 schema 校验与模型层交互，不接触 Provider 细节。
package agent

import (
	"context"
	"fmt"
	"slices"
	"sync"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// AgentConfig 定义 Agent 的初始状态、转换管道、控制流钩子、执行模式与模型透传配置。
type AgentConfig struct {
	// 初始运行时状态
	System        ai.SystemState
	Model         *ai.Model
	ThinkingLevel ai.ThinkingLevel
	Tools         []Tool

	// 转换，ConvertToLlm 在业务使用时必填；未配置时仅对 StandardMessage 做兜底解包。
	ConvertToLlm     func(messages []AgentMessage) []ai.Message
	TransformContext func(ctx context.Context, messages []AgentMessage) ([]AgentMessage, error)

	// 钩子，全部可选
	BeforeToolCall  func(ctx context.Context, call ToolCall) (ToolCallDecision, error)
	AfterToolCall   func(ctx context.Context, call ToolCall, result ToolResult) (ToolResult, error)
	PrepareRequest  func(ctx context.Context, req RequestSnapshot) (RequestSnapshot, error)
	PrepareNextTurn func(ctx context.Context, turn TurnSnapshot) (NextTurnSnapshot, error)
	FinishTurn      func(ctx context.Context, turn TurnSnapshot) (TurnDecision, error)

	// 执行
	ToolExecution ToolExecutionMode // parallel（默认）| sequential
	SteeringMode  QueueMode         // all | one-at-a-time（默认）
	FollowUpMode  QueueMode

	// 透传
	StreamFn       StreamFn
	StreamDefaults StreamDefaults
	GetAPIKey      func(ctx context.Context, provider ai.ProviderID) (string, error)
}

// AgentState 是对外暴露的运行时状态快照，由生命周期事件归约而来。
type AgentState struct {
	System           ai.SystemState
	Model            *ai.Model
	ThinkingLevel    ai.ThinkingLevel
	Tools            []Tool
	Messages         []AgentMessage
	IsStreaming      bool
	StreamingMessage *ai.AssistantMessage
	PendingToolCalls []string
	ErrorMessage     string
}

type agentListener struct {
	id uint64
	fn func(ctx context.Context, event AgentEvent) error
}

type agentRun struct {
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// Agent 是单次 run 的有状态并发边界与生命周期门面。
// 所有内部状态受互斥锁保护，对外只通过 State() 返回快照。
type Agent struct {
	mu sync.Mutex

	cfg   AgentConfig
	state AgentState

	steering []AgentMessage
	followUp []AgentMessage

	nextListenerID uint64
	listeners      []agentListener

	active    *agentRun
	lastErr   error
	validator *schemaValidator
}

// New 根据初始配置创建 Agent 实例。
func New(cfg AgentConfig) *Agent {
	cfg.Tools = slices.Clone(cfg.Tools)
	if cfg.ToolExecution == "" {
		cfg.ToolExecution = ExecParallel
	}
	if cfg.SteeringMode == "" {
		cfg.SteeringMode = QueueOneAtATime
	}
	if cfg.FollowUpMode == "" {
		cfg.FollowUpMode = QueueOneAtATime
	}

	return &Agent{
		cfg: cfg,
		state: AgentState{
			System:        cloneSystemState(cfg.System),
			Model:         cloneModelPtr(cfg.Model),
			ThinkingLevel: cfg.ThinkingLevel,
			Tools:         slices.Clone(cfg.Tools),
		},
		validator: newSchemaValidator(),
	}
}

// Prompt 接收合法输入并异步启动一次新的 run；已有 run 进行中或输入非法时立即报错。
func (a *Agent) Prompt(input PromptInput) error {
	if input == nil {
		return fmt.Errorf("%w: nil prompt input", ErrInvalidInput)
	}
	parsed, ok := input.(promptMessagesInput)
	if !ok {
		return fmt.Errorf("%w: unsupported prompt input", ErrInvalidInput)
	}
	if parsed.err != nil {
		return parsed.err
	}
	if len(parsed.msgs) == 0 {
		return fmt.Errorf("%w: empty prompt messages", ErrInvalidInput)
	}

	a.mu.Lock()
	if a.active != nil {
		a.mu.Unlock()
		return ErrBusy
	}
	if a.cfg.StreamFn == nil {
		a.mu.Unlock()
		return &RunError{Kind: RunErrorModel, Message: "streamFn is nil"}
	}
	if a.state.Model == nil {
		a.mu.Unlock()
		return &RunError{Kind: RunErrorModel, Message: "model is nil"}
	}

	ctx, cancel := context.WithCancel(context.Background())
	run := &agentRun{
		cancel: cancel,
		done:   make(chan struct{}),
	}
	a.active = run
	a.lastErr = nil
	a.state.IsStreaming = true

	// 捕获单次 run 锁定的系统提示词与当前上下文快照。
	init := runInit{
		system:        cloneSystemState(a.state.System),
		baseMsgs:      slices.Clone(a.state.Messages),
		initialMsgs:   slices.Clone(parsed.msgs),
		tools:         slices.Clone(a.state.Tools),
		model:         cloneModelPtr(a.state.Model),
		thinkingLevel: a.state.ThinkingLevel,
	}
	a.mu.Unlock()

	go a.executeRun(ctx, run, init)
	return nil
}

// Continue 从现有转录继续执行（暂未实现，仅保留 Schema 签名）。
func (a *Agent) Continue() error {
	return ErrNotImplemented
}

// Steer 在运行中向 steering 队列插入消息（暂未实现，仅保留 Schema 签名）。
func (a *Agent) Steer(m AgentMessage) error {
	return ErrNotImplemented
}

// FollowUp 在运行即将结束时向 follow-up 队列追加消息（暂未实现，仅保留 Schema 签名）。
func (a *Agent) FollowUp(m AgentMessage) error {
	return ErrNotImplemented
}

// Abort 取消当前正在进行的 run 并清空排队消息；空闲时为空操作。
func (a *Agent) Abort() {
	a.mu.Lock()
	run := a.active
	a.steering = nil
	a.followUp = nil
	a.mu.Unlock()

	if run != nil {
		run.cancel()
	}
}

// WaitForIdle 等待当前 run 与全部订阅监听器完成；空闲后返回最近一次 run 的 *RunError 或 nil。
func (a *Agent) WaitForIdle(ctx context.Context) error {
	a.mu.Lock()
	run := a.active
	lastErr := a.lastErr
	a.mu.Unlock()

	if run == nil {
		return lastErr
	}
	if ctx == nil {
		<-run.done
		return run.err
	}
	select {
	case <-run.done:
		return run.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Reset 在空闲状态下重置对话转录与错误信息（暂未实现，仅保留 Schema 签名）。
func (a *Agent) Reset() error {
	return ErrNotImplemented
}

// SetModel 在空闲状态下更新模型（暂未实现，仅保留 Schema 签名）。
func (a *Agent) SetModel(m *ai.Model) error {
	return ErrNotImplemented
}

// SetThinkingLevel 在空闲状态下更新思考级别（暂未实现，仅保留 Schema 签名）。
func (a *Agent) SetThinkingLevel(level ai.ThinkingLevel) error {
	return ErrNotImplemented
}

// SetTools 在空闲状态下更新可用工具列表（暂未实现，仅保留 Schema 签名）。
func (a *Agent) SetTools(tools []Tool) error {
	return ErrNotImplemented
}

// SetSystem 在空闲状态下更新系统提示词（暂未实现，仅保留 Schema 签名）。
func (a *Agent) SetSystem(s ai.SystemState) error {
	return ErrNotImplemented
}

// ReplaceMessages 在空闲状态下整体替换转录消息（暂未实现，仅保留 Schema 签名）。
func (a *Agent) ReplaceMessages(msgs []AgentMessage) error {
	return ErrNotImplemented
}

// ClearSteeringQueue 清空 steering 队列（暂未实现，占位）。
func (a *Agent) ClearSteeringQueue() {}

// ClearFollowUpQueue 清空 follow-up 队列（暂未实现，占位）。
func (a *Agent) ClearFollowUpQueue() {}

// ClearAllQueues 清空所有排队消息（暂未实现，占位）。
func (a *Agent) ClearAllQueues() {}

// HasQueuedMessages 返回是否存在待消费的排队消息（暂未实现，占位）。
func (a *Agent) HasQueuedMessages() bool { return false }

// PeekQueuedMessages 预览下一次将被取走的消息而不消费（暂未实现，占位）。
func (a *Agent) PeekQueuedMessages() ([]AgentMessage, []AgentMessage) { return nil, nil }

// Subscribe 注册事件监听器并返回幂等的取消订阅函数。
func (a *Agent) Subscribe(fn func(ctx context.Context, event AgentEvent) error) func() {
	if fn == nil {
		return func() {}
	}
	a.mu.Lock()
	a.nextListenerID++
	id := a.nextListenerID
	a.listeners = append(a.listeners, agentListener{id: id, fn: fn})
	a.mu.Unlock()

	var once sync.Once
	return func() {
		once.Do(func() {
			a.mu.Lock()
			defer a.mu.Unlock()
			for i, l := range a.listeners {
				if l.id == id {
					a.listeners = slices.Delete(a.listeners, i, i+1)
					break
				}
			}
		})
	}
}

// State 返回当前运行时状态的浅拷贝快照。
func (a *Agent) State() AgentState {
	a.mu.Lock()
	defer a.mu.Unlock()

	return AgentState{
		System:           cloneSystemState(a.state.System),
		Model:            cloneModelPtr(a.state.Model),
		ThinkingLevel:    a.state.ThinkingLevel,
		Tools:            slices.Clone(a.state.Tools),
		Messages:         slices.Clone(a.state.Messages),
		IsStreaming:      a.state.IsStreaming,
		StreamingMessage: cloneAssistantPtr(a.state.StreamingMessage),
		PendingToolCalls: slices.Clone(a.state.PendingToolCalls),
		ErrorMessage:     a.state.ErrorMessage,
	}
}

func cloneSystemState(s ai.SystemState) ai.SystemState {
	out := s
	out.Sections = slices.Clone(s.Sections)
	out.Tools = slices.Clone(s.Tools)
	return out
}

func cloneModelPtr(m *ai.Model) *ai.Model {
	if m == nil {
		return nil
	}
	cp := *m
	return &cp
}

func cloneAssistantPtr(m *ai.AssistantMessage) *ai.AssistantMessage {
	if m == nil {
		return nil
	}
	cp := *m
	cp.Content = slices.Clone(m.Content)
	cp.Diagnostics = slices.Clone(m.Diagnostics)
	return &cp
}
