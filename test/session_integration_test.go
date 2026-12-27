//go:build integration

package arch_test

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type testApprover struct {
	t      *testing.T
	allow  bool
	reason string
	calls  sync.Mutex
	count  int
}

func (a *testApprover) Approve(_ context.Context, req session.ApprovalRequest) (session.Approval, error) {
	a.calls.Lock()
	a.count++
	a.calls.Unlock()
	a.t.Logf("[session-trace] approver id=%s tool=%s args=%s -> allow=%v", req.ToolCallID, req.ToolName, req.Arguments, a.allow)
	return session.Approval{Allow: a.allow, Reason: a.reason}, nil
}

func (a *testApprover) callCount() int {
	a.calls.Lock()
	defer a.calls.Unlock()
	return a.count
}

// sessionRecorder 在后台订阅回调与主测试协程之间提供互斥保护，避免事件切片与状态读写竞态。
type sessionRecorder struct {
	mu         sync.Mutex
	events     []session.Event
	finalReply string
	sawToolErr bool
	settled    bool
	settledErr *session.RunError
}

func (r *sessionRecorder) subscribe(t *testing.T, s *session.Session, onEvent func(session.Event)) func() {
	t.Helper()
	return s.Subscribe(func(_ context.Context, ev session.Event) {
		logSessionEvent(t, ev)
		r.mu.Lock()
		r.events = append(r.events, ev)
		switch e := ev.(type) {
		case session.ToolExecutionEnd:
			if e.Result.IsError {
				r.sawToolErr = true
			}
		case session.MessageEnd:
			if text := assistantTextFromAgentMsg(e.Message); text != "" {
				r.finalReply = text
			}
		case session.AgentSettled:
			r.settled = true
			r.settledErr = e.Err
		}
		r.mu.Unlock()
		if onEvent != nil {
			onEvent(ev)
		}
	})
}

func (r *sessionRecorder) snapshot() (events []session.Event, finalReply string, sawToolErr bool, settled bool, settledErr *session.RunError) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]session.Event, len(r.events))
	copy(out, r.events)
	return out, r.finalReply, r.sawToolErr, r.settled, r.settledErr
}

// openIntegrationSession 统一初始化真实模型、重试策略与会话生命周期，并在测试结束时自动关闭会话。
func openIntegrationSession(
	t *testing.T,
	ctx context.Context,
	tc providerCase,
	st store.Store,
	systemPrompt string,
	mutate func(*session.Options),
) *session.Session {
	t.Helper()
	models := ai.NewModels(ai.ModelsOptions{
		Providers: []ai.Provider{tc.provider},
	})
	maxRunRetries := 0
	opts := session.Options{
		Models:              models,
		Model:               tc.model,
		Store:               st,
		SystemPromptBuilder: session.StaticSystemPrompt(systemPrompt),
		Retry: &session.RetryPolicy{
			MaxTransportRetries: ptrInt(0),
			MaxRunRetries:       &maxRunRetries,
		},
	}
	if mutate != nil {
		mutate(&opts)
	}
	s, err := session.Open(ctx, opts)
	if err != nil {
		_ = st.Close()
		t.Fatalf("session.Open 失败: %v", err)
	}
	t.Cleanup(func() { _ = s.Close(context.Background()) })
	return s
}

// TestSessionIntegration_PromptAndPersistResume 验证 Session 创建、持久化落盘、关闭重开恢复以及多轮上下文延续。
func TestSessionIntegration_PromptAndPersistResume(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			storePath := filepath.Join(t.TempDir(), "session.jsonl")
			st, err := jsonl.Create(ctx, storePath, store.SessionHeader{
				ID:      "sess-integration-resume",
				Version: jsonl.CurrentVersion,
			})
			if err != nil {
				t.Fatalf("jsonl.Create 失败: %v", err)
			}

			s := openIntegrationSession(t, ctx, tc, st, "你是一个简洁的助手，严格按用户要求回答。", nil)

			rec1 := &sessionRecorder{}
			unsub1 := rec1.subscribe(t, s, nil)

			disp, err := s.Prompt(ctx, session.Input{Text: "请记住我的名字叫小明，只回复：好的"})
			if err != nil {
				unsub1()
				t.Fatalf("第一轮 Prompt 失败: %v", err)
			}
			if disp != session.DispositionStarted {
				unsub1()
				t.Fatalf("期望 Disposition=%q, 实际=%q", session.DispositionStarted, disp)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				unsub1()
				t.Fatalf("第一轮 WaitForIdle 失败: %v", err)
			}
			unsub1()

			events1, reply1, _, settled1, settledErr1 := rec1.snapshot()
			if !settled1 || settledErr1 != nil {
				t.Fatalf("第一轮结算异常: settled=%v err=%v", settled1, settledErr1)
			}
			if strings.TrimSpace(reply1) == "" {
				t.Fatalf("第一轮助手回复为空")
			}

			pathAfterTurn1, err := s.ActivePath(ctx)
			if err != nil {
				t.Fatalf("获取 ActivePath 失败: %v", err)
			}
			if len(pathAfterTurn1.Items) < 2 {
				t.Fatalf("期望至少持久化 2 条消息条目, 实际=%d", len(pathAfterTurn1.Items))
			}
			savedLeaf := s.State().LeafID
			if savedLeaf == "" {
				t.Fatalf("期望持久化后 LeafID 非空")
			}
			if err := s.Close(ctx); err != nil {
				t.Fatalf("关闭会话失败: %v", err)
			}

			// 重新从 JSONL 文件打开会话，验证历史恢复与多轮记忆延续。
			reopenedStore, err := jsonl.Open(ctx, storePath)
			if err != nil {
				t.Fatalf("jsonl.Open 失败: %v", err)
			}
			s2 := openIntegrationSession(t, ctx, tc, reopenedStore, "你是一个简洁的助手，严格按用户要求回答。", nil)

			if s2.State().LeafID != savedLeaf {
				t.Fatalf("恢复后 LeafID 不一致: got=%s want=%s", s2.State().LeafID, savedLeaf)
			}

			rec2 := &sessionRecorder{}
			unsub2 := rec2.subscribe(t, s2, nil)
			defer unsub2()

			if _, err := s2.Prompt(ctx, session.Input{Text: "我叫什么名字？只回答名字本身。"}); err != nil {
				t.Fatalf("第二轮 Prompt 失败: %v", err)
			}
			if err := s2.WaitForIdle(ctx); err != nil {
				t.Fatalf("第二轮 WaitForIdle 失败: %v", err)
			}

			_, finalReply, _, settled2, settledErr2 := rec2.snapshot()
			if !settled2 || settledErr2 != nil {
				t.Fatalf("第二轮结算异常: settled=%v err=%v", settled2, settledErr2)
			}
			if !strings.Contains(finalReply, "小明") {
				t.Fatalf("恢复会话后未能记住历史上下文，回复=%q", finalReply)
			}
			assertSessionEventPresent(t, events1,
				session.EventAgentStart,
				session.EventTurnStart,
				session.EventMessageEnd,
				session.EventTurnEnd,
				session.EventAgentSettled,
			)
			t.Logf("恢复后回复=%q, 当前 LeafID=%s", finalReply, s2.State().LeafID)
		})
	}
}

// TestSessionIntegration_ToolApprovalAndRoundTrip 验证 Session 层工具审批放行、工具执行闭环与 JSONL 持久化。
func TestSessionIntegration_ToolApprovalAndRoundTrip(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			storePath := filepath.Join(t.TempDir(), "session-tool.jsonl")
			st, err := jsonl.Create(ctx, storePath, store.SessionHeader{
				ID:      "sess-integration-tool",
				Version: jsonl.CurrentVersion,
			})
			if err != nil {
				t.Fatalf("jsonl.Create 失败: %v", err)
			}

			weatherTool := &integrationWeatherTool{}
			approver := &testApprover{t: t, allow: true}
			s := openIntegrationSession(t, ctx, tc, st, "需要查询天气时必须调用 get_weather 工具，拿到结果后用一句话总结。", func(o *session.Options) {
				o.Tools = []session.Tool{weatherTool}
				o.Approver = approver
			})

			rec := &sessionRecorder{}
			unsub := rec.subscribe(t, s, nil)
			defer unsub()

			if _, err := s.Prompt(ctx, session.Input{Text: "帮我查一下北京今天的天气"}); err != nil {
				t.Fatalf("Prompt 失败: %v", err)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				t.Fatalf("WaitForIdle 失败: %v", err)
			}

			events, finalReply, _, settled, settledErr := rec.snapshot()
			if !settled || settledErr != nil {
				t.Fatalf("结算异常: settled=%v err=%v", settled, settledErr)
			}
			if approver.callCount() == 0 {
				t.Fatalf("期望 Approver 至少被调用一次")
			}
			if weatherTool.execCount.Load() == 0 {
				t.Fatalf("期望 get_weather 工具至少执行一次")
			}
			if strings.TrimSpace(finalReply) == "" {
				t.Fatalf("期望工具执行后生成非空最终回复")
			}
			assertSessionEventPresent(t, events,
				session.EventAgentStart,
				session.EventToolExecutionStart,
				session.EventToolExecutionUpdate,
				session.EventToolExecutionEnd,
				session.EventAgentSettled,
			)

			entries, err := s.ActivePath(ctx)
			if err != nil {
				t.Fatalf("ActivePath 失败: %v", err)
			}
			if len(entries.Items) < 4 {
				t.Fatalf("期望至少持久化 4 条消息（user + assistant(tool) + toolResult + assistant），实际=%d", len(entries.Items))
			}
			t.Logf("审批次数=%d, 工具执行次数=%d, 持久化条目=%d, 最终回复=%q",
				approver.callCount(), weatherTool.execCount.Load(), len(entries.Items), finalReply)
		})
	}
}

// TestSessionIntegration_ApproverDeny 验证 Session 层 Approver 拒绝工具调用后，阻止执行并由模型收尾。
func TestSessionIntegration_ApproverDeny(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			storePath := filepath.Join(t.TempDir(), "session-deny.jsonl")
			st, err := jsonl.Create(ctx, storePath, store.SessionHeader{
				ID:      "sess-integration-deny",
				Version: jsonl.CurrentVersion,
			})
			if err != nil {
				t.Fatalf("jsonl.Create 失败: %v", err)
			}

			weatherTool := &integrationWeatherTool{}
			approver := &testApprover{
				t:      t,
				allow:  false,
				reason: "当前会话策略禁止调用外部天气工具",
			}
			s := openIntegrationSession(t, ctx, tc, st, "需要查询天气时必须调用 get_weather 工具；若工具被拒绝或失败，请直接告知用户。", func(o *session.Options) {
				o.Tools = []session.Tool{weatherTool}
				o.Approver = approver
			})

			rec := &sessionRecorder{}
			unsub := rec.subscribe(t, s, nil)
			defer unsub()

			if _, err := s.Prompt(ctx, session.Input{Text: "帮我查一下上海今天的天气"}); err != nil {
				t.Fatalf("Prompt 失败: %v", err)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				t.Fatalf("WaitForIdle 失败: %v", err)
			}

			events, finalReply, _, settled, settledErr := rec.snapshot()
			if !settled || settledErr != nil {
				t.Fatalf("结算异常: settled=%v err=%v", settled, settledErr)
			}
			if approver.callCount() == 0 {
				t.Fatalf("期望 Approver 被触发")
			}
			if weatherTool.execCount.Load() != 0 {
				t.Fatalf("审批拒绝后不应执行工具，实际执行次数=%d", weatherTool.execCount.Load())
			}
			var sawBlockedMsg bool
			for _, ev := range events {
				switch e := ev.(type) {
				case session.ToolExecutionStart, session.ToolExecutionEnd:
					t.Fatalf("审批拒绝后不应触发工具执行生命周期事件: %T", e)
				case session.MessageEnd:
					if sm, ok := e.Message.(agent.StandardMessage); ok && sm.Message != nil {
						if tm, ok := sm.Message.(*ai.ToolResultMessage); ok && tm.IsError &&
							strings.Contains(extractContentsText(tm.Content), approver.reason) {
							sawBlockedMsg = true
						}
					}
				}
			}
			if !sawBlockedMsg {
				t.Fatalf("未观察到包含拒绝原因且 IsError=true 的 toolResult MessageEnd 事件")
			}
			if strings.TrimSpace(finalReply) == "" {
				t.Fatalf("期望工具被拒绝后模型仍返回非空说明")
			}
			t.Logf("审批拒绝次数=%d, 最终回复=%q", approver.callCount(), finalReply)
		})
	}
}

// integrationBlockingTool 在执行期阻塞等待 ctx 取消，用于确定性触发并验证 Session.Abort。
type integrationBlockingTool struct {
	started     chan struct{}
	startedOnce sync.Once
}

func newIntegrationBlockingTool() *integrationBlockingTool {
	return &integrationBlockingTool{
		started: make(chan struct{}),
	}
}

func (b *integrationBlockingTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        "long_query",
		Description: "执行耗时外部查询，会等待后台结果返回",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"topic":{"type":"string","description":"查询主题"}},"required":["topic"]}`),
	}
}

func (b *integrationBlockingTool) Execute(ctx context.Context, _ agent.ToolCall, _ func(agent.PartialResult)) (agent.ToolResult, error) {
	b.startedOnce.Do(func() {
		close(b.started)
	})
	<-ctx.Done()
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: "查询已中止"}},
		IsError: true,
	}, ctx.Err()
}

// TestSessionIntegration_AbortAndContinue 验证在运行过程中调用 Abort 中断后，会话可正常结算并继续后续对话。
func TestSessionIntegration_AbortAndContinue(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			storePath := filepath.Join(t.TempDir(), "session-abort.jsonl")
			st, err := jsonl.Create(ctx, storePath, store.SessionHeader{
				ID:      "sess-integration-abort",
				Version: jsonl.CurrentVersion,
			})
			if err != nil {
				t.Fatalf("jsonl.Create 失败: %v", err)
			}

			blockingTool := newIntegrationBlockingTool()
			s := openIntegrationSession(t, ctx, tc, st, "当用户要求执行耗时查询时必须调用 long_query 工具；不需要查询时直接简洁回复。", func(o *session.Options) {
				o.Tools = []session.Tool{blockingTool}
			})

			settledCh := make(chan struct{}, 1)
			rec1 := &sessionRecorder{}
			unsub1 := rec1.subscribe(t, s, func(ev session.Event) {
				if ev.Type() == session.EventAgentSettled {
					select {
					case settledCh <- struct{}{}:
					default:
					}
				}
			})

			if _, err := s.Prompt(ctx, session.Input{Text: "请调用 long_query 工具执行耗时查询，主题是“量子计算发展史”。"}); err != nil {
				unsub1()
				t.Fatalf("第一轮 Prompt 失败: %v", err)
			}

			// 等待工具真正进入阻塞执行阶段，确保 Abort 100% 落在运行窗口内而非晚于结算。
			select {
			case <-blockingTool.started:
			case <-settledCh:
				_, reply, _, _, sErr := rec1.snapshot()
				unsub1()
				t.Fatalf("模型未调用 long_query 即已结算: reply=%q err=%v", reply, sErr)
			case <-ctx.Done():
				unsub1()
				t.Fatalf("等待 long_query 工具启动超时: %v", ctx.Err())
			}

			abortDone := make(chan error, 1)
			go func() {
				abortDone <- s.Abort(ctx)
			}()
			select {
			case err := <-abortDone:
				if err != nil {
					unsub1()
					t.Fatalf("Abort 失败: %v", err)
				}
			case <-ctx.Done():
				unsub1()
				t.Fatalf("等待 Abort 返回超时: %v", ctx.Err())
			}

			waitErr := s.WaitForIdle(ctx)
			unsub1()

			var runErr *session.RunError
			if !errors.As(waitErr, &runErr) || runErr.Kind != session.RunErrorAborted {
				t.Fatalf("期望 Abort 后 WaitForIdle 返回 RunErrorAborted, 实际=%v", waitErr)
			}
			_, _, _, settled1, settledErr1 := rec1.snapshot()
			if !settled1 || settledErr1 == nil || settledErr1.Kind != session.RunErrorAborted {
				t.Fatalf("期望第一轮以 RunErrorAborted 结算, settled=%v err=%v", settled1, settledErr1)
			}

			// 中断后发起新的一轮正常对话，确认会话状态与持久化解耦恢复正常。
			rec2 := &sessionRecorder{}
			unsub2 := rec2.subscribe(t, s, nil)
			defer unsub2()

			if _, err := s.Prompt(ctx, session.Input{Text: "不要调用任何工具，只回复：已恢复"}); err != nil {
				t.Fatalf("中断后继续 Prompt 失败: %v", err)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				t.Fatalf("中断后继续 WaitForIdle 失败: %v", err)
			}

			_, reply2, _, settled2, settledErr2 := rec2.snapshot()
			if !settled2 || settledErr2 != nil {
				t.Fatalf("恢复轮结算异常: settled=%v err=%v", settled2, settledErr2)
			}
			if strings.TrimSpace(reply2) == "" {
				t.Fatalf("中断后恢复轮回复为空")
			}
		})
	}
}

func assertSessionEventPresent(t *testing.T, events []session.Event, want ...session.EventType) {
	t.Helper()
	seen := make(map[session.EventType]bool, len(events))
	for _, ev := range events {
		seen[ev.Type()] = true
	}
	for _, w := range want {
		if !seen[w] {
			t.Fatalf("缺少期望的 Session 事件 %q", w)
		}
	}
}

func assistantTextFromAgentMsg(msg agent.AgentMessage) string {
	sm, ok := msg.(agent.StandardMessage)
	if !ok || sm.Message == nil {
		return ""
	}
	if am, ok := sm.Message.(*ai.AssistantMessage); ok {
		return extractText(am)
	}
	return ""
}

func logSessionEvent(t *testing.T, ev session.Event) {
	t.Helper()
	switch e := ev.(type) {
	case session.AgentStart:
		t.Log("[session-trace] agent_start")
	case session.TurnStart:
		t.Logf("[session-trace] turn_start turn=%d", e.TurnIndex)
	case session.MessageStart:
		role := ""
		if e.Message != nil {
			role = e.Message.AgentRole()
		}
		t.Logf("[session-trace] message_start role=%s", role)
	case session.MessageUpdate:
		if e.Partial != nil {
			t.Logf("[session-trace] message_update text=%q toolCalls=%v", extractText(e.Partial), summarizeToolCalls(e.Partial))
		}
	case session.MessageEnd:
		t.Logf("[session-trace] message_end %s", summarizeAgentMessage(e.Message))
	case session.ToolExecutionStart:
		t.Logf("[session-trace] tool_execution_start id=%s name=%s args=%s", e.ToolCallID, e.ToolName, e.Arguments)
	case session.ToolExecutionUpdate:
		t.Logf("[session-trace] tool_execution_update id=%s partial=%q", e.ToolCallID, extractContentsText(e.Partial.Content))
	case session.ToolExecutionEnd:
		t.Logf("[session-trace] tool_execution_end id=%s name=%s isError=%v result=%q",
			e.ToolCallID, e.ToolName, e.Result.IsError, extractContentsText(e.Result.Content))
	case session.TurnEnd:
		stopReason := ai.StopReason("")
		if e.Message != nil {
			stopReason = e.Message.StopReason
		}
		t.Logf("[session-trace] turn_end turn=%d stopReason=%q toolResults=%d", e.TurnIndex, stopReason, len(e.ToolResults))
	case session.LeafChanged:
		t.Logf("[session-trace] leaf_changed leafID=%s", e.LeafID)
	case session.AgentSettled:
		t.Logf("[session-trace] agent_settled err=%v", e.Err)
	}
}
