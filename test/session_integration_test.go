//go:build integration

package arch_test

import (
	"context"
	"path/filepath"
	"strings"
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
	calls  int
}

func (a *testApprover) Approve(_ context.Context, req session.ApprovalRequest) (session.Approval, error) {
	a.calls++
	a.t.Logf("[session-trace] approver id=%s tool=%s args=%s -> allow=%v", req.ToolCallID, req.ToolName, req.Arguments, a.allow)
	return session.Approval{Allow: a.allow, Reason: a.reason}, nil
}

// TestSessionIntegration_PromptAndPersistResume 验证 Session 创建、持久化落盘、关闭重开恢复以及多轮上下文延续。
func TestSessionIntegration_PromptAndPersistResume(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			models := ai.NewModels(ai.ModelsOptions{
				Providers: []ai.Provider{tc.provider},
			})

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

			maxRunRetries := 0
			s, err := session.Open(ctx, session.Options{
				Models:              models,
				Model:               tc.model,
				Store:               st,
				SystemPromptBuilder: session.StaticSystemPrompt("你是一个简洁的助手，严格按用户要求回答。"),
				Retry: &session.RetryPolicy{
					MaxTransportRetries: ptrInt(0),
					MaxRunRetries:       &maxRunRetries,
				},
			})
			if err != nil {
				_ = st.Close()
				t.Fatalf("session.Open 失败: %v", err)
			}

			var events1 []session.Event
			unsub1 := s.Subscribe(func(_ context.Context, ev session.Event) {
				logSessionEvent(t, ev)
				events1 = append(events1, ev)
			})

			disp, err := s.Prompt(ctx, session.Input{Text: "请记住我的名字叫小明，只回复：好的"})
			if err != nil {
				t.Fatalf("第一轮 Prompt 失败: %v", err)
			}
			if disp != session.DispositionStarted {
				t.Fatalf("期望 Disposition=%q, 实际=%q", session.DispositionStarted, disp)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				t.Fatalf("第一轮 WaitForIdle 失败: %v", err)
			}
			unsub1()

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
			s2, err := session.Open(ctx, session.Options{
				Models:              models,
				Model:               tc.model,
				Store:               reopenedStore,
				SystemPromptBuilder: session.StaticSystemPrompt("你是一个简洁的助手，严格按用户要求回答。"),
				Retry: &session.RetryPolicy{
					MaxTransportRetries: ptrInt(0),
					MaxRunRetries:       &maxRunRetries,
				},
			})
			if err != nil {
				_ = reopenedStore.Close()
				t.Fatalf("恢复 session.Open 失败: %v", err)
			}
			defer func() { _ = s2.Close(context.Background()) }()

			if s2.State().LeafID != savedLeaf {
				t.Fatalf("恢复后 LeafID 不一致: got=%s want=%s", s2.State().LeafID, savedLeaf)
			}

			var finalReply string
			unsub2 := s2.Subscribe(func(_ context.Context, ev session.Event) {
				logSessionEvent(t, ev)
				if end, ok := ev.(session.MessageEnd); ok {
					if sm, ok := end.Message.(interface{ AgentRole() string }); ok && sm.AgentRole() == string(ai.RoleAssistant) {
						if text := assistantTextFromAgentMsg(end.Message); text != "" {
							finalReply = text
						}
					}
				}
			})
			defer unsub2()

			if _, err := s2.Prompt(ctx, session.Input{Text: "我叫什么名字？只回答名字本身。"}); err != nil {
				t.Fatalf("第二轮 Prompt 失败: %v", err)
			}
			if err := s2.WaitForIdle(ctx); err != nil {
				t.Fatalf("第二轮 WaitForIdle 失败: %v", err)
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

			models := ai.NewModels(ai.ModelsOptions{
				Providers: []ai.Provider{tc.provider},
			})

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
			maxRunRetries := 0

			s, err := session.Open(ctx, session.Options{
				Models:              models,
				Model:               tc.model,
				Store:               st,
				Tools:               []session.Tool{weatherTool},
				Approver:            approver,
				SystemPromptBuilder: session.StaticSystemPrompt("需要查询天气时必须调用 get_weather 工具，拿到结果后用一句话总结。"),
				Retry: &session.RetryPolicy{
					MaxTransportRetries: ptrInt(0),
					MaxRunRetries:       &maxRunRetries,
				},
			})
			if err != nil {
				_ = st.Close()
				t.Fatalf("session.Open 失败: %v", err)
			}
			defer func() { _ = s.Close(context.Background()) }()

			var (
				events     []session.Event
				finalReply string
			)
			unsub := s.Subscribe(func(_ context.Context, ev session.Event) {
				logSessionEvent(t, ev)
				events = append(events, ev)
				if end, ok := ev.(session.MessageEnd); ok {
					if text := assistantTextFromAgentMsg(end.Message); text != "" {
						finalReply = text
					}
				}
			})
			defer unsub()

			if _, err := s.Prompt(ctx, session.Input{Text: "帮我查一下北京今天的天气"}); err != nil {
				t.Fatalf("Prompt 失败: %v", err)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				t.Fatalf("WaitForIdle 失败: %v", err)
			}

			if approver.calls == 0 {
				t.Fatalf("期望 Approver 至少被调用一次")
			}
			if weatherTool.execCount.Load() == 0 {
				t.Fatalf("期望 get_weather 工具至少执行一次")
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
				approver.calls, weatherTool.execCount.Load(), len(entries.Items), finalReply)
		})
	}
}

// TestSessionIntegration_ApproverDeny 验证 Session 层 Approver 拒绝工具调用后，阻止执行并由模型收尾。
func TestSessionIntegration_ApproverDeny(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			models := ai.NewModels(ai.ModelsOptions{
				Providers: []ai.Provider{tc.provider},
			})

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
			maxRunRetries := 0

			s, err := session.Open(ctx, session.Options{
				Models:              models,
				Model:               tc.model,
				Store:               st,
				Tools:               []session.Tool{weatherTool},
				Approver:            approver,
				SystemPromptBuilder: session.StaticSystemPrompt("需要查询天气时必须调用 get_weather 工具；若工具被拒绝或失败，请直接告知用户。"),
				Retry: &session.RetryPolicy{
					MaxTransportRetries: ptrInt(0),
					MaxRunRetries:       &maxRunRetries,
				},
			})
			if err != nil {
				_ = st.Close()
				t.Fatalf("session.Open 失败: %v", err)
			}
			defer func() { _ = s.Close(context.Background()) }()

			var (
				sawToolErr bool
				finalReply string
			)
			unsub := s.Subscribe(func(_ context.Context, ev session.Event) {
				logSessionEvent(t, ev)
				if end, ok := ev.(session.ToolExecutionEnd); ok && end.Result.IsError {
					sawToolErr = true
				}
				if end, ok := ev.(session.MessageEnd); ok {
					if text := assistantTextFromAgentMsg(end.Message); text != "" {
						finalReply = text
					}
				}
			})
			defer unsub()

			if _, err := s.Prompt(ctx, session.Input{Text: "帮我查一下上海今天的天气"}); err != nil {
				t.Fatalf("Prompt 失败: %v", err)
			}
			if err := s.WaitForIdle(ctx); err != nil {
				t.Fatalf("WaitForIdle 失败: %v", err)
			}

			if approver.calls == 0 {
				t.Fatalf("期望 Approver 被触发")
			}
			if weatherTool.execCount.Load() != 0 {
				t.Fatalf("审批拒绝后不应执行工具，实际执行次数=%d", weatherTool.execCount.Load())
			}
			if !sawToolErr {
				t.Fatalf("未观察到带 IsError=true 的 ToolExecutionEnd 事件")
			}
			t.Logf("审批拒绝次数=%d, 最终回复=%q", approver.calls, finalReply)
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
