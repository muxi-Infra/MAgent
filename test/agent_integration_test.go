//go:build integration

package arch_test

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// TestAgentIntegration_BasicRun 验证 Agent 层接入真实模型流完成单轮对话与完整生命周期事件。
func TestAgentIntegration_BasicRun(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			models := ai.NewModels(ai.ModelsOptions{
				Providers: []ai.Provider{tc.provider},
			})

			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()

			var events []agent.AgentEvent
			res, err := agent.Run(ctx, agent.RunRequest{
				System: ai.SystemState{Text: "你是一个简洁的助手，只回答问题本身。"},
				Model:  tc.model,
				Messages: []agent.AgentMessage{
					agent.WrapMessage(&ai.UserMessage{
						Content: []ai.Content{ai.TextContent{Text: "只回复：pong"}},
					}),
				},
				ConvertToLlm: defaultConvertToLlm,
				StreamFn:     models.StreamSimple,
				StreamDefaults: agent.StreamDefaults{
					Generation: ai.GenerationOptions{MaxTokens: 64},
					Transport:  ai.TransportOptions{MaxTransportRetries: ptrInt(0)},
				},
				OnEvent: func(_ context.Context, ev agent.AgentEvent) error {
					logAgentEvent(t, ev)
					events = append(events, ev)
					return nil
				},
			})
			if err != nil {
				t.Fatalf("agent.Run 失败: %v", err)
			}
			if res.Aborted {
				t.Fatalf("期望 Aborted=false")
			}
			if res.FinalAssistant == nil {
				t.Fatalf("FinalAssistant 不应为 nil")
			}
			if res.FinalAssistant.StopReason != ai.StopReasonStop {
				t.Fatalf("期望 StopReason=%q, 实际=%q", ai.StopReasonStop, res.FinalAssistant.StopReason)
			}
			if len(res.AddedMessages) == 0 {
				t.Fatalf("AddedMessages 不应为空")
			}

			// 验证核心生命周期事件的先后顺序与完整性。
			assertEventSequence(t, events, []agent.AgentEventType{
				agent.EventAgentStart,
				agent.EventTurnStart,
				agent.EventMessageStart,
				agent.EventMessageEnd,
				agent.EventTurnEnd,
				agent.EventAgentEnd,
			})

			t.Logf("回复文本=%q, 新增消息数=%d, 事件数=%d",
				extractText(res.FinalAssistant), len(res.AddedMessages), len(events))
		})
	}
}

// TestAgentIntegration_ToolRoundTrip 验证真实模型触发工具调用、流式进度推送、结果回传与多轮收尾闭环。
func TestAgentIntegration_ToolRoundTrip(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			models := ai.NewModels(ai.ModelsOptions{
				Providers: []ai.Provider{tc.provider},
			})

			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()

			weatherTool := &integrationWeatherTool{}
			var (
				beforeCalls int
				afterCalls  int
				events      []agent.AgentEvent
			)

			res, err := agent.Run(ctx, agent.RunRequest{
				System: ai.SystemState{
					Text: "需要查询天气时必须调用 get_weather 工具，拿到结果后再用一句话总结天气。",
				},
				Model: tc.model,
				Tools: []agent.Tool{weatherTool},
				Messages: []agent.AgentMessage{
					agent.WrapMessage(&ai.UserMessage{
						Content: []ai.Content{ai.TextContent{Text: "帮我查一下北京今天的天气"}},
					}),
				},
				ConvertToLlm: defaultConvertToLlm,
				StreamFn:     models.StreamSimple,
				StreamDefaults: agent.StreamDefaults{
					Generation: ai.GenerationOptions{MaxTokens: 256},
					Transport:  ai.TransportOptions{MaxTransportRetries: ptrInt(0)},
				},
				BeforeToolCall: func(_ context.Context, call agent.ToolCall) (agent.ToolCallDecision, error) {
					beforeCalls++
					t.Logf("[trace] hook before_tool_call id=%s name=%s args=%s -> allow", call.ID, call.Name, call.Arguments)
					return agent.ToolCallDecision{}, nil
				},
				AfterToolCall: func(_ context.Context, call agent.ToolCall, result agent.ToolResult) (agent.ToolResult, error) {
					afterCalls++
					t.Logf("[trace] hook after_tool_call id=%s name=%s isError=%v", call.ID, call.Name, result.IsError)
					return result, nil
				},
				OnEvent: func(_ context.Context, ev agent.AgentEvent) error {
					logAgentEvent(t, ev)
					events = append(events, ev)
					return nil
				},
			})
			if err != nil {
				t.Fatalf("agent.Run 失败: %v", err)
			}
			if weatherTool.execCount.Load() == 0 {
				t.Fatalf("期望 get_weather 工具被调用至少一次")
			}
			if beforeCalls == 0 || afterCalls == 0 {
				t.Fatalf("期望钩子均被触发: before=%d after=%d", beforeCalls, afterCalls)
			}
			if res.FinalAssistant == nil || res.FinalAssistant.StopReason != ai.StopReasonStop {
				t.Fatalf("期望最终正常结束, final=%+v", res.FinalAssistant)
			}

			// 验证工具执行事件与多轮 TurnStart/TurnEnd 均有发出。
			assertEventSequence(t, events, []agent.AgentEventType{
				agent.EventAgentStart,
				agent.EventTurnStart,
				agent.EventToolExecutionStart,
				agent.EventToolExecutionUpdate,
				agent.EventToolExecutionEnd,
				agent.EventTurnEnd,
				agent.EventTurnStart,
				agent.EventTurnEnd,
				agent.EventAgentEnd,
			})

			t.Logf("工具调用次数=%d, 最终回复=%q, 新增消息数=%d",
				weatherTool.execCount.Load(), extractText(res.FinalAssistant), len(res.AddedMessages))
		})
	}
}

// TestAgentIntegration_BeforeToolCallBlock 验证 BeforeToolCall 拦截工具执行后，模型能收到错误原因并继续收尾。
func TestAgentIntegration_BeforeToolCallBlock(t *testing.T) {
	for _, tc := range integrationCases(t) {
		t.Run(tc.name, func(t *testing.T) {
			requireAnyEnv(t, tc.envKeys...)

			models := ai.NewModels(ai.ModelsOptions{
				Providers: []ai.Provider{tc.provider},
			})

			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()

			weatherTool := &integrationWeatherTool{}
			var blocked bool
			var sawBlockedResult bool
			var sawToolExecEvent bool

			res, err := agent.Run(ctx, agent.RunRequest{
				System: ai.SystemState{
					Text: "需要查询天气时必须调用 get_weather 工具；若工具返回失败或被拒绝，请直接告知用户无法查询。",
				},
				Model: tc.model,
				Tools: []agent.Tool{weatherTool},
				Messages: []agent.AgentMessage{
					agent.WrapMessage(&ai.UserMessage{
						Content: []ai.Content{ai.TextContent{Text: "帮我查一下上海今天的天气"}},
					}),
				},
				ConvertToLlm: defaultConvertToLlm,
				StreamFn:     models.StreamSimple,
				StreamDefaults: agent.StreamDefaults{
					Generation: ai.GenerationOptions{MaxTokens: 256},
					Transport:  ai.TransportOptions{MaxTransportRetries: ptrInt(0)},
				},
				BeforeToolCall: func(_ context.Context, call agent.ToolCall) (agent.ToolCallDecision, error) {
					blocked = true
					t.Logf("[trace] hook before_tool_call id=%s name=%s args=%s -> block", call.ID, call.Name, call.Arguments)
					return agent.ToolCallDecision{
						Block:  true,
						Reason: "当前测试环境禁止访问外部天气服务",
					}, nil
				},
				OnEvent: func(_ context.Context, ev agent.AgentEvent) error {
					logAgentEvent(t, ev)
					switch e := ev.(type) {
					case agent.ToolExecutionStart, agent.ToolExecutionEnd:
						sawToolExecEvent = true
					case agent.MessageEnd:
						if sm, ok := e.Message.(agent.StandardMessage); ok && sm.Message != nil {
							if tm, ok := sm.Message.(*ai.ToolResultMessage); ok && tm.IsError &&
								strings.Contains(extractContentsText(tm.Content), "当前测试环境禁止访问外部天气服务") {
								sawBlockedResult = true
							}
						}
					}
					return nil
				},
			})
			if err != nil {
				t.Fatalf("agent.Run 失败: %v", err)
			}
			if !blocked {
				t.Fatalf("期望 BeforeToolCall 被触发并拦截工具")
			}
			if weatherTool.execCount.Load() != 0 {
				t.Fatalf("工具被拦截后不应执行 Execute，实际执行次数=%d", weatherTool.execCount.Load())
			}
			if sawToolExecEvent {
				t.Fatalf("BeforeToolCall 拦截后不应触发 ToolExecutionStart/ToolExecutionEnd 事件")
			}
			if !sawBlockedResult {
				t.Fatalf("未观察到包含拦截原因且 IsError=true 的 toolResult MessageEnd 事件")
			}
			if res.FinalAssistant == nil || res.FinalAssistant.StopReason != ai.StopReasonStop {
				t.Fatalf("期望模型根据拦截原因正常收尾, final=%+v", res.FinalAssistant)
			}

			t.Logf("拦截后最终回复=%q", extractText(res.FinalAssistant))
		})
	}
}

// defaultConvertToLlm 将 StandardMessage 过滤还原为模型层消息切片。
func defaultConvertToLlm(msgs []agent.AgentMessage) []ai.Message {
	out := make([]ai.Message, 0, len(msgs))
	for _, m := range msgs {
		if sm, ok := m.(agent.StandardMessage); ok && sm.Message != nil {
			out = append(out, sm.Message)
		}
	}
	return out
}

// assertEventSequence 按顺序检查目标事件类型是否依次出现在事件流中（允许中间夹杂其他事件，如 MessageUpdate）。
func assertEventSequence(t *testing.T, events []agent.AgentEvent, want []agent.AgentEventType) {
	t.Helper()
	idx := 0
	for _, ev := range events {
		if idx < len(want) && ev.Type() == want[idx] {
			idx++
		}
	}
	if idx != len(want) {
		got := make([]agent.AgentEventType, 0, len(events))
		for _, ev := range events {
			got = append(got, ev.Type())
		}
		t.Fatalf("事件序列不匹配: 期望依次包含 %v, 实际=%v", want, got)
	}
}

type integrationWeatherTool struct {
	execCount atomic.Int32
}

func (t *integrationWeatherTool) Declaration() ai.Tool {
	return ai.Tool{
		Name:        "get_weather",
		Description: "查询指定城市的天气信息",
		Parameters:  json.RawMessage(`{"type":"object","properties":{"city":{"type":"string","description":"城市名称"}},"required":["city"]}`),
	}
}

func (t *integrationWeatherTool) Execute(_ context.Context, call agent.ToolCall, onUpdate func(agent.PartialResult)) (agent.ToolResult, error) {
	t.execCount.Add(1)
	var args struct {
		City string `json:"city"`
	}
	if err := json.Unmarshal(call.Arguments, &args); err != nil {
		return agent.ToolResult{
			Content: []ai.Content{ai.TextContent{Text: fmt.Sprintf("参数解析失败: %v", err)}},
			IsError: true,
		}, nil
	}

	onUpdate(agent.PartialResult{
		Content: []ai.Content{ai.TextContent{Text: "正在查询天气..."}},
	})

	city := strings.TrimSpace(args.City)
	if city == "" {
		city = "未知城市"
	}
	return agent.ToolResult{
		Content: []ai.Content{ai.TextContent{Text: fmt.Sprintf("%s今天晴，气温 22°C，微风。", city)}},
	}, nil
}

// logAgentEvent 以统一格式输出单次 Run 的完整生命周期 Trace，便于观察每轮流转与工具调用细节。
func logAgentEvent(t *testing.T, ev agent.AgentEvent) {
	t.Helper()
	switch e := ev.(type) {
	case agent.AgentStart:
		t.Log("[trace] agent_start")
	case agent.TurnStart:
		t.Logf("[trace] turn_start turn=%d", e.TurnIndex)
	case agent.MessageStart:
		role := ""
		if e.Message != nil {
			role = e.Message.AgentRole()
		}
		t.Logf("[trace] message_start role=%s", role)
	case agent.MessageUpdate:
		if e.Partial != nil {
			t.Logf("[trace] message_update text=%q toolCalls=%v", extractText(e.Partial), summarizeToolCalls(e.Partial))
		}
	case agent.MessageEnd:
		t.Logf("[trace] message_end %s", summarizeAgentMessage(e.Message))
	case agent.ToolExecutionStart:
		t.Logf("[trace] tool_execution_start id=%s name=%s args=%s", e.ToolCallID, e.ToolName, e.Arguments)
	case agent.ToolExecutionUpdate:
		t.Logf("[trace] tool_execution_update id=%s partial=%q", e.ToolCallID, extractContentsText(e.Partial.Content))
	case agent.ToolExecutionEnd:
		t.Logf("[trace] tool_execution_end id=%s name=%s isError=%v result=%q",
			e.ToolCallID, e.ToolName, e.Result.IsError, extractContentsText(e.Result.Content))
	case agent.TurnEnd:
		stopReason := ai.StopReason("")
		if e.Message != nil {
			stopReason = e.Message.StopReason
		}
		t.Logf("[trace] turn_end turn=%d stopReason=%q toolResults=%d", e.TurnIndex, stopReason, len(e.ToolResults))
	case agent.AgentEnd:
		t.Logf("[trace] agent_end addedMessages=%d", len(e.Messages))
	}
}

func summarizeAgentMessage(msg agent.AgentMessage) string {
	sm, ok := msg.(agent.StandardMessage)
	if !ok || sm.Message == nil {
		if msg == nil {
			return "msg=<nil>"
		}
		return fmt.Sprintf("role=%s", msg.AgentRole())
	}
	switch m := sm.Message.(type) {
	case *ai.AssistantMessage:
		return fmt.Sprintf("role=assistant stopReason=%q text=%q toolCalls=%v usage=%+v",
			m.StopReason, extractText(m), summarizeToolCalls(m), m.Usage)
	case *ai.ToolResultMessage:
		return fmt.Sprintf("role=toolResult id=%s name=%s isError=%v text=%q",
			m.ToolCallID, m.ToolName, m.IsError, extractContentsText(m.Content))
	case *ai.UserMessage:
		return fmt.Sprintf("role=user text=%q", extractContentsText(m.Content))
	default:
		return fmt.Sprintf("role=%s", sm.AgentRole())
	}
}

func summarizeToolCalls(msg *ai.AssistantMessage) []string {
	if msg == nil {
		return nil
	}
	var out []string
	for _, c := range msg.Content {
		if tc, ok := c.(ai.ToolCall); ok {
			out = append(out, fmt.Sprintf("%s(%s)", tc.Name, tc.Arguments))
		}
	}
	return out
}

func extractContentsText(contents []ai.Content) string {
	var sb strings.Builder
	for _, c := range contents {
		if tc, ok := c.(ai.TextContent); ok {
			sb.WriteString(tc.Text)
		}
	}
	return sb.String()
}
