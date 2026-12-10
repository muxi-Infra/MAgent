package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestAgentPromptStreamingSnapshotAndState(t *testing.T) {
	var updates []*ai.AssistantMessage
	var isStreamingDuringAgentEnd bool
	var events []agent.AgentEventType

	ag := agent.New(agent.AgentConfig{
		Model: &ai.Model{BaseModel: ai.BaseModel{ID: "gpt-4o", Provider: "openai", API: ai.APIOpenAIResponses}},
		StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			s, sink := ai.NewAssistantMessageEventStream()
			go func() {
				defer sink.Close()
				sink.Send(ai.StreamStartEvent{})
				sink.Send(ai.TextStartEvent{Index: 0})
				sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "你"})
				sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "好"})
				sink.Send(ai.TextEndEvent{Index: 0, Content: "你好"})
				sink.Done(&ai.AssistantMessage{
					API:        model.API,
					Provider:   model.Provider,
					Model:      model.ID,
					StopReason: ai.StopReasonStop,
					Content:    []ai.Content{ai.TextContent{Text: "你好"}},
				})
			}()
			return s
		},
	})

	ag.Subscribe(func(ctx context.Context, ev agent.AgentEvent) error {
		events = append(events, ev.Type())
		switch e := ev.(type) {
		case agent.MessageUpdate:
			updates = append(updates, e.Partial)
		case agent.AgentEnd:
			isStreamingDuringAgentEnd = ag.State().IsStreaming
		}
		return nil
	})

	if err := ag.Prompt(agent.UserText("hi")); err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if err := ag.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("WaitForIdle failed: %v", err)
	}

	if !isStreamingDuringAgentEnd {
		t.Fatalf("在 AgentEnd 监听器执行期间 IsStreaming 应仍为 true")
	}
	if ag.State().IsStreaming {
		t.Fatalf("WaitForIdle 返回后 IsStreaming 应为 false")
	}
	if len(ag.State().Messages) != 2 {
		t.Fatalf("期望状态转录保留 2 条消息，实际 %d", len(ag.State().Messages))
	}
	if len(updates) < 3 {
		t.Fatalf("期望收到多次 MessageUpdate 快照，实际 %d", len(updates))
	}
	// 验证倒数第二次（第二次 TextDelta）拼出了完整快照 "你好"
	foundAccumulated := false
	for _, u := range updates {
		if len(u.Content) > 0 {
			if tc, ok := u.Content[0].(ai.TextContent); ok && tc.Text == "你好" {
				foundAccumulated = true
			}
		}
	}
	if !foundAccumulated {
		t.Fatalf("MessageUpdate 应拼接增量并输出完整快照 '你好'")
	}
	if len(events) == 0 || events[0] != agent.EventAgentStart || events[len(events)-1] != agent.EventAgentEnd {
		t.Fatalf("事件首尾应为 agent_start / agent_end，实际 %v", events)
	}
}

func TestAgentPromptInputValidationAndBusy(t *testing.T) {
	block := make(chan struct{})
	ag := agent.New(agent.AgentConfig{
		Model: &ai.Model{BaseModel: ai.BaseModel{ID: "m"}},
		StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			s, sink := ai.NewAssistantMessageEventStream()
			go func() {
				defer sink.Close()
				<-block
				sink.Done(&ai.AssistantMessage{StopReason: ai.StopReasonStop})
			}()
			return s
		},
	})

	if err := ag.Prompt(nil); !errors.Is(err, agent.ErrInvalidInput) {
		t.Fatalf("nil 输入期望 ErrInvalidInput，实际 %v", err)
	}
	if err := ag.Prompt(agent.Messages(nil)); !errors.Is(err, agent.ErrInvalidInput) {
		t.Fatalf("空 Messages 期望 ErrInvalidInput，实际 %v", err)
	}
	if err := ag.Prompt(agent.UserContents(ai.ToolCall{ID: "bad"})); !errors.Is(err, agent.ErrInvalidInput) {
		t.Fatalf("非法 UserContents 期望 ErrInvalidInput，实际 %v", err)
	}

	if err := ag.Prompt(agent.UserText("first")); err != nil {
		t.Fatalf("首次 Prompt 失败: %v", err)
	}
	if err := ag.Prompt(agent.UserText("second")); !errors.Is(err, agent.ErrBusy) {
		t.Fatalf("并发 Prompt 期望 ErrBusy，实际 %v", err)
	}
	close(block)
	if err := ag.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("WaitForIdle failed: %v", err)
	}
}

func TestAgentStopReasonLengthDiscardsFromNextTurn(t *testing.T) {
	var round int
	var secondRoundCount int

	ag := agent.New(agent.AgentConfig{
		Model: &ai.Model{BaseModel: ai.BaseModel{ID: "m"}},
		FinishTurn: func(ctx context.Context, turn agent.TurnSnapshot) (agent.TurnDecision, error) {
			if turn.TurnIndex == 0 {
				return agent.TurnDecision{Action: agent.TurnActionContinue}, nil
			}
			return agent.TurnDecision{Action: agent.TurnActionEnd}, nil
		},
		StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			s, sink := ai.NewAssistantMessageEventStream()
			go func() {
				defer sink.Close()
				round++
				if round == 1 {
					sink.Done(&ai.AssistantMessage{
						StopReason: ai.StopReasonLength,
						Content: []ai.Content{
							ai.ToolCall{ID: "tc1", Name: "missing", Arguments: json.RawMessage(`{}`)},
						},
					})
					return
				}
				secondRoundCount = len(reqCtx.Messages)
				sink.Done(&ai.AssistantMessage{StopReason: ai.StopReasonStop, Content: []ai.Content{ai.TextContent{Text: "ok"}}})
			}()
			return s
		},
	})

	if err := ag.Prompt(agent.UserText("hi")); err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if err := ag.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("WaitForIdle failed: %v", err)
	}
	if secondRoundCount != 1 {
		t.Fatalf("StopReasonLength 对应的 assistant 与错误结果不应进入下一轮上下文，期望 1 条用户消息，实际 %d", secondRoundCount)
	}
}

func TestAgentHooksErrorClassificationAndAbort(t *testing.T) {
	t.Run("TransformError", func(t *testing.T) {
		wantErr := errors.New("transform boom")
		ag := agent.New(agent.AgentConfig{
			Model: &ai.Model{BaseModel: ai.BaseModel{ID: "m"}},
			TransformContext: func(ctx context.Context, messages []agent.AgentMessage) ([]agent.AgentMessage, error) {
				return nil, wantErr
			},
			StreamFn: func(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
				t.Fatal("不应调用 StreamFn")
				return nil
			},
		})
		_ = ag.Prompt(agent.UserText("hi"))
		err := ag.WaitForIdle(context.Background())
		var runErr *agent.RunError
		if !errors.As(err, &runErr) || runErr.Kind != agent.RunErrorTransform {
			t.Fatalf("期望 RunErrorTransform，实际 %v", err)
		}
	})

	t.Run("Abort", func(t *testing.T) {
		ag := agent.New(agent.AgentConfig{
			Model: &ai.Model{BaseModel: ai.BaseModel{ID: "m"}},
			StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
				s, sink := ai.NewAssistantMessageEventStream()
				go func() {
					defer sink.Close()
					<-opts.Ctx.Done()
					sink.Fail(nil, opts.Ctx.Err())
				}()
				return s
			},
		})
		_ = ag.Prompt(agent.UserText("hi"))
		time.Sleep(10 * time.Millisecond)
		ag.Abort()
		err := ag.WaitForIdle(context.Background())
		var runErr *agent.RunError
		if !errors.As(err, &runErr) || runErr.Kind != agent.RunErrorAborted {
			t.Fatalf("期望 RunErrorAborted，实际 %v", err)
		}
	})

	t.Run("UnimplementedPlaceholders", func(t *testing.T) {
		ag := agent.New(agent.AgentConfig{})
		for _, err := range []error{
			ag.Continue(),
			ag.Steer(nil),
			ag.FollowUp(nil),
			ag.Reset(),
			ag.SetModel(nil),
			ag.SetThinkingLevel(""),
			ag.SetTools(nil),
			ag.SetSystem(ai.SystemState{}),
			ag.ReplaceMessages(nil),
		} {
			if !errors.Is(err, agent.ErrNotImplemented) {
				t.Fatalf("占位方法应返回 ErrNotImplemented，实际 %v", err)
			}
		}
	})
}

func TestAgentPrepareNextTurnSyncsState(t *testing.T) {
	var round int
	nextModel := &ai.Model{BaseModel: ai.BaseModel{ID: "m2", Provider: "p2"}}
	nextThinking := ai.ThinkingHigh

	ag := agent.New(agent.AgentConfig{
		Model:         &ai.Model{BaseModel: ai.BaseModel{ID: "m1", Provider: "p1"}},
		ThinkingLevel: ai.ThinkingLow,
		FinishTurn: func(ctx context.Context, turn agent.TurnSnapshot) (agent.TurnDecision, error) {
			if turn.TurnIndex == 0 {
				return agent.TurnDecision{Action: agent.TurnActionContinue}, nil
			}
			return agent.TurnDecision{Action: agent.TurnActionEnd}, nil
		},
		PrepareNextTurn: func(ctx context.Context, turn agent.TurnSnapshot) (agent.NextTurnSnapshot, error) {
			return agent.NextTurnSnapshot{
				Model:         nextModel,
				ThinkingLevel: &nextThinking,
			}, nil
		},
		StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			s, sink := ai.NewAssistantMessageEventStream()
			go func() {
				defer sink.Close()
				round++
				if round == 2 && (model.ID != "m2" || opts.ThinkingLevel != ai.ThinkingHigh) {
					sink.Fail(nil, errors.New("next turn state not applied"))
					return
				}
				sink.Done(&ai.AssistantMessage{StopReason: ai.StopReasonStop, Content: []ai.Content{ai.TextContent{Text: "ok"}}})
			}()
			return s
		},
	})

	if err := ag.Prompt(agent.UserText("hi")); err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if err := ag.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("WaitForIdle failed: %v", err)
	}

	st := ag.State()
	if st.Model == nil || st.Model.ID != "m2" || st.ThinkingLevel != ai.ThinkingHigh {
		t.Fatalf("ag.State() 应同步更新为 m2 / high，实际 model=%+v thinking=%q", st.Model, st.ThinkingLevel)
	}
}

func TestAgentHardExitOnStopReasonErrorAndStreamError(t *testing.T) {
	t.Run("StreamErrorNoToolEvents", func(t *testing.T) {
		var sawToolEvent bool
		var finishTurnResults int

		ag := agent.New(agent.AgentConfig{
			Model: &ai.Model{BaseModel: ai.BaseModel{ID: "m"}},
			FinishTurn: func(ctx context.Context, turn agent.TurnSnapshot) (agent.TurnDecision, error) {
				finishTurnResults = len(turn.ToolResults)
				return agent.TurnDecision{Action: agent.TurnActionContinue}, nil
			},
			StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
				s, sink := ai.NewAssistantMessageEventStream()
				go func() {
					defer sink.Close()
					sink.Fail(&ai.AssistantMessage{
						StopReason: ai.StopReasonError,
						Content:    []ai.Content{ai.ToolCall{ID: "tc1", Name: "t", Arguments: json.RawMessage(`{}`)}},
					}, errors.New("network dropped"))
				}()
				return s
			},
		})
		ag.Subscribe(func(ctx context.Context, ev agent.AgentEvent) error {
			switch ev.(type) {
			case agent.ToolExecutionStart, agent.ToolExecutionEnd:
				sawToolEvent = true
			}
			return nil
		})

		_ = ag.Prompt(agent.UserText("hi"))
		err := ag.WaitForIdle(context.Background())
		var runErr *agent.RunError
		if !errors.As(err, &runErr) || runErr.Kind != agent.RunErrorModel {
			t.Fatalf("期望 RunErrorModel，实际 %v", err)
		}
		if sawToolEvent || finishTurnResults != 0 {
			t.Fatalf("streamErr 路径不应触发工具事件且 toolResults 为空，sawToolEvent=%v results=%d", sawToolEvent, finishTurnResults)
		}
	})

	t.Run("StopReasonErrorWithoutStreamErrHardExits", func(t *testing.T) {
		var calls int
		ag := agent.New(agent.AgentConfig{
			Model: &ai.Model{BaseModel: ai.BaseModel{ID: "m"}},
			FinishTurn: func(ctx context.Context, turn agent.TurnSnapshot) (agent.TurnDecision, error) {
				return agent.TurnDecision{Action: agent.TurnActionContinue}, nil
			},
			StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
				s, sink := ai.NewAssistantMessageEventStream()
				go func() {
					defer sink.Close()
					calls++
					sink.Done(&ai.AssistantMessage{StopReason: ai.StopReasonError, ErrorMessage: "bad gateway"})
				}()
				return s
			},
		})

		_ = ag.Prompt(agent.UserText("hi"))
		err := ag.WaitForIdle(context.Background())
		var runErr *agent.RunError
		if !errors.As(err, &runErr) || runErr.Kind != agent.RunErrorModel {
			t.Fatalf("期望 RunErrorModel，实际 %v", err)
		}
		if calls != 1 {
			t.Fatalf("StopReasonError 应硬退出，不应继续第 2 轮，实际 calls=%d", calls)
		}
	})
}

func TestAgentRunBatchWaitsForWorkersOnListenerError(t *testing.T) {
	workerDone := make(chan struct{})
	slowTool := &testTool{
		name: "slow",
		exec: func(ctx context.Context, call agent.ToolCall, onUpdate func(agent.PartialResult)) (agent.ToolResult, error) {
			defer close(workerDone)
			onUpdate(agent.PartialResult{Content: []ai.Content{ai.TextContent{Text: "tick"}}})
			<-ctx.Done()
			time.Sleep(25 * time.Millisecond)
			return agent.ToolResult{}, ctx.Err()
		},
	}

	ag := agent.New(agent.AgentConfig{
		Model: &ai.Model{BaseModel: ai.BaseModel{ID: "m"}},
		Tools: []agent.Tool{slowTool},
		StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			s, sink := ai.NewAssistantMessageEventStream()
			go func() {
				defer sink.Close()
				sink.Done(&ai.AssistantMessage{
					StopReason: ai.StopReasonToolUse,
					Content:    []ai.Content{ai.ToolCall{ID: "tc1", Name: "slow", Arguments: json.RawMessage(`{}`)}},
				})
			}()
			return s
		},
	})

	ag.Subscribe(func(ctx context.Context, ev agent.AgentEvent) error {
		if _, ok := ev.(agent.ToolExecutionUpdate); ok {
			return errors.New("listener abort")
		}
		return nil
	})

	_ = ag.Prompt(agent.UserText("hi"))
	err := ag.WaitForIdle(context.Background())
	var runErr *agent.RunError
	if !errors.As(err, &runErr) || runErr.Kind != agent.RunErrorListener {
		t.Fatalf("期望 RunErrorListener，实际 %v", err)
	}
	select {
	case <-workerDone:
	default:
		t.Fatalf("WaitForIdle 返回时后台工具 worker 必须已经完全退出")
	}
}

func TestToolResultDetailsMarshalFallback(t *testing.T) {
	var round int
	var gotDetails json.RawMessage

	tool := &testTool{
		name: "bad_details",
		exec: func(ctx context.Context, call agent.ToolCall, onUpdate func(agent.PartialResult)) (agent.ToolResult, error) {
			return agent.ToolResult{
				Content: []ai.Content{ai.TextContent{Text: "ok"}},
				Details: func() {}, // 不可 JSON 序列化
			}, nil
		},
	}

	ag := agent.New(agent.AgentConfig{
		Model: &ai.Model{BaseModel: ai.BaseModel{ID: "m"}},
		Tools: []agent.Tool{tool},
		StreamFn: func(model *ai.Model, reqCtx ai.RequestContext, opts ai.StreamOptions) *ai.AssistantMessageEventStream {
			s, sink := ai.NewAssistantMessageEventStream()
			go func() {
				defer sink.Close()
				round++
				if round == 1 {
					sink.Done(&ai.AssistantMessage{
						StopReason: ai.StopReasonToolUse,
						Content:    []ai.Content{ai.ToolCall{ID: "tc1", Name: "bad_details", Arguments: json.RawMessage(`{}`)}},
					})
					return
				}
				for _, m := range reqCtx.Messages {
					if tr, ok := m.(*ai.ToolResultMessage); ok {
						gotDetails = tr.Details
					}
				}
				sink.Done(&ai.AssistantMessage{StopReason: ai.StopReasonStop, Content: []ai.Content{ai.TextContent{Text: "done"}}})
			}()
			return s
		},
	})

	if err := ag.Prompt(agent.UserText("hi")); err != nil {
		t.Fatalf("Prompt failed: %v", err)
	}
	if err := ag.WaitForIdle(context.Background()); err != nil {
		t.Fatalf("WaitForIdle failed: %v", err)
	}
	var parsed map[string]string
	if err := json.Unmarshal(gotDetails, &parsed); err != nil || parsed["marshalError"] == "" {
		t.Fatalf("Details 序列化失败应降级编码为含 marshalError 的 JSON，实际为 %s", gotDetails)
	}
}
