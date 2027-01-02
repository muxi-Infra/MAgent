package session

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

func TestSessionDefaultsAndStreamPropagation(t *testing.T) {
	opts, _ := sessionOptions(t)
	temp := 0.25
	opts.StreamDefaults = agent.StreamDefaults{
		APIKey: "default-key",
		Generation: ai.GenerationOptions{
			Temperature:    &temp,
			MaxTokens:      321,
			SamplingParams: map[string]json.RawMessage{"top_p": json.RawMessage(`0.9`)},
		},
	}
	opts.ProviderEnv = map[string]string{"OPENAI_API_KEY": "env-key"}
	opts.GetAPIKey = func(context.Context, ai.ProviderID) (string, error) { return "dynamic-key", nil }
	opts.MaxTurns = 3
	opts.MaxToolCalls = 7
	opts.MaxParallel = 2
	opts.ToolTimeout = 0
	opts.MaxRepeatedToolCalls = 0
	opts.ToolExecution = agent.ExecSequential
	opts.SteeringMode = agent.QueueAll
	opts.FollowUpMode = agent.QueueOneAtATime

	s := openSession(t, opts)
	var got agent.RunRequest
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		got = req
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.AgentEnd{})
	}
	if err := runPrompt(t, s, "hello"); err != nil {
		t.Fatal(err)
	}
	if got.StreamDefaults.APIKey != "default-key" || got.StreamDefaults.Generation.MaxTokens != 321 ||
		got.StreamDefaults.Generation.Temperature == nil || *got.StreamDefaults.Generation.Temperature != 0.25 ||
		string(got.StreamDefaults.Generation.SamplingParams["top_p"]) != `0.9` {
		t.Fatalf("StreamDefaults 未透传: %+v", got.StreamDefaults)
	}
	if got.GetAPIKey == nil {
		t.Fatal("GetAPIKey 未透传")
	}
	if got.StreamDefaults.Transport.Env["OPENAI_API_KEY"] != "env-key" {
		t.Fatalf("ProviderEnv 未透传: %+v", got.StreamDefaults.Transport.Env)
	}
	if got.MaxTurns != 3 || got.MaxToolCalls != 7 || got.MaxParallel != 2 ||
		got.MaxRepeatedToolCalls != 5 || got.ToolTimeout != 60*time.Second {
		t.Fatalf("限额默认/透传异常: %+v", got)
	}
	if got.ToolExecution != agent.ExecSequential || got.SteeringMode != agent.QueueAll || got.FollowUpMode != agent.QueueOneAtATime {
		t.Fatalf("执行模式未透传: %+v", got)
	}
}

func TestSessionNegativeLimitsDisable(t *testing.T) {
	opts, _ := sessionOptions(t)
	opts.ToolTimeout = -1
	opts.MaxRepeatedToolCalls = -1
	s := openSession(t, opts)
	var got agent.RunRequest
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		got = req
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.AgentEnd{})
	}
	if err := runPrompt(t, s, "hello"); err != nil {
		t.Fatal(err)
	}
	if got.ToolTimeout != 0 || got.MaxRepeatedToolCalls != 0 {
		t.Fatalf("负值应禁用护栏: timeout=%v repeat=%d", got.ToolTimeout, got.MaxRepeatedToolCalls)
	}
}

func TestAgentStartOncePerSettleAndQueueOnInput(t *testing.T) {
	opts, _ := sessionOptions(t)
	var inputCalls []string
	opts.Extensions = []Extension{func(r Registrar) {
		r.OnInput(func(_ context.Context, _ ExtensionContext, ev InputEvent) (InputEvent, error) {
			inputCalls = append(inputCalls, ev.Text)
			ev.Text += "!"
			return ev, nil
		})
	}}
	s := openSession(t, opts)
	var agentStarts, settled int
	s.Subscribe(func(_ context.Context, event Event) {
		switch event.Type() {
		case EventAgentStart:
			agentStarts++
		case EventAgentSettled:
			settled++
		}
	})
	call := 0
	var secondUserText string
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		call++
		if call == 1 {
			if _, err := s.FollowUp(ctx, Input{Text: "queued"}); err != nil {
				t.Errorf("FollowUp failed: %v", err)
			}
			return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("first"))}, agent.AgentEnd{})
		}
		msgs := req.ConvertToLlm(req.Messages)
		for _, m := range msgs {
			if u, ok := m.(*ai.UserMessage); ok {
				for _, c := range u.Content {
					if tc, ok := c.(ai.TextContent); ok {
						secondUserText = tc.Text
					}
				}
			}
		}
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("second"))}, agent.AgentEnd{})
	}
	if err := runPrompt(t, s, "hello"); err != nil {
		t.Fatal(err)
	}
	if call != 2 {
		t.Fatalf("期望 followUp 触发第二次 run，实际 %d", call)
	}
	if agentStarts != 1 || settled != 1 {
		t.Fatalf("AgentStart/Settled 应每 settle 一次，实际 start=%d settled=%d", agentStarts, settled)
	}
	if len(inputCalls) != 2 || inputCalls[0] != "hello" || inputCalls[1] != "queued" {
		t.Fatalf("队列输入应经过 OnInput: %v", inputCalls)
	}
	if secondUserText != "queued!" {
		t.Fatalf("队列输入未应用 OnInput 结果: %q", secondUserText)
	}
}

func TestModelSnapshotRestoresMissingModel(t *testing.T) {
	ctx := t.Context()
	opts, path := sessionOptions(t)
	s := openSession(t, opts)
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.AgentEnd{})
	}
	if err := runPrompt(t, s, "hello"); err != nil {
		t.Fatal(err)
	}
	next := &ai.Model{
		BaseModel:     ai.BaseModel{Provider: "other", ID: "snapshot-model", Headers: map[string]string{"x-test": "1"}},
		MaxTokens:     4096,
		ContextWindow: 128000,
	}
	if err := s.SetModel(ctx, next); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}

	st, err := jsonl.OpenWithOptions(ctx, path, jsonl.Options{RecoverTruncatedTail: true})
	if err != nil {
		t.Fatal(err)
	}
	reopened := opts
	reopened.Store = st
	reopened.Model = &ai.Model{BaseModel: ai.BaseModel{Provider: "initial", ID: "initial"}}
	s2, err := Open(ctx, reopened)
	if err != nil {
		t.Fatalf("应通过快照恢复模型: %v", err)
	}
	defer func() { _ = s2.Close(context.Background()) }()
	got := s2.State().Model
	if got == nil || got.ID != next.ID || got.Provider != next.Provider || got.MaxTokens != 4096 || got.Headers["x-test"] != "1" {
		t.Fatalf("快照恢复模型异常: %+v", got)
	}
}

func TestSessionRejectsRepeatLimitOne(t *testing.T) {
	opts, _ := sessionOptions(t)
	opts.MaxRepeatedToolCalls = 1
	if _, err := Open(t.Context(), opts); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("MaxRepeatedToolCalls=1 应返回 ErrInvalidOptions，实际 %v", err)
	}
}

func TestPollSkipsQueuedInputEmptiedByOnInput(t *testing.T) {
	opts, _ := sessionOptions(t)
	opts.Extensions = []Extension{func(r Registrar) {
		r.OnInput(func(_ context.Context, _ ExtensionContext, ev InputEvent) (InputEvent, error) {
			if ev.Text == "drop-me" {
				ev.Text = ""
			}
			return ev, nil
		})
	}}
	s := openSession(t, opts)
	var gotTexts []string
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		if _, err := s.Steer(ctx, Input{Text: "drop-me"}); err != nil {
			t.Errorf("Steer 1 failed: %v", err)
		}
		if _, err := s.Steer(ctx, Input{Text: "keep-me"}); err != nil {
			t.Errorf("Steer 2 failed: %v", err)
		}
		polled := req.PollSteering()
		for _, m := range polled {
			if u, ok := standardMessage(m).(*ai.UserMessage); ok {
				for _, c := range u.Content {
					if tc, ok := c.(ai.TextContent); ok {
						gotTexts = append(gotTexts, tc.Text)
					}
				}
			}
		}
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.AgentEnd{})
	}
	if err := runPrompt(t, s, "hello"); err != nil {
		t.Fatal(err)
	}
	if len(gotTexts) != 1 || gotTexts[0] != "keep-me" {
		t.Fatalf("期望跳过被清空的消息并交付 keep-me，实际 %v", gotTexts)
	}
}
