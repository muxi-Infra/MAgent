package session

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

func runPrompt(t *testing.T, s *Session, text string) error {
	t.Helper()
	if _, err := s.Prompt(t.Context(), Input{Text: text}); err != nil {
		t.Fatal(err)
	}
	return s.WaitForIdle(t.Context())
}

func modelFailure(ctx context.Context, req agent.RunRequest, overflow bool) (agent.RunResult, error) {
	cause := &ai.ModelsError{Message: "try again", Retryable: !overflow}
	msg := &ai.AssistantMessage{StopReason: ai.StopReasonError, ErrorMessage: cause.Message, Diagnostics: []ai.Diagnostic{{Overflow: overflow}}}
	if _, err := playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(msg)}, agent.AgentEnd{}); err != nil {
		return agent.RunResult{}, err
	}
	return agent.RunResult{FinalAssistant: msg}, &RunError{Kind: RunErrorModel, Cause: cause}
}

func TestRetryReplaysInputOnce(t *testing.T) {
	opts, _ := sessionOptions(t)
	builds, inputs := 0, 0
	opts.SystemPromptBuilder = promptBuilder(func(SystemPromptState) (SystemPrompt, error) {
		builds++
		return SystemPrompt{Text: "system"}, nil
	})
	opts.Extensions = []Extension{func(r Registrar) {
		r.OnInput(func(_ context.Context, _ ExtensionContext, ev InputEvent) (InputEvent, error) {
			inputs++
			ev.Text += "!"
			return ev, nil
		})
	}}
	s := openSession(t, opts)
	var events []EventType
	users := 0
	s.Subscribe(func(_ context.Context, event Event) {
		switch e := event.(type) {
		case MessageEnd:
			if e.Message.AgentRole() == "user" {
				users++
			}
		case RetryStart, RetryEnd, AgentSettled:
			events = append(events, event.Type())
		}
	})
	var limits []int
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		limits = append(limits, *req.StreamDefaults.Transport.MaxTransportRetries)
		if len(limits) == 1 {
			return modelFailure(ctx, req, false)
		}
		if len(limits) == 2 {
			visible := req.ConvertToLlm(req.Messages)
			if len(visible) != 1 || visible[0].(*ai.UserMessage).Content[0].(ai.TextContent).Text != "hello!" {
				t.Error("恢复轮输入异常", visible)
			}
			if s.State().LeafID != "" {
				t.Error("恢复前存在孤立输入")
			}
		}
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.AgentEnd{})
	}
	if err := runPrompt(t, s, "hello"); err != nil {
		t.Fatal(err)
	}
	if users != 1 || inputs != 1 || builds != 2 || s.State().ErrorMessage != "" || !slices.Equal(events, []EventType{EventRetryStart, EventRetryEnd, EventAgentSettled}) {
		t.Fatal(users, inputs, builds, events)
	}
	path, err := s.ActivePath(t.Context())
	if err != nil || len(path.Items) != 3 || path.Items[0].(*store.MessageEntry).Role != "user" {
		t.Fatal(path, err)
	}
	if err := runPrompt(t, s, "again"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(limits, []int{2, 0, 2}) {
		t.Fatal(limits)
	}
}

func TestRetryReplaysCustomMessage(t *testing.T) {
	opts, _ := sessionOptions(t)
	opts.MessageRoles = []MessageRole{noteRole()}
	s := openSession(t, opts)
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		if len(req.Messages) == 1 {
			_, err := playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: &note{}}, agent.AgentEnd{})
			if err != nil {
				return agent.RunResult{}, err
			}
			return agent.RunResult{}, &RunError{Kind: RunErrorModel, Cause: &ai.ModelsError{Retryable: true}}
		}
		if _, ok := req.Messages[1].(*note); !ok {
			t.Errorf("恢复轮丢失自定义消息，收到 %T", req.Messages[1])
		}
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.AgentEnd{})
	}
	if err := runPrompt(t, s, "first"); err != nil {
		t.Fatal(err)
	}
}

func TestRetryStops(t *testing.T) {
	for _, tc := range []struct {
		name          string
		budget, calls int
		cancel        bool
		kind          RunErrorKind
	}{
		{"disabled", 0, 1, false, RunErrorModel}, {"exhausted", 2, 3, false, RunErrorModel}, {"abort", 1, 1, true, RunErrorAborted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, _ := sessionOptions(t)
			opts.Retry = &RetryPolicy{MaxRunRetries: &tc.budget}
			s := openSession(t, opts)
			calls, starts, ends := 0, 0, 0
			var settled *RunError
			s.Subscribe(func(_ context.Context, event Event) {
				switch e := event.(type) {
				case RetryStart:
					starts++
					if e.Attempt != starts || e.Error == "" {
						t.Error(e)
					}
					if tc.cancel {
						s.extCtx.RequestAbort()
					}
				case RetryEnd:
					ends++
					if e.Attempt != ends || e.Error == "" {
						t.Error(e)
					}
				case AgentSettled:
					settled = e.Err
				}
			})
			s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
				calls++
				return modelFailure(ctx, req, false)
			}
			var failure *RunError
			if err := runPrompt(t, s, "hello"); !errors.As(err, &failure) || failure.Kind != tc.kind || settled == nil || settled.Kind != failure.Kind {
				t.Fatal(err, settled)
			}
			if calls != tc.calls || starts != tc.budget || ends != starts || s.history.UncommittedLen() != 0 || s.State().LeafID != "" {
				t.Fatal(calls, starts, ends, s.State())
			}
		})
	}
}

func TestLateQueueAfterRecovery(t *testing.T) {
	opts, _ := sessionOptions(t)
	s := openSession(t, opts)
	settled := 0
	s.Subscribe(func(_ context.Context, event Event) {
		switch event.Type() {
		case EventRetryEnd:
			if err := s.extCtx.SendFollowUp("later"); err != nil {
				t.Error(err)
			}
		case EventAgentSettled:
			settled++
		}
	})
	calls := 0
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		calls++
		if calls == 1 {
			return modelFailure(ctx, req, false)
		}
		if calls == 3 {
			msgs := req.ConvertToLlm(req.Messages)
			if len(msgs) != 3 || msgs[2].(*ai.UserMessage).Content[0].(ai.TextContent).Text != "later" || *req.StreamDefaults.Transport.MaxTransportRetries != 2 {
				t.Error("迟到的追问未单独处理", msgs)
			}
		}
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.AgentEnd{})
	}
	if err := runPrompt(t, s, "first"); err != nil {
		t.Fatal(err)
	}
	if calls != 3 || settled != 1 || len(s.queue.followUp) != 0 {
		t.Fatal(calls, settled)
	}
}

func TestOverflowRecovery(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(map[bool]string{true: "summary failure", false: "recover"}[fail], func(t *testing.T) {
			opts, _ := sessionOptions(t)
			cause := errors.New("summary unavailable")
			opts.Summarizer = summaryFunc(func(_ context.Context, in compaction.SummaryInput) (compaction.Summary, error) {
				if fail {
					return compaction.Summary{}, cause
				}
				if len(in.Messages) != 2 || in.CustomInstructions != "keep facts" {
					t.Error(in)
				}
				return compaction.Summary{Text: "earlier"}, nil
			})
			opts.Compaction = &CompactionPolicy{CustomInstructions: "keep facts"}
			s := openSession(t, opts)
			addTurn(t, s, "old", "answer")
			var events []EventType
			s.Subscribe(func(_ context.Context, event Event) {
				switch event.Type() {
				case EventCompactionStart, EventCompactionEnd, EventRetryStart, EventRetryEnd, EventAgentSettled:
					events = append(events, event.Type())
				}
			})
			calls := 0
			s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
				calls++
				if calls == 1 {
					return modelFailure(ctx, req, true)
				}
				visible := req.ConvertToLlm(req.Messages)
				if len(visible) != 2 || visible[0].(*ai.UserMessage).Content[0].(ai.TextContent).Text != "earlier" || visible[1].(*ai.UserMessage).Content[0].(ai.TextContent).Text != "new" || *req.StreamDefaults.Transport.MaxTransportRetries != 0 {
					t.Error("溢出恢复上下文错误", visible)
				}
				return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.AgentEnd{})
			}
			err := runPrompt(t, s, "new")
			want := []EventType{EventCompactionStart, EventCompactionEnd}
			if fail {
				var failure *RunError
				if !errors.As(err, &failure) || failure.Kind != RunErrorCompaction || !errors.Is(err, cause) || calls != 1 {
					t.Fatal(err, calls)
				}
			} else {
				if err != nil || calls != 2 {
					t.Fatal(err, calls)
				}
				want = append(want, EventRetryStart, EventRetryEnd)
			}
			if !slices.Equal(events, append(want, EventAgentSettled)) {
				t.Fatal(events)
			}
		})
	}
}

func TestCloseDuringOverflowCompaction(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	started := make(chan struct{})
	opts.Summarizer = summaryFunc(func(ctx context.Context, _ compaction.SummaryInput) (compaction.Summary, error) {
		close(started)
		<-ctx.Done()
		return compaction.Summary{}, ctx.Err()
	})
	s := openSession(t, opts)
	addTurn(t, s, "old", "ok")
	var events []EventType
	s.Subscribe(func(_ context.Context, event Event) {
		switch e := event.(type) {
		case CompactionEnd:
			if e.Error == "" {
				t.Error("压缩取消未报告")
			}
		case AgentSettled:
			if e.Err == nil || e.Err.Kind != RunErrorAborted {
				t.Error(e.Err)
			}
		case RetryStart:
		default:
			return
		}
		events = append(events, event.Type())
	})
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		return modelFailure(ctx, req, true)
	}
	if _, err := s.Prompt(ctx, Input{Text: "new"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(events, []EventType{EventCompactionEnd, EventAgentSettled}) {
		t.Fatal(events)
	}
}

func TestOverflowWithoutCompactableHistoryPreservesModelError(t *testing.T) {
	opts, _ := sessionOptions(t)
	s := openSession(t, opts)

	overflowCause := &ai.ModelsError{
		Code:      ai.ModelsErrorContextOverflow,
		Message:   "prompt is too long",
		Retryable: false,
	}
	calls := 0
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		calls++
		msg := &ai.AssistantMessage{
			StopReason:   ai.StopReasonError,
			ErrorMessage: overflowCause.Message,
			Diagnostics: []ai.Diagnostic{{
				Code:     string(ai.ModelsErrorContextOverflow),
				Message:  overflowCause.Message,
				Overflow: true,
			}},
		}
		if _, err := playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(msg)}, agent.AgentEnd{}); err != nil {
			return agent.RunResult{}, err
		}
		return agent.RunResult{FinalAssistant: msg}, &RunError{Kind: RunErrorModel, Cause: overflowCause}
	}

	err := runPrompt(t, s, "single huge prompt on fresh session")
	var failure *RunError
	if !errors.As(err, &failure) {
		t.Fatalf("expected *RunError, got %T (%v)", err, err)
	}
	if failure.Kind != RunErrorModel {
		t.Fatalf("failure.Kind = %q, want %q (err=%v)", failure.Kind, RunErrorModel, err)
	}
	var me *ai.ModelsError
	if !errors.As(err, &me) || me.Code != ai.ModelsErrorContextOverflow {
		t.Fatalf("expected original ModelsErrorContextOverflow, got %#v (%v)", me, err)
	}
	if calls != 1 {
		t.Fatalf("expected 1 model attempt when no history can be compacted, got %d", calls)
	}
}
