package session

import (
	"context"
	"errors"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

func sessionOptions(t *testing.T) (Options, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "session.jsonl")
	st, err := jsonl.Create(t.Context(), path, store.SessionHeader{Version: 1, ID: "s1"})
	if err != nil {
		t.Fatal(err)
	}
	opts := testOptions()
	opts.Store = st
	return opts, path
}

func openSession(t *testing.T, opts Options) *Session {
	t.Helper()
	s, err := Open(t.Context(), opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Close(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return s
}

// 模拟 Agent 同步派发事件，监听失败沿用 Agent 的错误分类。
func playEvents(ctx context.Context, req agent.RunRequest, events ...agent.AgentEvent) (agent.RunResult, error) {
	for _, event := range events {
		if err := req.OnEvent(ctx, event); err != nil {
			return agent.RunResult{}, &RunError{Kind: RunErrorListener, Cause: err}
		}
	}
	return agent.RunResult{}, nil
}

func reply(text string) *ai.AssistantMessage {
	return &ai.AssistantMessage{StopReason: ai.StopReasonStop, Content: []ai.Content{ai.TextContent{Text: text}}}
}

type declaredTool struct{ Tool }

func (declaredTool) Declaration() ai.Tool { return ai.Tool{Name: "lookup"} }

func TestRunRequest(t *testing.T) {
	opts, _ := sessionOptions(t)
	opts.Tools = []Tool{declaredTool{}}
	opts.SystemPromptBuilder = TemplateSystemPrompt("{{.SessionID}}")
	var order []string
	opts.Extensions = []Extension{func(r Registrar) {
		r.OnInput(func(_ context.Context, _ ExtensionContext, ev InputEvent) (InputEvent, error) {
			order = append(order, "input")
			ev.Text += "!"
			return ev, nil
		})
		r.OnAgentStart(func(ctx context.Context, ec ExtensionContext, ev StartEvent) error {
			order = append(order, "start")
			path, err := ec.ActivePath(ctx)
			if !ev.Prompt || ec.IsIdle() || ec.SessionID() != "s1" || err != nil || len(path.Items) != 0 {
				t.Error("扩展启动状态异常", err)
			}
			return nil
		})
		r.OnSystemPrompt(func(_ context.Context, _ ExtensionContext, ev SystemPromptEvent) (SystemPromptEvent, error) {
			order = append(order, "system")
			ev.Text += ":rules"
			return ev, nil
		})
		r.OnContext(func(_ context.Context, ec ExtensionContext, ev ContextEvent) (ContextEvent, error) {
			if ec.GetSystemPrompt() != "s1:rules" {
				t.Error("系统提示词未锁定")
			}
			ev.Messages = append(ev.Messages, agent.WrapMessage(ai.NewUserText("extra")))
			return ev, nil
		})
		r.OnToolCall(func(context.Context, ExtensionContext, ToolCallEvent) (ToolCallDecision, error) {
			return ToolCallDecision{Block: true, Reason: "blocked"}, nil
		})
		r.OnToolResult(func(context.Context, ExtensionContext, ToolResultEvent) (ToolResultEvent, error) {
			return ToolResultEvent{Details: "replaced"}, nil
		})
	}}
	s := openSession(t, opts)
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		if req.Model.ID != "test" || req.ThinkingLevel != ai.ThinkingOff || len(req.Tools) != 1 || req.System.Tools[0].Name != "lookup" ||
			req.StreamFn == nil || req.StreamDefaults.SessionID != "s1" || *req.StreamDefaults.Transport.MaxTransportRetries != 2 {
			t.Error("请求配置不符")
		}
		msgs, err := req.TransformContext(ctx, req.Messages)
		got := req.ConvertToLlm(msgs)
		if err != nil || len(got) != 2 || got[0].(*ai.UserMessage).Content[0].(ai.TextContent).Text != "hello!" {
			t.Error("输入或上下文转换失败", err)
		}
		call := ToolCall{ID: "id", Name: "lookup"}
		if decision, err := req.BeforeToolCall(ctx, call); err != nil || !decision.Block {
			t.Error("工具未拦截", err)
		}
		result, err := req.AfterToolCall(ctx, call, ToolResult{IsError: true})
		if err != nil || result.IsError || result.Details != "replaced" {
			t.Error("工具结果未整体替换", err)
		}
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.AgentEnd{})
	}
	if d, err := s.Prompt(t.Context(), Input{Text: "hello"}); err != nil || d != DispositionStarted {
		t.Fatal(d, err)
	}
	if err := s.WaitForIdle(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(order, []string{"input", "start", "system"}) {
		t.Fatal(order)
	}
}

func TestEventDispatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := newSession(testOptions())
		if err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		s.Subscribe(func(_ context.Context, event Event) {
			if e, ok := event.(MessageUpdate); ok {
				e.Partial.Content[0] = ai.TextContent{Text: "modified"}
				panic("subscriber")
			}
		})
		start := time.Now()
		var got []string
		off := s.Subscribe(func(_ context.Context, event Event) {
			state := s.State()
			switch e := event.(type) {
			case MessageUpdate:
				text := e.Partial.Content[0].(ai.TextContent).Text
				if state.StreamingMessage.Content[0].(ai.TextContent).Text != text {
					t.Error("流式快照不一致")
				}
				if text == "abc" && time.Since(start) != time.Second/30 {
					t.Error("合并的快照未按 30Hz 发送")
				}
				got = append(got, text)
			case ToolExecutionStart:
				if !slices.Equal(state.PendingToolCalls, []string{"tool"}) {
					t.Error(state.PendingToolCalls)
				}
				got = append(got, "tool")
			case ToolExecutionEnd:
				if len(state.PendingToolCalls) != 0 {
					t.Error(state.PendingToolCalls)
				}
				got = append(got, "end")
			}
		})
		for _, text := range []string{"a", "ab", "abc"} {
			s.emit(ctx, MessageUpdate{Partial: reply(text)})
		}
		time.Sleep(34 * time.Millisecond)
		synctest.Wait()
		// 处于 30Hz 节流窗口内的多条 update 应合并，遇到非 update 事件时立即 flush 最后一条。
		beforeFlush := time.Now()
		s.emit(ctx, MessageUpdate{Partial: reply("abcd")})
		s.emit(ctx, MessageUpdate{Partial: reply("abcde")})
		s.emit(ctx, ToolExecutionStart{ToolCallID: "tool"})
		if time.Since(beforeFlush) != 0 {
			t.Fatal("非 update 事件未立即 flush pending update")
		}
		s.emit(ctx, ToolExecutionEnd{ToolCallID: "tool"})
		off()
		s.emit(ctx, ToolExecutionStart{ToolCallID: "other"})
		if !slices.Equal(got, []string{"a", "abc", "abcde", "tool", "end"}) {
			t.Fatal(got)
		}
	})
}

func TestRunFailure(t *testing.T) {
	for _, kind := range []RunErrorKind{RunErrorModel, RunErrorSystemPrompt} {
		t.Run(string(kind), func(t *testing.T) {
			opts, _ := sessionOptions(t)
			cause := errors.New("failed")
			if kind == RunErrorSystemPrompt {
				opts.SystemPromptBuilder = promptBuilder(func(SystemPromptState) (SystemPrompt, error) { return SystemPrompt{}, cause })
			}
			s := openSession(t, opts)
			s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
				if kind != RunErrorModel {
					t.Error("构建提示词失败后仍启动 Agent")
				}
				failed := &ai.AssistantMessage{StopReason: ai.StopReasonError, ErrorMessage: cause.Error()}
				if _, err := playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(failed)}); err != nil {
					t.Error(err)
				}
				return agent.RunResult{}, &RunError{Kind: RunErrorModel, Cause: cause}
			}
			if _, err := s.Prompt(t.Context(), Input{Text: "hello"}); err != nil {
				t.Fatal(err)
			}
			var runErr *RunError
			if err := s.WaitForIdle(t.Context()); !errors.As(err, &runErr) || runErr.Kind != kind || !errors.Is(err, cause) {
				t.Fatal(err)
			}
			if s.State().ErrorMessage == "" || s.history.UncommittedLen() != 0 {
				t.Fatal("失败结算状态异常")
			}
			if entries, err := opts.Store.Entries(t.Context(), ""); err != nil || len(entries) != 0 {
				t.Fatal(entries, err)
			}
		})
	}
}

func TestSlowSubscriberCoalescesUpdates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, err := newSession(testOptions())
		if err != nil {
			t.Fatal(err)
		}
		ctx := t.Context()
		release := make(chan struct{})
		var got []string
		s.Subscribe(func(_ context.Context, event Event) {
			if update, ok := event.(MessageUpdate); ok {
				text := update.Partial.Content[0].(ai.TextContent).Text
				got = append(got, text)
				if text == "slow" {
					<-release
				}
			}
		})
		s.emit(ctx, MessageUpdate{Partial: reply("first")})
		s.emit(ctx, MessageUpdate{Partial: reply("slow")})
		time.Sleep(35 * time.Millisecond)
		for range 10 {
			s.emit(ctx, MessageUpdate{Partial: reply("middle")})
			time.Sleep(10 * time.Millisecond)
		}
		s.emit(ctx, MessageUpdate{Partial: reply("last")})
		time.Sleep(35 * time.Millisecond)
		close(release)
		synctest.Wait()
		if !slices.Equal(got, []string{"first", "slow", "last"}) {
			t.Fatal(got)
		}
	})
}

func TestRunForwardsPrepareRequestAndStreamDefaultsCache(t *testing.T) {
	opts, _ := sessionOptions(t)
	opts.StreamDefaults.Cache.Retention = ai.CacheRetentionShort
	hookCalled := false
	opts.PrepareRequest = func(_ context.Context, req RequestSnapshot) (RequestSnapshot, error) {
		hookCalled = true
		req.Cache.Retention = ai.CacheRetentionLong
		return req, nil
	}
	s := openSession(t, opts)
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		if req.StreamDefaults.Cache.Retention != ai.CacheRetentionShort {
			t.Errorf("StreamDefaults.Cache.Retention = %q, want short", req.StreamDefaults.Cache.Retention)
		}
		if req.PrepareRequest == nil {
			t.Error("expected PrepareRequest to be forwarded to agent.RunRequest")
		} else {
			snap, err := req.PrepareRequest(ctx, RequestSnapshot{Model: req.Model, Cache: req.StreamDefaults.Cache})
			if err != nil || snap.Cache.Retention != ai.CacheRetentionLong {
				t.Errorf("PrepareRequest result = (%+v, %v), want long", snap, err)
			}
		}
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.AgentEnd{})
	}
	if _, err := s.Prompt(t.Context(), Input{Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	if err := s.WaitForIdle(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !hookCalled {
		t.Fatal("expected PrepareRequest hook to be invoked")
	}
}
