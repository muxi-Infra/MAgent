package agent

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestStreamTerminals(t *testing.T) {
	providerErr := errors.New("provider error")
	for _, tc := range []struct {
		name   string
		end    ai.AssistantMessageEvent
		kind   RunErrorKind
		reason ai.StopReason
		cause  error
		text   string
	}{
		{"error with partial", ai.StreamErrorEvent{Partial: assistant(ai.StopReasonPending, ai.TextContent{Text: "partial"}), Err: providerErr}, RunErrorModel, ai.StopReasonError, providerErr, "partial"},
		{"error without partial", ai.StreamErrorEvent{Err: providerErr}, RunErrorModel, ai.StopReasonError, providerErr, "snapshot"},
		{"no terminal", nil, RunErrorModel, ai.StopReasonError, ai.ErrIncompleteStream, "snapshot"},
		{"pending terminal", ai.StreamDoneEvent{Message: assistant(ai.StopReasonPending)}, RunErrorModel, ai.StopReasonError, ai.ErrIncompleteStream, "snapshot"},
		{"done error", ai.StreamDoneEvent{Message: assistant(ai.StopReasonError, calls()...)}, RunErrorModel, ai.StopReasonError, nil, ""},
		{"done aborted", ai.StreamDoneEvent{Message: assistant(ai.StopReasonAborted, calls()...)}, RunErrorAborted, ai.StopReasonAborted, ErrAborted, ""},
	} {
		for _, hookPanic := range []bool{false, true} {
			t.Run(fmt.Sprint(tc.name, "/", hookPanic), func(t *testing.T) {
				req := requestFor(t)
				var stream *ai.AssistantMessageEventStream
				req.StreamFn = func(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
					events := []ai.AssistantMessageEvent{ai.TextDeltaEvent{Index: 4, Delta: "snapshot"}}
					if tc.end != nil {
						events = append(events, tc.end)
					}
					stream = eventStream(events...)
					return stream
				}
				finish := 0
				req.FinishTurn = func(_ context.Context, s TurnSnapshot) (TurnDecision, error) {
					finish++
					equal(t, s.Message.StopReason, tc.reason)
					equal(t, s.ToolResults, []ToolResult(nil))
					if hookPanic {
						panic("ignored")
					}
					return TurnDecision{Action: TurnActionContinue}, errors.New("ignored")
				}
				req.PollFollowUp = func() []AgentMessage { t.Fatal("polled after error"); return nil }
				r, events, err := recordedRun(t, t.Context(), req)
				requireKind(t, err, tc.kind)
				equal(t, finish, 0)
				equal(t, r.Aborted, false)
				if tc.cause != nil && !errors.Is(err, tc.cause) {
					t.Fatal(err)
				}
				if tc.text != "" {
					equal(t, r.FinalAssistant.Content[0], ai.Content(ai.TextContent{Text: tc.text}))
					equal(t, r.FinalAssistant.ErrorMessage, tc.cause.Error())
				}
				if slices.Contains(eventTypes(events), EventToolExecutionStart) {
					t.Fatal(events)
				}
				select {
				case <-stream.Closed():
				default:
					t.Fatal("stream left open")
				}
			})
		}
	}
}

func TestCancellation(t *testing.T) {
	for _, where := range []string{"deadline", "checkpoint A", "checkpoint B", "checkpoint C", "follow up", "stream error", "idle stream", "full stream"} {
		t.Run(where, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if where == "deadline" {
				var stop context.CancelFunc
				ctx, stop = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer stop()
			}
			queue := WrapMessage(ai.NewUserText("queued"))
			first := assistant(ai.StopReasonStop)
			req := requestFor(t, first)
			polls := 0
			req.PollSteering = func() []AgentMessage {
				polls++
				if (where == "checkpoint A" && polls == 1) || (where == "checkpoint B" && polls == 2) || (where == "checkpoint C" && polls == 3) {
					cancel()
					return []AgentMessage{queue}
				}
				return nil
			}
			req.PollFollowUp = func() []AgentMessage {
				if where == "follow up" {
					cancel()
					return []AgentMessage{queue}
				}
				return nil
			}
			if where == "stream error" {
				req.OnEvent = func(_ context.Context, e AgentEvent) error {
					if _, ok := e.(MessageUpdate); ok {
						cancel()
					}
					return nil
				}
				req.StreamFn = func(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
					return eventStream(ai.TextDeltaEvent{Index: 1, Delta: "kept"}, ai.StreamErrorEvent{Partial: assistant(ai.StopReasonError), Err: errors.New("lost race")})
				}
			}
			var producerDone chan struct{}
			if where == "idle stream" || where == "full stream" {
				producerDone = make(chan struct{})
				filled := make(chan struct{})
				req.StreamFn = func(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
					s, sink := ai.NewAssistantMessageEventStream()
					go func() {
						defer close(producerDone)
						defer sink.Close()
						if where == "idle stream" {
							cancel()
							select {
							case <-s.Closed():
							case <-time.After(3 * time.Second):
								t.Error("idle producer never saw Close")
							}
							return
						}
						// 第一个增量的监听器保持阻塞，后面 64 个事件会填满缓冲区。
						for range 65 {
							sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "x"})
						}
						close(filled)
						if sink.Send(ai.TextDeltaEvent{Index: 0, Delta: "blocked"}) {
							t.Error("unexpected send after buffer filled")
						}
					}()
					return s
				}
				if where == "full stream" {
					req.OnEvent = func(_ context.Context, e AgentEvent) error {
						if _, ok := e.(MessageUpdate); ok {
							<-filled
							cancel()
							select {
							case <-producerDone:
							case <-time.After(3 * time.Second):
								t.Error("blocked Send never woke up")
							}
						}
						return nil
					}
				}
			}
			finished := 0
			req.FinishTurn = func(_ context.Context, s TurnSnapshot) (TurnDecision, error) { finished++; return TurnDecision{}, nil }
			r, _, err := recordedRun(t, ctx, req)
			requireKind(t, err, RunErrorAborted)
			if !errors.Is(err, ctx.Err()) || !errors.Is(err, ErrAborted) || !r.Aborted {
				t.Fatal(err, r)
			}
			switch where {
			case "deadline":
				equal(t, r.AddedMessages, []AgentMessage(nil))
				equal(t, polls, 1)
			case "checkpoint A":
				equal(t, r.AddedMessages, []AgentMessage{queue})
			case "checkpoint B", "checkpoint C", "follow up":
				equal(t, r.AddedMessages, []AgentMessage{WrapMessage(first), queue})
			default:
				equal(t, finished, 0)
				equal(t, r.FinalAssistant.StopReason, ai.StopReasonAborted)
				equal(t, len(r.AddedMessages), 1)
				if where == "stream error" {
					equal(t, r.FinalAssistant.Content, []ai.Content{ai.TextContent{Text: "kept"}})
				}
			}
			if producerDone != nil {
				<-producerDone
			}
		})
	}
}

func TestCallbackFailures(t *testing.T) {
	cause := errors.New("callback failed")
	for _, tc := range []struct {
		name           string
		kind           RunErrorKind
		inside         bool
		canReturnError bool
	}{
		{"transform", RunErrorTransform, true, true}, {"convert", RunErrorTransform, true, false},
		{"prepare", RunErrorHook, true, true}, {"finish", RunErrorHook, true, true}, {"next", RunErrorHook, false, true},
		{"auth", RunErrorAuth, true, true}, {"stream", RunErrorModel, true, false},
		{"steer A", RunErrorQueue, false, false}, {"steer B", RunErrorQueue, false, false}, {"steer C", RunErrorQueue, false, false}, {"follow", RunErrorQueue, false, false},
	} {
		for _, doPanic := range []bool{true, false} {
			if !doPanic && !tc.canReturnError {
				continue
			}
			t.Run(fmt.Sprint(tc.name, "/panic=", doPanic), func(t *testing.T) {
				fail := func() error {
					if doPanic {
						panic(cause)
					}
					return cause
				}
				final := assistant(ai.StopReasonStop)
				req := requestFor(t, final)
				requests := 0
				stream := req.StreamFn
				req.StreamFn = func(m *ai.Model, c ai.RequestContext, o ai.StreamOptions) *ai.AssistantMessageEventStream {
					requests++
					return stream(m, c, o)
				}
				switch tc.name {
				case "transform":
					req.TransformContext = func(context.Context, []AgentMessage) ([]AgentMessage, error) { return nil, fail() }
				case "convert":
					req.ConvertToLlm = func([]AgentMessage) []ai.Message { panic(cause) }
				case "prepare":
					req.PrepareRequest = func(context.Context, RequestSnapshot) (RequestSnapshot, error) { return RequestSnapshot{}, fail() }
				case "finish":
					req.FinishTurn = func(context.Context, TurnSnapshot) (TurnDecision, error) { return TurnDecision{}, fail() }
				case "next":
					req.PrepareNextTurn = func(context.Context, TurnSnapshot) (NextTurnSnapshot, error) { return NextTurnSnapshot{}, fail() }
				case "auth":
					req.GetAPIKey = func(context.Context, ai.ProviderID) (string, error) { return "", fail() }
				case "stream":
					req.StreamFn = func(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream { panic(cause) }
				case "steer A", "steer B", "steer C":
					polls := 0
					req.PollSteering = func() []AgentMessage {
						polls++
						if polls == map[string]int{"steer A": 1, "steer B": 2, "steer C": 3}[tc.name] {
							panic(cause)
						}
						return nil
					}
				case "follow":
					req.PollFollowUp = func() []AgentMessage { panic(cause) }
				}
				r, events, err := recordedRun(t, t.Context(), req)
				requireKind(t, err, tc.kind)
				if !errors.Is(err, cause) {
					t.Fatal(err)
				}
				switch {
				case tc.inside:
					equal(t, r.FinalAssistant.StopReason, ai.StopReasonError)
					if tc.name == "finish" {
						// 失败副本取代已结束的助手消息，AddedMessages 不多出第二条。
						equal(t, r.AddedMessages, []AgentMessage{WrapMessage(r.FinalAssistant)})
					} else {
						var ended []AgentMessage
						for _, e := range events {
							if end, ok := e.(MessageEnd); ok {
								ended = append(ended, end.Message)
							}
						}
						equal(t, ended, r.AddedMessages)
					}
					if tc.name != "stream" && tc.name != "finish" {
						equal(t, requests, 0)
						equal(t, eventTypes(events), []AgentEventType{EventAgentStart, EventTurnStart, EventMessageStart, EventMessageEnd, EventTurnEnd, EventAgentEnd})
					}
				case tc.name == "steer A":
					equal(t, eventTypes(events), []AgentEventType{EventAgentStart, EventAgentEnd})
					equal(t, r.FinalAssistant, (*ai.AssistantMessage)(nil))
				default:
					equal(t, r.AddedMessages, []AgentMessage{WrapMessage(final)})
				}
			})
		}
	}
}

func TestListenerFailurePairing(t *testing.T) {
	for _, target := range []AgentEventType{EventAgentStart, EventTurnStart, EventMessageStart, EventMessageUpdate, EventMessageEnd, EventToolExecutionStart, EventToolExecutionUpdate, EventToolExecutionEnd, EventTurnEnd, EventAgentEnd} {
		for _, doPanic := range []bool{true, false} {
			t.Run(fmt.Sprint(target, "/panic=", doPanic), func(t *testing.T) {
				req := requestFor(t)
				first := assistant(ai.StopReasonStop, calls()...)
				var stream *ai.AssistantMessageEventStream
				req.StreamFn = func(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
					stream = eventStream(ai.TextDeltaEvent{Index: 0, Delta: "partial"}, ai.StreamDoneEvent{Message: first})
					return stream
				}
				req.Tools = []Tool{&testTool{name: "test", execute: func(_ context.Context, _ ToolCall, u func(PartialResult)) (ToolResult, error) {
					u(PartialResult{})
					return ToolResult{Terminate: true}, nil
				}}}
				fired := false
				cause := errors.New("first listener failure")
				req.OnEvent = func(_ context.Context, e AgentEvent) error {
					if fired {
						panic("cleanup listener panic")
					}
					if e.Type() == target {
						fired = true
						if doPanic {
							panic(cause)
						}
						return cause
					}
					return nil
				}
				r, events, err := recordedRun(t, t.Context(), req)
				requireKind(t, err, RunErrorListener)
				if !errors.Is(err, cause) || !fired {
					t.Fatal(err)
				}
				switch target {
				case EventAgentStart:
					equal(t, len(events), 2)
				case EventAgentEnd, EventTurnEnd:
					equal(t, r.FinalAssistant, first)
				default:
					equal(t, r.FinalAssistant.StopReason, ai.StopReasonError)
				}
				if stream != nil {
					select {
					case <-stream.Closed():
					default:
						t.Fatal("stream left open")
					}
				}
			})
		}
	}
}

func TestCleanupToolResults(t *testing.T) {
	for _, tc := range []struct {
		name   string
		start  []string // 批次失败前已经发出的 tool_execution_start
		labels []string
	}{
		{"both open", []string{"B", "A"}, []string{"startB", "startA", "endB", "endA", "msgB", "msgA"}},
		{"one finished", []string{"B"}, []string{"startB", "endB", "msgB", "startA", "endA", "msgA"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := requestFor(t, assistant(ai.StopReasonStop, calls()...))
			req.Tools = []Tool{&testTool{name: "test"}}
			req.batchRunner = func(_ context.Context, _ []Tool, cs []ai.ToolCall, _ ToolExecutionMode,
				_ func(context.Context, ToolCall) (ToolCallDecision, error),
				_ func(context.Context, ToolCall, ToolResult) (ToolResult, error),
				emit func(AgentEvent) error) ([]toolOutcome, error) {
				for _, c := range cs {
					if slices.Contains(tc.start, c.ID) {
						if err := emit(ToolExecutionStart{ToolCallID: c.ID, ToolName: c.Name}); err != nil {
							return nil, err
						}
					}
				}
				return nil, &RunError{Kind: RunErrorListener, Cause: errors.New("listener failed")}
			}
			r, events, err := recordedRun(t, t.Context(), req)
			var runErr *RunError
			if !errors.As(err, &runErr) || runErr.Kind != RunErrorListener {
				t.Fatal(err)
			}
			var labels []string
			for _, e := range events {
				switch ev := e.(type) {
				case ToolExecutionStart:
					labels = append(labels, "start"+ev.ToolCallID)
				case ToolExecutionEnd:
					labels = append(labels, "end"+ev.ToolCallID)
					equal(t, ev.Result.IsError, true)
				case MessageEnd:
					if m, ok := standardMessage(ev.Message).(*ai.ToolResultMessage); ok {
						equal(t, m.IsError, true)
						labels = append(labels, "msg"+m.ToolCallID)
					}
				case TurnEnd:
					var ids []string
					for _, m := range ev.ToolResults {
						ids = append(ids, m.ToolCallID)
					}
					equal(t, ids, []string{"B", "A"})
				}
			}
			// 每个工具调用都有成对的工具事件和一条失败结果消息，从未启动的调用也不例外。
			equal(t, labels, tc.labels)
			equal(t, r.FinalAssistant.StopReason, ai.StopReasonError)
			equal(t, len(r.AddedMessages), 3)
			for i, id := range []string{"B", "A"} {
				m := standardMessage(r.AddedMessages[i+1]).(*ai.ToolResultMessage)
				equal(t, m.ToolCallID, id)
				equal(t, m.IsError, true)
			}
		})
	}
}

func TestAgentEndSynchronous(t *testing.T) {
	req := requestFor(t, assistant(ai.StopReasonStop))
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	req.OnEvent = func(_ context.Context, e AgentEvent) error {
		if _, ok := e.(AgentEnd); ok {
			close(entered)
			<-release
		}
		return nil
	}
	go func() {
		defer close(done)
		_, _, err := recordedRun(t, t.Context(), req)
		if err != nil {
			t.Error(err)
		}
	}()
	<-entered
	select {
	case <-done:
		t.Fatal("Run returned inside AgentEnd")
	default:
	}
	close(release)
	<-done
}

func TestCancelAfterToolResults(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := assistant(ai.StopReasonStop, calls()...)
	req := requestFor(t, first)
	req.Tools = []Tool{&testTool{name: "test", execute: func(context.Context, ToolCall, func(PartialResult)) (ToolResult, error) { return ToolResult{}, nil }}}
	polls := 0
	pending := WrapMessage(ai.NewUserText("pending"))
	req.PollSteering = func() []AgentMessage {
		polls++
		if polls == 2 {
			cancel()
			return []AgentMessage{pending}
		}
		return nil
	}
	r, _, err := recordedRun(t, ctx, req)
	requireKind(t, err, RunErrorAborted)
	if !errors.Is(err, ErrAborted) || !errors.Is(err, context.Canceled) || !r.Aborted {
		t.Fatal(r, err)
	}
	equal(t, len(r.AddedMessages), 4)
	equal(t, r.AddedMessages[0], WrapMessage(first))
	equal(t, standardMessage(r.AddedMessages[1]).(*ai.ToolResultMessage).ToolCallID, "B")
	equal(t, standardMessage(r.AddedMessages[2]).(*ai.ToolResultMessage).ToolCallID, "A")
	equal(t, r.AddedMessages[3], pending)
}

func TestCleanupErrorsAreKept(t *testing.T) {
	t.Run("pending delivery", func(t *testing.T) {
		hookErr, listenerErr := errors.New("hook failed"), errors.New("listener failed")
		req := requestFor(t, assistant(ai.StopReasonStop))
		pending := WrapMessage(ai.NewUserText("pending"))
		polls := 0
		req.PollSteering = func() []AgentMessage {
			polls++
			if polls == 2 {
				return []AgentMessage{pending}
			}
			return nil
		}
		req.PrepareNextTurn = func(context.Context, TurnSnapshot) (NextTurnSnapshot, error) {
			return NextTurnSnapshot{}, hookErr
		}
		req.OnEvent = func(_ context.Context, e AgentEvent) error {
			if start, ok := e.(MessageStart); ok && start.Message == pending {
				return listenerErr
			}
			return nil
		}
		_, _, err := recordedRun(t, t.Context(), req)
		requireKind(t, err, RunErrorHook)
		if !errors.Is(err, hookErr) || !errors.Is(err, listenerErr) {
			t.Fatal(err)
		}
	})
	t.Run("agent end", func(t *testing.T) {
		startErr, endErr := errors.New("start failed"), errors.New("end failed")
		req := requestFor(t, assistant(ai.StopReasonStop))
		req.OnEvent = func(_ context.Context, e AgentEvent) error {
			if _, ok := e.(AgentStart); ok {
				return startErr
			}
			return endErr
		}
		_, _, err := recordedRun(t, t.Context(), req)
		requireKind(t, err, RunErrorListener)
		if !errors.Is(err, startErr) || !errors.Is(err, endErr) {
			t.Fatal(err)
		}
	})
	t.Run("hook failure with cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		hookErr := errors.New("hook failed")
		req := requestFor(t, assistant(ai.StopReasonStop))
		pending := WrapMessage(ai.NewUserText("pending"))
		polls := 0
		req.PollSteering = func() []AgentMessage {
			polls++
			if polls == 2 {
				return []AgentMessage{pending}
			}
			return nil
		}
		req.PrepareNextTurn = func(context.Context, TurnSnapshot) (NextTurnSnapshot, error) {
			cancel()
			return NextTurnSnapshot{}, hookErr
		}
		r, _, err := recordedRun(t, ctx, req)
		requireKind(t, err, RunErrorHook)
		if !errors.Is(err, hookErr) || !errors.Is(err, ErrAborted) || !errors.Is(err, context.Canceled) || !r.Aborted {
			t.Fatal(err, r)
		}
		equal(t, r.AddedMessages, []AgentMessage{WrapMessage(r.FinalAssistant), pending})
	})
}

func TestRunErrorAssembly(t *testing.T) {
	modelErr := errors.New("model broke")
	broken := assistant(ai.StopReasonError)
	broken.ErrorMessage = modelErr.Error()
	listenerErr := errors.New("listener failed")
	for _, target := range []AgentEventType{EventMessageEnd, EventTurnEnd} {
		t.Run(string(target), func(t *testing.T) {
			req := requestFor(t, broken)
			fired := false
			req.OnEvent = func(_ context.Context, e AgentEvent) error {
				if e.Type() == target && !fired {
					fired = true
					return listenerErr
				}
				return nil
			}
			r, _, err := recordedRun(t, t.Context(), req)
			// 模型失败是根因：Kind 与助手消息的错误文本都以它为准，监听器错误排在后面。
			var runErr *RunError
			if !errors.As(err, &runErr) || runErr.Kind != RunErrorModel || runErr.Message != modelErr.Error() || !errors.Is(err, listenerErr) {
				t.Fatal(err)
			}
			if !strings.Contains(r.FinalAssistant.ErrorMessage, modelErr.Error()) || strings.Contains(r.FinalAssistant.ErrorMessage, listenerErr.Error()) {
				t.Fatal(r.FinalAssistant.ErrorMessage)
			}
		})
	}
	t.Run("callback error on cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		req := requestFor(t)
		req.TransformContext = func(ctx context.Context, _ []AgentMessage) ([]AgentMessage, error) {
			cancel()
			return nil, ctx.Err()
		}
		r, _, err := recordedRun(t, ctx, req)
		// 已有错误保留根因的 Kind，同时 Aborted 为 true 时一定带得上 ErrAborted。
		requireKind(t, err, RunErrorTransform)
		if !r.Aborted || !errors.Is(err, context.Canceled) || !errors.Is(err, ErrAborted) {
			t.Fatal(err, r)
		}
	})
}

func TestPendingDelivery(t *testing.T) {
	for _, source := range []RunErrorKind{RunErrorHook, RunErrorQueue} {
		t.Run(string(source), func(t *testing.T) {
			req := requestFor(t, assistant(ai.StopReasonStop))
			messages := []AgentMessage{WrapMessage(assistant(ai.StopReasonPending))}
			if source == RunErrorQueue {
				req.PollSteering = func() []AgentMessage { return messages }
			} else {
				req.PrepareNextTurn = func(context.Context, TurnSnapshot) (NextTurnSnapshot, error) {
					return NextTurnSnapshot{Messages: messages}, nil
				}
			}
			_, _, err := recordedRun(t, t.Context(), req)
			requireKind(t, err, source)
		})
	}
}
