package agent

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func equal(t *testing.T, got, want any) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v\nwant %#v", got, want)
	}
}

func requireKind(t *testing.T, err error, kind RunErrorKind) {
	t.Helper()
	var runErr *RunError
	if !errors.As(err, &runErr) || runErr.Kind != kind {
		t.Fatalf("error = %v, want kind %v", err, kind)
	}
}

func eventStream(events ...ai.AssistantMessageEvent) *ai.AssistantMessageEventStream {
	stream, sink := ai.NewAssistantMessageEventStream()
	for _, e := range events {
		sink.Send(e)
	}
	sink.Close()
	return stream
}

func assistant(reason ai.StopReason, content ...ai.Content) *ai.AssistantMessage {
	return &ai.AssistantMessage{StopReason: reason, Content: content}
}

func calls() []ai.Content {
	return []ai.Content{ai.ToolCall{ID: "B", Name: "test", Arguments: json.RawMessage(`{"n":2}`)}, ai.ToolCall{ID: "A", Name: "test", Arguments: json.RawMessage(`{"n":1}`)}}
}

func requestFor(t *testing.T, replies ...*ai.AssistantMessage) RunRequest {
	t.Helper()
	return RunRequest{
		Model: &ai.Model{BaseModel: ai.BaseModel{ID: "base", Provider: "provider"}},
		ConvertToLlm: func(messages []AgentMessage) []ai.Message {
			var out []ai.Message
			for _, m := range messages {
				out = append(out, standardMessage(m))
			}
			return out
		},
		StreamFn: func(*ai.Model, ai.RequestContext, ai.StreamOptions) *ai.AssistantMessageEventStream {
			t.Helper()
			if len(replies) == 0 {
				t.Fatal("unexpected model request")
			}
			m := replies[0]
			replies = replies[1:]
			return eventStream(ai.StreamDoneEvent{Message: m})
		},
	}
}

type testTool struct {
	name    string
	params  json.RawMessage
	execute func(context.Context, ToolCall, func(PartialResult)) (ToolResult, error)
}

func (t *testTool) Declaration() ai.Tool { return ai.Tool{Name: t.name, Parameters: t.params} }
func (t *testTool) Execute(ctx context.Context, call ToolCall, update func(PartialResult)) (ToolResult, error) {
	return t.execute(ctx, call, update)
}

func recordedRun(t *testing.T, ctx context.Context, req RunRequest) (RunResult, []AgentEvent, error) {
	t.Helper()
	var events []AgentEvent
	listener := req.OnEvent
	req.OnEvent = func(ctx context.Context, e AgentEvent) error {
		events = append(events, e)
		if listener != nil {
			return listener(ctx, e)
		}
		return nil
	}
	result, err := Run(ctx, req)
	assertEventPairs(t, events, result)
	return result, events, err
}

func assertEventPairs(t *testing.T, events []AgentEvent, result RunResult) {
	t.Helper()
	if len(events) == 0 {
		equal(t, result.AddedMessages, []AgentMessage(nil))
		return
	}
	turnIndex := -1
	turnOpen, messageOpen := false, false
	var role string
	tools := map[string]string{}
	checkFinal := func(m *ai.AssistantMessage) {
		t.Helper()
		if m == nil || m.StopReason == ai.StopReasonPending {
			t.Fatalf("unfinished assistant %+v", m)
		}
	}
	for i, event := range events {
		fail := func() { t.Helper(); t.Fatalf("unpaired event %d (%T) in %v", i, event, eventTypes(events)) }
		if i == 0 && event.Type() != EventAgentStart || i == len(events)-1 && event.Type() != EventAgentEnd {
			fail()
		}
		switch e := event.(type) {
		case AgentStart:
			if i != 0 {
				fail()
			}
		case AgentEnd:
			if i != len(events)-1 || messageOpen || turnOpen || len(tools) != 0 {
				fail()
			}
			equal(t, e.Messages, result.AddedMessages)
			var final *ai.AssistantMessage
			for _, m := range e.Messages {
				if a, ok := standardMessage(m).(*ai.AssistantMessage); ok {
					checkFinal(a)
					final = a
				}
			}
			equal(t, result.FinalAssistant, final)
		case TurnStart:
			turnIndex++
			if turnOpen || messageOpen || turnIndex != e.TurnIndex {
				fail()
			}
			turnOpen = true
		case TurnEnd:
			if !turnOpen || e.TurnIndex != turnIndex || messageOpen || len(tools) != 0 {
				fail()
			}
			checkFinal(e.Message)
			turnOpen = false
		case MessageStart:
			if messageOpen || len(tools) != 0 {
				fail()
			}
			role = e.Message.AgentRole()
			messageOpen = true
		case MessageUpdate:
			if !messageOpen || !turnOpen || role != string(ai.RoleAssistant) || e.Partial == nil {
				fail()
			}
		case MessageEnd:
			if !messageOpen || e.Message.AgentRole() != role {
				fail()
			}
			if a, ok := standardMessage(e.Message).(*ai.AssistantMessage); ok {
				checkFinal(a)
			}
			messageOpen = false
		case ToolExecutionStart:
			if _, ok := tools[e.ToolCallID]; ok || !turnOpen || messageOpen {
				fail()
			}
			tools[e.ToolCallID] = e.ToolName
		case ToolExecutionUpdate:
			if _, ok := tools[e.ToolCallID]; !ok {
				fail()
			}
		case ToolExecutionEnd:
			if name, ok := tools[e.ToolCallID]; !ok || name != e.ToolName {
				fail()
			}
			delete(tools, e.ToolCallID)
		}
	}
}

func eventTypes(events []AgentEvent) []AgentEventType {
	var types []AgentEventType
	for _, e := range events {
		types = append(types, e.Type())
	}
	return types
}

func TestInvalidRequest(t *testing.T) {
	for name, change := range map[string]func(*RunRequest){
		"model":     func(r *RunRequest) { r.Model = nil },
		"stream":    func(r *RunRequest) { r.StreamFn = nil },
		"convert":   func(r *RunRequest) { r.ConvertToLlm = nil },
		"nil tool":  func(r *RunRequest) { r.Tools = []Tool{nil} },
		"typed nil": func(r *RunRequest) { r.Tools = []Tool{(*testTool)(nil)} },
		"duplicate": func(r *RunRequest) { r.Tools = []Tool{&testTool{name: "a"}, &testTool{name: "a"}} },
	} {
		t.Run(name, func(t *testing.T) {
			req := requestFor(t)
			change(&req)
			_, events, err := recordedRun(t, t.Context(), req)
			if len(events) != 0 {
				t.Fatal(events)
			}
			if name == "typed nil" {
				// 工具声明阶段的 panic 属于实现缺陷，不能伪装成入参非法。
				var runErr *RunError
				if err == nil || errors.Is(err, ErrInvalidRequest) || errors.As(err, &runErr) || !strings.Contains(err.Error(), "Declaration panicked") {
					t.Fatal(err)
				}
				return
			}
			if err != ErrInvalidRequest || !errors.Is(err, ErrInvalidRequest) {
				t.Fatal(err)
			}
		})
	}
}

func TestRunIsolationAndSnapshots(t *testing.T) {
	req := requestFor(t)
	history := WrapMessage(ai.NewUserText("history"))
	backing := []AgentMessage{history, WrapMessage(ai.NewUserText("outside slice"))}
	req.Messages = backing[:1]
	req.Tools = []Tool{&testTool{name: "b"}, &testTool{name: "a"}}
	req.System = ai.SystemState{Text: "system", Sections: []ai.PromptSection{{Text: "original"}}, Tools: []ai.Tool{{Name: "stale"}}}
	originalTools, originalMessages, originalSystem := slices.Clone(req.Tools), slices.Clone(backing), cloneSystem(req.System)
	meta := &ai.AssistantMessage{API: "api", Provider: "meta", Model: "model", ResponseModel: "response", ResponseID: "id", Timestamp: ai.NewUserText("").Timestamp}
	call := ai.ToolCall{ID: "1", Name: "a", ArgumentsError: "invalid", ThoughtSignature: "signature"}
	final := assistant(ai.StopReasonStop, ai.TextContent{Text: "authoritative"})
	req.TransformContext = func(_ context.Context, ms []AgentMessage) ([]AgentMessage, error) {
		equal(t, ms, []AgentMessage{history})
		ms[0] = WrapMessage(ai.NewUserText("transformed"))
		return ms, nil
	}
	req.StreamFn = func(_ *ai.Model, c ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
		equal(t, c.System.Sections, originalSystem.Sections)
		equal(t, []string{c.System.Tools[0].Name, c.System.Tools[1].Name}, []string{"b", "a"})
		c.System.Sections[0].Text = "changed"
		c.System.Tools[0].Name = "changed"
		return eventStream(ai.StreamStartEvent{Partial: meta}, ai.TextStartEvent{Index: 8}, ai.TextDeltaEvent{Index: 8, Delta: "A"},
			ai.TextDeltaEvent{Index: 8, Delta: "B"}, ai.TextEndEvent{Index: 8, Content: "AB!"},
			ai.ThinkingStartEvent{Index: 2}, ai.ThinkingDeltaEvent{Index: 2, Delta: "think"}, ai.ThinkingEndEvent{Index: 2, Content: "think!"},
			ai.ToolCallStartEvent{Index: 5, ID: "1", Name: "a"}, ai.ToolCallDeltaEvent{Index: 5, Delta: "{"},
			ai.ToolCallDeltaEvent{Index: 5, Delta: "x"}, ai.ToolCallEndEvent{Index: 5, ToolCall: call}, ai.StreamDoneEvent{Message: final})
	}
	for range 2 {
		result, events, err := recordedRun(t, t.Context(), req)
		if err != nil {
			t.Fatal(err)
		}
		equal(t, result.AddedMessages, []AgentMessage{WrapMessage(final)})
		var got [][]ai.Content
		for _, e := range events {
			switch ev := e.(type) {
			case MessageStart:
				equal(t, standardMessage(ev.Message).(*ai.AssistantMessage).StopReason, ai.StopReasonPending)
			case MessageUpdate:
				p := *ev.Partial
				got = append(got, p.Content)
				p.Content = nil
				p.StopReason = ""
				equal(t, p, *meta)
			}
		}
		text := ai.TextContent{Text: "AB!"}
		thinking := ai.ThinkingContent{Thinking: "think!"}
		c1 := ai.ToolCall{ID: "1", Name: "a", Arguments: json.RawMessage("{")}
		c2 := c1
		c2.Arguments = json.RawMessage("{x")
		equal(t, got, [][]ai.Content{
			{ai.TextContent{Text: "A"}}, {ai.TextContent{Text: "AB"}}, {text},
			{ai.ThinkingContent{Thinking: "think"}, text}, {thinking, text},
			{thinking, c1, text}, {thinking, c2, text}, {thinking, call, text}})
		equal(t, backing, originalMessages)
		equal(t, req.Tools, originalTools)
		equal(t, req.System, originalSystem)
	}
}

func TestQueueCheckpoints(t *testing.T) {
	final := assistant(ai.StopReasonStop)
	req := requestFor(t, final, final, final, final)
	var order []string
	a, b, c, f := WrapMessage(ai.NewUserText("A")), WrapMessage(ai.NewUserText("B")), WrapMessage(ai.NewUserText("C")), WrapMessage(ai.NewUserText("F"))
	polls := [][]AgentMessage{{a}, {b}, nil, {c}, nil, nil, nil, nil}
	req.PollSteering = func() []AgentMessage {
		order = append(order, "poll")
		if len(polls) == 0 {
			t.Fatal("extra poll")
		}
		p := polls[0]
		polls = polls[1:]
		return p
	}
	follow := 0
	req.PollFollowUp = func() []AgentMessage {
		order = append(order, "follow")
		follow++
		if follow == 1 {
			return []AgentMessage{f}
		}
		return nil
	}
	req.OnEvent = func(_ context.Context, e AgentEvent) error {
		if end, ok := e.(MessageEnd); ok && end.Message.AgentRole() == "user" {
			order = append(order, standardMessage(end.Message).(*ai.UserMessage).Content[0].(ai.TextContent).Text)
		}
		return nil
	}
	req.PrepareNextTurn = func(context.Context, TurnSnapshot) (NextTurnSnapshot, error) {
		order = append(order, "prepare")
		return NextTurnSnapshot{}, nil
	}
	stream := req.StreamFn
	req.StreamFn = func(m *ai.Model, c ai.RequestContext, o ai.StreamOptions) *ai.AssistantMessageEventStream {
		order = append(order, "model")
		u := c.Messages[len(c.Messages)-1].(*ai.UserMessage)
		equal(t, u.Content[0].(ai.TextContent).Text, order[len(order)-2])
		return stream(m, c, o)
	}
	r, _, err := recordedRun(t, t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, order, []string{"poll", "A", "model", "poll", "prepare", "B", "model", "poll", "prepare", "poll", "C", "model", "poll", "prepare", "poll", "follow", "F", "model", "poll", "prepare", "poll", "follow"})
	equal(t, r.AddedMessages, []AgentMessage{a, WrapMessage(final), b, WrapMessage(final), c, WrapMessage(final), f, WrapMessage(final)})
}

func TestTerminateFollowUp(t *testing.T) {
	first, last := assistant(ai.StopReasonStop, calls()...), assistant(ai.StopReasonStop)
	req := requestFor(t, first, last)
	req.Tools = []Tool{&testTool{name: "test", execute: func(context.Context, ToolCall, func(PartialResult)) (ToolResult, error) {
		return ToolResult{Terminate: true}, nil
	}}}
	follow := WrapMessage(ai.NewUserText("follow up"))
	polls := 0
	req.PollFollowUp = func() []AgentMessage {
		polls++
		if polls == 1 {
			return []AgentMessage{follow}
		}
		return nil
	}
	stream := req.StreamFn
	req.StreamFn = func(m *ai.Model, c ai.RequestContext, o ai.StreamOptions) *ai.AssistantMessageEventStream {
		if polls > 0 {
			equal(t, c.Messages[len(c.Messages)-1], standardMessage(follow))
		}
		return stream(m, c, o)
	}
	r, _, err := recordedRun(t, t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	equal(t, polls, 2)
	equal(t, r.FinalAssistant, last)
}

func TestQueueModes(t *testing.T) {
	final := assistant(ai.StopReasonStop)
	a, b := WrapMessage(ai.NewUserText("a")), WrapMessage(ai.NewUserText("b"))
	texts := func(c ai.RequestContext) []string {
		var out []string
		for _, m := range c.Messages {
			if u, ok := m.(*ai.UserMessage); ok {
				out = append(out, u.Content[0].(ai.TextContent).Text)
			}
		}
		return out
	}
	modes := []struct {
		name string
		mode QueueMode
		one  bool
	}{{"one-at-a-time", QueueOneAtATime, true}, {"default", "", true}, {"all", QueueAll, false}}
	for _, source := range []string{"steering", "follow up"} {
		for _, mode := range modes {
			t.Run(source+"/"+mode.name, func(t *testing.T) {
				req := requestFor(t, final, final, final)
				batch := []AgentMessage{a, b}
				calls := 0
				poll := func() []AgentMessage {
					calls++
					if calls == 1 {
						return batch
					}
					return nil
				}
				if source == "steering" {
					req.SteeringMode, req.PollSteering = mode.mode, poll
				} else {
					req.FollowUpMode, req.PollFollowUp = mode.mode, poll
				}
				var got [][]string
				stream := req.StreamFn
				req.StreamFn = func(m *ai.Model, c ai.RequestContext, o ai.StreamOptions) *ai.AssistantMessageEventStream {
					got = append(got, texts(c))
					return stream(m, c, o)
				}
				r, _, err := recordedRun(t, t.Context(), req)
				if err != nil {
					t.Fatal(err)
				}
				if mode.one {
					// 回调多返回的消息留到后续检查点逐条交付，缓冲清空之前不再调用回调。
					if source == "steering" {
						equal(t, calls, 3)
						equal(t, got, [][]string{{"a"}, {"a", "b"}})
						equal(t, r.AddedMessages, []AgentMessage{a, WrapMessage(final), b, WrapMessage(final)})
					} else {
						equal(t, calls, 2)
						equal(t, got, [][]string{nil, {"a"}, {"a", "b"}})
						equal(t, r.AddedMessages, []AgentMessage{WrapMessage(final), a, WrapMessage(final), b, WrapMessage(final)})
					}
				} else {
					if source == "steering" {
						equal(t, calls, 3)
						equal(t, got, [][]string{{"a", "b"}})
						equal(t, r.AddedMessages, []AgentMessage{a, b, WrapMessage(final)})
					} else {
						equal(t, calls, 2)
						equal(t, got, [][]string{nil, {"a", "b"}})
						equal(t, r.AddedMessages, []AgentMessage{WrapMessage(final), a, b, WrapMessage(final)})
					}
				}
			})
		}
	}
}

func TestQueueLeftoverDeliveredOnEnd(t *testing.T) {
	req := requestFor(t, assistant(ai.StopReasonStop))
	a, b := WrapMessage(ai.NewUserText("a")), WrapMessage(ai.NewUserText("b"))
	calls := 0
	req.PollSteering = func() []AgentMessage {
		calls++
		if calls == 1 {
			return []AgentMessage{a, b}
		}
		return nil
	}
	req.FinishTurn = func(context.Context, TurnSnapshot) (TurnDecision, error) {
		return TurnDecision{Action: TurnActionEnd}, nil
	}
	r, _, err := recordedRun(t, t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	// end 直接结束循环，尚未轮到的 b 仍要在 AgentEnd 之前交付。
	equal(t, calls, 1)
	equal(t, r.AddedMessages, []AgentMessage{a, WrapMessage(r.FinalAssistant), b})
}

func TestNextTurnToolDeclarationPanic(t *testing.T) {
	req := requestFor(t, assistant(ai.StopReasonStop))
	req.PrepareNextTurn = func(context.Context, TurnSnapshot) (NextTurnSnapshot, error) {
		return NextTurnSnapshot{Context: &AgentContext{Tools: []Tool{(*testTool)(nil)}}}, nil
	}
	_, _, err := recordedRun(t, t.Context(), req)
	requireKind(t, err, RunErrorHook)
	if errors.Is(err, ErrInvalidRequest) || !strings.Contains(err.Error(), "Declaration panicked") {
		t.Fatal(err)
	}
}

func TestSystemSectionsNotSharedAcrossTurns(t *testing.T) {
	req := requestFor(t, assistant(ai.StopReasonStop), assistant(ai.StopReasonStop))
	req.System = ai.SystemState{Sections: []ai.PromptSection{{Text: "original"}}}
	req.FinishTurn = func(_ context.Context, turn TurnSnapshot) (TurnDecision, error) {
		if turn.TurnIndex == 0 {
			return TurnDecision{Action: TurnActionContinue}, nil
		}
		return TurnDecision{}, nil
	}
	var got []string
	stream := req.StreamFn
	req.StreamFn = func(m *ai.Model, c ai.RequestContext, o ai.StreamOptions) *ai.AssistantMessageEventStream {
		got = append(got, c.System.Sections[0].Text)
		c.System.Sections[0].Text = "changed"
		return stream(m, c, o)
	}
	if _, _, err := recordedRun(t, t.Context(), req); err != nil {
		t.Fatal(err)
	}
	equal(t, got, []string{"original", "original"})
}

func TestRunCopiesInputSlices(t *testing.T) {
	req := requestFor(t)
	first := WrapMessage(ai.NewUserText("first"))
	firstTool := &testTool{name: "first"}
	req.Messages = []AgentMessage{first}
	req.Tools = []Tool{firstTool}
	req.System = ai.SystemState{Sections: []ai.PromptSection{{Text: "first"}}}
	req.OnEvent = func(_ context.Context, event AgentEvent) error {
		if _, ok := event.(AgentStart); ok {
			req.Messages[0] = WrapMessage(ai.NewUserText("later"))
			req.Tools[0] = &testTool{name: "later"}
			req.System.Sections[0].Text = "later"
		}
		return nil
	}
	req.StreamFn = func(_ *ai.Model, c ai.RequestContext, _ ai.StreamOptions) *ai.AssistantMessageEventStream {
		equal(t, c.Messages, []ai.Message{standardMessage(first)})
		equal(t, c.System.Tools, []ai.Tool{firstTool.Declaration()})
		equal(t, c.System.Sections, []ai.PromptSection{{Text: "first"}})
		return eventStream(ai.StreamDoneEvent{Message: assistant(ai.StopReasonStop)})
	}
	_, _, err := recordedRun(t, t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
}
