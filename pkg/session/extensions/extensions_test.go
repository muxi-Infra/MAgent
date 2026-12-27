package extensions

import (
	"context"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/transcript"
)

type stubContext struct{ ExtensionContext }

func (stubContext) SessionID() string { return "s1" }

func TestTransformChain(t *testing.T) {
	var r Registry
	r.OnInput(func(_ context.Context, ec ExtensionContext, ev InputEvent) (InputEvent, error) {
		ev.Text = ec.SessionID() + ": " + ev.Text
		return ev, nil
	})
	r.OnInput(func(_ context.Context, _ ExtensionContext, ev InputEvent) (InputEvent, error) {
		ev.Images[0].Data[0] = 0
		return InputEvent{}, errors.New("转换失败")
	})
	r.OnInput(func(_ context.Context, _ ExtensionContext, ev InputEvent) (InputEvent, error) {
		ev.Text += "!"
		return ev, nil
	})
	in := InputEvent{Text: "hello", Images: []ai.ImageContent{{Data: []byte{1}}}}
	got := r.Input(t.Context(), stubContext{}, in)
	if got.Text != "s1: hello!" || got.Images[0].Data[0] != 1 || in.Images[0].Data[0] != 1 {
		t.Fatalf("转换链未保留上一次成功的结果: %+v", got)
	}
}

type capturedLog struct {
	level   slog.Level
	message string
	attrs   map[string]any
}

type recordHandler struct {
	mu      *sync.Mutex
	records *[]capturedLog
	attrs   []slog.Attr
	groups  []string
}

func newRecordHandler() *recordHandler {
	return &recordHandler{
		mu:      &sync.Mutex{},
		records: &[]capturedLog{},
	}
}

func (h *recordHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *recordHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]any)
	prefix := ""
	for _, g := range h.groups {
		prefix += g + "."
	}
	for _, a := range h.attrs {
		attrs[prefix+a.Key] = a.Value.Any()
	}
	r.Attrs(func(a slog.Attr) bool {
		attrs[prefix+a.Key] = a.Value.Any()
		return true
	})
	h.mu.Lock()
	*h.records = append(*h.records, capturedLog{
		level:   r.Level,
		message: r.Message,
		attrs:   attrs,
	})
	h.mu.Unlock()
	return nil
}

func (h *recordHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &recordHandler{
		mu:      h.mu,
		records: h.records,
		attrs:   append(slices.Clone(h.attrs), attrs...),
		groups:  slices.Clone(h.groups),
	}
}

func (h *recordHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return &recordHandler{
		mu:      h.mu,
		records: h.records,
		attrs:   slices.Clone(h.attrs),
		groups:  append(slices.Clone(h.groups), name),
	}
}

func (h *recordHandler) Records() []capturedLog {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(*h.records)
}

func TestToolCallErrorBlocksWithoutLeakingReason(t *testing.T) {
	var r Registry
	failure := errors.New("policy backend internal secret")
	secondToolCalled := false

	r.OnToolCall(func(context.Context, ExtensionContext, ToolCallEvent) (ToolCallDecision, error) {
		return ToolCallDecision{Reason: failure.Error()}, failure
	})
	r.OnToolCall(func(context.Context, ExtensionContext, ToolCallEvent) (ToolCallDecision, error) {
		secondToolCalled = true
		return ToolCallDecision{}, nil
	})

	// OnInput / OnAgentStart 的错误或 panic 应被隔离，不阻断后续处理器执行。
	r.OnInput(func(context.Context, ExtensionContext, InputEvent) (InputEvent, error) {
		return InputEvent{Text: "corrupted"}, errors.New("input unavailable")
	})
	r.OnInput(func(_ context.Context, _ ExtensionContext, ev InputEvent) (InputEvent, error) {
		ev.Text += ":ok"
		return ev, nil
	})

	startCalledAfterError := false
	r.OnAgentStart(func(context.Context, ExtensionContext, StartEvent) error {
		return errors.New("startup unavailable")
	})
	r.OnAgentStart(func(context.Context, ExtensionContext, StartEvent) error {
		panic("startup panic")
	})
	r.OnAgentStart(func(context.Context, ExtensionContext, StartEvent) error {
		startCalledAfterError = true
		return nil
	})

	ctx, ec := t.Context(), stubContext{}
	decision, err := r.ToolCall(ctx, ec, ToolCallEvent{ToolName: "bash"})
	if !decision.Block || decision.Reason != "" || !errors.Is(err, failure) {
		t.Fatalf("OnToolCall 错误应拦截且不泄露原因: decision=%+v err=%v", decision, err)
	}
	if secondToolCalled {
		t.Fatal("首个 OnToolCall 报错后不应继续执行后续处理器")
	}

	gotInput := r.Input(ctx, ec, InputEvent{Text: "hello"})
	if gotInput.Text != "hello:ok" {
		t.Fatalf("OnInput 错误隔离失败: got %q, want %q", gotInput.Text, "hello:ok")
	}

	r.AgentStart(ctx, ec, StartEvent{Prompt: true})
	if !startCalledAfterError {
		t.Fatal("OnAgentStart 错误或 panic 不应阻断后续处理器")
	}
}

func TestExtensionErrorLogs(t *testing.T) {
	handler := newRecordHandler()
	previous := slog.Default()
	t.Cleanup(func() { slog.SetDefault(previous) })
	slog.SetDefault(slog.New(handler))

	inputErr := errors.New("input unavailable")
	startErr := errors.New("startup unavailable")
	toolErr := errors.New("policy unavailable")

	var r Registry
	r.OnInput(func(context.Context, ExtensionContext, InputEvent) (InputEvent, error) {
		return InputEvent{}, inputErr
	})
	r.OnAgentStart(func(context.Context, ExtensionContext, StartEvent) error {
		return startErr
	})
	r.OnToolCall(func(context.Context, ExtensionContext, ToolCallEvent) (ToolCallDecision, error) {
		return ToolCallDecision{Reason: toolErr.Error()}, toolErr
	})

	ctx, ec := t.Context(), stubContext{}
	r.Input(ctx, ec, InputEvent{})
	r.AgentStart(ctx, ec, StartEvent{})
	_, _ = r.ToolCall(ctx, ec, ToolCallEvent{})

	records := handler.Records()
	want := []struct {
		hook string
		err  error
	}{
		{hook: "OnInput", err: inputErr},
		{hook: "OnAgentStart", err: startErr},
		{hook: "OnToolCall", err: toolErr},
	}
	if len(records) != len(want) {
		t.Fatalf("捕获错误日志条数 = %d, want %d: %+v", len(records), len(want), records)
	}
	for i, w := range want {
		rec := records[i]
		if rec.level != slog.LevelError {
			t.Errorf("record[%d] level = %v, want ERROR", i, rec.level)
		}
		if gotHook, _ := rec.attrs["hook"].(string); gotHook != w.hook {
			t.Errorf("record[%d] hook = %v, want %q", i, rec.attrs["hook"], w.hook)
		}
		if gotIdx, ok := rec.attrs["handler"].(int64); !ok || gotIdx != 0 {
			t.Errorf("record[%d] handler = %#v, want int64(0)", i, rec.attrs["handler"])
		}
		gotErr, ok := rec.attrs["error"].(error)
		if !ok || !errors.Is(gotErr, w.err) {
			t.Errorf("record[%d] error = %#v, want %v", i, rec.attrs["error"], w.err)
		}
	}
}

func TestToolResultRollback(t *testing.T) {
	var r Registry
	r.OnToolResult(func(_ context.Context, _ ExtensionContext, ev ToolResultEvent) (ToolResultEvent, error) {
		ev.Content[0].(ai.ImageContent).Data[0] = 0
		return ev, errors.New("图片处理失败")
	})
	r.OnToolResult(func(_ context.Context, _ ExtensionContext, ev ToolResultEvent) (ToolResultEvent, error) {
		if ev.Content[0].(ai.ImageContent).Data[0] != 1 {
			t.Error("后续扩展读到了失败处理器的修改")
		}
		return ev, nil
	})
	in := ToolResultEvent{Content: []ai.Content{ai.ImageContent{Data: []byte{1}}}}
	got := r.ToolResult(t.Context(), stubContext{}, in)
	if got.Content[0].(ai.ImageContent).Data[0] != 1 || in.Content[0].(ai.ImageContent).Data[0] != 1 {
		t.Fatal("失败的转换修改了工具结果或原始图片")
	}
}

func TestContextRollback(t *testing.T) {
	var r Registry
	r.OnContext(func(_ context.Context, _ ExtensionContext, ev ContextEvent) (ContextEvent, error) {
		user := ev.Messages[0].(agent.StandardMessage).Message.(*ai.UserMessage)
		reply := ev.Messages[1].(agent.StandardMessage).Message.(*ai.AssistantMessage)
		result := ev.Messages[2].(agent.StandardMessage).Message.(*ai.ToolResultMessage)
		user.Content[0] = ai.TextContent{Text: "改写"}
		reply.Content[0].(ai.ToolCall).Arguments[0] = '!'
		result.Details[0] = '!'
		return ev, errors.New("转换失败")
	})
	user := ai.NewUserText("原文")
	call := ai.ToolCall{ID: "t1", Arguments: []byte("{}")}
	reply := &ai.AssistantMessage{Content: []ai.Content{call}, StopReason: ai.StopReasonToolUse}
	result := &ai.ToolResultMessage{ToolCallID: call.ID, Details: []byte("{}")}
	in := ContextEvent{Messages: []agent.AgentMessage{agent.WrapMessage(user), agent.WrapMessage(reply), agent.WrapMessage(result)}}
	got := r.Context(t.Context(), stubContext{}, in)
	if !reflect.DeepEqual(got, in) || user.Content[0].(ai.TextContent).Text != "原文" ||
		string(call.Arguments) != "{}" || string(result.Details) != "{}" {
		t.Fatal("失败的转换修改了原始消息或后续上下文")
	}
}

func TestBuiltinMessageRollback(t *testing.T) {
	var r Registry
	r.OnContext(func(_ context.Context, _ ExtensionContext, ev ContextEvent) (ContextEvent, error) {
		custom := ev.Messages[0].(transcript.CustomAgentMessage)
		custom.Content[0].(ai.ImageContent).Data[0] = 0
		custom.Details[0] = '!'
		ev.Messages[1].(*transcript.BranchSummaryMessage).Summary = "改写"
		return ev, errors.New("转换失败")
	})
	custom := transcript.CustomAgentMessage{Content: []ai.Content{ai.ImageContent{Data: []byte{1}}}, Details: []byte("{}")}
	summary := &transcript.BranchSummaryMessage{Summary: "原摘要"}
	in := ContextEvent{Messages: []agent.AgentMessage{custom, summary}}
	got := r.Context(t.Context(), stubContext{}, in)
	if !reflect.DeepEqual(got, in) || custom.Content[0].(ai.ImageContent).Data[0] != 1 ||
		string(custom.Details) != "{}" || summary.Summary != "原摘要" {
		t.Fatal("失败的转换修改了内置消息或原始摘要")
	}
}

func TestContextPanicReachesCaller(t *testing.T) {
	var r Registry
	r.OnContext(func(context.Context, ExtensionContext, ContextEvent) (ContextEvent, error) {
		panic("扩展异常")
	})
	defer func() {
		if got := recover(); got != "扩展异常" {
			t.Fatalf("运行边界未收到原始 panic: %v", got)
		}
	}()
	r.Context(t.Context(), stubContext{}, ContextEvent{})
}

func TestPromptContextAndToolResult(t *testing.T) {
	var r Registry
	r.OnSystemPrompt(func(_ context.Context, _ ExtensionContext, ev SystemPromptEvent) (SystemPromptEvent, error) {
		ev.Sections = append(ev.Sections, ai.PromptSection{Text: "补充"})
		return ev, nil
	})
	r.OnContext(func(_ context.Context, _ ExtensionContext, ev ContextEvent) (ContextEvent, error) {
		ev.Messages = ev.Messages[1:]
		return ev, nil
	})
	r.OnToolResult(func(_ context.Context, _ ExtensionContext, ev ToolResultEvent) (ToolResultEvent, error) {
		ev.Usage.Total = 0
		return ev, errors.New("处理失败")
	})
	r.OnToolResult(func(_ context.Context, _ ExtensionContext, ev ToolResultEvent) (ToolResultEvent, error) {
		return ToolResultEvent{ToolCallID: ev.ToolCallID, Usage: ev.Usage, StructuredContent: "完成", Terminate: true}, nil
	})
	ctx, ec := t.Context(), stubContext{}
	prompt := r.SystemPrompt(ctx, ec, SystemPromptEvent{Text: "导言"})
	if prompt.Text != "导言" || len(prompt.Sections) != 1 || prompt.Sections[0].Text != "补充" {
		t.Fatalf("系统提示词不符: %+v", prompt)
	}
	first, last := agent.WrapMessage(ai.NewUserText("旧")), agent.WrapMessage(ai.NewUserText("新"))
	messages := r.Context(ctx, ec, ContextEvent{Messages: []agent.AgentMessage{first, last}})
	if len(messages.Messages) != 1 || !reflect.DeepEqual(messages.Messages[0], last) {
		t.Fatalf("上下文不符: %+v", messages)
	}
	result := r.ToolResult(ctx, ec, ToolResultEvent{ToolCallID: "t1", Details: "原始结果", Usage: &ai.Usage{Total: 10}})
	if result.Usage == nil || result.Usage.Total != 10 {
		t.Fatalf("失败的转换不应修改用量: %+v", result.Usage)
	}
	if result.ToolCallID != "t1" || result.Details != nil || result.StructuredContent != "完成" || !result.Terminate {
		t.Fatalf("工具结果应整体替换: %+v", result)
	}
}
