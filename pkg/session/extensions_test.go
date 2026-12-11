package session

import (
	"context"
	"errors"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

func TestSystemPromptBuilders(t *testing.T) {
	state := SystemPromptState{SessionID: "s1", Tools: []ai.Tool{{Name: "read"}}}
	for _, tc := range []struct {
		name    string
		builder SystemPromptBuilder
		want    string
		wantErr bool
	}{
		{"static", StaticSystemPrompt("{{.SessionID}}"), "{{.SessionID}}", false},
		{"template", TemplateSystemPrompt("{{.SessionID}}: {{range .Tools}}{{.Name}}{{end}}"), "s1: read", false},
		{"parse error", TemplateSystemPrompt("{{"), "", true},
		{"render error", TemplateSystemPrompt("{{.Unknown}}"), "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.builder.Build(t.Context(), state)
			if (err != nil) != tc.wantErr || got.Text != tc.want {
				t.Fatalf("Build = (%q, %v)", got.Text, err)
			}
		})
	}
}

type approveFunc func(context.Context, ApprovalRequest) (Approval, error)

func (fn approveFunc) Approve(ctx context.Context, req ApprovalRequest) (Approval, error) {
	return fn(ctx, req)
}

func TestBeforeToolCallWithoutApprover(t *testing.T) {
	s, err := newSession(testOptions())
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.beforeToolCall(t.Context(), ToolCall{Name: "read"})
	if err != nil || got.Block {
		t.Fatalf("未配置审批器时应默认放行，实际: %+v, %v", got, err)
	}
}

func TestBeforeToolCall(t *testing.T) {
	failure := errors.New("internal approval service unavailable")
	const safeReason = "tool authorization failed"
	for _, tc := range []struct {
		name          string
		decision      ToolCallDecision
		hookErr       error
		hookPanic     bool
		approval      Approval
		approvalErr   error
		approvalPanic bool
		wantApproval  bool
		wantReason    string
	}{
		{name: "allowed", approval: Approval{Allow: true}, wantApproval: true},
		{name: "blocked", decision: ToolCallDecision{Block: true, Reason: "禁止写入", Terminate: true}, wantReason: "禁止写入"},
		{name: "extension error", hookErr: failure, decision: ToolCallDecision{Terminate: true}, wantReason: safeReason},
		{name: "extension panic", hookPanic: true, wantReason: safeReason},
		{name: "denied", approval: Approval{Reason: "拒绝"}, wantApproval: true, wantReason: "拒绝"},
		{name: "approval error", approvalErr: failure, wantApproval: true, wantReason: safeReason},
		{name: "approval panic", approvalPanic: true, wantApproval: true, wantReason: safeReason},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := testOptions()
			nextCalled := false
			opts.Extensions = []Extension{func(r Registrar) {
				r.OnToolCall(func(_ context.Context, _ ExtensionContext, ev ToolCallEvent) (ToolCallDecision, error) {
					ev.Arguments[0] = '!'
					if tc.hookPanic {
						panic(failure)
					}
					return tc.decision, tc.hookErr
				})
			}, func(r Registrar) {
				r.OnToolCall(func(context.Context, ExtensionContext, ToolCallEvent) (ToolCallDecision, error) {
					nextCalled = true
					return ToolCallDecision{}, nil
				})
			}}
			approvalCalled := false
			opts.Approver = approveFunc(func(_ context.Context, req ApprovalRequest) (Approval, error) {
				approvalCalled = true
				if req.ToolName != "write" || req.ToolCallID != "t1" || string(req.Arguments) != "{}" {
					t.Fatalf("审批请求不符: %+v", req)
				}
				if tc.approvalPanic {
					panic(failure)
				}
				return tc.approval, tc.approvalErr
			})
			s, err := newSession(opts)
			if err != nil {
				t.Fatal(err)
			}
			call := ToolCall{ID: "t1", Name: "write", Arguments: []byte("{}")}
			got, err := s.beforeToolCall(t.Context(), call)
			if nextCalled != tc.wantApproval {
				t.Fatalf("后续扩展调用 = %v，期望 %v", nextCalled, tc.wantApproval)
			}
			if approvalCalled != tc.wantApproval {
				t.Fatalf("审批器调用 = %v，期望 %v", approvalCalled, tc.wantApproval)
			}
			if got.Block != (tc.wantReason != "") || got.Reason != tc.wantReason || got.Terminate != tc.decision.Terminate {
				t.Fatalf("决策 = %+v, 错误 = %v", got, err)
			}
			if tc.wantReason == safeReason {
				if err == nil || err.Error() != safeReason || errors.Is(err, failure) {
					t.Fatalf("内部故障应返回脱敏错误，实际: %v", err)
				}
			} else if err != nil {
				t.Fatalf("正常审批不应返回错误: %v", err)
			}
			if string(call.Arguments) != "{}" {
				t.Fatal("拦截回调修改了原始参数")
			}
		})
	}
}

func TestExtensionRegistrationSnapshot(t *testing.T) {
	var saved Registrar
	opts := testOptions()
	opts.Extensions = []Extension{func(r Registrar) {
		saved = r
		r.OnInput(func(_ context.Context, _ ExtensionContext, ev InputEvent) (InputEvent, error) {
			ev.Text += "a"
			return ev, nil
		})
	}}
	s, err := newSession(opts)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		saved.OnInput(func(_ context.Context, _ ExtensionContext, ev InputEvent) (InputEvent, error) {
			ev.Text += "b"
			return ev, nil
		})
		saved.OnEvent(func(ExtensionContext, Event) { t.Error("会话收到了初始化后注册的事件回调") })
	}()
	s.ext.Input(t.Context(), s.extCtx, InputEvent{})
	<-done
	if got := s.ext.Input(t.Context(), s.extCtx, InputEvent{}); got.Text != "a" {
		t.Fatalf("初始化后的注册改变了会话输入: %q", got.Text)
	}
	s.notifyExtensions(AgentStart{})
}

func TestExtensionNotifications(t *testing.T) {
	var started, notified bool
	opts := testOptions()
	opts.Extensions = []Extension{func(r Registrar) {
		r.OnAgentStart(func(context.Context, ExtensionContext, StartEvent) error { return errors.New("通知失败") })
		r.OnAgentStart(func(_ context.Context, _ ExtensionContext, ev StartEvent) error {
			started = ev.Prompt
			return nil
		})
		r.OnEvent(func(ExtensionContext, Event) { panic("通知失败") })
		r.OnEvent(func(_ ExtensionContext, ev Event) { notified = ev.Type() == EventAgentStart })
	}}
	s, err := newSession(opts)
	if err != nil {
		t.Fatal(err)
	}
	s.ext.AgentStart(t.Context(), s.extCtx, StartEvent{Prompt: true})
	s.notifyExtensions(AgentStart{})
	if !started || !notified {
		t.Fatal("前一个通知失败不应中断后续通知")
	}
}
