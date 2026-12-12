package runtime

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/session"
)

func TestApprovalPolicy_Validate(t *testing.T) {
	validPolicies := []ApprovalPolicy{
		{},
		{Default: ApprovalAllow},
		{Default: ApprovalAsk},
		{Default: ApprovalDeny, Rules: map[string]ApprovalAction{"read": ApprovalAllow, "bash": ApprovalAsk}},
		{Rules: map[string]ApprovalAction{"write": ""}},
	}
	for i, p := range validPolicies {
		if err := p.Validate(); err != nil {
			t.Fatalf("case %d: expected valid policy, got %v", i, err)
		}
	}

	invalidPolicies := []ApprovalPolicy{
		{Default: ApprovalAction("auto")},
		{Default: ApprovalAsk, Rules: map[string]ApprovalAction{"read": ApprovalAction("reject")}},
		{Default: ApprovalAsk, Rules: map[string]ApprovalAction{"  ": ApprovalAllow}},
	}
	for i, p := range invalidPolicies {
		if err := p.Validate(); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("case %d: expected ErrInvalidConfig, got %v", i, err)
		}
		if _, err := p.buildApprover(nil); !errors.Is(err, ErrInvalidConfig) {
			t.Fatalf("case %d: buildApprover expected ErrInvalidConfig, got %v", i, err)
		}
	}
}

func TestApprovalPolicy_BuildApprover(t *testing.T) {
	ctx := context.Background()

	t.Run("empty default normalizes to ask and nil handler fails closed", func(t *testing.T) {
		p := ApprovalPolicy{}
		approver, err := p.buildApprover(nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		got, err := approver.Approve(ctx, session.ApprovalRequest{ToolName: "bash"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.Allow {
			t.Fatalf("expected fail-closed deny when handler is nil")
		}
	})

	t.Run("rule precedence and handler invocation", func(t *testing.T) {
		var handlerCalls atomic.Int32
		p := ApprovalPolicy{
			Default: ApprovalDeny,
			Rules: map[string]ApprovalAction{
				"read":  ApprovalAllow,
				"write": ApprovalAsk,
				"bash":  ApprovalDeny,
			},
		}
		approver, err := p.buildApprover(func(ctx context.Context, req session.ApprovalRequest) (session.Approval, error) {
			handlerCalls.Add(1)
			return session.Approval{Allow: true, Reason: "user confirmed"}, nil
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// allow 规则直接放行，不触发 handler
		got, err := approver.Approve(ctx, session.ApprovalRequest{ToolName: "read"})
		if err != nil || !got.Allow {
			t.Fatalf("read = (%+v, %v), want allow", got, err)
		}

		// deny 规则直接拒绝，不触发 handler
		got, err = approver.Approve(ctx, session.ApprovalRequest{ToolName: "bash"})
		if err != nil || got.Allow {
			t.Fatalf("bash = (%+v, %v), want deny", got, err)
		}

		// 未命中规则回退到 Default (deny)
		got, err = approver.Approve(ctx, session.ApprovalRequest{ToolName: "other"})
		if err != nil || got.Allow {
			t.Fatalf("other = (%+v, %v), want deny", got, err)
		}

		if handlerCalls.Load() != 0 {
			t.Fatalf("expected 0 handler calls for allow/deny rules, got %d", handlerCalls.Load())
		}

		// ask 规则触发 handler
		got, err = approver.Approve(ctx, session.ApprovalRequest{ToolName: "write"})
		if err != nil || !got.Allow || got.Reason != "user confirmed" {
			t.Fatalf("write = (%+v, %v), want allow with reason", got, err)
		}
		if handlerCalls.Load() != 1 {
			t.Fatalf("expected 1 handler call, got %d", handlerCalls.Load())
		}
	})

	t.Run("handler error fails closed", func(t *testing.T) {
		handlerErr := errors.New("prompt timeout")
		p := ApprovalPolicy{Default: ApprovalAsk}
		approver, err := p.buildApprover(func(context.Context, session.ApprovalRequest) (session.Approval, error) {
			// 即便误返回 Allow: true，遇到 error 也必须 fail-closed
			return session.Approval{Allow: true}, handlerErr
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		got, err := approver.Approve(ctx, session.ApprovalRequest{ToolName: "bash"})
		if !errors.Is(err, handlerErr) {
			t.Fatalf("expected handlerErr, got %v", err)
		}
		if got.Allow {
			t.Fatalf("expected Allow=false on handler error")
		}
	})

	t.Run("mutating source rules map does not affect compiled approver", func(t *testing.T) {
		rules := map[string]ApprovalAction{"read": ApprovalAllow}
		p := ApprovalPolicy{Default: ApprovalDeny, Rules: rules}
		approver, err := p.buildApprover(nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		rules["read"] = ApprovalDeny

		got, err := approver.Approve(ctx, session.ApprovalRequest{ToolName: "read"})
		if err != nil || !got.Allow {
			t.Fatalf("expected compiled approver to keep Allow, got (%+v, %v)", got, err)
		}
	})
}

func TestApprovalPolicy_ConcurrentApprove(t *testing.T) {
	p := ApprovalPolicy{
		Default: ApprovalAsk,
		Rules: map[string]ApprovalAction{
			"read": ApprovalAllow,
			"bash": ApprovalDeny,
		},
	}
	approver, err := p.buildApprover(func(context.Context, session.ApprovalRequest) (session.Approval, error) {
		return session.Approval{Allow: true}, nil
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx := context.Background()
			for j := 0; j < 50; j++ {
				if res, err := approver.Approve(ctx, session.ApprovalRequest{ToolName: "read"}); err != nil || !res.Allow {
					t.Errorf("read = (%+v, %v)", res, err)
				}
				if res, err := approver.Approve(ctx, session.ApprovalRequest{ToolName: "bash"}); err != nil || res.Allow {
					t.Errorf("bash = (%+v, %v)", res, err)
				}
				if res, err := approver.Approve(ctx, session.ApprovalRequest{ToolName: "write"}); err != nil || !res.Allow {
					t.Errorf("write = (%+v, %v)", res, err)
				}
			}
		}()
	}
	wg.Wait()
}
