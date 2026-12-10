package agent_test

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type funcInterceptor struct {
	agent.BaseInterceptor
	beforeToolCall func(ctx context.Context, call *agent.ToolCallRequest) (agent.Decision, error)
	afterToolCall  func(ctx context.Context, call *agent.ToolCallRequest, res agent.ToolResult) (agent.ToolResult, error)
	beforeRequest  func(ctx context.Context, req *ai.Request) (*ai.Request, error)
	beforeTurn     func(ctx context.Context, snap agent.TurnSnapshot) (*agent.TurnPatch, error)
	finishTurn     func(ctx context.Context, snap agent.TurnSnapshot) (agent.TurnDecision, error)
}

func (f funcInterceptor) BeforeToolCall(ctx context.Context, call *agent.ToolCallRequest) (agent.Decision, error) {
	if f.beforeToolCall != nil {
		return f.beforeToolCall(ctx, call)
	}
	return f.BaseInterceptor.BeforeToolCall(ctx, call)
}

func (f funcInterceptor) AfterToolCall(ctx context.Context, call *agent.ToolCallRequest, res agent.ToolResult) (agent.ToolResult, error) {
	if f.afterToolCall != nil {
		return f.afterToolCall(ctx, call, res)
	}
	return f.BaseInterceptor.AfterToolCall(ctx, call, res)
}

func (f funcInterceptor) BeforeRequest(ctx context.Context, req *ai.Request) (*ai.Request, error) {
	if f.beforeRequest != nil {
		return f.beforeRequest(ctx, req)
	}
	return f.BaseInterceptor.BeforeRequest(ctx, req)
}

func (f funcInterceptor) BeforeTurn(ctx context.Context, snap agent.TurnSnapshot) (*agent.TurnPatch, error) {
	if f.beforeTurn != nil {
		return f.beforeTurn(ctx, snap)
	}
	return f.BaseInterceptor.BeforeTurn(ctx, snap)
}

func (f funcInterceptor) FinishTurn(ctx context.Context, snap agent.TurnSnapshot) (agent.TurnDecision, error) {
	if f.finishTurn != nil {
		return f.finishTurn(ctx, snap)
	}
	return f.BaseInterceptor.FinishTurn(ctx, snap)
}

func TestChainEmptyAndNilInterceptors(t *testing.T) {
	ctx := context.Background()
	call := &agent.ToolCallRequest{ToolCallID: "c1", ToolName: "read"}
	origRes := agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: "ok"}}}
	origReq := &ai.Request{System: "sys"}

	for _, name := range []string{"empty", "all_nil"} {
		t.Run(name, func(t *testing.T) {
			var chain agent.Interceptor
			if name == "empty" {
				chain = agent.Chain()
			} else {
				chain = agent.Chain(nil, nil)
			}

			dec, err := chain.BeforeToolCall(ctx, call)
			if err != nil || dec.Block || dec.Terminate || dec.Reason != "" {
				t.Fatalf("BeforeToolCall 应零值放行，实际: (%+v, %v)", dec, err)
			}

			res, err := chain.AfterToolCall(ctx, call, origRes)
			if err != nil || !reflect.DeepEqual(res, origRes) {
				t.Fatalf("AfterToolCall 应保留原结果，实际: (%+v, %v)", res, err)
			}

			req, err := chain.BeforeRequest(ctx, origReq)
			if err != nil || req != origReq {
				t.Fatalf("BeforeRequest 应保留原请求，实际: (%+v, %v)", req, err)
			}

			patch, err := chain.BeforeTurn(ctx, agent.TurnSnapshot{TurnIndex: 1})
			if err != nil || patch != nil {
				t.Fatalf("BeforeTurn 应返回 (nil, nil)，实际: (%+v, %v)", patch, err)
			}

			td, err := chain.FinishTurn(ctx, agent.TurnSnapshot{TurnIndex: 1})
			if err != nil || td.End {
				t.Fatalf("FinishTurn 应返回不结束，实际: (%+v, %v)", td, err)
			}
		})
	}
}

func TestChainBeforeToolCallShortCircuitAndFailClosed(t *testing.T) {
	ctx := context.Background()

	t.Run("Block 立即短路后续拦截器", func(t *testing.T) {
		var order []string
		secondCalled := false

		chain := agent.Chain(
			funcInterceptor{
				beforeToolCall: func(_ context.Context, _ *agent.ToolCallRequest) (agent.Decision, error) {
					order = append(order, "first")
					return agent.Decision{}, nil
				},
			},
			funcInterceptor{
				beforeToolCall: func(_ context.Context, _ *agent.ToolCallRequest) (agent.Decision, error) {
					order = append(order, "second")
					return agent.Decision{Block: true, Reason: "denied by policy", Terminate: true}, nil
				},
			},
			funcInterceptor{
				beforeToolCall: func(_ context.Context, _ *agent.ToolCallRequest) (agent.Decision, error) {
					secondCalled = true
					return agent.Decision{}, nil
				},
			},
		)

		dec, err := chain.BeforeToolCall(ctx, &agent.ToolCallRequest{ToolName: "bash"})
		if err != nil {
			t.Fatalf("策略拒绝不应返回 error，实际: %v", err)
		}
		if secondCalled {
			t.Fatal("Block 后不应再调用后续拦截器")
		}
		if !dec.Block || dec.Reason != "denied by policy" || !dec.Terminate {
			t.Fatalf("Decision 保留错误: %+v", dec)
		}
		if !reflect.DeepEqual(order, []string{"first", "second"}) {
			t.Fatalf("调用顺序错误: %v", order)
		}
	})

	t.Run("报错按 fail-closed 阻断并短路", func(t *testing.T) {
		boom := errors.New("approver unavailable")
		afterBoomCalled := false

		chain := agent.Chain(
			funcInterceptor{
				beforeToolCall: func(_ context.Context, _ *agent.ToolCallRequest) (agent.Decision, error) {
					return agent.Decision{}, boom
				},
			},
			funcInterceptor{
				beforeToolCall: func(_ context.Context, _ *agent.ToolCallRequest) (agent.Decision, error) {
					afterBoomCalled = true
					return agent.Decision{}, nil
				},
			},
		)

		dec, err := chain.BeforeToolCall(ctx, &agent.ToolCallRequest{ToolName: "write"})
		if !errors.Is(err, boom) {
			t.Fatalf("期望返回原错误 boom，实际: %v", err)
		}
		if afterBoomCalled {
			t.Fatal("fail-closed 报错后应立即短路")
		}
		if !dec.Block || dec.Reason == "" {
			t.Fatalf("fail-closed 必须设置 Block=true 且带非空 Reason，实际: %+v", dec)
		}
	})

	t.Run("全部放行时保留 Terminate 标记", func(t *testing.T) {
		chain := agent.Chain(
			funcInterceptor{
				beforeToolCall: func(_ context.Context, _ *agent.ToolCallRequest) (agent.Decision, error) {
					return agent.Decision{Terminate: true}, nil
				},
			},
			funcInterceptor{
				beforeToolCall: func(_ context.Context, _ *agent.ToolCallRequest) (agent.Decision, error) {
					return agent.Decision{}, nil
				},
			},
		)

		dec, err := chain.BeforeToolCall(ctx, &agent.ToolCallRequest{ToolName: "handoff"})
		if err != nil || dec.Block || !dec.Terminate {
			t.Fatalf("期望放行且保留 Terminate=true，实际: (%+v, %v)", dec, err)
		}
	})
}

func TestChainAfterToolCallReplaceZeroAndFailOpen(t *testing.T) {
	ctx := context.Background()
	call := &agent.ToolCallRequest{ToolCallID: "c1", ToolName: "search"}
	seed := agent.ToolResult{
		Content:           []ai.Block{ai.TextBlock{Text: "raw"}},
		StructuredContent: json.RawMessage(`{"count":1}`),
	}

	t.Run("零值不改写，非零值整体替换", func(t *testing.T) {
		chain := agent.Chain(
			// 零值返回不改写，保持 seed。
			funcInterceptor{
				afterToolCall: func(_ context.Context, _ *agent.ToolCallRequest, res agent.ToolResult) (agent.ToolResult, error) {
					if len(res.StructuredContent) == 0 {
						t.Fatal("首个拦截器应看到原始 StructuredContent")
					}
					return agent.ToolResult{}, nil
				},
			},
			// 整体替换：只设 Content 不带回 StructuredContent 时，后者被覆盖清空。
			funcInterceptor{
				afterToolCall: func(_ context.Context, _ *agent.ToolCallRequest, _ agent.ToolResult) (agent.ToolResult, error) {
					return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: "redacted"}}}, nil
				},
			},
		)

		got, err := chain.AfterToolCall(ctx, call, seed)
		if err != nil {
			t.Fatalf("期望无错误，实际: %v", err)
		}
		if len(got.Content) != 1 || got.Content[0].(ai.TextBlock).Text != "redacted" {
			t.Fatalf("Content 未被替换: %+v", got)
		}
		if len(got.StructuredContent) != 0 {
			t.Fatalf("AfterToolCall 应整体替换结果，未带回的 StructuredContent 不应残留: %s", got.StructuredContent)
		}
	})

	t.Run("出错按 fail-open 保留先前结果并继续执行后续拦截器", func(t *testing.T) {
		thirdSawRaw := false
		chain := agent.Chain(
			funcInterceptor{
				afterToolCall: func(_ context.Context, _ *agent.ToolCallRequest, _ agent.ToolResult) (agent.ToolResult, error) {
					return agent.ToolResult{Content: []ai.Block{ai.TextBlock{Text: "corrupted"}}}, errors.New("plugin crashed")
				},
			},
			funcInterceptor{
				afterToolCall: func(_ context.Context, _ *agent.ToolCallRequest, res agent.ToolResult) (agent.ToolResult, error) {
					thirdSawRaw = len(res.Content) == 1 && res.Content[0].(ai.TextBlock).Text == "raw"
					return agent.ToolResult{}, nil
				},
			},
		)

		got, err := chain.AfterToolCall(ctx, call, seed)
		if err != nil {
			t.Fatalf("AfterToolCall fail-open 不应向上抛错，实际: %v", err)
		}
		if !thirdSawRaw {
			t.Fatal("报错后应保留出错前结果并继续传递给后续拦截器")
		}
		if len(got.Content) != 1 || got.Content[0].(ai.TextBlock).Text != "raw" {
			t.Fatalf("期望保留原结果 raw，实际: %+v", got)
		}
	})
}

func TestChainBeforeRequestReplaceAndFailOpen(t *testing.T) {
	ctx := context.Background()
	r0 := &ai.Request{System: "s0"}
	r1 := &ai.Request{System: "s1"}

	chain := agent.Chain(
		// 修改为 r1
		funcInterceptor{
			beforeRequest: func(_ context.Context, req *ai.Request) (*ai.Request, error) {
				if req != r0 {
					t.Fatalf("第一个拦截器应收到 r0")
				}
				return r1, nil
			},
		},
		// 出错按 fail-open 忽略，保留 r1
		funcInterceptor{
			beforeRequest: func(_ context.Context, req *ai.Request) (*ai.Request, error) {
				if req != r1 {
					t.Fatalf("第二个拦截器应看到 r1")
				}
				return &ai.Request{System: "bad"}, errors.New("temporary failure")
			},
		},
		// 返回 nil 表示不改写，保持 r1
		funcInterceptor{
			beforeRequest: func(_ context.Context, req *ai.Request) (*ai.Request, error) {
				if req != r1 {
					t.Fatalf("第三个拦截器应仍然看到 r1")
				}
				return nil, nil
			},
		},
	)

	got, err := chain.BeforeRequest(ctx, r0)
	if err != nil {
		t.Fatalf("BeforeRequest fail-open 不应返回 error，实际: %v", err)
	}
	if got != r1 {
		t.Fatalf("期望最终请求为 r1，实际: %+v", got)
	}
}

func TestChainBeforeTurnMergeAndFailOpen(t *testing.T) {
	ctx := context.Background()
	compactedMsgs := []ai.Message{ai.NewUserText("summary")}
	extraTools := []agent.Tool{&stubTool{name: "dynamic_tool"}}

	chain := agent.Chain(
		// 1. 模拟压缩替换 Messages
		funcInterceptor{
			beforeTurn: func(_ context.Context, _ agent.TurnSnapshot) (*agent.TurnPatch, error) {
				return &agent.TurnPatch{Messages: compactedMsgs}, nil
			},
		},
		// 2. 出错按 fail-open 忽略，后续应仍能看到 compactedMsgs
		funcInterceptor{
			beforeTurn: func(_ context.Context, _ agent.TurnSnapshot) (*agent.TurnPatch, error) {
				return &agent.TurnPatch{Tools: []agent.Tool{&stubTool{name: "broken"}}}, errors.New("ignore me")
			},
		},
		// 3. 模拟动态加载工具，同时校验 snap 已被前序 patch 更新
		funcInterceptor{
			beforeTurn: func(_ context.Context, snap agent.TurnSnapshot) (*agent.TurnPatch, error) {
				if len(snap.Messages) != 1 {
					t.Fatalf("后继拦截器应看到更新后的 Messages，实际长度: %d", len(snap.Messages))
				}
				return &agent.TurnPatch{Tools: extraTools}, nil
			},
		},
	)

	patch, err := chain.BeforeTurn(ctx, agent.TurnSnapshot{
		TurnIndex: 2,
		Messages:  []ai.Message{ai.NewUserText("m1"), ai.NewUserText("m2")},
	})
	if err != nil {
		t.Fatalf("BeforeTurn fail-open 不应返回 error，实际: %v", err)
	}
	if patch == nil || len(patch.Messages) != 1 || len(patch.Tools) != 1 || patch.Tools[0].Decl().Name != "dynamic_tool" {
		t.Fatalf("合并后的 TurnPatch 不符合预期: %+v", patch)
	}

	// 所有拦截器均返回 nil 时应返回 (nil, nil)
	noop := agent.Chain(agent.BaseInterceptor{}, agent.BaseInterceptor{})
	noopPatch, err := noop.BeforeTurn(ctx, agent.TurnSnapshot{})
	if err != nil || noopPatch != nil {
		t.Fatalf("无修改时应返回 (nil, nil)，实际: (%+v, %v)", noopPatch, err)
	}
}

func TestChainFinishTurnEndWinsAndFailOpen(t *testing.T) {
	ctx := context.Background()
	thirdCalled := false

	chain := agent.Chain(
		// 出错按 fail-open 视为不结束，继续往下走
		funcInterceptor{
			finishTurn: func(_ context.Context, _ agent.TurnSnapshot) (agent.TurnDecision, error) {
				return agent.TurnDecision{End: true}, errors.New("ignored error")
			},
		},
		// 正常返回 End=true 并立即短路
		funcInterceptor{
			finishTurn: func(_ context.Context, _ agent.TurnSnapshot) (agent.TurnDecision, error) {
				return agent.TurnDecision{End: true}, nil
			},
		},
		funcInterceptor{
			finishTurn: func(_ context.Context, _ agent.TurnSnapshot) (agent.TurnDecision, error) {
				thirdCalled = true
				return agent.TurnDecision{}, nil
			},
		},
	)

	td, err := chain.FinishTurn(ctx, agent.TurnSnapshot{TurnIndex: 1})
	if err != nil {
		t.Fatalf("FinishTurn fail-open 不应返回 error，实际: %v", err)
	}
	if !td.End {
		t.Fatal("应返回 End=true")
	}
	if thirdCalled {
		t.Fatal("End=true 后应立即短路后续拦截器")
	}
}
