package session

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

func TestSessionAbort(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	opts.Extensions = []Extension{func(r Registrar) {
		r.OnEvent(func(ec ExtensionContext, event Event) {
			if event.Type() == EventAgentStart {
				if err := ec.SendSteer("first"); err != nil {
					t.Error(err)
				}
				if err := ec.SendFollowUp("later"); err != nil {
					t.Error(err)
				}
			}
		})
	}}
	s := openSession(t, opts)
	if _, err := s.Prompt(ctx, Input{}); !errors.Is(err, ErrInvalidInput) {
		t.Fatal(err)
	}
	if _, err := s.Steer(ctx, Input{Text: "idle"}); !errors.Is(err, ErrNotRunning) {
		t.Fatal(err)
	}
	if _, err := s.Continue(ctx); !errors.Is(err, ErrInvalidState) {
		t.Fatal(err)
	}

	started := make(chan struct{})
	settling := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var queues []QueueUpdate
	s.Subscribe(func(_ context.Context, event Event) {
		switch e := event.(type) {
		case QueueUpdate:
			queues = append(queues, e)
		case AgentSettled:
			if s.State().IsStreaming || e.Err == nil || e.Err.Kind != RunErrorAborted {
				t.Error("取消结算状态异常", e.Err)
			}
			close(settling)
			<-release
		}
	})
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		if err := req.OnEvent(ctx, agent.AgentStart{}); err != nil {
			t.Error(err)
		}
		if len(req.PollSteering()) != 1 || len(req.PollFollowUp()) != 1 {
			t.Error("扩展入队未生效")
		}
		close(started)
		<-ctx.Done()
		if len(req.PollSteering()) != 0 || len(req.PollFollowUp()) != 0 {
			t.Error("取消后仍可拉取消息")
		}
		return agent.RunResult{Aborted: true}, ctx.Err()
	}
	caller, cancel := context.WithCancel(ctx)
	defer cancel()
	results := make(chan error, 2)
	for range 2 {
		go func() {
			_, err := s.Prompt(caller, Input{Text: "run"})
			results <- err
		}()
	}
	first, second := <-results, <-results
	if first != nil {
		first, second = second, first
	}
	if first != nil || !errors.Is(second, ErrBusy) {
		t.Fatal(first, second)
	}
	<-started
	cancel()
	if d, err := s.FollowUp(ctx, Input{Text: "pending"}); d != DispositionQueued || err != nil {
		t.Fatal(d, err)
	}
	if _, err := s.Entries(ctx, ""); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	aborted := make(chan error, 1)
	go func() { aborted <- s.Abort(ctx) }()
	<-settling
	if err := s.SetTools(ctx, nil); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	if _, err := s.Prompt(ctx, Input{Text: "again"}); !errors.Is(err, ErrBusy) {
		t.Fatal(err)
	}
	if err := s.WaitForIdle(caller); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	unblock()
	if err := <-aborted; err != nil {
		t.Fatal(err)
	}
	var runErr *RunError
	if err := s.WaitForIdle(ctx); !errors.As(err, &runErr) || runErr.Kind != RunErrorAborted {
		t.Fatal(err)
	}
	want := []QueueUpdate{{Steering: 1}, {Steering: 1, FollowUp: 1}, {FollowUp: 1}, {}, {FollowUp: 1}, {}}
	if !slices.Equal(queues, want) {
		t.Fatal(queues)
	}
	if entries, err := s.Entries(ctx, ""); err != nil || len(entries.Items) != 0 {
		t.Fatal(entries, err)
	}
}

type countingStore struct {
	store.Store
	closes int
}

func (st *countingStore) Close() error {
	st.closes++
	return st.Store.Close()
}

func TestCloseWaitsForSettlement(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	st := &countingStore{Store: opts.Store}
	opts.Store = st
	s := openSession(t, opts)
	started := make(chan struct{})
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		if _, err := playEvents(ctx, req, agent.AgentStart{}, agent.MessageUpdate{Partial: reply("a")}, agent.MessageUpdate{Partial: reply("ab")}); err != nil {
			t.Error(err)
		}
		close(started)
		<-ctx.Done()
		return agent.RunResult{Aborted: true}, ctx.Err()
	}
	var events []EventType
	s.Subscribe(func(_ context.Context, event Event) {
		events = append(events, event.Type())
		if event.Type() == EventAgentSettled {
			if _, err := st.Header(ctx); err != nil {
				t.Error("回调结束前存储已关闭", err)
			}
		}
	})
	if _, err := s.Prompt(ctx, Input{Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	<-started
	for range 2 {
		if err := s.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
	want := []EventType{EventAgentStart, EventMessageStart, EventMessageEnd, EventMessageUpdate, EventMessageUpdate, EventAgentSettled}
	if !slices.Equal(events, want) || st.closes != 1 {
		t.Fatal(events, st.closes)
	}
	if _, err := s.Prompt(ctx, Input{Text: "again"}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
}

type namedTestTool struct{ name string }

func (n namedTestTool) Declaration() ai.Tool {
	return ai.Tool{Name: n.name, Parameters: json.RawMessage(`{"type":"object"}`)}
}

func (n namedTestTool) Execute(context.Context, agent.ToolCall, func(agent.PartialResult)) (agent.ToolResult, error) {
	return agent.ToolResult{}, nil
}

func TestScheduleTools_IdleAndInvalid(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	s := openSession(t, opts)
	defer func() { _ = s.Close(ctx) }()

	if err := s.ScheduleTools(ctx, []Tool{nil}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("ScheduleTools(nil) = %v, want ErrInvalidOptions", err)
	}
	if err := s.ScheduleTools(ctx, []Tool{namedTestTool{"dup"}, namedTestTool{"dup"}}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("ScheduleTools(dup) = %v, want ErrInvalidOptions", err)
	}

	var events [][]string
	s.Subscribe(func(_ context.Context, ev Event) {
		if tc, ok := ev.(ToolsChanged); ok {
			events = append(events, tc.Tools)
		}
	})

	if err := s.ScheduleTools(ctx, []Tool{namedTestTool{"alpha"}, namedTestTool{"beta"}}); err != nil {
		t.Fatalf("ScheduleTools idle failed: %v", err)
	}
	if got := s.State().Tools; !slices.Equal(got, []string{"alpha", "beta"}) {
		t.Fatalf("State().Tools = %v, want [alpha beta]", got)
	}
	if len(events) != 1 || !slices.Equal(events[0], []string{"alpha", "beta"}) {
		t.Fatalf("ToolsChanged events = %v, want [[alpha beta]]", events)
	}

	// 支持传入 nil/空切片清空工具集。
	if err := s.ScheduleTools(ctx, nil); err != nil {
		t.Fatalf("ScheduleTools(nil slice) failed: %v", err)
	}
	if got := s.State().Tools; len(got) != 0 {
		t.Fatalf("State().Tools after clear = %v, want empty", got)
	}
}

func TestScheduleTools_DuringRunNextTurnAndFinishRun(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	opts.Tools = []Tool{namedTestTool{"init_tool"}}
	s := openSession(t, opts)
	defer func() { _ = s.Close(ctx) }()

	var toolChanges [][]string
	s.Subscribe(func(_ context.Context, ev Event) {
		if tc, ok := ev.(ToolsChanged); ok {
			toolChanges = append(toolChanges, tc.Tools)
		}
	})

	// 场景 1：运行中跨轮次更新（在 PrepareNextTurn 生效）。
	running := make(chan struct{})
	proceedNextTurn := make(chan struct{})
	var nextTurnTools []string
	var nextTurnMessagesNil bool
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		close(running)
		<-proceedNextTurn
		next, err := req.PrepareNextTurn(ctx, agent.TurnSnapshot{
			TurnIndex:   0,
			ToolResults: []agent.ToolResult{{}},
		})
		if err != nil {
			return agent.RunResult{}, err
		}
		if next.Context != nil {
			nextTurnMessagesNil = next.Context.Messages == nil
			for _, tl := range next.Context.Tools {
				nextTurnTools = append(nextTurnTools, tl.Declaration().Name)
			}
		}
		return agent.RunResult{FinalAssistant: reply("done")}, nil
	}

	if _, err := s.Prompt(ctx, Input{Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	<-running
	// 连续调用多次只保留最新一次。
	if err := s.ScheduleTools(ctx, []Tool{namedTestTool{"stale_tool"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.ScheduleTools(ctx, []Tool{namedTestTool{"turn2_tool"}}); err != nil {
		t.Fatal(err)
	}
	// 运行中现有 SetTools 语义保持 ErrBusy 不变。
	if err := s.SetTools(ctx, []Tool{namedTestTool{"busy_err"}}); !errors.Is(err, ErrBusy) {
		t.Fatalf("SetTools while running = %v, want ErrBusy", err)
	}
	close(proceedNextTurn)
	if err := s.WaitForIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(nextTurnTools, []string{"turn2_tool"}) || !nextTurnMessagesNil {
		t.Fatalf("nextTurnTools=%v messagesNil=%v", nextTurnTools, nextTurnMessagesNil)
	}
	if got := s.State().Tools; !slices.Equal(got, []string{"turn2_tool"}) {
		t.Fatalf("State().Tools = %v, want [turn2_tool]", got)
	}

	// 场景 2：单轮直接结束（未触发 PrepareNextTurn 工具轮次），在 FinishRun 回到空闲前生效。
	running2 := make(chan struct{})
	finish2 := make(chan struct{})
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		close(running2)
		<-finish2
		return agent.RunResult{FinalAssistant: reply("done2")}, nil
	}
	if _, err := s.Prompt(ctx, Input{Text: "hi2"}); err != nil {
		t.Fatal(err)
	}
	<-running2
	if err := s.ScheduleTools(ctx, []Tool{namedTestTool{"final_tool"}}); err != nil {
		t.Fatal(err)
	}
	close(finish2)
	if err := s.WaitForIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if got := s.State().Tools; !slices.Equal(got, []string{"final_tool"}) {
		t.Fatalf("State().Tools after single-turn finish = %v, want [final_tool]", got)
	}
	if len(toolChanges) < 2 || !slices.Equal(toolChanges[len(toolChanges)-1], []string{"final_tool"}) {
		t.Fatalf("expected final ToolsChanged event, got %v", toolChanges)
	}
}

func TestScheduleTools_DuringPhaseChangingAndConcurrentStress(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	s := openSession(t, opts)
	defer func() { _ = s.Close(ctx) }()

	// 场景 1：其它变更路径（phaseChanging）期间调用 ScheduleTools，结束变更回到空闲时必须自动排空生效。
	endOtherChange, err := s.life.TryBeginChange(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.ScheduleTools(ctx, []Tool{namedTestTool{"after_changing"}}); err != nil {
		t.Fatal(err)
	}
	endOtherChange()
	if got := s.State().Tools; !slices.Equal(got, []string{"after_changing"}) {
		t.Fatalf("State().Tools after phaseChanging = %v, want [after_changing]", got)
	}

	// 场景 2：多协程高频并发覆盖，验证零竞态与最终一致性。
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 25 {
				name := "t"
				if id == 0 && i == 24 {
					name = "winner_candidate"
				}
				if err := s.ScheduleTools(ctx, []Tool{namedTestTool{name}}); err != nil {
					t.Errorf("concurrent ScheduleTools failed: %v", err)
				}
			}
		}(g)
	}
	wg.Wait()
	if err := s.ScheduleTools(ctx, []Tool{namedTestTool{"settled_final"}}); err != nil {
		t.Fatal(err)
	}
	if got := s.State().Tools; !slices.Equal(got, []string{"settled_final"}) {
		t.Fatalf("State().Tools after concurrent stress = %v, want [settled_final]", got)
	}
}
