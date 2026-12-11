package session

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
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
