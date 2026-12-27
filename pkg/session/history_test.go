package session

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type catalog struct{ ai.Provider }

func (catalog) ID() ai.ProviderID { return "local" }
func (catalog) ChatModels() []*ai.Model {
	return []*ai.Model{{BaseModel: ai.BaseModel{Provider: "local", ID: "new", Headers: map[string]string{"key": "value"}}}}
}

func TestFirstCommitAndReopen(t *testing.T) {
	ctx := t.Context()
	opts, path := sessionOptions(t)
	opts.Models = ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{catalog{}}})
	s := openSession(t, opts)
	model := catalog{}.ChatModels()[0]
	if err := s.SetModel(ctx, model); err != nil {
		t.Fatal(err)
	}
	model.Headers["key"] = "changed"
	for _, level := range []ThinkingLevel{ai.ThinkingLow, ai.ThinkingHigh} {
		if err := s.SetThinkingLevel(ctx, level); err != nil {
			t.Fatal(err)
		}
	}
	s.Subscribe(func(_ context.Context, event Event) {
		if e, ok := event.(MessageStart); ok {
			standardMessage(e.Message).(*ai.UserMessage).Content = nil
		}
	})
	var events []EventType
	s.Subscribe(func(ctx context.Context, event Event) {
		events = append(events, event.Type())
		if e, ok := event.(MessageEnd); ok {
			items, err := opts.Store.Entries(ctx, "")
			if err != nil {
				t.Error(err)
			}
			switch m := standardMessage(e.Message).(type) {
			case *ai.UserMessage:
				if len(m.Content) != 1 || len(items) != 0 {
					t.Error("用户输入未隔离或过早落盘")
				}
			case *ai.AssistantMessage:
				if len(items) != 4 || s.State().LeafID != items[3].Base().ID {
					t.Error("助手消息发出时尚未完成提交")
				}
			}
		}
	})
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		if req.Model.Headers["key"] != "value" {
			t.Error("切换模型未复制配置")
		}
		return playEvents(ctx, req, agent.AgentStart{}, agent.TurnStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))}, agent.TurnEnd{}, agent.AgentEnd{})
	}
	if _, err := s.Prompt(ctx, Input{Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	if err := s.WaitForIdle(ctx); err != nil {
		t.Fatal(err)
	}
	want := []EventType{EventAgentStart, EventMessageStart, EventMessageEnd, EventTurnStart, EventMessageEnd, EventTurnEnd, EventAgentSettled}
	if !slices.Equal(events, want) {
		t.Fatal(events)
	}
	if err := s.SetTools(ctx, []Tool{declaredTool{}}); err != nil {
		t.Fatal(err)
	}
	state := s.State()
	state.Model.Headers["key"] = "modified"
	state.Tools[0] = "changed"
	if got := s.State(); got.Tools[0] != "lookup" || got.Model.Headers["key"] != "value" {
		t.Fatal("状态副本泄露")
	}
	if err := s.Close(ctx); err != nil {
		t.Fatal(err)
	}

	st, err := jsonl.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	opts.Store = st
	reopened := openSession(t, opts)
	got := reopened.State()
	if got.Model.ID != "new" || got.ThinkingLevel != ai.ThinkingHigh || got.LeafID != state.LeafID || len(got.Tools) != 0 {
		t.Fatal(got)
	}
	history, err := reopened.ActivePath(ctx)
	if err != nil || len(history.Items) != 4 {
		t.Fatal(history, err)
	}
	for i, e := range history.Items {
		if i > 0 && e.Base().ParentID != history.Items[i-1].Base().ID {
			t.Fatal("父节点错误", i)
		}
	}
	if history.Items[0].Type() != store.EntryTypeModelChange || history.Items[1].Type() != store.EntryTypeThinkingLevelChange {
		t.Fatal("配置未合并")
	}
	history.Items[2].(*store.MessageEntry).Payload[0] = 'x'
	tail, err := reopened.Entries(ctx, history.Items[1].Base().ID)
	if err != nil || len(tail.Items) != 2 || !json.Valid(tail.Items[0].(*store.MessageEntry).Payload) {
		t.Fatal(tail, err)
	}
	if _, err := reopened.Continue(ctx); !errors.Is(err, ErrInvalidState) {
		t.Fatal(err)
	}
	if err := reopened.SetThinkingLevel(ctx, ai.ThinkingOff); err != nil {
		t.Fatal(err)
	}
	if delta, err := st.Entries(ctx, state.LeafID); err != nil || len(delta) != 1 || delta[0].Type() != store.EntryTypeThinkingLevelChange {
		t.Fatal(delta, err)
	}
}

type failingStore struct {
	store.Store
	failure error
}

func (st *failingStore) Append(ctx context.Context, e store.Entry) error {
	if m, ok := e.(*store.MessageEntry); ok && m.Role == string(ai.RoleAssistant) && st.failure != nil {
		return st.failure
	}
	return st.Store.Append(ctx, e)
}

func TestPartialCommit(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	st := &failingStore{Store: opts.Store, failure: errors.New("write failed")}
	opts.Store = st
	s := openSession(t, opts)
	if err := s.SetThinkingLevel(ctx, ai.ThinkingHigh); err != nil {
		t.Fatal(err)
	}
	var settled *RunError
	var ends []string
	s.Subscribe(func(_ context.Context, event Event) {
		switch e := event.(type) {
		case AgentSettled:
			settled = e.Err
		case MessageEnd:
			ends = append(ends, e.Message.AgentRole())
		}
	})
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))})
	}
	if _, err := s.Prompt(ctx, Input{Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	var runErr *RunError
	if err := s.WaitForIdle(ctx); !errors.As(err, &runErr) || runErr.Kind != RunErrorStorage || !errors.Is(err, st.failure) {
		t.Fatal(err)
	}
	if settled == nil || settled.Kind != RunErrorStorage || !slices.Equal(ends, []string{"user"}) {
		t.Fatal(settled, ends)
	}
	prefix, err := st.Entries(ctx, "")
	if err != nil || len(prefix) != 2 || s.State().LeafID != prefix[1].Base().ID || s.history.HasCommittedAssistant() || s.history.UncommittedLen() != 1 {
		t.Fatal("部分提交状态错误", prefix, err)
	}
	st.failure = nil
	if _, err := s.Continue(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.WaitForIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if items, err := st.Entries(ctx, ""); err != nil || len(items) != 3 || !s.history.HasCommittedAssistant() {
		t.Fatal("重复提交了配置或失败后缀", items, err)
	}
}

func TestContinueActiveBranch(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	opts.MessageRoles = []MessageRole{noteRole()}
	for _, e := range []store.Entry{
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "root"}, Role: "note", Payload: json.RawMessage("{}")},
		&store.ModelChangeEntry{BaseEntry: store.BaseEntry{ID: "other", ParentID: "root"}, ModelID: "unavailable"},
		&store.BranchSummaryEntry{BaseEntry: store.BaseEntry{ID: "branch", ParentID: "root"}, Summary: "summary"},
		&store.CustomMessageEntry{BaseEntry: store.BaseEntry{ID: "leaf", ParentID: "branch"}, Content: []ai.Content{ai.TextContent{Text: "custom"}}},
	} {
		if err := opts.Store.Append(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	s := openSession(t, opts)
	tree, err := s.Tree(ctx)
	if err != nil || len(tree) != 1 || len(tree[0].Children) != 2 || tree[0].Children[1].Entry.Base().ID != "branch" {
		t.Fatal(tree, err)
	}
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		msgs := req.ConvertToLlm(req.Messages)
		if len(msgs) != 3 || req.Messages[0].AgentRole() != "note" || msgs[1].(*ai.UserMessage).Content[0].(ai.TextContent).Text != "summary" {
			t.Error("激活分支重放错误", msgs)
		}
		call := &ai.AssistantMessage{StopReason: ai.StopReasonToolUse, Content: []ai.Content{ai.ToolCall{ID: "t1", Name: "lookup", Arguments: json.RawMessage("{}")}}}
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(call)})
	}
	if _, err := s.Continue(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.WaitForIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Continue(ctx); !errors.Is(err, ErrInvalidState) {
		t.Fatal("不应重放未配对的工具调用", err)
	}
}

func TestContinuePairedToolResult(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	s := openSession(t, opts)

	call := &ai.AssistantMessage{
		StopReason: ai.StopReasonToolUse,
		Content:    []ai.Content{ai.ToolCall{ID: "t1", Name: "lookup", Arguments: json.RawMessage("{}")}},
	}
	toolRes := &ai.ToolResultMessage{
		ToolCallID: "t1",
		ToolName:   "lookup",
		Content:    []ai.Content{ai.TextContent{Text: "tool output"}},
	}

	// 首轮产出已配对的 ToolCall + ToolResultMessage 后停止，模拟续跑前状态。
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		return playEvents(ctx, req,
			agent.AgentStart{},
			agent.MessageEnd{Message: agent.WrapMessage(call)},
			agent.MessageEnd{Message: agent.WrapMessage(toolRes)},
			agent.AgentEnd{},
		)
	}
	if _, err := s.Prompt(ctx, Input{Text: "run tool"}); err != nil {
		t.Fatal(err)
	}
	if err := s.WaitForIdle(ctx); err != nil {
		t.Fatal(err)
	}

	// 已配对 ToolCall + ToolResultMessage 允许调用 Continue 续跑。
	continued := false
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		continued = true
		msgs := req.ConvertToLlm(req.Messages)
		if len(msgs) != 3 {
			t.Errorf("expected 3 replayed messages (user, toolCall, toolResult), got %d", len(msgs))
		} else if tr, ok := msgs[2].(*ai.ToolResultMessage); !ok || tr.ToolCallID != "t1" {
			t.Errorf("expected last replayed message to be paired ToolResultMessage t1, got %T %+v", msgs[2], msgs[2])
		}
		return playEvents(ctx, req,
			agent.AgentStart{},
			agent.MessageEnd{Message: agent.WrapMessage(reply("done"))},
			agent.AgentEnd{},
		)
	}
	if d, err := s.Continue(ctx); err != nil || d != DispositionStarted {
		t.Fatalf("Continue after paired tool result = (%v, %v), want (started, nil)", d, err)
	}
	if err := s.WaitForIdle(ctx); err != nil {
		t.Fatal(err)
	}
	if !continued {
		t.Fatal("expected Continue to invoke runAgent")
	}
	if _, err := s.Continue(ctx); !errors.Is(err, ErrInvalidState) {
		t.Fatalf("Continue after final stop = %v, want ErrInvalidState", err)
	}
}

func TestOpenUnavailableModel(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	if err := opts.Store.Append(ctx, &store.ModelChangeEntry{BaseEntry: store.BaseEntry{ID: "model"}, ModelID: "missing"}); err != nil {
		t.Fatal(err)
	}
	s, err := Open(ctx, opts)
	if !errors.Is(err, ErrModelUnavailable) {
		t.Fatalf("期望 ErrModelUnavailable, 实际 s=%v err=%v", s, err)
	}
}

// 用户消息落盘时触发取消，模拟关闭和首轮提交同时发生。
type cancelOnInputStore struct {
	store.Store
	cancel func()
}

func (st *cancelOnInputStore) Append(ctx context.Context, entry store.Entry) error {
	if err := st.Store.Append(ctx, entry); err != nil {
		return err
	}
	if m, ok := entry.(*store.MessageEntry); ok && m.Role == string(ai.RoleUser) {
		st.cancel()
	}
	return nil
}

func TestCancelDuringFirstCommit(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	st := &cancelOnInputStore{Store: opts.Store}
	opts.Store = st
	s := openSession(t, opts)
	st.cancel = s.extCtx.RequestAbort
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		truncated := reply("partial")
		truncated.StopReason = ai.StopReasonLength
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(truncated)})
	}
	if _, err := s.Prompt(ctx, Input{Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	var runErr *RunError
	if err := s.WaitForIdle(ctx); !errors.As(err, &runErr) || runErr.Kind != RunErrorAborted {
		t.Fatal(err)
	}
	items, err := st.Entries(ctx, "")
	if err != nil || len(items) != 2 || items[1].(*store.MessageEntry).Role != string(ai.RoleAssistant) {
		t.Fatal("取消截断了已开始的提交", items, err)
	}
}

func TestCancelBeforeFirstCommit(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	s := openSession(t, opts)
	var reasons []ai.StopReason
	s.Subscribe(func(_ context.Context, event Event) {
		switch e := event.(type) {
		case MessageEnd:
			if m, ok := standardMessage(e.Message).(*ai.AssistantMessage); ok {
				reasons = append(reasons, m.StopReason)
			}
		case TurnEnd:
			reasons = append(reasons, e.Message.StopReason)
		}
	})
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		start := agent.MessageStart{Message: agent.WrapMessage(&ai.AssistantMessage{StopReason: ai.StopReasonPending})}
		if _, err := playEvents(ctx, req, agent.AgentStart{}, agent.TurnStart{}, start); err != nil {
			return agent.RunResult{}, err
		}
		s.extCtx.RequestAbort()
		late := reply("late")
		return playEvents(ctx, req, agent.MessageEnd{Message: agent.WrapMessage(late)}, agent.TurnEnd{Message: late}, agent.AgentEnd{})
	}
	if _, err := s.Prompt(ctx, Input{Text: "hello"}); err != nil {
		t.Fatal(err)
	}
	var runErr *RunError
	if err := s.WaitForIdle(ctx); !errors.As(err, &runErr) || runErr.Kind != RunErrorAborted {
		t.Fatal(err)
	}
	if !slices.Equal(reasons, []ai.StopReason{ai.StopReasonAborted, ai.StopReasonAborted}) {
		t.Fatal("取消前未提交的回复应按中止结算", reasons)
	}
	if items, err := opts.Store.Entries(ctx, ""); err != nil || len(items) != 0 {
		t.Fatal(items, err)
	}
}

func TestBranchState_UnregisteredAssistantModelKeepsDefault(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	assistantPayload, err := json.Marshal(&ai.AssistantMessage{
		Provider:   "retired-provider",
		Model:      "retired-model",
		StopReason: ai.StopReasonStop,
		Content:    []ai.Content{ai.TextContent{Text: "hi"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range []store.Entry{
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "u1"}, Role: string(ai.RoleUser), Payload: json.RawMessage(`{"content":[{"type":"text","text":"hello"}]}`)},
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "a1", ParentID: "u1"}, Role: string(ai.RoleAssistant), Payload: assistantPayload},
	} {
		if err := opts.Store.Append(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	s := openSession(t, opts)
	got := s.State().Model
	if got == nil || got.ID != opts.Model.ID {
		t.Fatalf("expected default model %q when assistant model is unregistered, got %+v", opts.Model.ID, got)
	}
}

func TestOpen_OverrideRestoredModel(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	newModel := &ai.Model{BaseModel: ai.BaseModel{ID: "new-active", Provider: "test"}}
	if err := opts.Store.Append(ctx, &store.ModelChangeEntry{
		BaseEntry: store.BaseEntry{ID: "mc1"},
		Provider:  opts.Model.Provider,
		ModelID:   opts.Model.ID,
	}); err != nil {
		t.Fatal(err)
	}
	opts.Model = newModel
	opts.OverrideRestoredModel = true
	s := openSession(t, opts)
	if got := s.State().Model; got == nil || got.ID != "new-active" {
		t.Fatalf("expected overridden model new-active, got %+v", got)
	}
}

func TestRawMessages_PaginationAndBusyBypass(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	entries := []store.Entry{
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "m1"}, Role: string(ai.RoleUser), Payload: json.RawMessage(`{"content":[{"type":"text","text":"1"}]}`)},
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "m2", ParentID: "m1"}, Role: string(ai.RoleAssistant), Payload: json.RawMessage(`{"content":[{"type":"text","text":"2"}]}`)},
		&store.CompactionEntry{BaseEntry: store.BaseEntry{ID: "c1", ParentID: "m2"}, Summary: "compacted", FirstKeptEntryID: "m3"},
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "m3", ParentID: "c1"}, Role: string(ai.RoleUser), Payload: json.RawMessage(`{"content":[{"type":"text","text":"3"}]}`)},
		&store.MessageEntry{BaseEntry: store.BaseEntry{ID: "m4", ParentID: "m3"}, Role: string(ai.RoleAssistant), Payload: json.RawMessage(`{"content":[{"type":"text","text":"4"}]}`)},
	}
	for _, e := range entries {
		if err := opts.Store.Append(ctx, e); err != nil {
			t.Fatal(err)
		}
	}
	s := openSession(t, opts)

	page1, err := s.RawMessages(ctx, RawMessagePageOptions{Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if !page1.HasMore || page1.NextBefore != "m3" || len(page1.Items) != 2 || page1.Items[0].ID != "m3" || page1.Items[1].ID != "m4" {
		t.Fatalf("unexpected page1: %+v", page1)
	}

	page2, err := s.RawMessages(ctx, RawMessagePageOptions{BeforeID: page1.NextBefore, Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if page2.HasMore || page2.NextBefore != "" || len(page2.Items) != 2 || page2.Items[0].ID != "m1" || page2.Items[1].ID != "m2" {
		t.Fatalf("unexpected page2: %+v", page2)
	}

	// 验证流式运行期调用 RawMessages 不返回 ErrBusy。
	started := make(chan struct{})
	release := make(chan struct{})
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		close(started)
		<-release
		return playEvents(ctx, req, agent.AgentStart{}, agent.MessageEnd{Message: agent.WrapMessage(reply("ok"))})
	}
	if _, err := s.Prompt(ctx, Input{Text: "busy"}); err != nil {
		t.Fatal(err)
	}
	<-started
	if _, err := s.ActivePath(ctx); !errors.Is(err, ErrBusy) {
		t.Fatalf("expected ActivePath ErrBusy while running, got %v", err)
	}
	duringRun, err := s.RawMessages(ctx, RawMessagePageOptions{Limit: 1})
	if err != nil || len(duringRun.Items) != 1 {
		t.Fatalf("RawMessages should succeed while running, got items=%d err=%v", len(duringRun.Items), err)
	}
	close(release)
	if err := s.WaitForIdle(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestBeforeNextTurn_QuotaAbort(t *testing.T) {
	ctx := t.Context()
	opts, _ := sessionOptions(t)
	quotaErr := errors.New("daily token quota exceeded")
	opts.BeforeNextTurn = func(_ context.Context, _ agent.TurnSnapshot) error {
		return quotaErr
	}
	s := openSession(t, opts)
	turnCount := 0
	s.runAgent = func(ctx context.Context, req agent.RunRequest) (agent.RunResult, error) {
		turnCount++
		call := &ai.AssistantMessage{
			StopReason: ai.StopReasonToolUse,
			Content:    []ai.Content{ai.ToolCall{ID: "tc1", Name: "lookup", Arguments: json.RawMessage("{}")}},
		}
		snapshot := agent.TurnSnapshot{TurnIndex: 0, Message: call, ToolResults: []ToolResult{{}}}
		if _, err := playEvents(ctx, req, agent.AgentStart{}, agent.TurnStart{}, agent.MessageEnd{Message: agent.WrapMessage(call)}, agent.TurnEnd{Message: call}); err != nil {
			return agent.RunResult{}, err
		}
		_, err := req.PrepareNextTurn(ctx, snapshot)
		return agent.RunResult{}, err
	}
	if _, err := s.Prompt(ctx, Input{Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	var runErr *RunError
	if err := s.WaitForIdle(ctx); !errors.As(err, &runErr) || !errors.Is(err, quotaErr) {
		t.Fatalf("expected quotaErr wrapped in RunError, got %v", err)
	}
	if turnCount != 1 {
		t.Fatalf("expected exactly 1 turn before abort, got %d", turnCount)
	}
}
