package session

import (
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

type hsProvider struct {
	ai.Provider
	models []*ai.Model
}

func (p hsProvider) ID() ai.ProviderID       { return "test" }
func (p hsProvider) ChatModels() []*ai.Model { return p.models }

func newTestHistoryDeps(t *testing.T) (store.Store, *ai.Models, *ai.Model, *ai.Model) {
	t.Helper()
	st, err := jsonl.Create(t.Context(), filepath.Join(t.TempDir(), "session.jsonl"), store.SessionHeader{Version: 1, ID: "hs-test"})
	if err != nil {
		t.Fatalf("jsonl.Create: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })
	m1 := &ai.Model{BaseModel: ai.BaseModel{Provider: "test", ID: "m1"}, ContextWindow: 4096}
	m2 := &ai.Model{BaseModel: ai.BaseModel{Provider: "test", ID: "m2"}, ContextWindow: 8192}
	models := ai.NewModels(ai.ModelsOptions{Providers: []ai.Provider{hsProvider{models: []*ai.Model{m1, m2}}}})
	return st, models, m1, m2
}

func TestHistoryStore_RestoreAndConfigProjection(t *testing.T) {
	ctx := t.Context()
	st, models, m1, m2 := newTestHistoryDeps(t)

	hs := newHistoryStore(st, models, m1, ai.ThinkingOff, nil, nil)
	if err := hs.Restore(ctx); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	if hs.SessionID() == "" {
		t.Fatal("expected non-empty SessionID after Restore")
	}

	// 首轮有效回复前切换模型/思考级别只更新内存，不写 Store。
	if _, err := hs.SetModel(ctx, m2); err != nil {
		t.Fatalf("SetModel: %v", err)
	}
	if _, err := hs.SetThinkingLevel(ctx, ai.ThinkingHigh); err != nil {
		t.Fatalf("SetThinkingLevel: %v", err)
	}
	if got := hs.Model(); got == nil || got.ID != "m2" {
		t.Fatalf("Model = %v, want m2", got)
	}
	if entries, _ := st.Entries(ctx, ""); len(entries) != 0 {
		t.Fatalf("expected 0 persisted entries before first committed assistant, got %d", len(entries))
	}

	// 提交一条有效回复后，再切换模型应持久化 ModelChangeEntry。
	if err := hs.RecordMessage(ctx, agent.WrapMessage(&ai.UserMessage{Content: []ai.Content{ai.TextContent{Text: "hi"}}})); err != nil {
		t.Fatalf("RecordMessage user: %v", err)
	}
	if hs.HasCommittedAssistant() || hs.UncommittedLen() != 1 {
		t.Fatalf("expected 1 uncommitted entry before assistant reply")
	}
	if err := hs.RecordMessage(ctx, agent.WrapMessage(&ai.AssistantMessage{
		StopReason: ai.StopReasonStop,
		Content:    []ai.Content{ai.TextContent{Text: "hello"}},
	})); err != nil {
		t.Fatalf("RecordMessage assistant: %v", err)
	}
	if !hs.HasCommittedAssistant() || hs.UncommittedLen() != 0 {
		t.Fatalf("expected committed assistant and empty uncommitted")
	}
	if _, err := hs.SetModel(ctx, m1); err != nil {
		t.Fatalf("SetModel after commit: %v", err)
	}
	entries, _ := st.Entries(ctx, "")
	if len(entries) != 3 || entries[2].Type() != store.EntryTypeModelChange {
		t.Fatalf("expected ModelChangeEntry as 3rd entry, got %v", entries)
	}

	// Snapshot 应在单次锁内返回一致视图。
	snap := hs.Snapshot()
	if snap.SessionID != "hs-test" || snap.Model.ID != "m1" || snap.ThinkingLevel != ai.ThinkingHigh || snap.LeafID == "" {
		t.Fatalf("unexpected Snapshot: %+v", snap)
	}
}

func TestHistoryStore_UncommittedClearAndCanContinue(t *testing.T) {
	ctx := t.Context()
	st, models, m1, _ := newTestHistoryDeps(t)
	hs := newHistoryStore(st, models, m1, ai.ThinkingOff, nil, nil)
	if err := hs.Restore(ctx); err != nil {
		t.Fatal(err)
	}

	// 无效/中断回复不提交，且 BuildRunMessages 应重放未提交后缀。
	_ = hs.RecordMessage(ctx, agent.WrapMessage(&ai.UserMessage{Content: []ai.Content{ai.TextContent{Text: "hi"}}}))
	_ = hs.RecordMessage(ctx, agent.WrapMessage(&ai.AssistantMessage{StopReason: ai.StopReasonAborted}))
	if hs.HasCommittedAssistant() || hs.UncommittedLen() != 2 {
		t.Fatalf("expected uncommitted=2, committed=false")
	}
	msgs, err := hs.BuildRunMessages()
	if err != nil || len(msgs) != 2 {
		t.Fatalf("BuildRunMessages = %d, %v; want 2, nil", len(msgs), err)
	}

	hs.ClearUncommitted()
	if hs.UncommittedLen() != 0 {
		t.Fatalf("expected uncommitted=0 after ClearUncommitted")
	}
	if hs.CanContinue() {
		t.Fatal("empty store should not be continuable")
	}

	// 插入带未配对 toolUse 的 assistant 消息，不应可继续；配对 toolResult 后应可继续。
	assistantPayload, _ := json.Marshal(&ai.AssistantMessage{
		StopReason: ai.StopReasonToolUse,
		Content:    []ai.Content{ai.ToolCall{ID: "c1", Name: "echo"}},
	})
	if err := hs.AppendEntry(ctx, &store.MessageEntry{Role: string(ai.RoleAssistant), Payload: assistantPayload}); err != nil {
		t.Fatal(err)
	}
	if hs.CanContinue() {
		t.Fatal("unpaired tool call should not be continuable")
	}
	toolPayload, _ := json.Marshal(&ai.ToolResultMessage{ToolCallID: "c1", ToolName: "echo"})
	if err := hs.AppendEntry(ctx, &store.MessageEntry{Role: string(ai.RoleToolResult), Payload: toolPayload}); err != nil {
		t.Fatal(err)
	}
	if !hs.CanContinue() {
		t.Fatal("paired tool result should be continuable")
	}
}

func TestHistoryStore_BranchRewindAndTools(t *testing.T) {
	ctx := t.Context()
	st, models, m1, m2 := newTestHistoryDeps(t)
	hs := newHistoryStore(st, models, m1, ai.ThinkingOff, nil, nil)
	if err := hs.Restore(ctx); err != nil {
		t.Fatal(err)
	}

	// SetTools 更新名称投影，nil 工具报错。
	if _, err := hs.SetTools([]Tool{nil}); !errors.Is(err, ErrInvalidOptions) {
		t.Fatalf("SetTools(nil) = %v, want ErrInvalidOptions", err)
	}
	names, err := hs.SetTools([]Tool{declaredTool{}})
	if err != nil || len(names) != 1 || names[0] != "lookup" {
		t.Fatalf("SetTools = %v, %v", names, err)
	}

	// 通过 RecordMessage 提交首轮有效对话，再切换模型。
	if err := hs.RecordMessage(ctx, agent.WrapMessage(&ai.UserMessage{Content: []ai.Content{ai.TextContent{Text: "u1"}}})); err != nil {
		t.Fatal(err)
	}
	if err := hs.RecordMessage(ctx, agent.WrapMessage(&ai.AssistantMessage{
		StopReason: ai.StopReasonStop,
		Content:    []ai.Content{ai.TextContent{Text: "a1"}},
	})); err != nil {
		t.Fatal(err)
	}
	// 取第一条 UserMessage 的持久化 ID 作为目标分支。
	allBefore, err := hs.EntriesSnapshot("", false)
	if err != nil || len(allBefore.Items) != 2 {
		t.Fatalf("EntriesSnapshot = %+v, %v", allBefore, err)
	}
	rootID := allBefore.Items[0].Base().ID
	if _, err := hs.SetModel(ctx, m2); err != nil {
		t.Fatal(err)
	}

	// 从 rootID 分支状态来看，模型应回到 m1，且没有已提交 assistant。
	bs, err := hs.BranchState(rootID)
	if err != nil {
		t.Fatalf("BranchState: %v", err)
	}
	if bs.model.ID != "m1" || bs.committed {
		t.Fatalf("unexpected branchState: %+v", bs)
	}

	abandoned, _, _, err := hs.AbandonedBranchMessages(rootID)
	if err != nil || len(abandoned) == 0 {
		t.Fatalf("AbandonedBranchMessages = %d, %v", len(abandoned), err)
	}

	if err := hs.CommitRewind(ctx, rootID, nil, bs); err != nil {
		t.Fatalf("CommitRewind: %v", err)
	}
	if hs.LeafID() != rootID || hs.Model().ID != "m1" || hs.HasCommittedAssistant() {
		t.Fatalf("unexpected state after CommitRewind")
	}

	// resolveModelChange 兜底快照与未知模型报错。
	snapModel := &ai.Model{BaseModel: ai.BaseModel{Provider: "other", ID: "snap"}}
	if got, err := hs.resolveModelChange(&store.ModelChangeEntry{Provider: "other", ModelID: "snap", Snapshot: snapModel}); err != nil || got.ID != "snap" {
		t.Fatalf("resolveModelChange snapshot = %v, %v", got, err)
	}
	if _, err := hs.resolveModelChange(&store.ModelChangeEntry{Provider: "missing", ModelID: "x"}); !errors.Is(err, ErrModelUnavailable) {
		t.Fatalf("resolveModelChange missing = %v, want ErrModelUnavailable", err)
	}
}
