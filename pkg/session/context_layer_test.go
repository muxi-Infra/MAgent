package session

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/store/jsonl"
)

func TestOffloadToolResult_FileAndTruncateFallback(t *testing.T) {
	ctx := context.Background()
	call := ToolCall{ID: "call-1", Name: "bash"}
	largeText := strings.Repeat("line-data-0123456789\n", 150) // > 3000 chars

	t.Run("with NewFileOffloadStore writes file with spaces in path and preserves pointer", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "My Offload Dir")
		policy, err := normalizeContextPolicy(&ContextPolicy{
			OffloadStore:          NewFileOffloadStore(dir),
			OffloadThresholdChars: 200,
		})
		if err != nil {
			t.Fatal(err)
		}
		res, ev := offloadToolResult(ctx, policy, "sess-1", call, ToolResult{
			Content: []ai.Content{ai.TextContent{Text: largeText}},
		})
		if ev == nil || ev.OffloadRef == "" {
			t.Fatalf("期望触发卸载并返回路径引用，实际: %+v", ev)
		}
		gotText := res.Content[0].(ai.TextContent).Text
		if !strings.Contains(gotText, ev.OffloadRef) || !strings.Contains(gotText, "offset/limit") {
			t.Fatalf("期望返回文本包含路径指针与分页提示，实际: %s", gotText)
		}
		if parsed := parseOffloadRef(gotText); parsed != ev.OffloadRef {
			t.Fatalf("parseOffloadRef(%q) = %q, want %q", gotText, parsed, ev.OffloadRef)
		}
		if ev.OffloadRef != "sess-1/call-1.txt" {
			t.Fatalf("期望纯逻辑键 sess-1/call-1.txt，实际: %q", ev.OffloadRef)
		}
		raw, err := os.ReadFile(filepath.Join(dir, filepath.FromSlash(ev.OffloadRef)))
		if err != nil {
			t.Fatalf("读取卸载文件失败: %v", err)
		}
		if string(raw) != largeText {
			t.Fatalf("卸载文件内容不一致，got len=%d want len=%d", len(raw), len(largeText))
		}
	})

	t.Run("without OffloadStore falls back to head-tail error preview", func(t *testing.T) {
		policy, err := normalizeContextPolicy(&ContextPolicy{
			OffloadThresholdChars: 200,
		})
		if err != nil {
			t.Fatal(err)
		}
		errText := "HEAD_ERR_" + strings.Repeat("x", 3000) + "_TAIL_ERR"
		res, ev := offloadToolResult(ctx, policy, "sess-1", call, ToolResult{
			Content: []ai.Content{ai.TextContent{Text: errText}},
			IsError: true,
		})
		if ev == nil || ev.OffloadRef != "" {
			t.Fatalf("未配置存储时不该落盘，实际: %+v", ev)
		}
		got := res.Content[0].(ai.TextContent).Text
		if !strings.Contains(got, "HEAD_ERR_") || !strings.Contains(got, "_TAIL_ERR") {
			t.Fatalf("错误输出预览应保留头尾信息，实际: %s", got)
		}
	})
}

func TestPruneContext_LayeredOrderAndProtection(t *testing.T) {
	model := &ai.Model{BaseModel: ai.BaseModel{ID: "test"}, ContextWindow: 1000}
	policy := &ContextPolicy{
		PruneTriggerTokens:    400,
		KeepRecentToolResults: 1,
	}

	largeArg, _ := json.Marshal(map[string]string{"content": strings.Repeat("A", 800)})
	offloadedNotice := formatOffloadNotice("/tmp/My Dir/a.txt", "read", 100, 1200, strings.Repeat("B", 1200))
	recentOut := strings.Repeat("C", 300)

	msgs := []agent.AgentMessage{
		agent.WrapMessage(ai.NewUserText("old turn")),
		agent.WrapMessage(&ai.AssistantMessage{
			Content:    []ai.Content{ai.ToolCall{ID: "c1", Name: "write", Arguments: largeArg}},
			StopReason: ai.StopReasonToolUse,
		}),
		agent.WrapMessage(&ai.ToolResultMessage{
			ToolCallID: "c1", ToolName: "read",
			Content: []ai.Content{ai.TextContent{Text: offloadedNotice}},
		}),
		agent.WrapMessage(ai.NewUserText("current turn")),
		agent.WrapMessage(&ai.AssistantMessage{
			Content:    []ai.Content{ai.ToolCall{ID: "c2", Name: "read", Arguments: json.RawMessage(`{"path":"x"}`)}},
			StopReason: ai.StopReasonToolUse,
		}),
		agent.WrapMessage(&ai.ToolResultMessage{
			ToolCallID: "c2", ToolName: "read",
			Content: []ai.Content{ai.TextContent{Text: recentOut}},
		}),
	}

	// 1. 仅需第一层即可降到阈值以下时，不应截断工具参数。
	pruned1, stats1 := pruneContext(msgs, model, 100, policy)
	if stats1.PrunedToolResults != 1 || stats1.PrunedToolCalls != 0 {
		t.Fatalf("期望仅裁剪 1 条工具结果而不裁剪参数，实际: %+v", stats1)
	}
	oldTR := standardMessage(pruned1[2]).(*ai.ToolResultMessage).Content[0].(ai.TextContent).Text
	if !strings.HasPrefix(oldTR, prunedToolResultPrefix) || !strings.Contains(oldTR, `offloaded_ref="/tmp/My Dir/a.txt"`) {
		t.Fatalf("旧工具结果应变为占位并无损保留含空格的卸载指针，实际: %s", oldTR)
	}
	// 原切片元素不应被就地修改。
	if orig := standardMessage(msgs[2]).(*ai.ToolResultMessage).Content[0].(ai.TextContent).Text; orig != offloadedNotice {
		t.Fatalf("原消息切片不应被修改")
	}
	// 当前轮的最近工具结果必须受保护。
	if curTR := standardMessage(pruned1[5]).(*ai.ToolResultMessage).Content[0].(ai.TextContent).Text; curTR != recentOut {
		t.Fatalf("最近工具结果不应被裁剪")
	}

	// 2. 阈值更低时，第一层不够，应继续触发第二层参数截断。
	tightPolicy := *policy
	tightPolicy.PruneTriggerTokens = 120
	pruned2, stats2 := pruneContext(msgs, model, 100, &tightPolicy)
	if stats2.PrunedToolResults != 1 || stats2.PrunedToolCalls != 1 {
		t.Fatalf("期望依次触发结果替换与参数截断，实际: %+v", stats2)
	}
	if stats2.TokensAfter >= stats2.TokensBefore {
		t.Fatalf("裁剪后 token 应减少: before=%d after=%d", stats2.TokensBefore, stats2.TokensAfter)
	}
	tc := standardMessage(pruned2[1]).(*ai.AssistantMessage).Content[0].(ai.ToolCall)
	if !strings.Contains(string(tc.Arguments), "...(truncated)") {
		t.Fatalf("旧工具调用参数应被截断，实际: %s", string(tc.Arguments))
	}

	// 3. 确定性一致性：重复投影结果与统计完全相同，且裁剪阈值恒低于摘要阈值。
	prunedAgain, statsAgain := pruneContext(msgs, model, 100, &tightPolicy)
	if statsAgain != stats2 {
		t.Fatalf("重复投影统计不一致: got %+v, want %+v", statsAgain, stats2)
	}
	if len(prunedAgain) != len(pruned2) {
		t.Fatalf("重复投影长度不一致: got %d, want %d", len(prunedAgain), len(pruned2))
	}
	for i := range pruned2 {
		if !reflect.DeepEqual(prunedAgain[i], pruned2[i]) {
			t.Fatalf("重复投影第 %d 条消息不一致:\ngot:  %#v\nwant: %#v", i, prunedAgain[i], pruned2[i])
		}
	}
	if th := computePruneThreshold(1000, 200, &ContextPolicy{PruneTriggerTokens: 950}); th >= 800 {
		t.Fatalf("裁剪阈值 %d 必须严格低于摘要阈值 800", th)
	}
}

type spySummarizer struct {
	mu          sync.Mutex
	calls       int
	totalTokens int
}

func (s *spySummarizer) Summarize(_ context.Context, in compaction.SummaryInput) (compaction.Summary, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	s.totalTokens += ai.EstimateTokens(in.Messages)
	return compaction.Summary{Text: "summary"}, nil
}

func TestCompactor_SkipsSummaryWhenPruningSuffices(t *testing.T) {
	ctx := context.Background()
	st, err := jsonl.Create(ctx, filepath.Join(t.TempDir(), "s.jsonl"), store.SessionHeader{Version: 1, ID: "s1"})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	spy := &spySummarizer{}
	opts := Options{
		Models: ai.NewModels(ai.ModelsOptions{}),
		Model:  &ai.Model{BaseModel: ai.BaseModel{ID: "test"}, ContextWindow: 500},
		Store:  st,
		Compaction: &CompactionPolicy{
			ReserveTokens:    100, // 摘要阈值 = 400
			KeepRecentTokens: 50,
		},
		Context: &ContextPolicy{
			PruneTriggerTokens:    200,
			KeepRecentToolResults: 1,
		},
		Summarizer: spy,
	}
	sess, err := Open(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = sess.Close(ctx) }()

	// 写入一轮包含大工具结果的旧历史 + 一轮包含小工具结果的最近历史，总估算超过 400，但裁剪旧工具结果后可降到 400 以下。
	for _, m := range []ai.Message{
		ai.NewUserText("u1"),
		&ai.AssistantMessage{Content: []ai.Content{ai.ToolCall{ID: "t1", Name: "bash"}}, StopReason: ai.StopReasonToolUse},
		&ai.ToolResultMessage{ToolCallID: "t1", ToolName: "bash", Content: []ai.Content{ai.TextContent{Text: strings.Repeat("Z", 1500)}}},
		ai.NewUserText("u2"),
		&ai.AssistantMessage{Content: []ai.Content{ai.ToolCall{ID: "t2", Name: "read"}}, StopReason: ai.StopReasonToolUse},
		&ai.ToolResultMessage{ToolCallID: "t2", ToolName: "read", Content: []ai.Content{ai.TextContent{Text: "small"}}},
		&ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: "ok"}}, StopReason: ai.StopReasonStop},
	} {
		if err := sess.history.RecordMessage(ctx, agent.WrapMessage(m)); err != nil {
			t.Fatal(err)
		}
	}

	res, err := sess.compactor.Compact(ctx, CompactionThreshold, ai.SystemState{}, "")
	if err != nil {
		t.Fatal(err)
	}
	if res.EntryID != "" || spy.calls != 0 {
		t.Fatalf("L1 裁剪已满足阈值时不应触发 L2 摘要，calls=%d entry=%s", spy.calls, res.EntryID)
	}
}

func TestFileOffloadStore_Read(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := NewFileOffloadStore(dir)
	content := "line1\nline2\nline3\nline4\nline5"
	ref, err := st.Save(ctx, "s1", "c1", content)
	if err != nil {
		t.Fatal(err)
	}

	// 1. 正常 1-based 分页读取
	got, err := st.Read(ctx, ref, 2, 2)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "[lines 2-3 of 5") || !strings.Contains(got, "line2\nline3") || !strings.Contains(got, "next_offset=4") {
		t.Fatalf("分页输出不符合预期: %s", got)
	}

	// 2. 越界行号返回明确提示而非 panic
	empty, err := st.Read(ctx, ref, 10, 5)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(empty, "out of range") {
		t.Fatalf("越界行号应返回明确范围提示，实际: %s", empty)
	}

	// 3. 路径防穿越：拒绝 baseDir 之外的路径
	outside := filepath.Join(t.TempDir(), "secret.txt")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, badRef := range []string{outside, filepath.Join(dir, "..", filepath.Base(outside)), "../secret.txt"} {
		if _, err := st.Read(ctx, badRef, 1, 10); err == nil {
			t.Fatalf("期望拒绝越界路径 %q，但实际成功", badRef)
		}
	}

	// 4. 超长单行受单次返回上限保护，避免再次触发 L0 卸载
	hugeRef, err := st.Save(ctx, "s1", "c2", strings.Repeat("X", 25000))
	if err != nil {
		t.Fatal(err)
	}
	hugeGot, err := st.Read(ctx, hugeRef, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hugeGot) > 20000 {
		t.Fatalf("单次 Read 返回过长 (%d chars)，可能再次触发 L0 卸载", len(hugeGot))
	}
	if strings.Contains(hugeGot, "next_offset=") {
		t.Fatalf("单行文件最后一行截断不应返回死循环 next_offset，实际: %s", hugeGot)
	}
}

func TestFileOffloadStore_Search(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	st := NewFileOffloadStore(dir)
	searcher, ok := st.(OffloadSearcher)
	if !ok {
		t.Fatal("NewFileOffloadStore must implement OffloadSearcher")
	}

	content := "alpha one\nbeta two\nalpha three\ngamma four\nalpha five"
	ref, err := st.Save(ctx, "s1", "c-search", content)
	if err != nil {
		t.Fatal(err)
	}
	if ref != "s1/c-search.txt" {
		t.Fatalf("ref = %q, want s1/c-search.txt", ref)
	}

	got, err := searcher.Search(ctx, ref, "alpha", 2)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(got, "[matches 1-2 of 3") || !strings.Contains(got, "L1: alpha one") || !strings.Contains(got, "L3: alpha three") || strings.Contains(got, "L5: alpha five") {
		t.Fatalf("Search result mismatch: %s", got)
	}

	none, err := searcher.Search(ctx, ref, "not_found", 10)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(none, "no matches found") {
		t.Fatalf("expected no matches notice, got: %s", none)
	}

	if _, err := searcher.Search(ctx, ref, "[invalid", 10); err == nil {
		t.Fatal("expected invalid regex error")
	}
	if _, err := searcher.Search(ctx, "../escape.txt", "alpha", 10); err == nil {
		t.Fatal("expected path traversal error")
	}
}

func TestPruneContext_RestoreBranchModelAndBudget(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.jsonl")
	st, err := jsonl.Create(ctx, path, store.SessionHeader{Version: 1, ID: "s1"})
	if err != nil {
		t.Fatal(err)
	}

	mSmall := &ai.Model{BaseModel: ai.BaseModel{ID: "m-small"}, ContextWindow: 500}
	mLarge := &ai.Model{BaseModel: ai.BaseModel{ID: "m-large"}, ContextWindow: 50000}
	models := ai.NewModels(ai.ModelsOptions{})
	opts := Options{
		Models: models,
		Model:  mSmall,
		Store:  st,
		Context: &ContextPolicy{
			PruneTriggerRatio:     0.5,
			KeepRecentToolResults: 1,
		},
	}
	sess, err := Open(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}

	for _, m := range []ai.Message{
		ai.NewUserText("u1"),
		&ai.AssistantMessage{Content: []ai.Content{ai.ToolCall{ID: "t1", Name: "bash"}}, StopReason: ai.StopReasonToolUse},
		&ai.ToolResultMessage{ToolCallID: "t1", ToolName: "bash", Content: []ai.Content{ai.TextContent{Text: strings.Repeat("D", 1400)}}},
		ai.NewUserText("u2"),
		&ai.AssistantMessage{Content: []ai.Content{ai.ToolCall{ID: "t2", Name: "read"}}, StopReason: ai.StopReasonToolUse},
		&ai.ToolResultMessage{ToolCallID: "t2", ToolName: "read", Content: []ai.Content{ai.TextContent{Text: "ok"}}},
	} {
		if err := sess.history.RecordMessage(ctx, agent.WrapMessage(m)); err != nil {
			t.Fatal(err)
		}
	}

	msgs1, err := sess.history.BuildRunMessages()
	if err != nil {
		t.Fatal(err)
	}
	proj1, changed1, _ := projectContext(ctx, msgs1, mSmall, 100, sess.opts.Context, nil)
	if !changed1 {
		t.Fatalf("小窗口模型下应触发 L1 裁剪")
	}
	if err := sess.Close(ctx); err != nil {
		t.Fatal(err)
	}

	// 重新 Open 恢复后，投影结果应完全一致，且持久化原文未被破坏。
	st2, err := jsonl.Open(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	opts.Store = st2
	reopened, err := Open(ctx, opts)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reopened.Close(ctx) }()

	msgs2, err := reopened.history.BuildRunMessages()
	if err != nil {
		t.Fatal(err)
	}
	rawOld := standardMessage(msgs2[2]).(*ai.ToolResultMessage).Content[0].(ai.TextContent).Text
	if len(rawOld) != 1400 {
		t.Fatalf("持久化历史应保持原文不变，got len=%d", len(rawOld))
	}
	proj2, changed2, _ := projectContext(ctx, msgs2, mSmall, 100, reopened.opts.Context, nil)
	if !changed2 || len(proj2) != len(proj1) {
		t.Fatalf("恢复后投影应一致")
	}
	if standardMessage(proj2[2]).(*ai.ToolResultMessage).Content[0].(ai.TextContent).Text !=
		standardMessage(proj1[2]).(*ai.ToolResultMessage).Content[0].(ai.TextContent).Text {
		t.Fatalf("恢复后投影内容不一致")
	}

	// 换到大窗口模型后，同一份只追加历史不再触发裁剪，恢复完整原文。
	projLarge, changedLarge, _ := projectContext(ctx, msgs2, mLarge, 100, reopened.opts.Context, nil)
	if changedLarge || standardMessage(projLarge[2]).(*ai.ToolResultMessage).Content[0].(ai.TextContent).Text != rawOld {
		t.Fatalf("换大模型后应保留完整原文而不裁剪")
	}

	// 分支切换（Rewind）后投影应严格跟随激活分支，且原分支历史保持只追加。
	entries, err := reopened.Entries(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries.Items) < 4 {
		t.Fatalf("期望至少 4 条历史条目，实际: %d", len(entries.Items))
	}
	branchTarget := entries.Items[2].Base().ID // 指向 t1 处
	oldLeaf := reopened.State().LeafID
	if err := reopened.Rewind(ctx, branchTarget, RewindOptions{}); err != nil {
		t.Fatal(err)
	}
	for _, m := range []ai.Message{
		ai.NewUserText("branch-b"),
		&ai.AssistantMessage{Content: []ai.Content{ai.ToolCall{ID: "t3", Name: "read"}}, StopReason: ai.StopReasonToolUse},
		&ai.ToolResultMessage{ToolCallID: "t3", ToolName: "read", Content: []ai.Content{ai.TextContent{Text: "ok"}}},
	} {
		if err := reopened.history.RecordMessage(ctx, agent.WrapMessage(m)); err != nil {
			t.Fatal(err)
		}
	}
	branchMsgs, err := reopened.history.BuildRunMessages()
	if err != nil {
		t.Fatal(err)
	}
	// 分支 B 上当前轮有 t3，t1 在保护区外，仍可确定性裁剪且不串入旧分支的 u2/t2。
	branchProj, branchChanged, _ := projectContext(ctx, branchMsgs, mSmall, 100, reopened.opts.Context, nil)
	if !branchChanged || len(branchProj) != 6 {
		t.Fatalf("分支 B 投影异常: changed=%v len=%d", branchChanged, len(branchProj))
	}
	// 切回原分支 Leaf 后，投影与此前一致。
	if err := reopened.Rewind(ctx, oldLeaf, RewindOptions{}); err != nil {
		t.Fatal(err)
	}
	restoredMsgs, err := reopened.history.BuildRunMessages()
	if err != nil {
		t.Fatal(err)
	}
	restoredProj, restoredChanged, _ := projectContext(ctx, restoredMsgs, mSmall, 100, reopened.opts.Context, nil)
	if !restoredChanged || len(restoredProj) != len(proj1) {
		t.Fatalf("切回原分支后投影应一致: changed=%v len=%d want=%d", restoredChanged, len(restoredProj), len(proj1))
	}

	// token 预算边界验证（包括极小窗口不退化为 0）。
	if got := computePruneThreshold(1000, 100, &ContextPolicy{PruneTriggerRatio: 0.6}); got != 600 {
		t.Fatalf("比例阈值计算错误: got %d want 600", got)
	}
	if got := computePruneThreshold(10, 5, &ContextPolicy{PruneTriggerRatio: 0.9}); got < 1 || got >= 5 {
		t.Fatalf("极小窗口阈值应钳制在 [1, 5)，got %d", got)
	}
}

func TestCompactor_BeforeAfterPruningComparison(t *testing.T) {
	ctx := context.Background()
	runCase := func(disablePruning bool) int {
		st, err := jsonl.Create(ctx, filepath.Join(t.TempDir(), "s.jsonl"), store.SessionHeader{Version: 1, ID: "s1"})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = st.Close() }()

		spy := &spySummarizer{}
		sess, err := Open(ctx, Options{
			Models:     ai.NewModels(ai.ModelsOptions{}),
			Model:      &ai.Model{BaseModel: ai.BaseModel{ID: "test"}, ContextWindow: 500},
			Store:      st,
			Compaction: &CompactionPolicy{ReserveTokens: 100, KeepRecentTokens: 50},
			Context: &ContextPolicy{
				DisablePruning:        disablePruning,
				PruneTriggerTokens:    200,
				KeepRecentToolResults: 1,
			},
			Summarizer: spy,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sess.Close(ctx) }()

		for _, m := range []ai.Message{
			ai.NewUserText("u1"),
			&ai.AssistantMessage{Content: []ai.Content{ai.ToolCall{ID: "t1", Name: "bash"}}, StopReason: ai.StopReasonToolUse},
			&ai.ToolResultMessage{ToolCallID: "t1", ToolName: "bash", Content: []ai.Content{ai.TextContent{Text: strings.Repeat("Z", 1200)}}},
			ai.NewUserText("u2"),
			&ai.AssistantMessage{Content: []ai.Content{ai.ToolCall{ID: "t2", Name: "read"}}, StopReason: ai.StopReasonToolUse},
			&ai.ToolResultMessage{ToolCallID: "t2", ToolName: "read", Content: []ai.Content{ai.TextContent{Text: strings.Repeat("Y", 800)}}},
			ai.NewUserText("u3"),
			&ai.AssistantMessage{Content: []ai.Content{ai.TextContent{Text: "ok"}}, StopReason: ai.StopReasonStop},
		} {
			if err := sess.history.RecordMessage(ctx, agent.WrapMessage(m)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := sess.Compact(ctx, CompactOptions{}); err != nil {
			t.Fatal(err)
		}
		spy.mu.Lock()
		defer spy.mu.Unlock()
		return spy.totalTokens
	}

	withoutPrune := runCase(true)
	withPrune := runCase(false)
	if withPrune >= withoutPrune {
		t.Fatalf("开启 L1 裁剪后传给摘要器的输入体积应明显更小: with=%d without=%d", withPrune, withoutPrune)
	}
}

func TestPrepareNextTurn_ContextPrunedEmittedOnce(t *testing.T) {
	ctx := context.Background()

	runScenario := func(triggerCompaction bool) (prunedEvents int, compactedEvents int) {
		st, err := jsonl.Create(ctx, filepath.Join(t.TempDir(), "s.jsonl"), store.SessionHeader{Version: 1, ID: "s1"})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = st.Close() }()

		contextWindow := 600
		if triggerCompaction {
			// L1 裁剪后仍超过 450-100=350，从而触发 L2 摘要
			contextWindow = 450
		}
		spy := &spySummarizer{}
		sess, err := Open(ctx, Options{
			Models:     ai.NewModels(ai.ModelsOptions{}),
			Model:      &ai.Model{BaseModel: ai.BaseModel{ID: "test"}, ContextWindow: contextWindow},
			Store:      st,
			Compaction: &CompactionPolicy{ReserveTokens: 100, KeepRecentTokens: 50},
			Context: &ContextPolicy{
				PruneTriggerTokens:    200,
				KeepRecentToolResults: 1,
			},
			Summarizer: spy,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = sess.Close(ctx) }()

		var mu sync.Mutex
		unsub := sess.Subscribe(func(_ context.Context, ev Event) {
			mu.Lock()
			defer mu.Unlock()
			switch ev.Type() {
			case EventContextPruned:
				prunedEvents++
			case EventCompactionStart:
				compactedEvents++
			}
		})
		defer unsub()

		t2Len := 800
		if triggerCompaction {
			t2Len = 1600
		}
		for _, m := range []ai.Message{
			ai.NewUserText("u1"),
			&ai.AssistantMessage{Content: []ai.Content{ai.ToolCall{ID: "t1", Name: "bash"}}, StopReason: ai.StopReasonToolUse},
			&ai.ToolResultMessage{ToolCallID: "t1", ToolName: "bash", Content: []ai.Content{ai.TextContent{Text: strings.Repeat("Z", 1200)}}},
			ai.NewUserText("u2"),
			&ai.AssistantMessage{Content: []ai.Content{ai.ToolCall{ID: "t2", Name: "read"}}, StopReason: ai.StopReasonToolUse},
			&ai.ToolResultMessage{ToolCallID: "t2", ToolName: "read", Content: []ai.Content{ai.TextContent{Text: strings.Repeat("Y", t2Len)}}},
		} {
			if err := sess.history.RecordMessage(ctx, agent.WrapMessage(m)); err != nil {
				t.Fatal(err)
			}
		}

		sess.events.BeginRun()
		turn := agent.TurnSnapshot{ToolResults: []agent.ToolResult{{}}}
		if _, err := sess.prepareNextTurn(ctx, &runAttempt{}, turn); err != nil {
			t.Fatal(err)
		}
		sess.events.Close()
		return prunedEvents, compactedEvents
	}

	p1, c1 := runScenario(false)
	if p1 != 1 || c1 != 0 {
		t.Fatalf("未触发 L2 摘要时应精确发射 1 次 ContextPruned，实际: pruned=%d compacted=%d", p1, c1)
	}

	p2, c2 := runScenario(true)
	if p2 != 1 || c2 != 1 {
		t.Fatalf("触发 L2 摘要时也应精确发射 1 次 ContextPruned，实际: pruned=%d compacted=%d", p2, c2)
	}
}
