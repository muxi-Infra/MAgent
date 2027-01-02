package session

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/compaction"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/transcript"
)

// historyStore 唯一持有会话转录、分支投影、未提交消息与运行时配置投影。
type historyStore struct {
	mu sync.RWMutex

	store           store.Store
	models          *ai.Models
	defaultModel    *ai.Model
	defaultThinking ThinkingLevel
	roles           messageRoles

	header                store.SessionHeader
	entries               []store.Entry
	leafID                store.EntryID
	uncommitted           []store.Entry
	hasCommittedAssistant bool

	model         *ai.Model
	overrideModel bool
	thinkingLevel ThinkingLevel
	tools         []Tool
	toolNames     []string
	systemPrompt  string
}

func newHistoryStore(
	st store.Store,
	models *ai.Models,
	defaultModel *ai.Model,
	defaultThinking ThinkingLevel,
	tools []Tool,
	roles messageRoles,
) *historyStore {
	return &historyStore{
		store:           st,
		models:          models,
		defaultModel:    ai.CloneModel(defaultModel),
		defaultThinking: defaultThinking,
		roles:           roles,
		model:           ai.CloneModel(defaultModel),
		thinkingLevel:   defaultThinking,
		tools:           slices.Clone(tools),
	}
}

func (h *historyStore) InitTools() error {
	names, err := toolNames(h.tools)
	if err != nil {
		return err
	}
	h.mu.Lock()
	h.toolNames = names
	h.mu.Unlock()
	return nil
}

func (h *historyStore) Restore(ctx context.Context) error {
	header, err := h.store.Header(ctx)
	if err != nil {
		return err
	}
	if header.Version != 1 {
		return store.ErrUnsupportedVersion
	}
	entries, err := h.store.Entries(ctx, "")
	if err != nil {
		return err
	}
	leaf, ok, err := h.store.Leaf(ctx)
	if err != nil {
		return err
	}
	h.mu.Lock()
	h.header = header
	h.entries = entries
	if ok {
		h.leafID = leaf
	}
	h.mu.Unlock()

	state, err := h.BranchState(h.LeafID())
	if err != nil {
		return err
	}
	h.applyBranch(state)
	return ctx.Err()
}

type historySnapshot struct {
	SessionID     string
	LeafID        store.EntryID
	Model         *ai.Model
	ThinkingLevel ThinkingLevel
	Tools         []string
}

func (h *historyStore) Snapshot() historySnapshot {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return historySnapshot{
		SessionID:     h.header.ID,
		LeafID:        h.leafID,
		Model:         ai.CloneModel(h.model),
		ThinkingLevel: h.thinkingLevel,
		Tools:         slices.Clone(h.toolNames),
	}
}

func (h *historyStore) Roles() messageRoles {
	return h.roles
}

func (h *historyStore) ConvertToLLM(msgs []agent.AgentMessage) []ai.Message {
	return h.roles.convertToLlm(msgs)
}

func (h *historyStore) SessionID() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.header.ID
}

func (h *historyStore) LeafID() store.EntryID {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.leafID
}

func (h *historyStore) Model() *ai.Model {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return ai.CloneModel(h.model)
}

func (h *historyStore) ThinkingLevel() ThinkingLevel {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.thinkingLevel
}

func (h *historyStore) Tools() ([]Tool, []string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return slices.Clone(h.tools), slices.Clone(h.toolNames)
}

func (h *historyStore) ToolNames() []string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return slices.Clone(h.toolNames)
}

func (h *historyStore) SystemPrompt() string {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.systemPrompt
}

func (h *historyStore) SetSystemPrompt(prompt string) {
	h.mu.Lock()
	h.systemPrompt = prompt
	h.mu.Unlock()
}

func (h *historyStore) HasCommittedAssistant() bool {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.hasCommittedAssistant
}

func (h *historyStore) UncommittedLen() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.uncommitted)
}

func (h *historyStore) ClearUncommitted() {
	h.mu.Lock()
	h.uncommitted = nil
	h.mu.Unlock()
}

func (h *historyStore) SetModel(ctx context.Context, model *ai.Model) (*ai.Model, error) {
	if model == nil {
		return nil, fmt.Errorf("%w: nil model", ErrInvalidOptions)
	}
	next := ai.CloneModel(model)
	if h.HasCommittedAssistant() {
		if err := h.AppendEntry(ctx, &store.ModelChangeEntry{
			Provider: next.Provider, ModelID: next.ID, Snapshot: ai.CloneModel(next),
		}); err != nil {
			return nil, err
		}
	}
	h.mu.Lock()
	h.model = next
	h.mu.Unlock()
	return ai.CloneModel(next), nil
}

func (h *historyStore) SetThinkingLevel(ctx context.Context, level ThinkingLevel) (bool, error) {
	if level == "" {
		level = ai.ThinkingOff
	}
	if level == h.ThinkingLevel() {
		return false, nil
	}
	if h.HasCommittedAssistant() {
		if err := h.AppendEntry(ctx, &store.ThinkingLevelChangeEntry{Level: level}); err != nil {
			return false, err
		}
	}
	h.mu.Lock()
	h.thinkingLevel = level
	h.mu.Unlock()
	return true, nil
}

func (h *historyStore) SetTools(tools []Tool) ([]string, error) {
	names, err := toolNames(tools)
	if err != nil {
		return nil, err
	}
	h.mu.Lock()
	h.tools, h.toolNames = slices.Clone(tools), names
	h.mu.Unlock()
	return slices.Clone(names), nil
}

// Open 与 Rewind 共用同一套分支恢复规则，切换前先完成所有可能失败的读取。
type branchState struct {
	model     *ai.Model
	level     ThinkingLevel
	committed bool
}

func (h *historyStore) BranchState(leaf store.EntryID) (branchState, error) {
	h.mu.RLock()
	entries := slices.Clone(h.entries)
	defaultModel := ai.CloneModel(h.defaultModel)
	defaultThinking := h.defaultThinking
	h.mu.RUnlock()

	state := branchState{model: defaultModel, level: defaultThinking}
	history, err := h.replay(entries, leaf)
	if err != nil {
		return state, err
	}
	var modelChange *store.ModelChangeEntry
	for _, e := range activeEntries(entries, leaf) {
		if entry, ok := e.(*store.ModelChangeEntry); ok {
			modelChange = entry
		}
	}
	if h.overrideModel && defaultModel != nil {
		state.model = ai.CloneModel(defaultModel)
	} else if modelChange != nil {
		model, err := h.resolveModelChange(modelChange)
		if err != nil {
			return state, err
		}
		state.model = ai.CloneModel(model)
	} else if history.ModelID != "" {
		if model, ok := h.models.ChatModel(history.Provider, history.ModelID); ok && model != nil {
			state.model = ai.CloneModel(model)
		}
	}
	if history.ThinkingLevel != "" {
		state.level = history.ThinkingLevel
	}
	for _, e := range activeEntries(entries, leaf) {
		if entry, ok := e.(*store.MessageEntry); ok && entry.Role == string(ai.RoleAssistant) {
			var reply struct{ StopReason ai.StopReason }
			if err := json.Unmarshal(entry.Payload, &reply); err != nil {
				return state, err
			}
			if validReply(reply.StopReason) {
				state.committed = true
				break
			}
		}
	}
	return state, nil
}

func (h *historyStore) applyBranch(state branchState) {
	h.mu.Lock()
	h.model, h.thinkingLevel = state.model, state.level
	h.hasCommittedAssistant = state.committed
	h.uncommitted = nil
	h.systemPrompt = ""
	h.mu.Unlock()
}

func (h *historyStore) CommitRewind(ctx context.Context, target store.EntryID, branch *store.BranchSummaryEntry, state branchState) error {
	// Append 本身推进叶节点。先生成摘要，避免生成或写入失败时改变原分支。
	if branch != nil {
		if err := h.store.Append(ctx, branch); err != nil {
			return err
		}
		target = branch.ID
	} else if err := h.store.SetLeaf(ctx, target); err != nil {
		return err
	}
	h.mu.Lock()
	if branch != nil {
		h.entries = append(h.entries, branch)
	}
	h.leafID = target
	h.model, h.thinkingLevel = state.model, state.level
	h.hasCommittedAssistant = state.committed
	h.uncommitted = nil
	h.systemPrompt = ""
	h.mu.Unlock()
	return nil
}

func (h *historyStore) AbandonedBranchMessages(target store.EntryID) ([]ai.Message, int, store.EntryID, error) {
	h.mu.RLock()
	entries := slices.Clone(h.entries)
	leaf := h.leafID
	h.mu.RUnlock()

	byID := make(map[store.EntryID]store.Entry, len(entries))
	for _, e := range entries {
		byID[e.Base().ID] = e
	}
	common := compaction.LowestCommonAncestor(byID, leaf, target)
	var path []store.Entry
	for id := leaf; id != common; id = byID[id].Base().ParentID {
		path = append(path, byID[id])
	}
	slices.Reverse(path)
	history, err := h.replayMessages(path)
	if err != nil {
		return nil, 0, leaf, err
	}
	return h.roles.convertToLlm(history.Messages), history.TokensEstimate, leaf, nil
}

// resolveModelChange 依次尝试模型目录、持久化快照与初始模型，全部缺失时显式失败。
func (h *historyStore) resolveModelChange(entry *store.ModelChangeEntry) (*ai.Model, error) {
	if entry == nil {
		return nil, ErrModelUnavailable
	}
	if model, ok := h.models.ChatModel(entry.Provider, entry.ModelID); ok && model != nil {
		return model, nil
	}
	if entry.Snapshot != nil {
		return entry.Snapshot, nil
	}
	if h.defaultModel != nil && h.defaultModel.Provider == entry.Provider && h.defaultModel.ID == entry.ModelID {
		return h.defaultModel, nil
	}
	return nil, fmt.Errorf("%w: %s/%s", ErrModelUnavailable, entry.Provider, entry.ModelID)
}

// TranscriptAt 使用会话自己的角色表重放，不把业务消息注册到全局。
func (h *historyStore) TranscriptAt(leaf store.EntryID) (transcript.Result, error) {
	h.mu.RLock()
	entries := slices.Clone(h.entries)
	h.mu.RUnlock()
	return h.replay(entries, leaf)
}

// ActiveEntriesPath 返回从根到当前叶节点的条目副本。
func (h *historyStore) ActiveEntriesPath() ([]store.Entry, store.EntryID) {
	h.mu.RLock()
	entries := slices.Clone(h.entries)
	leaf := h.leafID
	h.mu.RUnlock()
	return activeEntries(entries, leaf), leaf
}

// BuildRunMessages 组装本次运行的消息上下文（包含未提交首轮变更或暂存前缀）。
func (h *historyStore) BuildRunMessages() ([]agent.AgentMessage, error) {
	h.mu.RLock()
	entries := slices.Clone(h.entries)
	leaf := h.leafID
	committed := h.hasCommittedAssistant
	uncommitted := slices.Clone(h.uncommitted)
	model := ai.CloneModel(h.model)
	level := h.thinkingLevel
	h.mu.RUnlock()

	history, err := h.replay(entries, leaf)
	if err != nil {
		return nil, err
	}
	if !committed && len(uncommitted) == 0 {
		changes := h.firstChanges(history, model, level)
		h.mu.Lock()
		if !h.hasCommittedAssistant && len(h.uncommitted) == 0 {
			h.uncommitted = changes
		}
		h.mu.Unlock()
	} else if len(uncommitted) > 0 {
		pending, err := h.replayMessages(uncommitted)
		if err != nil {
			return nil, err
		}
		history.Messages = append(history.Messages, pending.Messages...)
	}
	return history.Messages, nil
}

// replayMessages 只串联可投影消息副本，跳过配置和压缩记录，不改变原分支。
func (h *historyStore) replayMessages(path []store.Entry) (transcript.Result, error) {
	var leaf store.EntryID
	entries := make([]store.Entry, 0, len(path))
	for i, entry := range path {
		if !transcript.CanProject(entry) {
			continue
		}
		cloned := store.CloneEntry(entry)
		base := cloned.Base()
		if base.ID == "" && entry.Type() == store.EntryTypeMessage {
			// 首轮暂存消息尚无持久化 ID，仅在此次重放中按位置编号。
			base.ID = store.EntryID(strconv.Itoa(i + 1))
		}
		base.ParentID = leaf
		store.SetBase(cloned, base)
		entries = append(entries, cloned)
		leaf = base.ID
	}
	return h.replay(entries, leaf)
}

func (h *historyStore) replay(entries []store.Entry, leaf store.EntryID) (transcript.Result, error) {
	decoders := make(map[string]transcript.RoleDecoder, len(h.roles))
	for name, role := range h.roles {
		decoders[name] = func(payload json.RawMessage) (msg agent.AgentMessage, err error) {
			defer func() {
				if v := recover(); v != nil {
					err = fmt.Errorf("session: decoder for %q panicked (%T)", name, v)
				}
			}()
			msg = role.New()
			if err := json.Unmarshal(payload, msg); err != nil {
				return nil, err
			}
			if msg.AgentRole() != name {
				return nil, fmt.Errorf("%w: %s", ErrUnknownRole, name)
			}
			return msg, nil
		}
	}
	return transcript.BuildWithRoles(entries, leaf, decoders)
}

func validReply(reason ai.StopReason) bool {
	return reason == ai.StopReasonStop || reason == ai.StopReasonToolUse || reason == ai.StopReasonLength
}

// CanContinue 从分支末端反查工具结果，不能把未配对的调用送入下一次请求。
func (h *historyStore) CanContinue() bool {
	h.mu.RLock()
	entries := slices.Clone(h.entries)
	id := h.leafID
	h.mu.RUnlock()

	results := make(map[string]bool)
	for i := len(entries) - 1; i >= 0 && id != ""; i-- {
		entry := entries[i]
		if entry.Base().ID != id {
			continue
		}
		id = entry.Base().ParentID
		switch e := entry.(type) {
		case *store.CompactionEntry:
			// 摘要位于保留消息之前，仍按原来的末条消息判断能否继续。
			if e.FirstKeptEntryID == "" {
				return true
			}
		case *store.CustomMessageEntry, *store.BranchSummaryEntry:
			return true
		case *store.MessageEntry:
			switch ai.Role(e.Role) {
			case ai.RoleToolResult:
				var result struct{ ToolCallID string }
				if json.Unmarshal(e.Payload, &result) != nil {
					return false
				}
				results[result.ToolCallID] = true
			case ai.RoleAssistant:
				var reply ai.AssistantMessage
				if json.Unmarshal(e.Payload, &reply) != nil || reply.StopReason == ai.StopReasonStop {
					return false
				}
				if reply.StopReason != ai.StopReasonToolUse {
					return true
				}
				paired := false
				for _, block := range reply.Content {
					if id, ok := toolCallID(block); ok {
						if !results[id] {
							return false
						}
						paired = true
					}
				}
				return paired
			default:
				return true
			}
		}
	}
	return false
}

// 只追加的条目按父节点先于子节点排列，逆序跟随 ParentID 可跳过其他分支。
func activeEntries(entries []store.Entry, leaf store.EntryID) []store.Entry {
	var path []store.Entry
	for i := len(entries) - 1; i >= 0 && leaf != ""; i-- {
		if base := entries[i].Base(); base.ID == leaf {
			path = append(path, entries[i])
			leaf = base.ParentID
		}
	}
	slices.Reverse(path)
	return path
}

func (h *historyStore) EntriesSnapshot(since store.EntryID, active bool) (Entries, error) {
	h.mu.RLock()
	items := slices.Clone(h.entries)
	leaf := h.leafID
	h.mu.RUnlock()

	if active {
		items = activeEntries(items, leaf)
	} else if since != "" {
		i := slices.IndexFunc(items, func(e store.Entry) bool { return e.Base().ID == since })
		if i < 0 {
			return Entries{}, ErrNoEntry
		}
		items = items[i+1:]
	}
	out := Entries{LeafID: leaf, Items: make([]store.Entry, len(items))}
	for i, item := range items {
		out.Items[i] = store.CloneEntry(item)
	}
	return out, nil
}

func newBase(parent store.EntryID) store.BaseEntry {
	now := time.Now()
	return store.BaseEntry{
		ID:       store.EntryID(strconv.FormatInt(now.UnixMilli(), 36) + "-" + rand.Text()[:4]),
		ParentID: parent, Timestamp: now,
	}
}

// AppendEntry 由运行或空闲配置变更独占写入权。只有成功写入的条目才推进叶节点。
func (h *historyStore) AppendEntry(ctx context.Context, entry store.Entry) error {
	if entry == nil {
		return fmt.Errorf("session: unsupported entry %T", entry)
	}
	switch entry.Type() {
	case store.EntryTypeMessage, store.EntryTypeModelChange, store.EntryTypeThinkingLevelChange, store.EntryTypeCompaction:
	default:
		return fmt.Errorf("session: unsupported entry %T", entry)
	}
	base := newBase(h.LeafID())
	store.SetBase(entry, base)
	if err := h.store.Append(ctx, entry); err != nil {
		return err
	}
	h.mu.Lock()
	h.entries = append(h.entries, entry)
	h.leafID = base.ID
	h.mu.Unlock()
	return nil
}

// firstChanges 只暂存首轮最终配置。部分写入后再次启动时，以已经落盘的配置为准。
func (h *historyStore) firstChanges(history transcript.Result, model *ai.Model, thinkingLevel ThinkingLevel) []store.Entry {
	provider, id, level := history.Provider, history.ModelID, history.ThinkingLevel
	if id == "" && h.defaultModel != nil {
		provider, id = h.defaultModel.Provider, h.defaultModel.ID
	}
	if level == "" {
		level = h.defaultThinking
	}
	var changes []store.Entry
	if model != nil && (model.ID != id || model.Provider != provider) {
		changes = append(changes, &store.ModelChangeEntry{Provider: model.Provider, ModelID: model.ID, Snapshot: ai.CloneModel(model)})
	}
	if thinkingLevel != level {
		changes = append(changes, &store.ThinkingLevelChangeEntry{Level: thinkingLevel})
	}
	return changes
}

func (h *historyStore) RecordMessage(ctx context.Context, msg agent.AgentMessage) error {
	value := any(msg)
	if m := standardMessage(msg); m != nil {
		value = m
	} else if _, ok := h.roles[msg.AgentRole()]; !ok {
		return fmt.Errorf("%w: %s", ErrUnknownRole, msg.AgentRole())
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	entry := &store.MessageEntry{Role: msg.AgentRole(), Payload: payload}
	if h.HasCommittedAssistant() {
		return h.AppendEntry(context.WithoutCancel(ctx), entry)
	}
	h.mu.Lock()
	h.uncommitted = append(h.uncommitted, entry)
	h.mu.Unlock()

	reply, ok := value.(*ai.AssistantMessage)
	if !ok || !validReply(reply.StopReason) || ctx.Err() != nil {
		return nil
	}

	// 一旦开始提交，取消不能把首轮截断在用户输入之后。写入失败则保留未写入的后缀。
	ctx = context.WithoutCancel(ctx)
	for {
		h.mu.RLock()
		if len(h.uncommitted) == 0 {
			h.mu.RUnlock()
			break
		}
		next := h.uncommitted[0]
		h.mu.RUnlock()

		if err := h.AppendEntry(ctx, next); err != nil {
			return err
		}
		h.mu.Lock()
		h.uncommitted = h.uncommitted[1:]
		h.mu.Unlock()
	}
	h.mu.Lock()
	h.uncommitted = nil
	h.hasCommittedAssistant = true
	h.mu.Unlock()
	return nil
}

// Entries 返回所有分支中 since 之后追加的条目。
func (s *Session) Entries(ctx context.Context, since store.EntryID) (Entries, error) {
	return s.historySnapshot(ctx, since, false, false)
}

// ActivePath 返回根到当前叶节点的历史。
func (s *Session) ActivePath(ctx context.Context) (Entries, error) {
	return s.historySnapshot(ctx, "", true, false)
}

func (s *Session) historySnapshot(ctx context.Context, since store.EntryID, active, extension bool) (Entries, error) {
	if err := s.life.HistoryReadError(ctx, extension); err != nil {
		return Entries{}, err
	}
	return s.history.EntriesSnapshot(since, active)
}

// Tree 按追加顺序组织同一父节点下的各分支。
func (s *Session) Tree(ctx context.Context) ([]TreeNode, error) {
	all, err := s.Entries(ctx, "")
	if err != nil {
		return nil, err
	}
	children := make(map[store.EntryID][]TreeNode)
	for i := len(all.Items) - 1; i >= 0; i-- {
		e := all.Items[i]
		base := e.Base()
		nodes := children[base.ID]
		slices.Reverse(nodes)
		children[base.ParentID] = append(children[base.ParentID], TreeNode{Entry: e, Children: nodes})
	}
	roots := children[""]
	slices.Reverse(roots)
	return roots, nil
}

// RawMessagePageOptions 描述从指定叶节点沿父指针倒序分页读取原始消息的查询参数。
type RawMessagePageOptions struct {
	LeafID   store.EntryID // 为空时默认读取当前 Store 的叶节点
	BeforeID store.EntryID // 游标条目 ID（不含该条目）；为空时从 LeafID 开始
	Limit    int           // 单页最大返回的 MessageEntry 条数；<= 0 表示不限制
}

// RawMessagePage 表示主分支原始 MessageEntry 的分页读取结果。
type RawMessagePage struct {
	Items      []*store.MessageEntry // 按时间正序（从旧到新）排列的本页消息
	NextBefore store.EntryID         // 下一页游标（本页最旧一条的 ID；无更多时为空）
	HasMore    bool
}

// RawMessages 从指定叶节点沿 parent_id 倒序回溯原始 MessageEntry，绕开压缩裁剪且不受运行期 ErrBusy 限制。
func (s *Session) RawMessages(ctx context.Context, opts RawMessagePageOptions) (RawMessagePage, error) {
	return ReadRawMessages(ctx, s.opts.Store, opts)
}

// ReadRawMessages 直接从 store.Store 沿主分支 parent_id 倒序分页读取原始 MessageEntry，
// 供 Session.RawMessages 与无驻留只读查询共用，避免跨层复制条目树遍历逻辑。
func ReadRawMessages(ctx context.Context, st store.Store, opts RawMessagePageOptions) (RawMessagePage, error) {
	if err := ctx.Err(); err != nil {
		return RawMessagePage{}, err
	}
	if st == nil {
		return RawMessagePage{}, ErrInvalidOptions
	}
	leafID := opts.LeafID
	if leafID == "" {
		leaf, ok, err := st.Leaf(ctx)
		if err != nil {
			return RawMessagePage{}, err
		}
		if !ok || leaf == "" {
			if opts.BeforeID != "" {
				return RawMessagePage{}, store.ErrNoEntry
			}
			return RawMessagePage{}, nil
		}
		leafID = leaf
	}
	entries, err := st.Entries(ctx, "")
	if err != nil {
		return RawMessagePage{}, err
	}
	byID := make(map[store.EntryID]store.Entry, len(entries))
	for _, e := range entries {
		if e != nil {
			byID[e.Base().ID] = e
		}
	}
	if _, ok := byID[leafID]; !ok {
		return RawMessagePage{}, store.ErrNoEntry
	}

	var collected []*store.MessageEntry
	collecting := opts.BeforeID == ""
	hasMore := false
	seen := make(map[store.EntryID]struct{}, len(byID))

	for cur := leafID; cur != ""; {
		if _, dup := seen[cur]; dup {
			break
		}
		seen[cur] = struct{}{}
		e, ok := byID[cur]
		if !ok {
			return RawMessagePage{}, store.ErrNoEntry
		}
		base := e.Base()
		if !collecting {
			if base.ID == opts.BeforeID {
				collecting = true
			}
			cur = base.ParentID
			continue
		}
		if msg, ok := e.(*store.MessageEntry); ok {
			if opts.Limit > 0 && len(collected) >= opts.Limit {
				hasMore = true
				break
			}
			collected = append(collected, store.CloneEntry(msg).(*store.MessageEntry))
		}
		cur = base.ParentID
	}

	if !collecting && opts.BeforeID != "" {
		return RawMessagePage{}, store.ErrNoEntry
	}
	slices.Reverse(collected)
	var nextBefore store.EntryID
	if hasMore && len(collected) > 0 {
		nextBefore = collected[0].ID
	}
	return RawMessagePage{
		Items:      collected,
		NextBefore: nextBefore,
		HasMore:    hasMore,
	}, nil
}
