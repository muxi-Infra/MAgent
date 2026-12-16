package session

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
	"github.com/muxi-Infra/MAgent/pkg/session/transcript"
)

func (s *Session) restore(ctx context.Context) error {
	st := s.opts.Store
	header, err := st.Header(ctx)
	if err != nil {
		return err
	}
	if header.Version != 1 {
		return store.ErrUnsupportedVersion
	}
	s.header = header
	s.entries, err = st.Entries(ctx, "")
	if err != nil {
		return err
	}
	leaf, ok, err := st.Leaf(ctx)
	if err != nil {
		return err
	}
	if ok {
		s.leafID = leaf
	}
	state, err := s.branchState(s.leafID)
	if err != nil {
		return err
	}
	s.applyBranch(state)
	return ctx.Err()
}

// Open 与 Rewind 共用同一套分支恢复规则，切换前先完成所有可能失败的读取。
type branchState struct {
	model     *ai.Model
	level     ThinkingLevel
	committed bool
}

func (s *Session) branchState(leaf store.EntryID) (branchState, error) {
	state := branchState{model: s.opts.Model, level: s.opts.ThinkingLevel}
	history, err := s.transcriptAt(leaf)
	if err != nil {
		return state, err
	}
	var modelChange *store.ModelChangeEntry
	for _, e := range activeEntries(s.entries, leaf) {
		if entry, ok := e.(*store.ModelChangeEntry); ok {
			modelChange = entry
		}
	}
	if modelChange != nil {
		model, err := s.resolveModelChange(modelChange)
		if err != nil {
			return state, err
		}
		state.model = cloneModel(model)
	} else if history.ModelID != "" {
		model, _ := s.opts.Models.ChatModel(history.Provider, history.ModelID)
		state.model = cloneModel(model)
	}
	if history.ThinkingLevel != "" {
		state.level = history.ThinkingLevel
	}
	for _, e := range activeEntries(s.entries, leaf) {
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

func (s *Session) applyBranch(state branchState) {
	s.model, s.thinkingLevel = state.model, state.level
	s.hasCommittedAssistant = state.committed
	s.uncommitted = nil
	s.systemPrompt, s.state.ErrorMessage = "", ""
}

// resolveModelChange 依次尝试模型目录、持久化快照与初始模型，全部缺失时显式失败。
func (s *Session) resolveModelChange(entry *store.ModelChangeEntry) (*ai.Model, error) {
	if entry == nil {
		return nil, ErrModelUnavailable
	}
	if model, ok := s.opts.Models.ChatModel(entry.Provider, entry.ModelID); ok && model != nil {
		return model, nil
	}
	if entry.Snapshot != nil {
		return entry.Snapshot, nil
	}
	if s.opts.Model != nil && s.opts.Model.Provider == entry.Provider && s.opts.Model.ID == entry.ModelID {
		return s.opts.Model, nil
	}
	return nil, fmt.Errorf("%w: %s/%s", ErrModelUnavailable, entry.Provider, entry.ModelID)
}

// transcriptAt 使用会话自己的角色表重放，不把业务消息注册到全局。
func (s *Session) transcriptAt(leaf store.EntryID) (transcript.Result, error) {
	return s.replay(s.entries, leaf)
}

// replayMessages 只串联消息副本，跳过配置和压缩记录，不改变原分支。
func (s *Session) replayMessages(path []store.Entry) (transcript.Result, error) {
	var leaf store.EntryID
	entries := make([]store.Entry, 0, len(path))
	for i, entry := range path {
		switch e := entry.(type) {
		case *store.MessageEntry:
			v := *e
			if v.ID == "" {
				// 首轮暂存消息尚无持久化 ID，仅在此次重放中按位置编号。
				v.ID = store.EntryID(strconv.Itoa(i + 1))
			}
			v.ParentID = leaf
			entries = append(entries, &v)
		case *store.CustomMessageEntry:
			v := *e
			v.ParentID = leaf
			entries = append(entries, &v)
		case *store.BranchSummaryEntry:
			v := *e
			v.ParentID = leaf
			entries = append(entries, &v)
		default:
			continue
		}
		leaf = entries[len(entries)-1].Base().ID
	}
	return s.replay(entries, leaf)
}

func (s *Session) replay(entries []store.Entry, leaf store.EntryID) (transcript.Result, error) {
	decoders := make(map[string]transcript.RoleDecoder, len(s.roles))
	for name, role := range s.roles {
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

// canContinue 从分支末端反查工具结果，不能把未配对的调用送入下一次请求。
func (s *Session) canContinue() bool {
	results := make(map[string]bool)
	id := s.leafID
	for i := len(s.entries) - 1; i >= 0 && id != ""; i-- {
		entry := s.entries[i]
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

// Entries 返回所有分支中 since 之后追加的条目。
func (s *Session) Entries(ctx context.Context, since store.EntryID) (Entries, error) {
	return s.history(ctx, since, false, false)
}

// ActivePath 返回根到当前叶节点的历史。
func (s *Session) ActivePath(ctx context.Context) (Entries, error) {
	return s.history(ctx, "", true, false)
}

func (s *Session) history(ctx context.Context, since store.EntryID, active, extension bool) (Entries, error) {
	s.mu.Lock()
	err := s.idleError(ctx)
	if extension && !s.closed {
		err = ctx.Err()
	}
	items, leaf := s.entries, s.leafID
	s.mu.Unlock()
	if err != nil {
		return Entries{}, err
	}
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
		out.Items[i] = cloneEntry(item)
	}
	return out, nil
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

func cloneEntry(entry store.Entry) store.Entry {
	switch e := entry.(type) {
	case *store.MessageEntry:
		v := *e
		v.Payload = bytes.Clone(e.Payload)
		return &v
	case *store.CustomMessageEntry:
		v := *e
		v.Content, v.Details = ai.CloneContents(e.Content), bytes.Clone(e.Details)
		return &v
	case *store.CompactionEntry:
		v := *e
		v.System.Sections = slices.Clone(e.System.Sections)
		v.System.Tools = cloneDeclarations(e.System.Tools)
		v.Usage, v.Details = e.Usage.Clone(), bytes.Clone(e.Details)
		return &v
	case *store.BranchSummaryEntry:
		v := *e
		v.Usage, v.Details = e.Usage.Clone(), bytes.Clone(e.Details)
		return &v
	case *store.CustomEntry:
		v := *e
		v.Data = bytes.Clone(e.Data)
		return &v
	case *store.ThinkingLevelChangeEntry:
		v := *e
		return &v
	case *store.ModelChangeEntry:
		v := *e
		v.Snapshot = cloneModel(e.Snapshot)
		return &v
	case *store.SessionInfoEntry:
		v := *e
		return &v
	case *store.LabelEntry:
		v := *e
		return &v
	}
	return entry
}

func newBase(parent store.EntryID) store.BaseEntry {
	now := time.Now()
	return store.BaseEntry{
		ID:       store.EntryID(strconv.FormatInt(now.UnixMilli(), 36) + "-" + rand.Text()[:4]),
		ParentID: parent, Timestamp: now,
	}
}

// appendEntry 由运行或空闲配置变更独占写入权。只有成功写入的条目才推进叶节点。
func (s *Session) appendEntry(ctx context.Context, entry store.Entry) error {
	base := newBase(s.leafID)
	switch e := entry.(type) {
	case *store.MessageEntry:
		e.BaseEntry = base
	case *store.ModelChangeEntry:
		e.BaseEntry = base
	case *store.ThinkingLevelChangeEntry:
		e.BaseEntry = base
	case *store.CompactionEntry:
		e.BaseEntry = base
	default:
		return fmt.Errorf("session: unsupported entry %T", entry)
	}
	if err := s.opts.Store.Append(ctx, entry); err != nil {
		return err
	}
	s.mu.Lock()
	s.entries = append(s.entries, entry)
	s.leafID = base.ID
	s.mu.Unlock()
	return nil
}

// firstChanges 只暂存首轮最终配置。部分写入后再次启动时，以已经落盘的配置为准。
func (s *Session) firstChanges(history transcript.Result) []store.Entry {
	provider, id, level := history.Provider, history.ModelID, history.ThinkingLevel
	if id == "" {
		provider, id = s.opts.Model.Provider, s.opts.Model.ID
	}
	if level == "" {
		level = s.opts.ThinkingLevel
	}
	var changes []store.Entry
	if s.model.ID != id || s.model.Provider != provider {
		changes = append(changes, &store.ModelChangeEntry{Provider: s.model.Provider, ModelID: s.model.ID, Snapshot: cloneModel(s.model)})
	}
	if s.thinkingLevel != level {
		changes = append(changes, &store.ThinkingLevelChangeEntry{Level: s.thinkingLevel})
	}
	return changes
}

func (s *Session) recordMessage(ctx context.Context, msg agent.AgentMessage) error {
	value := any(msg)
	if m := standardMessage(msg); m != nil {
		value = m
	} else if _, ok := s.roles[msg.AgentRole()]; !ok {
		return fmt.Errorf("%w: %s", ErrUnknownRole, msg.AgentRole())
	}
	payload, err := json.Marshal(value)
	if err != nil {
		return err
	}
	entry := &store.MessageEntry{Role: msg.AgentRole(), Payload: payload}
	if s.hasCommittedAssistant {
		return s.appendEntry(context.WithoutCancel(ctx), entry)
	}
	s.uncommitted = append(s.uncommitted, entry)
	reply, ok := value.(*ai.AssistantMessage)
	if !ok || !validReply(reply.StopReason) || ctx.Err() != nil {
		return nil
	}

	// 一旦开始提交，取消不能把首轮截断在用户输入之后。写入失败则保留未写入的后缀。
	ctx = context.WithoutCancel(ctx)
	for len(s.uncommitted) > 0 {
		if err := s.appendEntry(ctx, s.uncommitted[0]); err != nil {
			return err
		}
		s.uncommitted = s.uncommitted[1:]
	}
	s.uncommitted = nil
	s.hasCommittedAssistant = true
	return nil
}
