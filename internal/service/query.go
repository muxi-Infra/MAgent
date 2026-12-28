package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

// GetSessionSnapshot 查询单会话实时运行态与待决审批快照。
func (s *SessionService) GetSessionSnapshot(ctx context.Context, appID, userID, sessionID string) (SessionSnapshot, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	if appID == "" || userID == "" || sessionID == "" {
		return SessionSnapshot{}, fmt.Errorf("%w: app_id, user_id and session_id are required", ErrInvalidArgument)
	}

	if run := s.lookupActiveRun(sessionID); run != nil {
		if run.appID != appID || run.userID != userID {
			return SessionSnapshot{}, ErrForbidden
		}
		return s.activeRunSnapshot(run), nil
	}

	if s.deps.Store == nil {
		return SessionSnapshot{}, ErrNotImplemented
	}

	rec, err := s.deps.Store.GetSession(ctx, appID, userID, sessionID)
	if err != nil {
		return SessionSnapshot{}, mapStorageError(err)
	}

	snap := SessionSnapshot{
		SessionID:        rec.SessionID,
		AgentID:          rec.AgentID,
		ThinkingLevel:    string(ai.ThinkingOff),
		Tools:            []string{},
		PendingToolCalls: []string{},
		PendingApprovals: []PendingApproval{},
	}

	profileFound := false
	if s.deps.GetRuntime != nil || s.deps.AcquireRuntime != nil {
		if rt, releaseRT, rtErr := s.acquireRuntime(appID); rtErr == nil && rt != nil {
			if releaseRT != nil {
				defer releaseRT()
			}
			if p, ok := rt.Profile(rec.AgentID); ok && p != nil {
				profileFound = true
				snap.Provider = string(p.Provider)
				snap.Model = string(p.Model)
				if p.ThinkingLevel != "" {
					snap.ThinkingLevel = string(p.ThinkingLevel)
				}
				if tools, ok := rt.ProfileTools(rec.AgentID); ok {
					snap.Tools = make([]string, 0, len(tools))
					for _, t := range tools {
						snap.Tools = append(snap.Tools, t.Declaration().Name)
					}
				}
			}
		}
	}

	// 读取空闲会话底层存储的 LeafID；若 Profile 已被删除则回退读取历史 ModelChangeEntry。
	if s.deps.SessionStore != nil {
		if st, openErr := s.deps.SessionStore.ForRun(false).Open(ctx, sessionID); openErr == nil {
			defer func() { _ = st.Close() }()
			if leaf, ok, leafErr := st.Leaf(ctx); leafErr == nil && ok {
				snap.LeafID = string(leaf)
			}
			if !profileFound && snap.LeafID != "" {
				if entries, entErr := st.Entries(ctx, ""); entErr == nil {
					fillFallbackModelFromEntries(entries, store.EntryID(snap.LeafID), &snap)
				}
			}
		}
	}

	return snap, nil
}

// ListMessages 分页读取主分支原始消息并对齐活跃 Run 游标。
func (s *SessionService) ListMessages(ctx context.Context, appID, userID, sessionID, beforeID string, limit int) (MessagePage, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	beforeID = strings.TrimSpace(beforeID)
	if appID == "" || userID == "" || sessionID == "" {
		return MessagePage{}, fmt.Errorf("%w: app_id, user_id and session_id are required", ErrInvalidArgument)
	}
	if limit == 0 {
		limit = 50
	}
	if limit < 1 || limit > 200 {
		return MessagePage{}, fmt.Errorf("%w: limit must be in 1..200", ErrInvalidArgument)
	}

	if run := s.lookupActiveRun(sessionID); run != nil {
		if run.appID != appID || run.userID != userID {
			return MessagePage{}, ErrForbidden
		}
		// 若 Run 尚未进入收尾关闭 Store，优先通过活跃 Run 读取并附带对齐游标；
		// 一旦进入收尾（sess.Close 可能已关闭其底层 Store），持久化会话安全回退至独立只读 Store 打开。
		if !run.settling.Load() {
			page, err := s.activeRunMessages(ctx, run, beforeID, limit)
			if err == nil || run.ephemeral || !run.settling.Load() {
				return page, err
			}
		} else if run.ephemeral {
			return MessagePage{}, ErrNotFound
		}
	}

	if s.deps.Store == nil || s.deps.SessionStore == nil {
		return MessagePage{}, ErrNotImplemented
	}

	if _, err := s.deps.Store.GetSession(ctx, appID, userID, sessionID); err != nil {
		return MessagePage{}, mapStorageError(err)
	}

	st, err := s.deps.SessionStore.ForRun(false).Open(ctx, sessionID)
	if err != nil {
		return MessagePage{}, mapStorageError(err)
	}
	defer func() { _ = st.Close() }()

	page, err := session.ReadRawMessages(ctx, st, session.RawMessagePageOptions{
		BeforeID: store.EntryID(beforeID),
		Limit:    limit,
	})
	if err != nil {
		if errors.Is(err, store.ErrNoEntry) {
			return MessagePage{}, fmt.Errorf("%w: before_id %q", ErrNotFound, beforeID)
		}
		return MessagePage{}, err
	}

	items := make([]MessageItem, 0, len(page.Items))
	for _, entry := range page.Items {
		items = append(items, messageEntryToItem(entry))
	}
	return MessagePage{
		SessionID: sessionID,
		HasMore:   page.HasMore,
		Messages:  items,
	}, nil
}

func (s *SessionService) activeRunSnapshot(run *activeRun) SessionSnapshot {
	st := run.sess.State()
	lastID, streamingMsg := run.broadcaster.SnapshotState()
	snap := SessionSnapshot{
		SessionID:        run.sessionID,
		AgentID:          run.agentID,
		ThinkingLevel:    string(st.ThinkingLevel),
		Tools:            st.Tools,
		LeafID:           string(st.LeafID),
		IsStreaming:      true,
		ActiveRunID:      run.runID,
		LastEventID:      lastID,
		StreamingMessage: streamingMsg,
		PendingToolCalls: st.PendingToolCalls,
		PendingApprovals: run.pendingApprovalsSnapshot(),
		ErrorMessage:     st.ErrorMessage,
	}
	if st.Model != nil {
		snap.Provider = string(st.Model.Provider)
		snap.Model = string(st.Model.ID)
	}
	if snap.ThinkingLevel == "" {
		snap.ThinkingLevel = string(ai.ThinkingOff)
	}
	if snap.Tools == nil {
		snap.Tools = []string{}
	}
	if snap.PendingToolCalls == nil {
		snap.PendingToolCalls = []string{}
	}
	return snap
}

func (s *SessionService) activeRunMessages(ctx context.Context, run *activeRun, beforeID string, limit int) (MessagePage, error) {
	rawPage, err := run.sess.RawMessages(ctx, session.RawMessagePageOptions{
		BeforeID: store.EntryID(beforeID),
		Limit:    limit,
	})
	if err != nil {
		if errors.Is(err, store.ErrNoEntry) {
			return MessagePage{}, fmt.Errorf("%w: before_id %q", ErrNotFound, beforeID)
		}
		return MessagePage{}, err
	}
	// 先排空广播器中已入队的 MessageEnd 再采样 after_event_id，避免客户端重连重复收到已落盘消息的 message_end。
	run.broadcaster.Flush()
	lastID := run.broadcaster.LastEventID()

	items := make([]MessageItem, 0, len(rawPage.Items))
	for _, entry := range rawPage.Items {
		items = append(items, messageEntryToItem(entry))
	}

	// 新会话首轮在收到首个有效 AssistantMessage 之前，用户消息暂存在内存尚未落盘，由活跃 Run 补齐合并。
	if beforeID == "" && len(items) == 0 {
		uncommitted := run.snapshotUncommitted()
		if len(uncommitted) > limit {
			uncommitted = uncommitted[len(uncommitted)-limit:]
		}
		items = append(items, uncommitted...)
	}

	page := MessagePage{
		SessionID: run.sessionID,
		HasMore:   rawPage.HasMore,
		Messages:  items,
	}
	if beforeID == "" {
		page.ActiveRunID = run.runID
		page.AfterEventID = &lastID
	}
	return page, nil
}

func fillFallbackModelFromEntries(entries []store.Entry, leafID store.EntryID, snap *SessionSnapshot) {
	byID := make(map[store.EntryID]store.Entry, len(entries))
	for _, e := range entries {
		if e != nil {
			byID[e.Base().ID] = e
		}
	}
	seen := make(map[store.EntryID]struct{}, len(byID))
	for cur := leafID; cur != ""; {
		if _, dup := seen[cur]; dup {
			break
		}
		seen[cur] = struct{}{}
		e, ok := byID[cur]
		if !ok {
			break
		}
		if mc, ok := e.(*store.ModelChangeEntry); ok && snap.Model == "" {
			snap.Provider = string(mc.Provider)
			snap.Model = string(mc.ModelID)
		}
		if tc, ok := e.(*store.ThinkingLevelChangeEntry); ok && snap.ThinkingLevel == string(ai.ThinkingOff) && tc.Level != "" {
			snap.ThinkingLevel = string(tc.Level)
		}
		if snap.Model != "" {
			break
		}
		cur = e.Base().ParentID
	}
}

func messageEntryToItem(entry *store.MessageEntry) MessageItem {
	return MessageItem{
		EntryID:   string(entry.ID),
		Role:      entry.Role,
		Content:   extractContentFromPayload(entry.Payload),
		CreatedAt: entry.Timestamp,
	}
}

func extractContentFromPayload(payload json.RawMessage) json.RawMessage {
	if len(payload) == 0 {
		return json.RawMessage("[]")
	}
	var obj map[string]json.RawMessage
	if err := json.Unmarshal(payload, &obj); err == nil && obj != nil {
		if rawContent, hasContent := obj["content"]; hasContent {
			if len(rawContent) == 0 || string(bytes.TrimSpace(rawContent)) == "null" {
				return json.RawMessage("[]")
			}
			var blocks ai.Contents
			if err := json.Unmarshal(rawContent, &blocks); err == nil {
				return marshalContentBlocks(blocks)
			}
			return rawContent
		}
	}
	return payload
}

// marshalContentBlocks 将 SDK ai.Content 切片统一编码为 server-api.md v1 约定的 JSON 数组。
func marshalContentBlocks(blocks []ai.Content) json.RawMessage {
	out := make([]any, 0, len(blocks))
	for _, b := range blocks {
		switch v := b.(type) {
		case ai.TextContent:
			out = append(out, map[string]any{
				"type": "text",
				"text": v.Text,
			})
		case ai.ThinkingContent:
			out = append(out, map[string]any{
				"type":     "thinking",
				"thinking": v.Thinking,
			})
		case ai.ImageContent:
			out = append(out, map[string]any{
				"type":      "image",
				"mime_type": v.MIMEType,
				"data":      v.Data,
			})
		case ai.ToolCall:
			args := v.Arguments
			if len(args) == 0 || !json.Valid(args) {
				args = json.RawMessage("{}")
			}
			out = append(out, map[string]any{
				"type":      "tool_call",
				"id":        v.ID,
				"name":      v.Name,
				"arguments": args,
			})
		}
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return json.RawMessage("[]")
	}
	return raw
}
