package service

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/muxi-Infra/MAgent/internal/storage"
	"github.com/muxi-Infra/MAgent/pkg/runtime"
	"github.com/muxi-Infra/MAgent/pkg/session"
)

type approvalState int

const (
	approvalStatePending approvalState = iota
	approvalStateApproved
	approvalStateRejected
	approvalStateTimeout
	approvalStateAborted
)

type approvalOutcome struct {
	allow  bool
	reason string
}

type approvalEntry struct {
	toolCallID     string
	toolName       string
	arguments      json.RawMessage
	timeoutSeconds int
	createdAt      time.Time
	expiresAt      time.Time

	state     approvalState
	decidedAt time.Time
	resultCh  chan approvalOutcome
}

// PromptHandler 返回供 runtime.Config 注册的统一在线审批回调。
// 命中 ask 规则的工具在独立协程内挂起等待人工审批、120s 超时 fail-closed 或 Run 中止，绝不阻塞同批次其他安全工具。
func (s *SessionService) PromptHandler() runtime.ApprovalPromptHandler {
	return func(ctx context.Context, req session.ApprovalRequest) (session.Approval, error) {
		meta, ok := runMetaFromContext(ctx)
		if !ok {
			return session.Approval{Allow: false, Reason: "missing active run context; do not automatically retry this tool call"}, nil
		}
		run := s.lookupActiveRun(meta.sessionID)
		if run == nil || run.runID != meta.runID {
			return session.Approval{Allow: false, Reason: "run is no longer active; do not automatically retry this tool call"}, nil
		}
		timeout := s.deps.Config.Limits.ApprovalTimeout
		if timeout <= 0 {
			timeout = 120 * time.Second
		}
		timeoutSec := int(timeout / time.Second)
		if timeoutSec <= 0 {
			timeoutSec = 1
		}

		now := s.now().UTC()
		expiresAt := now.Add(timeout)
		args := bytes.Clone(req.Arguments)
		if len(args) == 0 || !json.Valid(args) {
			args = json.RawMessage("{}")
		}

		entry := &approvalEntry{
			toolCallID:     req.ToolCallID,
			toolName:       req.ToolName,
			arguments:      args,
			timeoutSeconds: timeoutSec,
			createdAt:      now,
			expiresAt:      expiresAt,
			state:          approvalStatePending,
			resultCh:       make(chan approvalOutcome, 1),
		}

		// 遵循统一锁序 s.mu -> run.approvalMu：与 Drain 的 s.mu 写锁互斥，彻底消除检查 draining 与登记审批之间的 TOCTOU 竞态。
		s.mu.RLock()
		draining := s.draining
		if !draining {
			run.approvalMu.Lock()
			if run.approvals == nil {
				run.approvals = make(map[string]*approvalEntry)
			}
			run.approvals[req.ToolCallID] = entry
			run.approvalMu.Unlock()
		}
		s.mu.RUnlock()

		if draining {
			s.persistApprovalLog(run, entry, storage.ApprovalDecisionAborted, "service draining", now)
			// 停机期触发审批时主动异步中止整次 Run，避免 SDK 将审批错误降级为普通工具报错继续发起下一轮推理。
			s.abortRunsAsync([]*activeRun{run})
			waitTimer := time.NewTimer(2 * time.Second)
			defer waitTimer.Stop()
			select {
			case <-ctx.Done():
				return session.Approval{Allow: false, Reason: "service draining"}, ctx.Err()
			case <-waitTimer.C:
				return session.Approval{Allow: false, Reason: "service draining"}, ErrServiceDraining
			}
		}

		// 先排空此前已入队的 delta/message_end，保证事件序满足 message_end -> approval_required -> tool_start。
		run.broadcaster.Flush()
		run.broadcaster.Publish("approval_required", ApprovalRequiredEvent{
			RunID:          run.runID,
			SessionID:      run.sessionID,
			ToolCallID:     req.ToolCallID,
			ToolName:       req.ToolName,
			Arguments:      bytes.Clone(args),
			TimeoutSeconds: timeoutSec,
			ExpiresAt:      expiresAt,
		})

		timer := time.NewTimer(timeout)
		defer timer.Stop()

		select {
		case res := <-entry.resultCh:
			return session.Approval{Allow: res.allow, Reason: res.reason}, nil
		case <-timer.C:
			decidedAt := s.now().UTC()
			if won, _ := run.resolveApproval(entry, approvalStateTimeout, approvalOutcome{
				allow:  false,
				reason: "approval timed out; do not automatically retry this tool call",
			}, decidedAt); won {
				s.persistApprovalLog(run, entry, storage.ApprovalDecisionTimeout, "approval timed out", decidedAt)
			}
			res := <-entry.resultCh
			return session.Approval{Allow: res.allow, Reason: res.reason}, nil
		case <-ctx.Done():
			decidedAt := s.now().UTC()
			if won, _ := run.resolveApproval(entry, approvalStateAborted, approvalOutcome{
				allow:  false,
				reason: "run aborted",
			}, decidedAt); won {
				s.persistApprovalLog(run, entry, storage.ApprovalDecisionAborted, "run aborted", decidedAt)
			}
			return session.Approval{Allow: false, Reason: "run aborted"}, ctx.Err()
		}
	}
}

// SubmitApproval 提交高风险工具审批决定并落库审计。
func (s *SessionService) SubmitApproval(ctx context.Context, appID, userID, sessionID, runID, toolCallID string, in ApprovalInput) (ApprovalResult, error) {
	appID = strings.TrimSpace(appID)
	userID = strings.TrimSpace(userID)
	sessionID = strings.TrimSpace(sessionID)
	runID = strings.TrimSpace(runID)
	toolCallID = strings.TrimSpace(toolCallID)
	if appID == "" || userID == "" || sessionID == "" || runID == "" || toolCallID == "" {
		return ApprovalResult{}, fmt.Errorf("%w: app_id, user_id, session_id, run_id and tool_call_id are required", ErrInvalidArgument)
	}

	run := s.lookupActiveRun(sessionID)
	if run == nil {
		if s.deps.Store == nil {
			return ApprovalResult{}, ErrNotImplemented
		}
		if _, err := s.deps.Store.GetSession(ctx, appID, userID, sessionID); err != nil {
			return ApprovalResult{}, mapStorageError(err)
		}
		return ApprovalResult{}, ErrRunNotActive
	}
	if run.appID != appID || run.userID != userID {
		return ApprovalResult{}, ErrForbidden
	}
	if run.runID != runID {
		return ApprovalResult{}, ErrRunNotActive
	}

	run.approvalMu.Lock()
	entry := run.approvals[toolCallID]
	run.approvalMu.Unlock()
	if entry == nil {
		return ApprovalResult{}, fmt.Errorf("%w: approval %q not found in run %q", ErrNotFound, toolCallID, runID)
	}

	now := s.now().UTC()
	targetState := approvalStateRejected
	decision := storage.ApprovalDecisionRejected
	outcomeReason := strings.TrimSpace(in.Reason)
	if in.Allow {
		targetState = approvalStateApproved
		decision = storage.ApprovalDecisionApproved
	} else {
		if outcomeReason == "" {
			outcomeReason = "tool call rejected by user; do not automatically retry this tool call"
		} else {
			outcomeReason += " (do not automatically retry this tool call)"
		}
	}

	won, prev := run.resolveApproval(entry, targetState, approvalOutcome{
		allow:  in.Allow,
		reason: outcomeReason,
	}, now)
	if !won {
		switch prev {
		case approvalStateTimeout:
			return ApprovalResult{}, fmt.Errorf("%w: tool_call_id %q expired", ErrApprovalExpired, toolCallID)
		case approvalStateApproved, approvalStateRejected:
			return ApprovalResult{}, fmt.Errorf("%w: tool_call_id %q already resolved", ErrApprovalAlreadyResolved, toolCallID)
		default:
			return ApprovalResult{}, ErrRunNotActive
		}
	}

	s.persistApprovalLog(run, entry, decision, strings.TrimSpace(in.Reason), now)
	return ApprovalResult{
		RunID:      runID,
		ToolCallID: toolCallID,
		Allow:      in.Allow,
		DecidedAt:  now,
	}, nil
}

func (r *activeRun) resolveApproval(entry *approvalEntry, next approvalState, outcome approvalOutcome, at time.Time) (bool, approvalState) {
	r.approvalMu.Lock()
	defer r.approvalMu.Unlock()
	if entry.state != approvalStatePending {
		return false, entry.state
	}
	entry.state = next
	entry.decidedAt = at
	entry.resultCh <- outcome
	return true, approvalStatePending
}

func (r *activeRun) pendingApprovalsSnapshot() []PendingApproval {
	r.approvalMu.Lock()
	defer r.approvalMu.Unlock()
	out := make([]PendingApproval, 0, len(r.approvals))
	for _, entry := range r.approvals {
		if entry.state != approvalStatePending {
			continue
		}
		out = append(out, PendingApproval{
			RunID:          r.runID,
			ToolCallID:     entry.toolCallID,
			ToolName:       entry.toolName,
			Arguments:      bytes.Clone(entry.arguments),
			TimeoutSeconds: entry.timeoutSeconds,
			ExpiresAt:      entry.expiresAt,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ExpiresAt.Equal(out[j].ExpiresAt) {
			return out[i].ToolCallID < out[j].ToolCallID
		}
		return out[i].ExpiresAt.Before(out[j].ExpiresAt)
	})
	return out
}

func (r *activeRun) hasPendingApprovals() bool {
	r.approvalMu.Lock()
	defer r.approvalMu.Unlock()
	for _, entry := range r.approvals {
		if entry.state == approvalStatePending {
			return true
		}
	}
	return false
}

func (s *SessionService) persistApprovalLog(run *activeRun, entry *approvalEntry, decision storage.ApprovalDecision, reason string, decidedAt time.Time) {
	if s.deps.Store == nil {
		return
	}
	opCtx, cancel := context.WithTimeout(context.Background(), backgroundOpTimeout)
	defer cancel()
	if err := s.deps.Store.AppendApprovalLog(opCtx, storage.ApprovalLog{
		RunID:      run.runID,
		AppID:      run.appID,
		UserID:     run.userID,
		SessionID:  run.sessionID,
		ToolCallID: entry.toolCallID,
		ToolName:   entry.toolName,
		Arguments:  string(entry.arguments),
		Decision:   decision,
		Reason:     reason,
		CreatedAt:  entry.createdAt,
		DecidedAt:  decidedAt,
	}); err != nil {
		slog.ErrorContext(opCtx, "service: append approval log failed",
			"run_id", run.runID, "session_id", run.sessionID, "app_id", run.appID,
			"tool_call_id", entry.toolCallID, "decision", decision, "error", err)
	}
}
