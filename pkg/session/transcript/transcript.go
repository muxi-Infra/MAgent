package transcript

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/agent"
	"github.com/muxi-Infra/MAgent/pkg/ai"
	"github.com/muxi-Infra/MAgent/pkg/session/store"
)

const (
	// RoleCompactionSummary 是压缩摘要消息在 Agent 转录中的角色标识。
	RoleCompactionSummary = "compactionSummary"
	// RoleBranchSummary 是分支摘要消息在 Agent 转录中的角色标识。
	RoleBranchSummary = "branchSummary"
	// RoleCustom 是自定义消息在 Agent 转录中的角色标识。
	RoleCustom = "custom"
)

var errCycleDetected = errors.New("transcript: cycle detected in parentId chain")

// CompactionSummaryMessage 表示上下文压缩后注入转录的摘要消息。
type CompactionSummaryMessage struct {
	Summary      string    `json:"summary"`
	TokensBefore int       `json:"tokensBefore"`
	Timestamp    time.Time `json:"timestamp"`
}

// AgentRole 返回压缩摘要消息的角色标识。
func (CompactionSummaryMessage) AgentRole() string { return RoleCompactionSummary }

// BranchSummaryMessage 表示分支切换后注入转录的摘要消息。
type BranchSummaryMessage struct {
	Summary   string        `json:"summary"`
	FromID    store.EntryID `json:"fromId"`
	Timestamp time.Time     `json:"timestamp"`
}

// AgentRole 返回分支摘要消息的角色标识。
func (BranchSummaryMessage) AgentRole() string { return RoleBranchSummary }

// CustomAgentMessage 表示带自定义类型与展示控制的非标准消息。
type CustomAgentMessage struct {
	CustomType string          `json:"customType"`
	Content    []ai.Content    `json:"content"`
	Display    bool            `json:"display"`
	Details    json.RawMessage `json:"details,omitempty"`
	Timestamp  time.Time       `json:"timestamp"`
}

// AgentRole 返回自定义消息的角色标识。
func (CustomAgentMessage) AgentRole() string { return RoleCustom }

// RoleDecoder 将自定义 MessageEntry 的原始 JSON 载荷解码为 agent.AgentMessage。
type RoleDecoder func(payload json.RawMessage) (agent.AgentMessage, error)

// Result 是沿会话树激活路径重建出的消息列表与状态快照。
type Result struct {
	Messages       []agent.AgentMessage
	System         ai.SystemState
	Provider       ai.ProviderID
	ModelID        ai.ModelID
	ThinkingLevel  ai.ThinkingLevel
	TokensEstimate int
}

// Build 从 leafID 沿 parentId 回溯到根并按规则归约为当前上下文快照。
func Build(entries []store.Entry, leafID store.EntryID) (Result, error) {
	return BuildWithRoles(entries, leafID, nil)
}

// BuildWithRoles 从 leafID 沿 parentId 回溯到根并按规则归约，支持传入自定义角色解码器。
func BuildWithRoles(entries []store.Entry, leafID store.EntryID, roles map[string]RoleDecoder) (Result, error) {
	if leafID == "" {
		return Result{}, nil
	}

	byID := make(map[store.EntryID]store.Entry, len(entries))
	for _, e := range entries {
		if e == nil {
			continue
		}
		byID[e.Base().ID] = e
	}

	path, err := tracePath(byID, leafID)
	if err != nil {
		return Result{}, err
	}

	var res Result
	lastCompactionIdx := -1

	// 从根到叶扫描运行时参数变更，并定位最后一次 CompactionEntry。
	for i, e := range path {
		switch v := e.(type) {
		case *store.ModelChangeEntry:
			res.Provider = v.Provider
			res.ModelID = v.ModelID
		case *store.ThinkingLevelChangeEntry:
			res.ThinkingLevel = v.Level
		case *store.CompactionEntry:
			lastCompactionIdx = i
		}
	}

	collectStart := 0
	if lastCompactionIdx >= 0 {
		ce := path[lastCompactionIdx].(*store.CompactionEntry)
		res.System = ce.System
		res.Messages = append(res.Messages, CompactionSummaryMessage{
			Summary:      ce.Summary,
			TokensBefore: ce.TokensBefore,
			Timestamp:    ce.Timestamp,
		})

		if ce.FirstKeptEntryID != "" {
			keptIdx := -1
			for i, e := range path {
				if e.Base().ID == ce.FirstKeptEntryID {
					keptIdx = i
					break
				}
			}
			if keptIdx < 0 {
				return Result{}, fmt.Errorf("%w: %s", store.ErrNoEntry, ce.FirstKeptEntryID)
			}
			collectStart = keptIdx
		} else {
			collectStart = lastCompactionIdx + 1
		}
	}

	for i := collectStart; i < len(path); i++ {
		if i == lastCompactionIdx {
			continue
		}
		msg, ok, err := entryToAgentMessage(path[i], roles)
		if err != nil {
			return Result{}, err
		}
		if ok {
			res.Messages = append(res.Messages, msg)
		}
	}

	res.TokensEstimate = EstimateMessagesTokens(res.Messages)
	return res, nil
}

func tracePath(byID map[store.EntryID]store.Entry, leafID store.EntryID) ([]store.Entry, error) {
	var rev []store.Entry
	visited := make(map[store.EntryID]struct{})
	cur := leafID
	for cur != "" {
		if _, seen := visited[cur]; seen {
			return nil, fmt.Errorf("%w: %s", errCycleDetected, cur)
		}
		visited[cur] = struct{}{}

		e, ok := byID[cur]
		if !ok {
			return nil, fmt.Errorf("%w: %s", store.ErrNoEntry, cur)
		}
		rev = append(rev, e)
		cur = e.Base().ParentID
	}

	// 反转为从根到叶子的顺序
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	return rev, nil
}

type entryProjector func(e store.Entry, roles map[string]RoleDecoder) (agent.AgentMessage, error)

// entryProjectors 集中声明会投影进模型上下文的条目类型，新增可投影条目只需在此注册。
var entryProjectors = map[store.EntryType]entryProjector{
	store.EntryTypeMessage: func(e store.Entry, roles map[string]RoleDecoder) (agent.AgentMessage, error) {
		return decodeMessageEntry(e.(*store.MessageEntry), roles)
	},
	store.EntryTypeBranchSummary: func(e store.Entry, _ map[string]RoleDecoder) (agent.AgentMessage, error) {
		v := e.(*store.BranchSummaryEntry)
		return BranchSummaryMessage{
			Summary:   v.Summary,
			FromID:    v.FromID,
			Timestamp: v.Timestamp,
		}, nil
	},
	store.EntryTypeCustomMessage: func(e store.Entry, _ map[string]RoleDecoder) (agent.AgentMessage, error) {
		v := e.(*store.CustomMessageEntry)
		return CustomAgentMessage{
			CustomType: v.CustomType,
			Content:    v.Content,
			Display:    v.Display,
			Details:    v.Details,
			Timestamp:  v.Timestamp,
		}, nil
	},
}

// CanProject 报告给定条目类型是否会投影为转录中的 AgentMessage。
func CanProject(e store.Entry) bool {
	if e == nil {
		return false
	}
	_, ok := entryProjectors[e.Type()]
	return ok
}

func entryToAgentMessage(e store.Entry, roles map[string]RoleDecoder) (agent.AgentMessage, bool, error) {
	if e == nil {
		return nil, false, nil
	}
	proj, ok := entryProjectors[e.Type()]
	if !ok {
		return nil, false, nil
	}
	msg, err := proj(e, roles)
	if err != nil {
		return nil, false, err
	}
	return msg, true, nil
}

// DecodeStandardMessage 按标准模型角色将原始 JSON 载荷解码为 ai.Message。
// 若角色不属于标准模型消息（user / assistant / toolResult），返回 (nil, false, nil)。
func DecodeStandardMessage(role string, payload json.RawMessage) (ai.Message, bool, error) {
	switch ai.Role(role) {
	case ai.RoleUser:
		var m ai.UserMessage
		if err := json.Unmarshal(payload, &m); err != nil {
			return nil, true, err
		}
		return &m, true, nil
	case ai.RoleAssistant:
		var m ai.AssistantMessage
		if err := json.Unmarshal(payload, &m); err != nil {
			return nil, true, err
		}
		return &m, true, nil
	case ai.RoleToolResult:
		var m ai.ToolResultMessage
		if err := json.Unmarshal(payload, &m); err != nil {
			return nil, true, err
		}
		return &m, true, nil
	default:
		return nil, false, nil
	}
}

func decodeMessageEntry(e *store.MessageEntry, roles map[string]RoleDecoder) (agent.AgentMessage, error) {
	if msg, isStd, err := DecodeStandardMessage(e.Role, e.Payload); isStd {
		if err != nil {
			return nil, err
		}
		return agent.WrapMessage(msg), nil
	}

	if roles != nil {
		if dec, ok := roles[e.Role]; ok && dec != nil {
			return dec(e.Payload)
		}
	}
	return nil, fmt.Errorf("%w: %q", store.ErrUnknownRole, e.Role)
}

// EstimateMessagesTokens 统一估算 AgentMessage 切片（含内置非标准消息）的 token 占用。
func EstimateMessagesTokens(msgs []agent.AgentMessage) int {
	if len(msgs) == 0 {
		return 0
	}
	std := make([]ai.Message, 0, len(msgs))
	for _, m := range msgs {
		if m == nil {
			continue
		}
		switch v := m.(type) {
		case agent.StandardMessage:
			if v.Message != nil {
				std = append(std, v.Message)
			}
		case CompactionSummaryMessage:
			if v.Summary != "" {
				std = append(std, ai.NewUserText(v.Summary))
			}
		case BranchSummaryMessage:
			if v.Summary != "" {
				std = append(std, ai.NewUserText(v.Summary))
			}
		case CustomAgentMessage:
			if len(v.Content) > 0 {
				std = append(std, &ai.UserMessage{Content: v.Content, Timestamp: v.Timestamp})
			}
		}
	}
	return ai.EstimateTokens(std)
}
