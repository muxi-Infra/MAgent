package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

// 存储与转录恢复共享哨兵错误。
var (
	ErrNoEntry            = errors.New("session: entry not found")
	ErrUnknownRole        = errors.New("session: unknown message role")
	ErrLocked             = errors.New("session: store locked")
	ErrUnsupportedVersion = errors.New("session: unsupported session version")
)

// CorruptSessionError 表示持久化会话文件中存在损坏记录。
type CorruptSessionError struct {
	Line int
	Err  error
}

// Error 返回包含行号与底层错误的描述。
func (e *CorruptSessionError) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("session: corrupt entry at line %d: %v", e.Line, e.Err)
}

// Unwrap 返回底层解析或校验错误。
func (e *CorruptSessionError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// EntryID 是会话条目的不透明唯一标识（<毫秒时间戳 base36>-<4 位随机字符>）。
type EntryID string

// CurrentVersion 是当前会话持久化格式版本号。
const CurrentVersion = 1

// SessionHeader 记录会话文件头部的元信息。
type SessionHeader struct {
	Version       int       `json:"version"` // v1 = 1
	ID            string    `json:"id"`
	Cwd           string    `json:"cwd"`
	CreatedAt     time.Time `json:"createdAt"`
	ParentSession string    `json:"parentSession,omitempty"`
	Profile       string    `json:"profile,omitempty"` // 关联的 AgentProfile 名称，由上层 runtime 写入与恢复
}

// Store 是 append-only 会话树持久化介质接口。
// 实现不得假设独占写入，多实例共享同一会话时须保证外部持久化视图一致。
type Store interface {
	Header(ctx context.Context) (SessionHeader, error)
	Append(ctx context.Context, entry Entry) error
	Get(ctx context.Context, id EntryID) (Entry, error)
	Entries(ctx context.Context, since EntryID) ([]Entry, error)
	Leaf(ctx context.Context) (EntryID, bool, error)
	SetLeaf(ctx context.Context, id EntryID) error
	Children(ctx context.Context, id EntryID) ([]EntryID, error)
	Close() error
}

// Factory 负责按会话标识新建或打开持久化 Store 实例。
type Factory interface {
	Create(ctx context.Context, header SessionHeader) (Store, error)
	Open(ctx context.Context, sessionID string) (Store, error)
}

// RecordTypeLeaf 是持久化文件中分支指针切换行记录的类型标识。
const RecordTypeLeaf = "leaf"

// LeafRecord 是持久化文件中的分支指针切换行记录。
type LeafRecord struct {
	Type   string  `json:"type"` // 固定为 RecordTypeLeaf ("leaf")
	LeafID EntryID `json:"leafId"`
}

// EntryType 标识 9 种持久化会话条目类型。
type EntryType string

const (
	EntryTypeMessage             EntryType = "message"
	EntryTypeCompaction          EntryType = "compaction"
	EntryTypeBranchSummary       EntryType = "branch_summary"
	EntryTypeCustomMessage       EntryType = "custom_message"
	EntryTypeModelChange         EntryType = "model_change"
	EntryTypeThinkingLevelChange EntryType = "thinking_level_change"
	EntryTypeSessionInfo         EntryType = "session_info"
	EntryTypeLabel               EntryType = "label"
	EntryTypeCustom              EntryType = "custom"
)

// Entry 是所有会话树节点的封闭接口。
type Entry interface {
	Type() EntryType
	Base() BaseEntry
	isEntry()
}

// BaseEntry 保存所有会话条目的公共元数据字段。
type BaseEntry struct {
	ID        EntryID   `json:"id"`
	ParentID  EntryID   `json:"parentId,omitempty"`
	Timestamp time.Time `json:"timestamp"`
}

// MessageEntry 在存储层保存 Role 与原始 JSON 载荷，由 session / transcript 层按角色编解码。
type MessageEntry struct {
	BaseEntry
	Role    string          `json:"role"`
	Payload json.RawMessage `json:"payload"`
}

// CompactionEntry 记录一次上下文压缩的摘要、保留起点与系统快照。
type CompactionEntry struct {
	BaseEntry
	Summary          string          `json:"summary"`
	FirstKeptEntryID EntryID         `json:"firstKeptEntryId"`
	TokensBefore     int             `json:"tokensBefore"`
	System           ai.SystemState  `json:"system"`
	Usage            *ai.Usage       `json:"usage,omitempty"`
	Details          json.RawMessage `json:"details,omitempty"`
}

// BranchSummaryEntry 记录分支切换时被放弃分支的摘要信息。
type BranchSummaryEntry struct {
	BaseEntry
	FromID  EntryID         `json:"fromId"`
	Summary string          `json:"summary"`
	Usage   *ai.Usage       `json:"usage,omitempty"`
	Details json.RawMessage `json:"details,omitempty"`
}

// CustomMessageEntry 记录带展示控制与自定义类型的消息条目。
type CustomMessageEntry struct {
	BaseEntry
	CustomType string          `json:"customType"`
	Content    []ai.Content    `json:"content"`
	Display    bool            `json:"display"`
	Details    json.RawMessage `json:"details,omitempty"`
}

// ModelChangeEntry 记录会话运行期间的模型切换事件，Snapshot 提供恢复时的模型配置兜底。
type ModelChangeEntry struct {
	BaseEntry
	Provider ai.ProviderID `json:"provider"`
	ModelID  ai.ModelID    `json:"modelId"`
	Snapshot *ai.Model     `json:"snapshot,omitempty"`
}

// ThinkingLevelChangeEntry 记录会话运行期间的推理深度切换事件。
type ThinkingLevelChangeEntry struct {
	BaseEntry
	Level ai.ThinkingLevel `json:"level"`
}

// SessionInfoEntry 记录会话名称等只读元信息。
type SessionInfoEntry struct {
	BaseEntry
	Name string `json:"name"`
}

// LabelEntry 记录挂载在指定条目上的标签。
type LabelEntry struct {
	BaseEntry
	TargetID EntryID `json:"targetId"`
	Label    string  `json:"label"`
}

// CustomEntry 记录业务自定义持久化数据（不进入模型上下文）。
type CustomEntry struct {
	BaseEntry
	CustomType string          `json:"customType"`
	Data       json.RawMessage `json:"data,omitempty"`
}

// Entries 表示线性条目切片与当前分支末端。
type Entries struct {
	Items  []Entry
	LeafID EntryID
}

// TreeNode 表示树形会话历史中的单个节点。
type TreeNode struct {
	Entry    Entry
	Children []TreeNode
}

func (e *MessageEntry) Type() EntryType             { return EntryTypeMessage }
func (e *CompactionEntry) Type() EntryType          { return EntryTypeCompaction }
func (e *BranchSummaryEntry) Type() EntryType       { return EntryTypeBranchSummary }
func (e *CustomMessageEntry) Type() EntryType       { return EntryTypeCustomMessage }
func (e *ModelChangeEntry) Type() EntryType         { return EntryTypeModelChange }
func (e *ThinkingLevelChangeEntry) Type() EntryType { return EntryTypeThinkingLevelChange }
func (e *SessionInfoEntry) Type() EntryType         { return EntryTypeSessionInfo }
func (e *LabelEntry) Type() EntryType               { return EntryTypeLabel }
func (e *CustomEntry) Type() EntryType              { return EntryTypeCustom }

func (e *MessageEntry) Base() BaseEntry             { return e.BaseEntry }
func (e *CompactionEntry) Base() BaseEntry          { return e.BaseEntry }
func (e *BranchSummaryEntry) Base() BaseEntry       { return e.BaseEntry }
func (e *CustomMessageEntry) Base() BaseEntry       { return e.BaseEntry }
func (e *ModelChangeEntry) Base() BaseEntry         { return e.BaseEntry }
func (e *ThinkingLevelChangeEntry) Base() BaseEntry { return e.BaseEntry }
func (e *SessionInfoEntry) Base() BaseEntry         { return e.BaseEntry }
func (e *LabelEntry) Base() BaseEntry               { return e.BaseEntry }
func (e *CustomEntry) Base() BaseEntry              { return e.BaseEntry }

func (*MessageEntry) isEntry()             {}
func (*CompactionEntry) isEntry()          {}
func (*BranchSummaryEntry) isEntry()       {}
func (*CustomMessageEntry) isEntry()       {}
func (*ModelChangeEntry) isEntry()         {}
func (*ThinkingLevelChangeEntry) isEntry() {}
func (*SessionInfoEntry) isEntry()         {}
func (*LabelEntry) isEntry()               {}
func (*CustomEntry) isEntry()              {}
