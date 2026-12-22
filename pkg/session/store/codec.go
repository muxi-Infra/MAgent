package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/muxi-Infra/MAgent/pkg/ai"
)

type entryCodec struct {
	marshal   func(Entry) ([]byte, error)
	unmarshal func([]byte) (Entry, error)
	clone     func(Entry) Entry
	setBase   func(Entry, BaseEntry)
}

type jsonEntryPtr[T any] interface {
	*T
	Entry
}

func makeJSONCodec[T any, PT jsonEntryPtr[T]](
	typ EntryType,
	cloneFn func(PT) Entry,
	setBaseFn func(PT, BaseEntry),
) entryCodec {
	return entryCodec{
		marshal: func(entry Entry) ([]byte, error) {
			typed, ok := entry.(PT)
			if !ok {
				return nil, fmt.Errorf("store: entry type mismatch %T for %q", entry, typ)
			}
			raw, err := json.Marshal(typed)
			if err != nil {
				return nil, err
			}
			if len(raw) < 2 || raw[0] != '{' {
				return nil, fmt.Errorf("store: unexpected json for %q", typ)
			}
			typeBytes, err := json.Marshal(typ)
			if err != nil {
				return nil, err
			}
			var out bytes.Buffer
			out.Grow(len(raw) + len(typeBytes) + 10)
			out.WriteString(`{"type":`)
			out.Write(typeBytes)
			if len(raw) > 2 {
				out.WriteByte(',')
			}
			out.Write(raw[1:])
			return out.Bytes(), nil
		},
		unmarshal: func(data []byte) (Entry, error) {
			var v T
			if err := json.Unmarshal(data, &v); err != nil {
				return nil, err
			}
			return PT(&v), nil
		},
		clone: func(entry Entry) Entry {
			typed, ok := entry.(PT)
			if !ok {
				return entry
			}
			return cloneFn(typed)
		},
		setBase: func(entry Entry, base BaseEntry) {
			if typed, ok := entry.(PT); ok {
				setBaseFn(typed, base)
			}
		},
	}
}

func cloneToolDeclarations(tools []ai.Tool) []ai.Tool {
	if tools == nil {
		return nil
	}
	out := slices.Clone(tools)
	for i := range out {
		out[i].Parameters = bytes.Clone(out[i].Parameters)
	}
	return out
}

// entryCodecs 集中管理所有会话条目的编解码、深拷贝与元数据赋值，新增条目类型只需在此注册一处。
var entryCodecs = map[EntryType]entryCodec{
	EntryTypeMessage: makeJSONCodec[MessageEntry](
		EntryTypeMessage,
		func(e *MessageEntry) Entry {
			v := *e
			v.Payload = bytes.Clone(e.Payload)
			return &v
		},
		func(e *MessageEntry, b BaseEntry) { e.BaseEntry = b },
	),
	EntryTypeCompaction: makeJSONCodec[CompactionEntry](
		EntryTypeCompaction,
		func(e *CompactionEntry) Entry {
			v := *e
			v.System.Sections = slices.Clone(e.System.Sections)
			v.System.Tools = cloneToolDeclarations(e.System.Tools)
			v.Usage = e.Usage.Clone()
			v.Details = bytes.Clone(e.Details)
			return &v
		},
		func(e *CompactionEntry, b BaseEntry) { e.BaseEntry = b },
	),
	EntryTypeBranchSummary: makeJSONCodec[BranchSummaryEntry](
		EntryTypeBranchSummary,
		func(e *BranchSummaryEntry) Entry {
			v := *e
			v.Usage = e.Usage.Clone()
			v.Details = bytes.Clone(e.Details)
			return &v
		},
		func(e *BranchSummaryEntry, b BaseEntry) { e.BaseEntry = b },
	),
	EntryTypeCustomMessage: func() entryCodec {
		c := makeJSONCodec[CustomMessageEntry](
			EntryTypeCustomMessage,
			func(e *CustomMessageEntry) Entry {
				v := *e
				v.Content = ai.CloneContents(e.Content)
				v.Details = bytes.Clone(e.Details)
				return &v
			},
			func(e *CustomMessageEntry, b BaseEntry) { e.BaseEntry = b },
		)
		// CustomMessageEntry.Content 为多态接口切片，反序列化需借助 ai.Contents 包装类型。
		c.unmarshal = func(data []byte) (Entry, error) {
			var wire struct {
				BaseEntry
				CustomType string          `json:"customType"`
				Content    ai.Contents     `json:"content"`
				Display    bool            `json:"display"`
				Details    json.RawMessage `json:"details,omitempty"`
			}
			if err := json.Unmarshal(data, &wire); err != nil {
				return nil, err
			}
			return &CustomMessageEntry{
				BaseEntry:  wire.BaseEntry,
				CustomType: wire.CustomType,
				Content:    wire.Content,
				Display:    wire.Display,
				Details:    wire.Details,
			}, nil
		}
		return c
	}(),
	EntryTypeModelChange: makeJSONCodec[ModelChangeEntry](
		EntryTypeModelChange,
		func(e *ModelChangeEntry) Entry {
			v := *e
			v.Snapshot = ai.CloneModel(e.Snapshot)
			return &v
		},
		func(e *ModelChangeEntry, b BaseEntry) { e.BaseEntry = b },
	),
	EntryTypeThinkingLevelChange: makeJSONCodec[ThinkingLevelChangeEntry](
		EntryTypeThinkingLevelChange,
		func(e *ThinkingLevelChangeEntry) Entry {
			v := *e
			return &v
		},
		func(e *ThinkingLevelChangeEntry, b BaseEntry) { e.BaseEntry = b },
	),
	EntryTypeSessionInfo: makeJSONCodec[SessionInfoEntry](
		EntryTypeSessionInfo,
		func(e *SessionInfoEntry) Entry {
			v := *e
			return &v
		},
		func(e *SessionInfoEntry, b BaseEntry) { e.BaseEntry = b },
	),
	EntryTypeLabel: makeJSONCodec[LabelEntry](
		EntryTypeLabel,
		func(e *LabelEntry) Entry {
			v := *e
			return &v
		},
		func(e *LabelEntry, b BaseEntry) { e.BaseEntry = b },
	),
	EntryTypeCustom: makeJSONCodec[CustomEntry](
		EntryTypeCustom,
		func(e *CustomEntry) Entry {
			v := *e
			v.Data = bytes.Clone(e.Data)
			return &v
		},
		func(e *CustomEntry, b BaseEntry) { e.BaseEntry = b },
	),
}

// MarshalEntry 将任意已知会话条目编码为包含 "type" 字段的 JSON 字节。
func MarshalEntry(entry Entry) ([]byte, error) {
	if entry == nil {
		return nil, errors.New("store: entry is nil")
	}
	codec, ok := entryCodecs[entry.Type()]
	if !ok {
		return nil, fmt.Errorf("store: unsupported entry type %q", entry.Type())
	}
	return codec.marshal(entry)
}

// UnmarshalEntry 根据条目标识 typ 将 JSON 字节解码为对应的 Entry 实例。
func UnmarshalEntry(typ EntryType, data []byte) (Entry, error) {
	codec, ok := entryCodecs[typ]
	if !ok {
		return nil, fmt.Errorf("store: unknown entry type %q", typ)
	}
	return codec.unmarshal(data)
}

// CloneEntry 返回会话条目的深拷贝，避免外部修改污染内部切片或指针状态。
func CloneEntry(entry Entry) Entry {
	if entry == nil {
		return nil
	}
	codec, ok := entryCodecs[entry.Type()]
	if !ok {
		return entry
	}
	return codec.clone(entry)
}

// SetBase 更新会话条目的公共元数据字段，返回是否找到对应条目类型处理器。
func SetBase(entry Entry, base BaseEntry) bool {
	if entry == nil {
		return false
	}
	codec, ok := entryCodecs[entry.Type()]
	if !ok {
		return false
	}
	codec.setBase(entry, base)
	return true
}

// knownEntryTypes 返回已注册编解码器的全部条目类型。
func knownEntryTypes() []EntryType {
	types := make([]EntryType, 0, len(entryCodecs))
	for typ := range entryCodecs {
		types = append(types, typ)
	}
	slices.Sort(types)
	return types
}
