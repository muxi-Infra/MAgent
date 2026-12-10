package ai

import (
	"encoding/json"
	"fmt"
	"time"
)

// Blocks 让 []Block 能按 type 解码
type Blocks []Block

// MarshalJSON 实现 json.Marshaler
func (bs Blocks) MarshalJSON() ([]byte, error) {
	out := make([]json.RawMessage, 0, len(bs))
	for _, b := range bs {
		raw, err := json.Marshal(b)
		if err != nil {
			return nil, err
		}
		out = append(out, raw)
	}
	return json.Marshal(out)
}

// UnmarshalJSON 实现 json.Unmarshaler
func (bs *Blocks) UnmarshalJSON(data []byte) error {
	var raws []json.RawMessage
	if err := json.Unmarshal(data, &raws); err != nil {
		return err
	}
	out := make([]Block, 0, len(raws))
	for _, raw := range raws {
		b, err := unmarshalBlock(raw)
		if err != nil {
			return err
		}
		out = append(out, b)
	}
	*bs = out
	return nil
}

// MarshalBlock 把单个块编码成 JSON
func MarshalBlock(b Block) ([]byte, error) { return json.Marshal(b) }

// UnmarshalBlock 按 type 把 JSON 解码成具体块。
func UnmarshalBlock(data []byte) (Block, error) { return unmarshalBlock(data) }

func unmarshalBlock(raw []byte) (Block, error) {
	var head struct {
		Type BlockType `json:"type"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return nil, err
	}
	switch head.Type {
	case BlockTypeText:
		var v TextBlock
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		return v, nil
	case BlockTypeThinking:
		var v ThinkingBlock
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		return v, nil
	case BlockTypeImage:
		var v ImageBlock
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		return v, nil
	case BlockTypeToolCall:
		var v ToolCallBlock
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		return v, nil
	default:
		return nil, fmt.Errorf("ai: unknown block type %q", head.Type)
	}
}

// MarshalJSON 实现 json.Marshaler
func (b TextBlock) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type          BlockType `json:"type"`
		Text          string    `json:"text"`
		TextSignature string    `json:"text_signature,omitempty"`
	}{BlockTypeText, b.Text, b.TextSignature})
}

// MarshalJSON 实现 json.Marshaler
func (b ThinkingBlock) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type              BlockType `json:"type"`
		Thinking          string    `json:"thinking"`
		ThinkingSignature string    `json:"thinking_signature,omitempty"`
		Redacted          bool      `json:"redacted,omitempty"`
	}{BlockTypeThinking, b.Thinking, b.ThinkingSignature, b.Redacted})
}

// MarshalJSON 实现 json.Marshaler
func (b ImageBlock) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type     BlockType `json:"type"`
		Data     string    `json:"data"`
		MIMEType string    `json:"mime_type"`
	}{BlockTypeImage, b.Data, b.MIMEType})
}

// MarshalJSON 实现 json.Marshaler
func (b ToolCallBlock) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type             BlockType       `json:"type"`
		ID               string          `json:"id"`
		Name             string          `json:"name"`
		Arguments        json.RawMessage `json:"arguments"`
		ArgumentsError   string          `json:"arguments_error,omitempty"`
		ThoughtSignature string          `json:"thought_signature,omitempty"`
	}{BlockTypeToolCall, b.ID, b.Name, b.Arguments, b.ArgumentsError, b.ThoughtSignature})
}

// Messages 让 []Message 能按 role 解码
type Messages []Message

// MarshalJSON 实现 json.Marshaler
func (ms Messages) MarshalJSON() ([]byte, error) {
	out := make([]json.RawMessage, 0, len(ms))
	for _, m := range ms {
		raw, err := json.Marshal(m)
		if err != nil {
			return nil, err
		}
		out = append(out, raw)
	}
	return json.Marshal(out)
}

// UnmarshalJSON 实现 json.Unmarshaler
func (ms *Messages) UnmarshalJSON(data []byte) error {
	var raws []json.RawMessage
	if err := json.Unmarshal(data, &raws); err != nil {
		return err
	}
	out := make([]Message, 0, len(raws))
	for _, raw := range raws {
		m, err := unmarshalMessage(raw)
		if err != nil {
			return err
		}
		out = append(out, m)
	}
	*ms = out
	return nil
}

// MarshalMessage 把单条消息编码成 JSON
func MarshalMessage(m Message) ([]byte, error) { return json.Marshal(m) }

// UnmarshalMessage 按 role 把 JSON 解码成具体消息。
func UnmarshalMessage(data []byte) (Message, error) { return unmarshalMessage(data) }

func unmarshalMessage(raw []byte) (Message, error) {
	var head struct {
		Role Role `json:"role"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return nil, err
	}
	switch head.Role {
	case RoleUser:
		var env struct {
			Content Blocks    `json:"content"`
			At      time.Time `json:"timestamp"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			return nil, err
		}
		return &UserMessage{Content: env.Content, At: env.At}, nil
	case RoleAssistant:
		var env struct {
			Content       Blocks        `json:"content"`
			API           APIKind       `json:"api"`
			Provider      string        `json:"provider"`
			Model         string        `json:"model"`
			ResponseModel string        `json:"response_model,omitempty"`
			ResponseID    string        `json:"response_id,omitempty"`
			ThinkingLevel ThinkingLevel `json:"thinking_level,omitempty"`
			Usage         Usage         `json:"usage"`
			StopReason    StopReason    `json:"stop_reason"`
			RawStopReason string        `json:"raw_stop_reason,omitempty"`
			ErrorMessage  string        `json:"error_message,omitempty"`
			Duration      Millis        `json:"duration_ms,omitempty"`
			At            time.Time     `json:"timestamp"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			return nil, err
		}
		return &AssistantMessage{
			Content: env.Content, API: env.API, Provider: env.Provider, Model: env.Model,
			ResponseModel: env.ResponseModel, ResponseID: env.ResponseID, ThinkingLevel: env.ThinkingLevel,
			Usage: env.Usage, StopReason: env.StopReason, RawStopReason: env.RawStopReason,
			ErrorMessage: env.ErrorMessage, Duration: env.Duration, At: env.At,
		}, nil
	case RoleToolResult:
		var env struct {
			ToolCallID string          `json:"tool_call_id"`
			ToolName   string          `json:"tool_name"`
			Content    Blocks          `json:"content"`
			Details    json.RawMessage `json:"details,omitempty"`
			IsError    bool            `json:"is_error,omitempty"`
			Duration   Millis          `json:"duration_ms,omitempty"`
			At         time.Time       `json:"timestamp"`
		}
		if err := json.Unmarshal(raw, &env); err != nil {
			return nil, err
		}
		return &ToolResultMessage{
			ToolCallID: env.ToolCallID, ToolName: env.ToolName, Content: env.Content,
			Details: env.Details, IsError: env.IsError, Duration: env.Duration, At: env.At,
		}, nil
	default:
		return nil, fmt.Errorf("ai: unknown message role %q", head.Role)
	}
}

// MarshalJSON 实现 json.Marshaler
func (m *UserMessage) MarshalJSON() ([]byte, error) {
	type alias UserMessage
	return json.Marshal(struct {
		Role Role `json:"role"`
		*alias
	}{RoleUser, (*alias)(m)})
}

// MarshalJSON 实现 json.Marshaler
func (m *AssistantMessage) MarshalJSON() ([]byte, error) {
	type alias AssistantMessage
	return json.Marshal(struct {
		Role Role `json:"role"`
		*alias
	}{RoleAssistant, (*alias)(m)})
}

// MarshalJSON 实现 json.Marshaler
func (m *ToolResultMessage) MarshalJSON() ([]byte, error) {
	type alias ToolResultMessage
	return json.Marshal(struct {
		Role Role `json:"role"`
		*alias
	}{RoleToolResult, (*alias)(m)})
}
