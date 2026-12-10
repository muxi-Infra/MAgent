package ai

import (
	"encoding/json"
	"fmt"
)

// Contents 让 []Content 能按 type 解码。
type Contents []Content

// MarshalJSON 实现 json.Marshaler。
func (cs Contents) MarshalJSON() ([]byte, error) {
	out := make([]json.RawMessage, 0, len(cs))
	for _, c := range cs {
		raw, err := json.Marshal(c)
		if err != nil {
			return nil, err
		}
		out = append(out, raw)
	}
	return json.Marshal(out)
}

// UnmarshalJSON 实现 json.Unmarshaler。
func (cs *Contents) UnmarshalJSON(data []byte) error {
	var raws []json.RawMessage
	if err := json.Unmarshal(data, &raws); err != nil {
		return err
	}
	out := make([]Content, 0, len(raws))
	for _, raw := range raws {
		c, err := unmarshalContent(raw)
		if err != nil {
			return err
		}
		out = append(out, c)
	}
	*cs = out
	return nil
}

// MarshalContent 把单个内容块编码成 JSON。
func MarshalContent(c Content) ([]byte, error) { return json.Marshal(c) }

// UnmarshalContent 按 type 把 JSON 解码成具体内容块。
func UnmarshalContent(data []byte) (Content, error) { return unmarshalContent(data) }

func unmarshalContent(raw []byte) (Content, error) {
	var head struct {
		Type ContentType `json:"type"`
	}
	if err := json.Unmarshal(raw, &head); err != nil {
		return nil, err
	}
	switch head.Type {
	case ContentTypeText:
		var v TextContent
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		return v, nil
	case ContentTypeThinking:
		var v ThinkingContent
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		return v, nil
	case ContentTypeImage:
		var v ImageContent
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		return v, nil
	case ContentTypeToolCall:
		var v ToolCall
		if err := json.Unmarshal(raw, &v); err != nil {
			return nil, err
		}
		return v, nil
	default:
		return nil, fmt.Errorf("ai: unknown content type %q", head.Type)
	}
}

// MarshalJSON 实现 json.Marshaler。
func (c TextContent) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type      ContentType `json:"type"`
		Text      string      `json:"text"`
		Signature string      `json:"signature,omitempty"`
	}{ContentTypeText, c.Text, c.Signature})
}

// MarshalJSON 实现 json.Marshaler。
func (c ThinkingContent) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type      ContentType `json:"type"`
		Thinking  string      `json:"thinking"`
		Signature string      `json:"signature,omitempty"`
		Redacted  bool        `json:"redacted,omitempty"`
	}{ContentTypeThinking, c.Thinking, c.Signature, c.Redacted})
}

// MarshalJSON 实现 json.Marshaler。
func (c ImageContent) MarshalJSON() ([]byte, error) {
	return json.Marshal(struct {
		Type     ContentType `json:"type"`
		Data     []byte      `json:"data"`
		MIMEType string      `json:"mimeType"`
	}{ContentTypeImage, c.Data, c.MIMEType})
}

// MarshalJSON 实现 json.Marshaler。
func (c ToolCall) MarshalJSON() ([]byte, error) {
	args := c.Arguments
	errMsg := c.ArgumentsError
	if len(args) == 0 {
		// 统一把空切片与 nil 归一化，避免空切片触发 json.Marshal 报错
		args = nil
	} else if !json.Valid(args) {
		// 非法 JSON 参数不阻断消息持久化，保留诊断信息后丢弃非法字节
		if errMsg == "" {
			errMsg = fmt.Sprintf("invalid json arguments: %s", string(args))
		}
		args = nil
	}

	return json.Marshal(struct {
		Type             ContentType     `json:"type"`
		ID               string          `json:"id"`
		Name             string          `json:"name"`
		Arguments        json.RawMessage `json:"arguments,omitempty"`
		ArgumentsError   string          `json:"argumentsError,omitempty"`
		Namespace        string          `json:"namespace,omitempty"`
		ThoughtSignature string          `json:"thoughtSignature,omitempty"`
	}{ContentTypeToolCall, c.ID, c.Name, args, errMsg, c.Namespace, c.ThoughtSignature})
}

// Messages 让 []Message 能按 role 解码。
type Messages []Message

// MarshalJSON 实现 json.Marshaler。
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

// UnmarshalJSON 实现 json.Unmarshaler。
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

// MarshalMessage 把单条消息编码成 JSON。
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
		var msg UserMessage
		if err := json.Unmarshal(raw, &msg); err != nil {
			return nil, err
		}
		return &msg, nil
	case RoleAssistant:
		var msg AssistantMessage
		if err := json.Unmarshal(raw, &msg); err != nil {
			return nil, err
		}
		return &msg, nil
	case RoleToolResult:
		var msg ToolResultMessage
		if err := json.Unmarshal(raw, &msg); err != nil {
			return nil, err
		}
		return &msg, nil
	default:
		return nil, fmt.Errorf("ai: unknown message role %q", head.Role)
	}
}

func validateTextOrImageOnly(cs []Content, role Role) error {
	for _, c := range cs {
		switch c.(type) {
		case TextContent, ImageContent:
		default:
			return fmt.Errorf("ai: %s message only allows text/image content, got %q", role, c.Type())
		}
	}
	return nil
}

// UnmarshalJSON 实现 json.Unmarshaler，按类型解码 Content 并拒绝非文本/图片块。
func (m *UserMessage) UnmarshalJSON(data []byte) error {
	type alias UserMessage
	var env struct {
		Role    Role     `json:"role"`
		*alias
		Content Contents `json:"content"`
	}
	var next UserMessage
	env.alias = (*alias)(&next)
	if err := json.Unmarshal(data, &env); err != nil {
		return err
	}
	if env.Role != "" && env.Role != RoleUser {
		return fmt.Errorf("ai: expected role %q, got %q", RoleUser, env.Role)
	}
	if err := validateTextOrImageOnly(env.Content, RoleUser); err != nil {
		return err
	}
	next.Content = env.Content
	*m = next
	return nil
}

// UnmarshalJSON 实现 json.Unmarshaler，按类型解码 Content。
func (m *AssistantMessage) UnmarshalJSON(data []byte) error {
	type alias AssistantMessage
	var env struct {
		Role    Role     `json:"role"`
		*alias
		Content Contents `json:"content"`
	}
	var next AssistantMessage
	env.alias = (*alias)(&next)
	if err := json.Unmarshal(data, &env); err != nil {
		return err
	}
	if env.Role != "" && env.Role != RoleAssistant {
		return fmt.Errorf("ai: expected role %q, got %q", RoleAssistant, env.Role)
	}
	next.Content = env.Content
	*m = next
	return nil
}

// UnmarshalJSON 实现 json.Unmarshaler，按类型解码 Content 并拒绝非文本/图片块。
func (m *ToolResultMessage) UnmarshalJSON(data []byte) error {
	type alias ToolResultMessage
	var env struct {
		Role    Role     `json:"role"`
		*alias
		Content Contents `json:"content"`
	}
	var next ToolResultMessage
	env.alias = (*alias)(&next)
	if err := json.Unmarshal(data, &env); err != nil {
		return err
	}
	if env.Role != "" && env.Role != RoleToolResult {
		return fmt.Errorf("ai: expected role %q, got %q", RoleToolResult, env.Role)
	}
	if err := validateTextOrImageOnly(env.Content, RoleToolResult); err != nil {
		return err
	}
	next.Content = env.Content
	*m = next
	return nil
}

// MarshalJSON 实现 json.Marshaler。
func (m UserMessage) MarshalJSON() ([]byte, error) {
	type alias UserMessage
	return json.Marshal(struct {
		Role Role `json:"role"`
		alias
	}{RoleUser, alias(m)})
}

// MarshalJSON 实现 json.Marshaler。
func (m AssistantMessage) MarshalJSON() ([]byte, error) {
	type alias AssistantMessage
	return json.Marshal(struct {
		Role Role `json:"role"`
		alias
	}{RoleAssistant, alias(m)})
}

// MarshalJSON 实现 json.Marshaler。
func (m ToolResultMessage) MarshalJSON() ([]byte, error) {
	type alias ToolResultMessage
	return json.Marshal(struct {
		Role Role `json:"role"`
		alias
	}{RoleToolResult, alias(m)})
}
