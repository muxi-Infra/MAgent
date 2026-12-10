package ai

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strings"
)

var validToolID = regexp.MustCompile(`^[A-Za-z0-9_-]{1,40}$`)

// TransformMessages 是纯函数，返回清洗后的新 Request，不修改入参。
// 第一遍对齐模型能力，第二遍修会话结构。
func TransformMessages(req Request) Request {
	msgs := make([]Message, len(req.Messages))
	copy(msgs, req.Messages)

	// 先算出所有需要规范化的工具调用 id，后续消息里的 toolCallID 一起改。
	idMap := map[string]string{}
	for _, m := range msgs {
		a, ok := m.(*AssistantMessage)
		if !ok {
			continue
		}
		for _, b := range a.Content {
			if tc, ok := b.(ToolCallBlock); ok && !validToolID.MatchString(tc.ID) {
				idMap[tc.ID] = normalizeToolID(tc.ID)
			}
		}
	}

	// 第一遍：图片降级、剥跨模型思考、改工具 id。
	for i, m := range msgs {
		switch v := m.(type) {
		case *UserMessage:
			cp := *v
			if !req.Model.SupportsImage {
				cp.Content = degradeImages(v.Content)
			}
			msgs[i] = &cp
		case *ToolResultMessage:
			cp := *v
			if newID, ok := idMap[v.ToolCallID]; ok {
				cp.ToolCallID = newID
			}
			if !req.Model.SupportsImage {
				cp.Content = degradeImages(v.Content)
			}
			msgs[i] = &cp
		case *AssistantMessage:
			cp := *v
			cp.Content = transformAssistantContent(v, req.Model, idMap)
			msgs[i] = &cp
		}
	}

	// 第二遍：跳过失败轮次，给孤立的工具调用补合成结果。
	skip := map[string]bool{}
	out := make([]Message, 0, len(msgs))
	for i := 0; i < len(msgs); i++ {
		if a, ok := msgs[i].(*AssistantMessage); ok {
			if a.StopReason == StopError || a.StopReason == StopAborted {
				for _, b := range a.Content {
					if tc, ok := b.(ToolCallBlock); ok {
						skip[tc.ID] = true
					}
				}
				continue
			}
		}
		if tr, ok := msgs[i].(*ToolResultMessage); ok && skip[tr.ToolCallID] {
			continue
		}

		out = append(out, msgs[i])

		a, ok := msgs[i].(*AssistantMessage)
		if !ok {
			continue
		}
		for _, b := range a.Content {
			tc, ok := b.(ToolCallBlock)
			if !ok {
				continue
			}
			if !hasToolResult(msgs[i+1:], tc.ID) {
				out = append(out, &ToolResultMessage{
					ToolCallID: tc.ID,
					ToolName:   tc.Name,
					IsError:    true,
					Content:    []Block{TextBlock{Text: "No result provided"}},
				})
			}
		}
	}

	req.Messages = out
	return req
}

func transformAssistantContent(a *AssistantMessage, target ModelSpec, idMap map[string]string) []Block {
	sameModel := a.Provider == target.Provider && a.API == target.API && a.Model == target.ID
	out := make([]Block, 0, len(a.Content))
	for _, b := range a.Content {
		switch v := b.(type) {
		case ThinkingBlock:
			if sameModel {
				out = append(out, v)
			}
		case ToolCallBlock:
			if newID, ok := idMap[v.ID]; ok {
				v.ID = newID
			}
			if !sameModel {
				v.ThoughtSignature = ""
			}
			out = append(out, v)
		default:
			out = append(out, b)
		}
	}
	return out
}

func degradeImages(blocks []Block) []Block {
	out := make([]Block, 0, len(blocks))
	for _, b := range blocks {
		if _, ok := b.(ImageBlock); ok {
			out = append(out, TextBlock{Text: "(image omitted: model does not support images)"})
			continue
		}
		out = append(out, b)
	}
	return out
}

func hasToolResult(rest []Message, id string) bool {
	for _, m := range rest {
		switch v := m.(type) {
		case *ToolResultMessage:
			if v.ToolCallID == id {
				return true
			}
		case *UserMessage, *AssistantMessage:
			return false
		}
	}
	return false
}

func normalizeToolID(id string) string {
	var b strings.Builder
	for _, r := range id {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_':
			b.WriteRune(r)
		default:
			b.WriteByte('_')
		}
	}
	s := b.String()
	if len(s) > 40 {
		s = s[:32] + "_" + shortHash(id)
	}
	if s == "" {
		s = "call_" + shortHash(id)
	}
	return s
}

func shortHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:7]
}
