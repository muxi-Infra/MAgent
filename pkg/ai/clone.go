package ai

import (
	"bytes"
	"encoding/json"
	"maps"
	"slices"
)

// CloneMessage 复制标准消息，隔离内容块、诊断信息和用量等可变数据。
func CloneMessage(message Message) Message {
	switch m := message.(type) {
	case *UserMessage:
		if v := clonePtr(m); v != nil {
			v.Content = CloneContents(v.Content)
			return v
		}
	case *AssistantMessage:
		if v := clonePtr(m); v != nil {
			v.Content = CloneContents(v.Content)
			v.Diagnostics = slices.Clone(v.Diagnostics)
			v.Usage = *v.Usage.Clone()
			return v
		}
	case *ToolResultMessage:
		if v := clonePtr(m); v != nil {
			v.Content = CloneContents(v.Content)
			v.Details = bytes.Clone(v.Details)
			v.Usage = v.Usage.Clone()
			return v
		}
	}
	return message
}

// CloneModel 深拷贝模型配置，隔离 headers/input/cost/thinking map/sampling params。
func CloneModel(m *Model) *Model {
	if m == nil {
		return nil
	}
	v := *m
	v.Headers = maps.Clone(m.Headers)
	v.Input = slices.Clone(m.Input)
	v.Cost.Tiers = slices.Clone(m.Cost.Tiers)
	if m.ThinkingLevelMap != nil {
		v.ThinkingLevelMap = make(map[ThinkingLevel]*string, len(m.ThinkingLevelMap))
		for k, p := range m.ThinkingLevelMap {
			if p == nil {
				v.ThinkingLevelMap[k] = nil
				continue
			}
			lv := *p
			v.ThinkingLevelMap[k] = &lv
		}
	}
	if m.SamplingParams != nil {
		v.SamplingParams = make(map[string]json.RawMessage, len(m.SamplingParams))
		for k, raw := range m.SamplingParams {
			v.SamplingParams[k] = bytes.Clone(raw)
		}
	}
	return &v
}

// CloneContents 复制内容块列表，保留各块原有的值或指针形式。
func CloneContents(content []Content) []Content {
	out := slices.Clone(content)
	for i, block := range out {
		switch b := block.(type) {
		case ImageContent:
			out[i] = b.Clone()
		case *ImageContent:
			if b != nil {
				v := b.Clone()
				out[i] = &v
			}
		case ToolCall:
			b.Arguments = bytes.Clone(b.Arguments)
			out[i] = b
		case *ToolCall:
			if v := clonePtr(b); v != nil {
				v.Arguments = bytes.Clone(v.Arguments)
				out[i] = v
			}
		case *TextContent:
			out[i] = clonePtr(b)
		case *ThinkingContent:
			out[i] = clonePtr(b)
		}
	}
	return out
}

// Clone 返回具有独立图片数据的内容块。
func (c ImageContent) Clone() ImageContent {
	c.Data = bytes.Clone(c.Data)
	return c
}

// Clone 复制用量统计，未报告用量时保留 nil。
func (u *Usage) Clone() *Usage {
	v := clonePtr(u)
	if v != nil {
		v.Reasoning = clonePtr(v.Reasoning)
	}
	return v
}

// Clone 深拷贝生成与采样控制参数，隔离指针、map 与 RawMessage 切片。
func (g GenerationOptions) Clone() GenerationOptions {
	out := g
	out.Temperature = clonePtr(g.Temperature)
	out.ThinkingBudgets = maps.Clone(g.ThinkingBudgets)
	if g.SamplingParams != nil {
		out.SamplingParams = make(map[string]json.RawMessage, len(g.SamplingParams))
		for k, raw := range g.SamplingParams {
			out.SamplingParams[k] = bytes.Clone(raw)
		}
	}
	return out
}

// Clone 深拷贝传输与运行时配置，保留 Headers 中的 nil 墓碑语义。
func (t TransportOptions) Clone() TransportOptions {
	out := t
	out.Identity.Attribution = maps.Clone(t.Identity.Attribution)
	if t.Headers != nil {
		out.Headers = make(map[string]*string, len(t.Headers))
		for k, v := range t.Headers {
			out.Headers[k] = clonePtr(v)
		}
	}
	out.Env = maps.Clone(t.Env)
	out.MaxTransportRetries = clonePtr(t.MaxTransportRetries)
	return out
}

func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}
