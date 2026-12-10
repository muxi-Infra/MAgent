package ai

import "encoding/json"

// 本文件承载 Tool 声明类型定义

// ToolDecl 是工具声明，会原样发给模型。
type ToolDecl struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
	Strict      *bool           `json:"strict,omitempty"`
}
