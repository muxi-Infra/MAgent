package ai

import "encoding/json"

// 本文件承载 Tool 声明类型定义

// Tool 是工具声明，会原样发给模型。
type Tool struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"` // JSON Schema 对象
}
