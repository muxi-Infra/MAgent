// Package agent 提供无状态的多轮推理与工具执行引擎。
// 该层仅通过共享契约与 ai.Provider、pkg/schema 交互，不持有会话状态，也不依赖具体 Provider 适配器。
package agent
