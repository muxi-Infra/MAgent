# MAgent 上下文管理设计约定

本文档记录 `pkg/session` 与 `pkg/runtime` 中三层上下文治理的设计边界与核心不变量，供修改上下文卸载、投影裁剪或摘要压缩时参考。

## 1. 三层漏斗与持久化边界

| 层级 | 触发时机 | 作用对象 | 持久化影响 |
| :--- | :--- | :--- | :--- |
| **L0 实时卸载** | 工具执行后（`Session.afterToolCall`） | 超限文本 `ToolResult` | **改写即将入库的新消息**，历史中只存预览与指针 |
| **L1 投影裁剪** | 发送模型前 / 压缩评估前（`projectContext`） | 保护区外的旧工具结果与参数 | **纯内存副本**，不修改 `store.Entry`（保持只追加） |
| **L2 摘要压缩** | L1 后仍超 `ContextWindow - ReserveTokens` | 切点之前的历史 | **追加** `*store.CompactionEntry` |

- **L1 保护区**：当前轮最后一条 `UserMessage` 及其后工具链，以及最近 `KeepRecentToolResults` 条工具结果不裁剪。
- **L1 触发顺序**：先替换旧工具结果为紧凑占位（保留 `ToolName`、错误状态与转义后的 `offloaded_ref`），仍超目标再截断旧工具调用参数（仅在严格缩短且节省 token 时生效）。

## 2. 两个 Store 的正交职责与最小权限

- **`store.Store` vs `OffloadStore`**：`store.Store` 只负责只追加的会话树账本；`OffloadStore` 负责旁路存放超长工具输出文本（`Save` + `Read`）。两者互不引用，由 `Session` 在中间桥接，防止大日志膨胀 JSONL 转录。
- **只读回读边界**：`pkg/runtime/tools` 定义最小只读接口 `OffloadReader`（仅含 `Read`）供 `read_offload` 使用，不暴露 `Save` 写权限；`pkg/runtime` 在 `openSession` 应用 `overrides` 后检测到 `OffloadStore != nil` 时自动注入 `read_offload` 并按名称去重。
- **配置边界**：`AgentProfile` YAML 聚焦 `skill`、`mcp`、`tool`、`prompt` 等核心能力，不透出 `ContextPolicy` 内部调优常数。

## 3. 关键不变量与防坑约定

- **路径安全**：`fileOffloadStore.Read` 将 `ref` 当作不可信输入，校验其解析符号链接后严格位于 `baseDir` 内；多租户共用存储时，应按 `sessionID` 子目录隔离实例化 `NewFileOffloadStore`。
- **防二次卸载**：`fileOffloadStore.Read` 单次返回限制在安全字符上限内；若调用方将 `OffloadThresholdChars` 设得低于该上限，需留意 `read_offload` 输出可能触发二次卸载。
- **事件去重（`ContextPruned`）**：`CompactionNextTurn` 模式下，仅当确定进入 L2 摘要时才在 `CompactionStart` 前发射 `ContextPruned`；未进入 L2 时统一由 `prepareNextTurn` 发射，保证每轮至多触发 1 次。
- **L0 指针编解码**：`formatOffloadNotice` 与 `parseOffloadRef` 使用 `strconv.Quote` / `strconv.Unquote` 编解码 `ref`，兼容含空格或特殊字符的路径。
