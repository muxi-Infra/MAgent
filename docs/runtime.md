# MAgent Runtime 装配约定

本文档记录 `pkg/runtime` 作为可选组装层的核心不变量与防坑约定，供修改 Profile 编译、模型回退、技能/工具暴露、提示词覆盖或宿主接入时参考。

## 1. Profile 编译与只读隔离

- **默认模型兜底**：`Config.DefaultProvider` 与 `Config.DefaultModel` 仅在 Profile 对应字段为空时生效，校验通过后生效值会保留在 `r.profiles[name]` 中，因此 `rt.Profile(name)` 返回的是实际运行配置。
- **使用编译后清单**：查询某个 Profile 的有效工具与技能时，统一调用 `rt.ProfileTools` 与 `rt.ProfileSkills`，不要自行遍历 `profile.Tools` 或重复调用 `PrepareSkills`（`compileProfile` 会展开 `tools: ["*"]` 并在存在技能时自动注入 `load_skill`）。
- **副本隔离**：`Profile`、`Profiles`、`ProfileSkills`、`ProfileTools` 均返回浅/深拷贝，避免调用方修改影响 `Runtime` 内部状态。

## 2. 提示词覆盖与技能索引

- **保留技能索引**：`OpenSession` 在执行 `overrides` 后通过 `resolveSystemPromptBuilder` 解析包装链。覆盖基础提示词或追加指令应使用 `WithSystemPrompt` / `WithExtraSystemPrompt`；直接覆盖 `opts.SystemPromptBuilder` 会丢失已编译的 `skillIndex`。
- **保留工具名保护**：`load_skill`、`read_offload` 与 `grep_offload` 为全局 Runtime 保留元工具名（`pkg/runtime/tools.ReservedNames()`），`Config.Tools` 或 `OpenOption` 注入同名工具时返回 `ErrDuplicateTool`；`read_offload` 与 `grep_offload`（若实现 `OffloadSearcher`）在 `overrides` 之后根据 `opts.Context.OffloadStore != nil` 自动注入。`bash`、`read_file`、`write_file` 与 `stage_offload` 为会话沙箱内置工具名（`pkg/runtime/tools.SandboxToolNames()`），仅在 Profile 开启 `sandbox: true` 时参与冲突校验并自动注入（其中 `stage_offload` 仅在同时配置 `OffloadStore` 时注入；非沙箱 Profile 允许宿主自行注册同名工具）。新增内置工具须登记至 `ReservedNames()` 或 `SandboxToolNames()`（由 `tools_test.go` 契约测试守护）。

## 3. 宿主与示例边界

- **环境探测留在宿主**：环境变量读取、`.env` 加载与 Provider 构建由宿主负责，`Runtime` 仅接收明确的 `*ai.Models` 与 `GetAPIKey`。
- **独立示例模块**：`example/cli_chat` 拥有独立 `go.mod`，通过 `Runtime` 公开接口与 `StoreFactory` 打开/创建会话，改动后需保持 `make check`（含 `example/cli_chat` 构建与冒烟测试）通过。

## 4. MCP 接入与中台隔离

- **统一工具注册接缝**：`ToolRegistry` 通过包内 `dynamicToolSource` 接缝（由 `mcp.Manager` 实现，提供 `ServerNames`、`ServerTools`、`ServerReady`、`ServerPrefixes` 与 `Close`）统一承接本地工具与远程 MCP 工具的 `Get`、`Select`（`*` / `<server>__*`）、重名冲突校验与连接释放，`Runtime` 不直接耦合双路查找与标识符清洗细节。
- **连接与配方分离**：MCP 服务器连接配置（`stdio`、`http`、`sse`、认证与重连）注册在 `Config.MCPServers`；`AgentProfile` 保持纯声明式，仅在 `tools` 与 `approval.rules` 中使用 `<server>__*` 或 `<server>__<tool>` 引用。当前仅适配 MCP Tools（不引入 Resources/Prompts 原语），工具统一命名为 `<server>__<tool>`（`server` 不含 `__`、总长不超过 64）。
- **多业务与用户身份隔离**：多业务中台按业务线隔离独立 `Runtime` 实例，在宿主装配时合并“平台公共 MCP + 业务专属 MCP”（禁止重名覆盖）；同业务多租户/用户调用 HTTP/SSE MCP 时，通过 `ServerConfig.HeaderProvider` 从请求 `ctx` 动态注入身份头（无用户上下文的握手/监听请求返回 `nil, nil`）。
- **优雅释放与会话刷新**：接入 MCP 时应使用 `NewWithContext` 并在宿主退出时调用 `Runtime.Close` 释放连接；远端推送 `tools/list_changed` 或可选服务器重连上线时，`Runtime` 会锁外调用 `Session.ScheduleTools` 自动同步活跃会话工具集并保留宿主注入的自定义工具。
