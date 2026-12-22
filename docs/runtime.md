# MAgent Runtime 装配约定

本文档记录 `pkg/runtime` 作为可选组装层的核心不变量与防坑约定，供修改 Profile 编译、模型回退、技能/工具暴露、提示词覆盖或宿主接入时参考。

## 1. Profile 编译与只读隔离

- **默认模型兜底**：`Config.DefaultProvider` 与 `Config.DefaultModel` 仅在 Profile 对应字段为空时生效，校验通过后生效值会保留在 `r.profiles[name]` 中，因此 `rt.Profile(name)` 返回的是实际运行配置。
- **使用编译后清单**：查询某个 Profile 的有效工具与技能时，统一调用 `rt.ProfileTools` 与 `rt.ProfileSkills`，不要自行遍历 `profile.Tools` 或重复调用 `PrepareSkills`（`compileProfile` 会展开 `tools: ["*"]` 并在存在技能时自动注入 `load_skill`）。
- **副本隔离**：`Profile`、`Profiles`、`ProfileSkills`、`ProfileTools` 均返回浅/深拷贝，避免调用方修改影响 `Runtime` 内部状态。

## 2. 提示词覆盖与技能索引

- **保留技能索引**：`OpenSession` 在执行 `overrides` 后通过 `resolveSystemPromptBuilder` 解析包装链。覆盖基础提示词或追加指令应使用 `WithSystemPrompt` / `WithExtraSystemPrompt`；直接覆盖 `opts.SystemPromptBuilder` 会丢失已编译的 `skillIndex`。
- **延迟注入顺序**：`read_offload` 工具在 `overrides` 之后根据 `opts.Context.OffloadStore != nil` 自动补齐并按名称去重。

## 3. 宿主与示例边界

- **环境探测留在宿主**：环境变量读取、`.env` 加载与 Provider 构建由宿主负责，`Runtime` 仅接收明确的 `*ai.Models` 与 `GetAPIKey`。
- **独立示例模块**：`example/cli_chat` 拥有独立 `go.mod`，通过 `Runtime` 公开接口与 `StoreFactory` 打开/创建会话，改动后需保持 `make check`（含 `example/cli_chat` 构建与冒烟测试）通过。
