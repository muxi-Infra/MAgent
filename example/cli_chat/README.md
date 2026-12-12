# CLI 终端对话示例

基于 MAgent SDK 构建的终端对话示例，结构清晰、开箱即用：
- **[main.go](main.go)**：CLI 参数解析、Profile/Tool/Skill 渐进式装配、REPL 主循环与斜杠命令。
- **[tools.go](tools.go)**：示例自备的工作区只读工具（`get_current_time`、`list_dir`、`read_file`、`grep_search`）。
- **[ui.go](ui.go)**：终端流式渲染器（实时输出思考过程、工具调用参数与耗时、Token 统计）。
- **[env.go](env.go)**：自动加载 `.env` 并探测可用模型 Provider（OpenAI / Anthropic / Google）。
- **SDK 渐进式技能（`pkg/runtime` + `pkg/runtime/tools`）**：直接复用 `runtime.PrepareSkills` 注入轻量技能目录并挂载内置 `load_skill` 工具。

## 运行方式

```bash
# 在项目根目录或 example/cli_chat 目录下均可直接启动：
go run ./example/cli_chat
```

## 交互命令与特性
- `/help`：查看可用命令
- `/tools`：查看当前 Profile 挂载的工具列表
- `/skills`：查看当前 Profile 加载的技能列表
- `/new`：清空历史并开启全新会话
- `/exit` / `/quit`：退出程序
- **生成中断**：模型正在流式输出时按 `Ctrl+C` 仅中断当前生成，可继续下一轮对话；空闲时按 `Ctrl+C` 退出程序。

## 可选启动参数
- `-profile-dir`：AgentProfile 目录（默认自动探测 `example/cli_chat/profiles` 或 `profiles`）
- `-profile`：要使用的 Profile 名称（默认 `assistant`）
- `-skills-dir`：技能目录（默认自动探测 `example/cli_chat/skills` 或 `skills`）
- `-session`：会话 JSONL 文件路径（默认 `chat-session.jsonl`，再次启动自动恢复）
- `-system`：覆盖 Profile 中的系统提示词（可选）
