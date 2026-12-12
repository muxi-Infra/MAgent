# CLI 终端对话示例

基于 MAgent SDK 构建的终端对话示例，结构清晰、开箱即用：
- **[main.go](main.go)**：CLI 参数解析、Profile/Tool/Skill 渐进式装配、REPL 主循环与斜杠命令。
- **[tools.go](tools.go)**：示例自备的工作区只读工具（`get_current_time`、`list_dir`、`read_file`、`grep_search`）。
- **[ui.go](ui.go)**：终端流式渲染器（实时输出思考过程、工具调用参数与耗时、Token 统计）。
- **[env.go](env.go)**：自动加载 `.env` 并探测可用模型 Provider（OpenAI / Anthropic / Google）。
- **SDK 渐进式技能（`pkg/runtime` + `pkg/runtime/tools`）**：直接复用 `runtime.PrepareSkills` 注入轻量技能目录并挂载内置 `load_skill` 工具。

## 运行方式

`cli_chat` 作为独立子模块维护（不向主仓库 `go.mod` 引入终端行编辑依赖）：

```bash
# 方式一：从仓库根目录使用 -C 指定子模块目录运行
go run -C example/cli_chat .

# 方式二：进入 example/cli_chat 目录运行
cd example/cli_chat && go run .
```

## 交互命令与特性
- `/help`：查看可用命令
- `/tools`：查看当前 Profile 挂载的工具列表
- `/skills`：查看当前 Profile 加载的技能列表
- `/<skill> [任务]`：显式触发对应技能（如 `/repo-helper` 或 `/repo-helper 探索下仓库`），支持 `Tab` 补全
- `/new`：清空历史并开启全新会话
- `/exit` / `/quit`：退出程序
- **终端行编辑**：已接入 `readline`，支持中文退格删除、方向键移动光标、历史命令上下翻阅与 `Tab` 补全。
- **生成中断**：模型正在流式输出时按 `Ctrl+C` 仅中断当前生成，可继续下一轮对话；空闲时按 `Ctrl+C` 退出程序。

## 可选启动参数
- `-profile-dir`：AgentProfile 目录（默认自动探测 `example/cli_chat/profiles` 或 `profiles`）
- `-profile`：要使用的 Profile 名称（默认 `assistant`）
- `-skills-dir`：技能目录（默认自动探测 `example/cli_chat/skills` 或 `skills`）
- `-session`：会话 JSONL 文件路径（默认 `chat-session.jsonl`，再次启动自动恢复）
- `-system`：覆盖 Profile 中的系统提示词（可选）
