# Claude Code 上下文管理策略（Context Management）一手资料调研

> 调研范围：仅采信 Anthropic / Claude Code 官方文档（`code.claude.com`、`platform.claude.com`）及 Anthropic 官方工程研究文章（`anthropic.com/research`），不采信二手博客推测。凡官方未披露的闭源阈值、内部启发式或摘要 Prompt 细节，均明确标注“官方未公开具体实现细节”。

---

## 1. 设计理念与核心问题：对抗“上下文腐烂（Context Rot）”

Anthropic 在工程研究文章中将面向多轮 Agent 的上下文管理定义为**上下文工程（Context Engineering）**——即在有限的“注意力预算（Attention Budget）”内，持续筛选出能最大化任务成功率的**最小高信号 token 集合**。随着上下文长度增长，Transformer 的全注意力计算与训练分布特征会导致模型召回精度与长程推理能力呈渐进式下降，即**上下文腐烂（Context Rot）**（[Effective context engineering for AI agents](https://www.anthropic.com/research/effective-context-engineering-for-ai-agents)）。

基于这一原则，Claude Code 采用**“静态基线 + 按需加载 + 轻量化裁剪/外存卸载 + 摘要压缩 + 子 Agent 隔离”**的组合架构，而非简单依赖超大上下文窗口硬撑（[Effective context engineering for AI agents](https://www.anthropic.com/research/effective-context-engineering-for-ai-agents)；[How Claude Code works](https://code.claude.com/docs/en/how-claude-code-works)）。

---

## 2. 上下文构成与生命周期

### 2.1 进入上下文的层级与加载时机

Claude Code 的上下文按更新频率与作用域分阶段进入请求（[Explore the context window](https://code.claude.com/docs/en/context-window)；[How Claude Code uses prompt caching](https://code.claude.com/docs/en/prompt-caching)）：

| 阶段 / 层级 | 进入上下文的内容 | 加载方式与上限约束 | 来源 |
| :--- | :--- | :--- | :--- |
| **System Prompt 层** | 核心系统指令、内置工具定义、输出风格或 `--append-system-prompt` | 会话启动时固定注入前缀 | [context-window](https://code.claude.com/docs/en/context-window) / [prompt-caching](https://code.claude.com/docs/en/prompt-caching) |
| **Project Context 层** | 全局 `~/.claude/CLAUDE.md`、项目根 `CLAUDE.md`（或 `AGENTS.md`）、无 `paths:` 限制的 `.claude/rules/`、Auto memory（`MEMORY.md`）、Skill 描述、环境与 Git 状态快照 | 会话启动即加载；`MEMORY.md` 仅加载**前 200 行或 25KB**（先到者为准）；`CLAUDE.md` 官方建议控制在 200 行以内（单文件超 4 MiB 跳过） | [memory](https://code.claude.com/docs/en/memory) / [how-claude-code-works](https://code.claude.com/docs/en/how-claude-code-works) |
| **MCP 工具定义** | 外部 MCP Server 的工具描述 | 默认启用 **MCP Tool Search**（延迟加载）：启动时仅加载工具名与 Server 指令（默认截断上限 4,096 字符），实际调用搜索后才按需注入完整定义（截断上限 16,384 字符，可通过 `CLAUDE_CODE_MAX_MCP_DESCRIPTION_LENGTH` 调整） | [mcp](https://code.claude.com/docs/en/mcp#scale-with-mcp-tool-search) / [costs](https://code.claude.com/docs/en/costs#reduce-token-usage) |
| **按需加载内容** | 子目录 `CLAUDE.md`、带 `paths:` frontmatter 的规则、被调用 Skill 的正文 | 仅当访问匹配路径或显式/模型触发 Skill 时才注入对话历史；Skill 可设 `disable-model-invocation: true` 隐藏描述 | [memory](https://code.claude.com/docs/en/memory) / [how-claude-code-works](https://code.claude.com/docs/en/how-claude-code-works) |
| **Conversation 层** | 用户消息、模型回复、工具调用与结果、PostToolUse Hook 输出、文件磁盘变更系统提醒 | 随对话轮次追加到上下文尾部 | [context-window](https://code.claude.com/docs/en/context-window) / [how-claude-code-works](https://code.claude.com/docs/en/how-claude-code-works) |

### 2.2 生命周期控制命令：`/context`、`/clear`、`/compact`、`/rewind`

| 命令 | 核心机制与效果 | 适用场景 | 来源 |
| :--- | :--- | :--- | :--- |
| **`/context`** | 实时展示各分类（系统指令、CLAUDE.md、MCP、消息、文件等）的 token 占用分布与优化建议；全屏模式下 `/context all` 可查看逐文件列表 | 排查上下文膨胀来源 | [context-window](https://code.claude.com/docs/en/context-window#check-your-own-session) |
| **`/clear [name]`** | 清空当前上下文窗口并开启全新会话；原会话仍保留在本地，可通过 `/resume` 或（同一进程内）`/rewind` 菜单顶部的 previous session 找回；同时重置 `/usage` 会话统计 | 切换至不相关的新任务 | [sessions](https://code.claude.com/docs/en/sessions#manage-context-within-a-session) / [costs](https://code.claude.com/docs/en/costs#using-the-%2Fusage-command) |
| **`/compact [instructions]`** | 将当前对话历史替换为结构化摘要，并支持传入焦点指令（如 `/compact focus on the auth bug fix`）；压缩后从磁盘重载根级 `CLAUDE.md` 等基线内容 | 同一长任务中上下文将满或阶段性收尾 | [context-window](https://code.claude.com/docs/en/context-window) / [sessions](https://code.claude.com/docs/en/sessions#manage-context-within-a-session) |
| **`/rewind`（或双击 `Esc`）** | 基于每轮自动创建的检查点（默认保留最近 100 个，文件快照保留期由 `cleanupPeriodDays` 控制，默认 30 天）执行回退或局部压缩：<br>1. **Restore code and conversation** / **Restore conversation** / **Restore code**<br>2. **Summarize from here** / **Summarize up to here**（支持附加聚焦指令） | 纠正走偏的调试分支，或仅对某一段冗余历史做局部摘要 | [checkpointing](https://code.claude.com/docs/en/checkpointing#rewind-and-summarize) |

---

## 3. 分层裁剪（Context Editing）与上下文卸载（Offloading）

### 3.1 分层裁剪：Tool Result Clearing 与 Thinking Block Clearing

在执行全量摘要压缩之前，轻量级裁剪优先移除“已过时但体积庞大”的历史块，避免过早触发代价更高的摘要重写：

1. **Claude API 服务端 Context Editing（`context-management-2025-06-27`）**（[Context editing](https://platform.claude.com/docs/en/build-with-claude/context-editing)）：
   - **工具结果清理（`clear_tool_uses_20250919`）**：按时间顺序清理最旧的 `tool_result` 块并替换为简短占位提示（告知模型结果已被移除）。关键参数包括：
     - `trigger`：触发阈值（默认 `100,000` input tokens，也支持按 `tool_uses` 计数）。
     - `keep`：保留最近多少组工具调用/结果（默认 `3` 组）。
     - `clear_at_least`：每次触发至少清理的 token 下限，用于权衡“节省上下文”与“使 Prompt Cache 失效”的成本。
     - `exclude_tools`：受保护不被清理的工具名列表。
     - `clear_tool_inputs`：是否连同工具调用参数一并清理（默认 `false`）。
     - **异步工具保护**：对返回 `status: "running"` 的异步工具调用及其结果，API 永不清理且不计入 `keep`/`trigger`。
   - **思考块清理（`clear_thinking_20251015`）**：控制是否保留历史轮次的 `thinking` 块（默认策略随模型代际而异，如 Opus 4.5+、Sonnet 4.6+、Haiku 5.5+ 默认保留全部历史思考块，可通过该策略显式覆盖以释放空间）。
   - **无状态透明性**：服务端在推理前编辑上下文，客户端应用本地仍保留完整未修改的会话历史。
2. **Claude Code 客户端的工具结果清理与画像裁剪**：
   - Claude Code 官方文档在 `/usage` 缓存统计中明确提到，客户端会通过**“compaction 或 clearing old tool results from context（清理上下文中的旧工具结果）”**重写对话历史，并记为预期的缓存重建（`expected rebuild`）（[costs](https://code.claude.com/docs/en/costs#prompt-cache-statistics)）。
   - 对图像和 PDF 等多模态内容，当接近 API 数量或总大小上限时，Claude Code 会**分批移除最旧的图像/PDF**以腾出空间并减少缓存失效次数（[prompt-caching](https://code.claude.com/docs/en/prompt-caching#accumulating-many-images)）。
   - *注：Claude Code CLI 客户端内部是否直接调用 API `clear_tool_uses_20250919`、以及其工具结果清理的精确触发阈值与启发式规则，**官方未公开具体实现细节**。*

### 3.2 上下文卸载（Offloading）与“外存 + 指针按需回读”

Claude Code 将大体积输出保留在外部文件系统，仅向模型上下文注入“路径指针 + 受控预览”，实现按需加载（[Effective context engineering for AI agents](https://www.anthropic.com/research/effective-context-engineering-for-ai-agents)）：

1. **Bash 工具大输出落盘与截断**（[Tools reference](https://code.claude.com/docs/en/tools-reference#output-limits)）：
   - 命令执行期间输出流式写入工作文件（超过 5 GB 终止进程）。
   - **成功结果**：默认最多内联返回约 **30,000 字符**（可通过 `BASH_MAX_OUTPUT_LENGTH` 调高至 150,000，或通过 `bashOutputMaxChars` 设置至多 128,000）。超过上限时，完整输出保存至会话目录文件（超过 64 MiB 截断），模型仅收到**文件路径 + 最多 2,000 字符预览**，后续由模型自行按需读取或检索该文件。
   - **失败结果**：默认最多内联返回约 **10,000 字符**（超限时返回头尾摘录，不提供文件路径）。
2. **Hook 输出落盘**（[Hooks](https://code.claude.com/docs/en/hooks#json-output)）：
   - 除 `PreCompact` 的 stdout 外，其余 Hook 输出超限时同样保存至会话目录文件，仅向模型/上下文返回文件路径与最多 **2,000 字符预览**；用户还可通过 `PreToolUse` Hook 在命令执行前改写命令（如追加 `| tail -n 100`）主动卸载日志噪声（[costs](https://code.claude.com/docs/en/costs#offload-processing-to-hooks-and-skills)）。
3. **`Read` 工具分页按需读取**（[Tools reference](https://code.claude.com/docs/en/tools-reference#read-tool-behavior)）：
   - 单次 `Read` 受默认 token 上限约束（至少 25,000 tokens，可通过 `CLAUDE_CODE_FILE_READ_MAX_OUTPUT_TOKENS` 覆盖），整文件超过 256 KB 或超限时返回错误或 `PARTIAL view` 提示，引导模型使用 **`offset` / `limit`** 分页读取或改用 `Grep` 精准检索。（注：v2.1.296+ 在模型明确需要整文件且上下文有余量时，支持模型传 `allow_large: true`。）
   - PDF 超过 10 页时通过 `pages` 参数分页（每次最多 20 页）；Jupyter `.ipynb` 超 256 KB 或 token 限额时支持按 cell 范围 `offset`/`limit` 读取。
4. **子 Agent 上下文隔离（Subagent Isolation）**（[Subagents](https://code.claude.com/docs/en/sub-agents#manage-subagent-context)；[context-window](https://code.claude.com/docs/en/context-window)）：
   - 标准非 fork 子 Agent 启动于**独立、全新的上下文窗口**，不继承主会话历史与已读文件；它在自己的窗口内执行海量文件检索或测试日志分析后，丢弃中间过程，**仅向主对话返回精炼摘要（通常 1,000–2,000 tokens）**与 agent ID。
   - 若使用 `fork`（或 `/subtask`），则会复制父会话上下文以直接复用父级 Prompt Cache，但子 Agent 期间的工具调用仍隔离在子窗口内，不污染主会话。

---

## 4. 自动压缩（Auto-Compaction）与摘要机制

### 4.1 触发时机与阈值配置

Claude Code 支持在接近上下文边界时自动压缩，控制优先级与默认行为如下（[Model configuration](https://code.claude.com/docs/en/model-config#context-window-and-auto-compaction)；[Environment variables](https://code.claude.com/docs/en/env-vars)）：

- **配置入口**：
  - `CLAUDE_CODE_AUTO_COMPACT_WINDOW`（环境变量，优先级最高）：设置触发压缩的窗口上限（最低 `100000`，v2.1.304+ 支持 `k`/`M` 后缀）。
  - `--autocompact <size>`（启动参数） / `autoCompactWindow`（`settings.json`） / `/autocompact <size>`（按模型持久化至 `modelSettings`）。
  - `CLAUDE_AUTOCOMPACT_PCT_OVERRIDE`（1–100）：按自动压缩窗口的百分比提前触发（例如设为 `40` 可更早压缩以保持推理质量），但不能突破默认上限。
  - `DISABLE_AUTO_COMPACT=1`（禁用自动与空闲压缩，保留手动 `/compact`）与 `DISABLE_COMPACT=1`（禁用全部压缩）。
  - 子 Agent 可在 frontmatter 中独立配置 `autoCompactWindow`（`>= 100000`）。
- **默认阈值（`auto`）**：
  - 对原生 1M 上下文模型（如 Opus 4.7+、Sonnet 5+、Haiku 5.5、Fable 等），Claude Code 默认将 `auto` 窗口设为 **400K**（实际约在 **367K tokens** 处触发压缩）以控制长会话成本；用户执行 `/autocompact 1M` 后约在 **967K tokens** 处触发（[model-config](https://code.claude.com/docs/en/model-config#compaction-near-400k-on-a-1m-model)）。
  - **空闲压缩（Idle Compaction）**：会话处于 1 小时缓存 TTL 且空闲时可自动触发，默认最低门槛 `CLAUDE_CODE_IDLE_COMPACT_MIN_TOKENS=200000`（最低 100,000），可通过 `idleCompaction: false` 关闭（[env-vars](https://code.claude.com/docs/en/env-vars)；[prompt-caching](https://code.claude.com/docs/en/prompt-caching#compacting-the-conversation)）。
  - **防抖动保护（Thrashing Guard）**：若单个大文件或工具输出导致压缩后上下文立刻再次触顶，Claude Code 在连续尝试几次后会中止自动压缩并报错（`Autocompact is thrashing`），避免死循环（[troubleshooting](https://code.claude.com/docs/en/troubleshooting#auto-compaction-stops-with-a-thrashing-error)）。

### 4.2 摘要生成与压缩后保留状态

在底层机制上，Claude Code 将消息历史连同摘要指令发送给模型，保留架构决策、未解决 Bug 与关键实现细节，丢弃冗余工具输出；同时在 Claude API 层面也提供了服务端 `compact-2026-09-04`（按需压缩）与阈值压缩，支持保留最近轮次原文（[Compaction overview](https://platform.claude.com/docs/en/build-with-claude/compaction)；[Effective context engineering](https://www.anthropic.com/research/effective-context-engineering-for-ai-agents)）。

*注：Claude Code 客户端内部使用的完整摘要 Prompt 模板、保留最近轮次的精确 token 预算以及触发缓冲区的具体计算公式，**官方未公开具体实现细节**。*

已公开的**压缩后保留与重建清单**如下（[Explore the context window](https://code.claude.com/docs/en/context-window#what-survives-compaction)）：

| 组件 | 压缩后行为 |
| :--- | :--- |
| 系统提示与输出风格 | 保持生效 |
| 根级 `CLAUDE.md`、无作用域规则、Auto memory、Plan 模式计划文件 | **从磁盘重新加载** |
| Skill 描述 | 从当前可用 Skills 重建并加载 |
| 已调用的 Skill 正文 | 按单 Skill 与总 token 上限回填，超出时**最旧优先丢弃**（截断保留文件头部） |
| 子目录 `CLAUDE.md` 与 `paths:` 规则 | 从当前历史中摘要/移除，后续访问匹配文件时**按需重新加载** |
| 读写过的文件 | v2.1.345+ 保留**最近修改的最多 5 个文件路径**（标记为 `Referenced file`），供模型按需重读 |
| 后台命令与后台子 Agent | 继续运行，注入提醒以防重复启动 |
| `SessionStart` Hook（matcher 含 `compact`） | 重新执行并将输出注入压缩后的上下文 |

用户可通过在根 `CLAUDE.md` 中添加 `# Compact instructions` 段落，或运行 `/compact <focus>` 指定摘要保留重点（[how-claude-code-works](https://code.claude.com/docs/en/how-claude-code-works#when-context-fills-up)）。

### 4.3 压缩前/后钩子：`PreCompact` 与 `PostCompact`

Claude Code 提供确定性的生命周期 Hook 介入压缩流程（[Hooks](https://code.claude.com/docs/en/hooks#precompact)）：

- **`PreCompact`**：在手动（`manual`）或自动（`auto`，含空闲压缩）压缩前触发。
  - 输入字段包含 `trigger` 和 `custom_instructions`。
  - **控制能力**：退出码 `2` 或返回 JSON `{"decision": "block"}` 可阻止压缩（主动触发的自动压缩被阻止后会话继续不压缩；若为 API 上下文超限错误后的恢复性压缩被阻止，则请求直接失败）。
  - **注入摘要指令**：退出码 `0` 且未阻止时，其 `stdout`（上限 **10,000 字符**）会作为额外指令传给压缩摘要器。
- **`PostCompact`**：压缩完成后触发，接收 `trigger` 与 `compact_summary`，无决策控制能力，用于日志归档或外部状态同步。

### 4.4 与 Prompt Caching 的协同与权衡

Claude Code 通过严格的**前缀分层排序**（System prompt → Project context → Conversation）来最大化服务端 Prompt Cache 命中率（[How Claude Code uses prompt caching](https://code.claude.com/docs/en/prompt-caching)）：

1. **缓存友好的设计**：Skill 正文加载、输出风格切换、`CLAUDE.md` 磁盘编辑（不主动重读）、`/recap`、子 Agent 调用均仅向 Conversation 尾部追加或隔离运行，**不破坏既有前缀缓存**。
2. **压缩的缓存代价与复用**：
   - 生成摘要的独立请求本身携带“原 System prompt + 工具定义 + 待摘要历史 + 摘要指令”，只要缓存仍热（默认订阅主会话 1 小时 TTL，API Key/云端为 5 分钟 TTL，可用 `promptCacheTtl` / `CLAUDE_CODE_PROMPT_CACHE_TTL` 配置），该摘要请求即可**命中原有缓存前缀**，显著降低摘要成本。
   - 压缩完成后，Conversation 层被替换为更短的摘要，导致**下一轮正常请求必须重建 Conversation 层的缓存**（`/usage` 中单列为 `expected rebuild`）。因此官方建议在任务自然断点主动运行 `/compact`，或使用 `/rewind`（截断回历史已有前缀，可继续命中缓存）。

---

## 5. 持久化、只追加转录与恢复/分支机制

### 5.1 本地 JSONL 只追加转录

- **存储位置与结构**：Claude Code 在本地以明文 **JSONL（JSON Lines）** 格式持续追加记录会话，默认路径为 `~/.claude/projects/<project>/<session-id>.jsonl`（可通过 `CLAUDE_CONFIG_DIR` 与 `CLAUDE_CODE_PROJECT_DIR_NAME` 定制）；每行对应一条消息、工具调用/结果、模型请求记录或元数据条目。官方明确提示该 JSONL 内部格式会随版本演进，外部脚本应使用 `/export`、`claude -p --output-format json` 或 Hook 的 `transcript_path`（[Manage sessions](https://code.claude.com/docs/en/sessions#where-transcripts-are-stored)）。
- **子 Agent 独立存储**：每个子 Agent 的转录独立保存于 `~/.claude/projects/{project}/{sessionId}/subagents/agent-{agentId}.jsonl`，主会话压缩不会破坏子 Agent 转录，且可按 ID 单独恢复（[Subagents](https://code.claude.com/docs/en/sub-agents#resume-subagents)）。
- **保留与清理**：默认由启动清理扫描删除超过 `cleanupPeriodDays`（默认 30 天）的转录与文件快照，非交互 run 可通过 `CLAUDE_CODE_TRANSCRIPT_LOCAL_GC` 控制单文件大小或用 `--no-session-persistence` 禁用落盘（[sessions](https://code.claude.com/docs/en/sessions#where-transcripts-are-stored)）。

### 5.2 恢复（Resume / Continue）与分支（Fork / Branch）

- **恢复原会话**：`claude --continue`（最近会话）、`claude --resume [<name>|<session-id>|<transcript-path>]`、交互式 `/resume` 或 `claude --from-pr <number>`。恢复后在原 `session-id` 下继续追加；若会话曾发生过压缩，恢复时直接从**最后一次压缩摘要 + 压缩保留的未摘要消息 + 之后新增消息**继续上下文（[sessions](https://code.claude.com/docs/en/sessions#what-a-resumed-session-restores)）。
- **分支会话（Fork）**：在会话内运行 `/branch [name]`，或在命令行使用 `claude --continue --fork-session` / `claude --resume <id> --fork-session`。Claude Code 会复制截至当前点的转录生成新的 `session-id`，保持原会话文件完全不变，便于安全探索替代方案或避免多终端并发写入同一转录文件导致消息丢失（[sessions](https://code.claude.com/docs/en/sessions#branch-a-session)）。

---

## 6. 对 MAgent Issue #52 的启发（客观对比与参考）

结合 MAgent 现有实现（[pkg/session/compact.go](file:///Users/Admin/project/MAgent/pkg/session/compact.go) 与 `pkg/session/compaction/`）与 Claude Code 的“**分层裁剪 + 上下文卸载（外存+指针按需回读）**”思路，客观对比如下：

1. **MAgent 已有基础**：
   - MAgent 已经具备只追加条目树（`store.Entry`）、基于保留预算的切点查找（`FindCutPoint` / `KeepRecentTokens`）、阈值/溢出触发压缩（`ShouldCompact`）、以及 `CompactionEntry`（保存 `Summary` 与 `FirstKeptEntryID`）等核心骨架，在“转录只追加”和“全量摘要压缩”两层上与 Claude Code 方向一致。
2. **可重点借鉴的两类增量演进（围绕 Issue #52）**：
   - **第一层：高体积工具输出的外部卸载（Offloading + Pointer）**
     - 目前若单次工具返回超大文本（如长日志、大文件、测试全量输出），会直接写入 `ToolResultMessage` 并计入后续每轮上下文，极易快速触发 `ShouldCompact` 甚至导致溢出循环。
     - 参考 Claude Code 的 `Bash`/`Read` 策略：可在工具结果进入会话历史前（或由特定工具/拦截层）设置字符/token 上限，超限时将完整原文落盘到会话专属临时/产物目录，仅在 `ToolResultMessage` 中保留**结构化指针（文件路径 + 总行数/字节数）与截断预览**，并确保读文件工具支持 `offset`/`limit` 分页按需回读。
   - **第二层：压缩前的轻量化分层裁剪（Pre-Compaction Pruning）**
     - 在真正调用 LLM 生成摘要（成本高、破坏前缀缓存）之前，可先执行确定性的廉价裁剪：例如保留最近 $K$ 轮完整工具结果，将更早轮次的大体积 `ToolResultMessage` 替换为简短占位符（类似 `clear_tool_uses_20250919` 的 `keep` + `clear_at_least` 思想，但不删减用户/助手核心对话脉络），从而在不丢失关键推理链路的前提下延后甚至避免全量摘要压缩。
   - **辅助工程细节**：
     - 参考 Claude Code 的“压缩后保留最近读写的少量文件路径引用”与 `Thrashing` 保护（连续压缩后仍超限即中止报错，避免死循环），可在 `compact.go` 压缩后置处理及溢出保护中作为低成本加固项。
