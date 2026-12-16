# MAgent 完整 Runtime 技术方案（Review 稿）

- 状态：待确认实施（v4：Review 决策点已全部决议；移除 Provider 内置 models.json 模型目录，保留 Register + 模型快照；内置工具集与自动化 CLI 入口移出本方案，等待单独设计）
- 目标版本：M1 ~ M3（M4 为后续规划）
- 相关文档：`README.md`、`AGENTS.md`

## 1. 背景与目标

### 1.1 现状结论

当前仓库已经具备一个质量较好的 Agent/Session 内核：

- `pkg/agent`：无状态 `Run`、多轮 tool-use 循环、工具五步管道、并行/串行批调度、事件配对闭合、结构化错误。
- `pkg/session`：跨 Prompt 多轮对话、JSONL 持久化与恢复、转录重放、Steering/FollowUp、压缩、重试、Rewind 分支。
- `pkg/ai`：OpenAI Completions/Responses、Anthropic、Google 协议翻译、流式状态机、传输重试、用量/成本。
- `pkg/schema`：JSON Schema 编译校验与流式参数解析。

离“完整 Runtime / Claude Code 式 Coding Agent”主要差在以下几层：

1. `pkg/runtime` 门面（`New`、`OpenSession`、`Profile` 等）全部是 `ErrNotImplemented`；`example/cli_chat` 自己手写装配逻辑，且忽略 Profile 的 `provider/model/thinkingLevel/approval/compaction/retry`。
2. `session.Options` 无法配置模型调用参数与凭证（APIKey、temperature、maxTokens、cacheRetention、samplingParams、env、GetAPIKey 等），Agent 已有的 `StreamDefaults` / `GetAPIKey` 能力没有接到 Session。
3. 内置 Provider 的 `ChatModels()` 全部返回 `nil`，没有模型目录；恢复包含 `ModelChangeEntry` 的会话时 `Models.ChatModel` 查不到模型，会把模型恢复成 `nil`，下一次运行报 `session: model unavailable`。
4. 缺少循环与资源护栏：无 `MaxTurns` / `MaxToolCalls` / `MaxParallel` / 工具超时。
5. 持久化：JSONL 写入无 `Sync`、无尾部半行恢复、`syscall.Flock` 不支持 Windows。
6. 扩展交互能力未实现（`Select/Confirm/PromptInput`），审批链路没有交互入口。
7. 缺少 Claude Code 式内置工具集（读写文件、编辑、bash、glob/grep）与自动化 CLI 入口——**此部分由后续单独的技术方案设计，不纳入本方案范围**。

### 1.2 本方案目标

**M1（Runtime 内核闭环）**

- 实现 `runtime.New` / `OpenSession` / `CreateSession` / `Profile` / `Profiles` / `Skill` / `Tool`。
- Profile 全部字段接入 Session：模型解析、思考级别、工具白名单、技能、审批策略、压缩策略、重试策略、模型调用参数。
- Session 暴露模型调用参数、凭证解析与 provider env；压缩摘要器复用同一套凭证。
- 修复模型变更后的会话恢复问题：`Models.Register` 静态注册 + `ModelChangeEntry` 模型快照两级兜底（不内置 Provider 模型目录）。
- 新增确定性 E2E 测试框架（fake provider + 临时目录 fixture）。

**M2（可靠性与护栏）**

- Agent 增加 `MaxTurns`、`MaxToolCalls`、`MaxParallel`、`ToolTimeout`、`MaxRepeatedToolCalls`；新增 `RunErrorLimit`。
- Session 默认 `ToolTimeout=60s`、`MaxRepeatedToolCalls=5`；`MaxTurns`/`MaxToolCalls` 默认 0（不限）。
- Session / Profile 暴露 `ToolExecution`、`SteeringMode`、`FollowUpMode` 与限额配置。
- JSONL 持久化：可配置 `Sync`、写入失败截断回滚、尾部半行恢复、跨平台文件锁。
- 统一 `AgentStart` 事件语义与队列输入的 `OnInput` 扩展语义。

**M3（审批与扩展交互）**

- 实现 `ExtensionContext` 交互接口，增加 Host 交互抽象；打通审批交互。
- `cli_chat` 仅作为 runtime 门面的验证消费者迁移到 `runtime` API（沿用现有只读工具，不新增工具、不增加非交互自动化入口）。

**非目标（M4+ / 独立方案）**

- 内置 coding 工具集（读写文件、编辑、bash、glob/grep）、MCP Client、自动化 CLI 入口（`-p`/JSON 输出）：由单独的技术方案设计，本方案不涉及。
- 子 Agent/任务编排、项目上下文自动加载（AGENTS.md/CLAUDE.md）、持久化权限授权记忆、WebSocket 传输、向量记忆等。

### 1.3 设计约束

- 严格保持依赖方向：`runtime → session → agent → ai → schema`，`pkg/schema` 不依赖兄弟包。
- 契约放在边界，不泄露 `runState` / Store / HTTP/SSE 内部细节。
- 失败编码成结构化错误或消息；回调 panic 继续在边界兜底。
- 会话只追加；新增持久化字段必须兼容既有 v1 JSONL 文件。
- 尽量增量兼容，破坏性调整集中列出（见 §4）。

---

## 2. 影响面总览

| 模块 | 变更 |
|-|-|
| `pkg/ai` | `Models.Register` 静态模型注册；`StreamDefaults.Env` 透传 |
| `pkg/agent` | `RunRequest` 限额字段；`RunErrorLimit`；工具批执行支持超时与并发度 |
| `pkg/session` | `Options` 扩展（StreamDefaults/GetAPIKey/Env/Limits/ToolExecution/Host）；模型快照恢复；队列输入扩展语义；事件语义统一 |
| `pkg/session/store` | `ModelChangeEntry` 增加可选 `Snapshot` 字段 |
| `pkg/session/store/jsonl` | 写入 Sync/回滚、尾部恢复、跨平台锁 |
| `pkg/session/compaction` | 摘要器支持注入凭证解析后的 StreamFunc |
| `pkg/runtime` | 实现门面；新增 `CreateSession`；Profile 校验与装配；模型解析 |
| `example/cli_chat` | 使用 runtime 门面（仅沿用现有只读工具）；实现 Host 与审批策略接线（M3） |
| `test/` | 新增确定性 E2E harness 与场景测试 |

---

## 3. 详细设计

### 3.1 Runtime 门面

#### 3.1.1 API 定义

```go
// pkg/runtime/runtime.go

type Config struct {
    Models        *ai.Models
    Tools         []agent.Tool
    ProfileDirs   []string
    Profiles      []AgentProfile
    Skills        SkillRegistry
    PromptHandler ApprovalPromptHandler
    // 可选：按 Provider 解析 API Key，转发给 session.Options.GetAPIKey
    GetAPIKey     func(ctx context.Context, provider ai.ProviderID) (string, error)
    // M3: 交互宿主，用于扩展 Select/Confirm/PromptInput 与审批交互
    Host          session.Host
}

type SessionCreateOptions struct {
    ID            string    // 为空自动生成
    Cwd           string    // 为空取当前工作目录
    ParentSession string
}

func New(cfg Config) (*Runtime, error)
func (r *Runtime) CreateSession(ctx context.Context, path, profileName string,
    opts SessionCreateOptions, overrides ...OpenOption) (*session.Session, error)
func (r *Runtime) OpenSession(ctx context.Context, st store.Store, profileName string,
    overrides ...OpenOption) (*session.Session, error)
func (r *Runtime) Profile(name string) (*AgentProfile, bool)
func (r *Runtime) Profiles() []*AgentProfile
func (r *Runtime) Skill(ctx context.Context, name string) (Skill, error)
func (r *Runtime) Tool(name string) (agent.Tool, bool)
```

#### 3.1.2 `New` 流程

1. 校验 `Models != nil`；构建 `ToolRegistry`（复用 `NewToolRegistry`）。
2. 技能注册表可选；若任一 Profile 声明了 `skills` 而 `Skills == nil`，返回 `ErrInvalidConfig`。
3. 加载 Profile：先 `ProfileDirs`（按字典序调用 `LoadProfilesFromFS`），再合并 `Profiles`；重名返回 `ErrDuplicateProfile`。
4. 逐个校验 Profile：
   - `Name` 非空且唯一；
   - `Approval.Validate()`（若 Profile 配置了审批）；
   - `Tools` 全部存在：调用 `ToolRegistry.Select` 提前失败；
   - `Skills` 全部存在：调用 `SkillRegistry.List` 做集合校验；
   - `Provider/Model` 通过 `Models.ChatModel` 解析（见 §3.3）；缺失返回 `ErrUnknownModel`；
   - `ThinkingLevel` 合法；
   - `Compaction` / `Retry` 非负；
   - `SystemPrompt` 与 `SystemPromptFile` 互斥（`ParseAgentProfile` 已校验）。
5. 编译并缓存 `compiledProfile`（修复后的 `*ai.Model`、已选工具列表、技能元数据与 `load_skill` 工具、`session.SystemPromptBuilder`、审批策略）。

> 设计取舍：`New` 阶段完成所有可静态校验的交叉检查（工具、技能、模型），避免 `OpenSession` 在运行期失败。错误全部使用 `pkg/runtime` 现有哨兵或新增 `ErrModelUnavailable`。

#### 3.1.3 `OpenSession` 流程

```
1. 校验 st != nil
2. header, err := st.Header(ctx)
3. 解析 profile 名称：
   - 入参 profileName 非空优先；否则使用 header.Profile
   - 两者都空 → ErrProfileRequired
   - 两者都非空且不一致 → ErrProfileMismatch
4. 取 compiledProfile
5. 组装 session.Options：
   - Models、Model（clone）
   - Store
   - ThinkingLevel
   - Tools = profile 选中工具 + load_skill（如有技能）
   - SystemPromptBuilder = StaticSystemPrompt(profile.SystemPrompt + "\n\n" + skillIndexPrompt)
   - Approver = 编译 ApprovalPolicy（详见 §3.6）
   - Compaction / Retry 从 profile 映射
   - StreamDefaults / GetAPIKey / Env / Limits / ToolExecution / Host（§3.2）
   - GetAPIKey：转发可选 `cfg.GetAPIKey`；为空则使用 `StreamDefaults.APIKey` → `ProviderEnv` → Provider SDK 环境变量回退（优先级见 §3.2）
6. 依次应用 overrides
7. session.Open(ctx, opts)
```

`CreateSession` 负责高层会话文件创建：

1. 解析 profile；
2. 生成默认 header：`Version=1`、`ID`（`<ms base36>-<4 随机>`，与 `newBase` 同样风格，或使用 `crypto/rand`）、`Cwd`、`CreatedAt=now`、`Profile=profileName`；
3. `jsonl.CreateWithOptions(ctx, path, header, storeOpts)`；
4. 调用 `OpenSession`（使用 st 与 profileName）。

失败时关闭并清理新建的 Store，不留下半初始化文件。

#### 3.1.4 Profile 字段扩展（YAML）

```yaml
name: coding-agent
provider: openai
model: gpt-4.1
thinkingLevel: high
temperature: 0.2
maxTokens: 8192
cacheRetention: long
samplingParams:
  top_p: 0.95
tools: [read_file, edit_file, bash]
skills: [repo-helper]
approval:
  default: ask
  rules:
    read_file: allow
compaction:
  reserveTokens: 16384
  keepRecentTokens: 20000
retry:
  maxRunRetries: 2
  maxTransportRetries: 2
toolExecution: sequential # 新增
maxTurns: 40            # 新增（缺省 0 = 不限）
maxToolCalls: 80        # 新增（缺省 0 = 不限）
maxRepeatedToolCalls: 5 # 新增（缺省 5 = 连续 5 次相同调用即终止；负值禁用）
toolTimeout: 60s        # 新增（缺省 60s；负值禁用）
systemPromptFile: prompts/coding.md
```

`AgentProfile` 新增字段：

```go
type AgentProfile struct {
    // 既有字段...
    Temperature    *float64                   `yaml:"temperature"`
    MaxTokens      int                        `yaml:"maxTokens"`
    CacheRetention ai.CacheRetention          `yaml:"cacheRetention"`
    SamplingParams map[string]json.RawMessage `yaml:"samplingParams"`
    ToolExecution  agent.ToolExecutionMode    `yaml:"toolExecution"`
    MaxTurns       int                        `yaml:"maxTurns"`
    MaxToolCalls   int                        `yaml:"maxToolCalls"`
    MaxRepeatedToolCalls int                  `yaml:"maxRepeatedToolCalls"`
    ToolTimeout    time.Duration              `yaml:"toolTimeout"`
}
```

`Approval` 字段改为 `*ApprovalPolicy`（已决议）：

- `Approval == nil` 表示未配置审批，不安装 Approver（工具直接放行，保持现有示例行为）；
- 非 nil 且 `default/rules` 为空时按既有 `normalizedDefault` → `ask`（fail-closed；无 `PromptHandler` 时拒绝）；
- 显式配置 `approval: {}` 视为“配置了 ask”，与未配置字段可区分。
- 同步更新 `ParseAgentProfile`、`LoadProfilesFromFS` 相关测试。

---

### 3.2 Session 配置、模型调用参数与凭证

#### 3.2.1 `session.Options` 扩展

```go
type Options struct {
    // 既有...
    Models              *ai.Models
    Model               *ai.Model
    Store               store.Store

    // 新增：模型调用默认参数（SessionID / 传输重试由 Session 统一管理）
    StreamDefaults agent.StreamDefaults
    // 新增：按 Provider 动态解析 API Key，优先级高于 StreamDefaults.APIKey
    GetAPIKey func(ctx context.Context, provider ai.ProviderID) (string, error)
    // 新增：provider 级环境变量覆盖（进入 ai.StreamOptions.Env）
    ProviderEnv map[string]string

    // 新增：执行与限额配置
    ToolExecution        agent.ToolExecutionMode
    SteeringMode         agent.QueueMode
    FollowUpMode         agent.QueueMode
    MaxTurns             int           // 0 = 不限
    MaxToolCalls         int           // 0 = 不限
    MaxParallel          int           // <=0 = 不限
    MaxRepeatedToolCalls int           // 0 = 使用默认 5；负值 = 禁用
    ToolTimeout          time.Duration // 0 = 使用默认 60s；负值 = 禁用

    // 新增：宿主交互（M3）
    Host Host
}
```

`normalizeOptions` 保持深拷贝与默认值：

- 拷贝 `StreamDefaults` 中的 map（`ThinkingBudgets`、`SamplingParams`）与指针（`Temperature`、`MaxTransportRetries`）；
- `ProviderEnv` 拷贝；
- 默认值：`ToolTimeout == 0` → `60s`（负值表示禁用）；`MaxRepeatedToolCalls == 0` → `5`（负值表示禁用）；`MaxTurns`/`MaxToolCalls` 默认 0（不限）；
- 校验 `MaxTurns/MaxToolCalls/MaxParallel >= 0`、`ToolExecution` 枚举合法。

#### 3.2.2 `runOnce` 透传

`session/run.go` 构造 `agent.RunRequest` 时：

```go
defaults := s.opts.StreamDefaults
defaults.SessionID = s.header.ID
// 传输重试优先级：RetryPolicy > StreamDefaults.MaxTransportRetries
if s.opts.Retry != nil && s.opts.Retry.MaxTransportRetries != nil {
    retries := *s.opts.Retry.MaxTransportRetries
    if a.recovery { retries = 0 }
    defaults.MaxTransportRetries = &retries
}
defaults.Env = cloneMap(s.opts.ProviderEnv)

req := agent.RunRequest{
    ...
    StreamDefaults: defaults,
    GetAPIKey:      s.opts.GetAPIKey,
    ToolExecution:  s.opts.ToolExecution,
    SteeringMode:   s.opts.SteeringMode,
    FollowUpMode:   s.opts.FollowUpMode,
    MaxTurns:       s.opts.MaxTurns,
    MaxToolCalls:   s.opts.MaxToolCalls,
    MaxParallel:    s.opts.MaxParallel,
    MaxRepeatedToolCalls: normalizedRepeatLimit(s.opts.MaxRepeatedToolCalls),
    ToolTimeout:    s.opts.ToolTimeout,
}
```

Agent 侧配合修改：

- `agent.StreamDefaults` 增加 `Env map[string]string`；
- `buildRequest` 将 `Env` 写入 `ai.StreamOptions.Env`（目前遗漏）；
- `RequestSnapshot` 不变。

#### 3.2.3 压缩摘要器凭证复用

`Session.summarize` 在构造 `compaction.NewSummarizer` 时，通过 `compaction.WithStreamFunc` 注入 Session 自己的流式调用函数：

```go
streamFn := func(ctx context.Context, mdl *ai.Model, rc ai.RequestContext, opts ai.StreamOptions) (*ai.AssistantMessage, error) {
    opts.Ctx = ctx
    opts.SessionID = s.header.ID
    if opts.APIKey == "" {
        if key, err := s.resolveAPIKey(ctx, mdl); err != nil { return nil, err }
        else { opts.APIKey = key }
    }
    if opts.Env == nil { opts.Env = maps.Clone(s.opts.ProviderEnv) }
    if opts.MaxTransportRetries == nil {
        retries := 0 // 摘要失败不应无限重试，可由 RetryPolicy 覆盖
        opts.MaxTransportRetries = &retries
    }
    return s.opts.Models.StreamSimple(mdl, rc, opts).Result()
}
```

`resolveAPIKey` 复刻 `agent.buildRequest` 的规则，优先级已决议为：

1. `GetAPIKey(ctx, provider)` 返回非空值（最高优先级，支持按 Provider 动态获取/刷新）；
2. `StreamDefaults.APIKey`（仅当模型 provider/baseURL 与初始模型一致时生效）；
3. `ProviderEnv` / `StreamOptions.Env` 中的 Provider 约定环境变量（如 `OPENAI_API_KEY`）；
4. 空字符串，交由 Provider SDK 自身的环境回退逻辑。

M1 不新增 `Runtime` 级 `CredentialProvider` 接口：通过 `Runtime.Config.GetAPIKey`（可选）直接转发到 `session.Options.GetAPIKey` 即可扩展。

---

### 3.3 模型注册与模型恢复

#### 3.3.1 `ai.Models` 静态模型注册

```go
// pkg/ai/models.go
func (m *Models) Register(models ...*Model) error
```

- 校验非 nil、`Provider` 与 `ID` 非空；重复 `Provider/ModelID` **覆盖**（last write wins，与 `Refresh` 的 dynamic 覆盖语义一致）。
- `ChatModels(providerID)` 返回顺序：Provider 静态目录（内置 Provider 目前为 nil）→ 已注册模型（同 ID 覆盖前序）→ dynamic 模型（同 ID 覆盖前序）。
- `ChatModel` 复用 `ChatModels`，无需单独改动。
- 并发安全：注册写 `refreshMu`，与 `Refresh` 的 dynamic 写互斥。

#### 3.3.2 模型变更持久化快照

`store.ModelChangeEntry` 增加可选字段（向后兼容）：

```go
type ModelChangeEntry struct {
    BaseEntry
    Provider ai.ProviderID `json:"provider"`
    ModelID  ai.ModelID    `json:"modelId"`
    Snapshot *ai.Model     `json:"snapshot,omitempty"` // 完整模型配置快照
}
```

写入点：

- `Session.SetModel`：有已提交 assistant 时写 `ModelChangeEntry{..., Snapshot: cloneModel(next)}`；
- `Session.firstChanges`：首轮提交时写变更条目同样带 `Snapshot`。

恢复点（`history.go:branchState`）：

```
取激活路径最后一个 ModelChangeEntry：
1. 先查 Models.ChatModel(provider, id)
2. 查不到 → 用 entry.Snapshot（clone）
3. 仍无 → 若 opts.Model 的 Provider/ID 匹配则用 opts.Model
4. 否则返回 ErrModelUnavailable，Session.Open 失败并给出明确原因
```

效果：

- 既有 v1 文件没有 `snapshot` 仍可读取；
- 不再静默把模型置 nil；
- 调用方通过 `Models.Register`（或 Provider 自带的静态目录）提供模型定义，Runtime 解析 Profile 的 `provider/model`；快照保证即使目录变更/缺失也能恢复历史会话。

#### 3.3.4 `Profile` 模型解析

`Runtime.New` 中 `Models.ChatModel(profile.Provider, profile.Model)`；失败返回 `runtime.ErrUnknownModel`（已存在），错误信息提示“请通过 ai.Models.Register 注册模型或由 Provider 提供模型目录”。

---

### 3.4 Agent 循环护栏与工具超时

#### 3.4.1 `RunRequest` 新增字段

```go
type RunRequest struct {
    // 既有...
    MaxTurns             int           // <=0 不限制；达到上限时终止本次 run
    MaxToolCalls         int           // <=0 不限制；跨 turn 累计工具调用总数
    MaxParallel          int           // <=0 不限制；批内并发度上限（转发 toolExecutorConfig）
    MaxRepeatedToolCalls int           // <=0 禁用；连续相同工具调用达到上限时终止
    ToolTimeout          time.Duration // <=0 不限制；单次 Tool.Execute 超时（Session 默认 60s）
}
```

新增错误类型：

```go
const RunErrorLimit RunErrorKind = "limit"
```

`session` 侧导出别名映射。

#### 3.4.2 Turn / ToolCall 预算执行

- `runState` 增加 `toolCalls int` 计数器，`runTools` 执行前累计。
- `loop()` 在每轮开始前检查：
  - `MaxTurns > 0 && s.index >= MaxTurns` → 返回 `&RunError{Kind: RunErrorLimit, Message: "max turns exceeded"}`（在 `canceled()` 检查之后、`runTurn` 之前）。
- `runTools` 在调用 batch 前检查：
  - `MaxToolCalls > 0 && s.toolCalls + len(calls) > MaxToolCalls` → 返回 `&RunError{Kind: RunErrorLimit, Message: "max tool calls exceeded"}`。
- 复用既有 `closeOpenEvents` 清理：若已记录 assistant toolCall，`closeToolResults` 会补齐错误 ToolResult 与工具事件，保证事件/转录完整，模型下次不会把失败轮送入上下文（`filterToolTurns`）。
- 预算超限属于终止错误，Session 结算为 `RunError{Kind: RunErrorLimit}`；若之前有已提交助手消息，会话历史保持一致。

#### 3.4.3 工具超时

改造 `toolExecutor.executePrepared`：

```go
type execResult struct {
    res      ToolResult
    duration time.Duration
}

// 结果通道带缓冲，goroutine 即使被放弃也不会阻塞泄漏写入
done := make(chan execResult, 1)
updates := make(chan PartialResult, 16)
finished := make(chan struct{})
go func() {
    defer close(finished)
    // ... 原 execute 逻辑，写入局部结果后 done <- execResult{...}
}()

var timer <-chan time.Time
if timeout > 0 {
    t := time.NewTimer(timeout)
    defer t.Stop()
    timer = t.C
}

loop:
for {
    select {
    case partial := <-updates:
        if err := e.emit(ToolExecutionUpdate{...}); err != nil {
            cancel()
            return ..., err
        }
    case r := <-done:
        return r.res, r.duration, nil
    case <-timer:
        cancel()
        // 不等待 ignored-ctx 的工具 goroutine；结果通道缓冲吸收后续写入
        return ToolResult{
            IsError: true,
            Content: []ai.Content{ai.TextContent{Text: fmt.Sprintf("tool %q timed out after %s", name, timeout)}},
        }, timeout, nil
    case <-finished:
        // 防御：正常完成
        select { case r := <-done: return r.res, r.duration, nil; default: ... }
    }
}
```

- 超时转成普通错误 `ToolResult`（不是 RunError），让模型可以观察失败并恢复；是否中止整条 run 由 `BeforeToolCall/AfterToolCall` 或上层决定。
- `onUpdate` 回调在超时/结束后通过 `finished`/关闭通道短路，防止泄漏与竞态。
- 若工具完全忽略 `ctx` 永不返回，其 goroutine 无法被 Go 强制回收；记录 warn 日志并在文档中声明工具实现必须尊重 `ctx`。后续可叠加进程隔离（bash 工具用进程组 kill 控制）。

#### 3.4.4 `MaxParallel` 透传

`toolBatchFunc` / `runToolBatch` 的签名改为接收配置结构（包内私有）：

```go
type batchConfig struct {
    Tools          []Tool
    Mode           ToolExecutionMode
    MaxParallel    int
    ToolTimeout    time.Duration
    BeforeToolCall func(...)
    AfterToolCall  func(...)
    Emit           func(AgentEvent) error
}
```

`RunRequest.batchRunner` 测试钩子同步调整（pkg/agent 内部测试）。

工具并发决策：本方案只透传 `ToolExecution` / `MaxParallel`，不在运行时层强加具体工具的并发安全、路径限制或沙箱策略；这类约束由具体工具及后续独立工具方案负责。

#### 3.4.5 连续重复工具调用检测

参考对比（调研结论）：

| 项目 | Turn 上限默认 | 工具超时默认 | 循环/重复检测 |
|-|-|-|-|
| OpenAI Codex | 无默认上限（`max_turns=None`；Agents SDK alpha.6） | exec 层默认 10s（`DEFAULT_EXEC_COMMAND_TIMEOUT_MS`），支持调用级 `timeout_ms` 覆盖 | Core 无重复调用检测，依赖 stop hooks/模型自身 |
| Pi（badlogic/pi-mono） | Core 无上限（由 `finishTurn`/钩子控制） | bash 工具 `timeout` 可选，无默认 | Core 无检测；社区 `pi-loop-guard` 默认 `repeatToolThreshold: 3`、可选 `maxTurns: 12` |
| DSH（DeepSeek Harness） | 由扩展/插件配置 | 工具定义 `timeoutMs` 仅声明式，需 timeout policy wrapper 强制 | `dsh-coding` 按失败签名累计（`maxSameFailure`/`maxVerifyAttempts`）；`dsh-sub-cli` 静默窗口超时检查 |

本项目的决策（按团队约定调整）：

- `MaxTurns` / `MaxToolCalls`：**默认 0（不限）**，与 Codex/Pi Core 一致，避免误杀长任务；可在 Session/Profile 显式配置。
- `MaxRepeatedToolCalls`：Session 默认 **5**，连续相同工具调用达到 5 次即终止本次 run，返回 `RunErrorLimit`（Codex/Pi Core 均无内置检测，但团队希望默认防死循环；阈值取 5 比 `pi-loop-guard` 的 3 更宽松）。
- 判定签名：`tool.Name + canonical(Arguments)`。`Arguments` 先按 `json.Number` 解码再重新序列化（map 键排序）得到规范形式；非法 JSON 使用 `bytes.TrimSpace` 后的原始字节。
- 计数状态放在 `runState` 的 `lastToolSignature` / `repeatCount`：
  - 每批工具调用按模型返回顺序展开逐条与上一条比较；
  - 签名相同则 `repeatCount++`，不同则重置为 1 并更新 `lastToolSignature`；
  - 在 `runTools` 执行批次前预检；若任一条会使计数达到 `MaxRepeatedToolCalls`，不执行该批次，返回 `&RunError{Kind: RunErrorLimit, Message: "repeated identical tool call detected"}`；
  - 由既有 `closeOpenEvents` 补齐错误工具结果与助手消息，保证事件/转录闭合。
- `MaxRepeatedToolCalls <= 0` 表示禁用（Agent 层）；Session 层 `0 → 默认 5`、负值 → 禁用；Profile 同语义。
- 本期不做按工具/按失败结果签名的细粒度检测，也不做跨 `agent.Run`（跨 Prompt/FollowUp 结算）的全局计数，留给后续扩展。

---

### 3.5 持久化可靠性

#### 3.5.1 JSONL 写入与同步

新增 `jsonl.Options` 与构造函数（保留 `Create/Open` 兼容旧调用）：

```go
type Options struct {
    Sync                 bool // 默认 true：每次 Append/SetLeaf 后 f.Sync()
    NoSync               bool // 显式关闭 Sync（等价 Sync=false；Go bool 零值无法区分未设置）
    RecoverTruncatedTail bool // 默认 false：Open 时遇到不完整末行截断恢复
}

func CreateWithOptions(ctx context.Context, path string, header store.SessionHeader, opts Options) (*Store, error)
func OpenWithOptions(ctx context.Context, path string, opts Options) (*Store, error)
```

默认值（已决议）：

- `Sync` 默认 **true**（每条 Append/SetLeaf 后 `f.Sync()`；吞吐优先场景设置 `NoSync: true`）；
- `RecoverTruncatedTail` 默认 **false**：`Open` 保持严格语义（`CorruptSessionError`），仅通过 `OpenWithOptions` 显式开启；Runtime / example 重开会话文件时传 `RecoverTruncatedTail:true`。

行为：

- `Append` / `SetLeaf` 在持锁下：
  1. 记录当前文件偏移 `offset`；
  2. `Write(data)`；
  3. 若 `Sync`：`f.Sync()`；
  4. 任一步失败：尝试 `f.Truncate(offset)` + `f.Seek(0, io.SeekEnd)` 回滚，返回错误，不更新内存索引。
- `Open` 加载：
  - `RecoverTruncatedTail=true` 且文件末字节不是 `\n` 时：回退到最后一个完整换行，截断文件，记录（提供 `Store.RecoveredTail() bool` 语义，不修改 `store.Store` 接口）。
  - 默认 `Open` 保持严格语义（`CorruptSessionError`），避免静默吞损坏。
- 性能：高频事件不落盘；每个消息/配置条目一次 Sync，普通会话可接受。

#### 3.5.2 跨平台文件锁

拆分锁实现：

- `lock_unix.go`（`//go:build unix`）：沿用 `syscall.Flock(LOCK_EX|LOCK_NB)`；
- `lock_windows.go`（`//go:build windows`）：使用 `golang.org/x/sys/windows.LockFileEx`（项目已间接依赖 `golang.org/x/sys`）；
- `lock_other.go`：返回 `ErrLocked`/unsupported 或提供空实现（按目标平台决定）。
- 保持 `acquirePath` 进程内互斥与 `f.Close` 释放文件锁。

---

### 3.6 审批与扩展交互

#### 3.6.1 `session.Host` 接口

```go
// pkg/session/extensions.go 或 options.go
type Host interface {
    Select(ctx context.Context, title string, options []string) (int, error)
    Confirm(ctx context.Context, title, message string) (bool, error)
    PromptInput(ctx context.Context, title, placeholder string) (string, error)
    Notify(level, message string)
}
```

- `Options.Host Host`；`extensionContext` 持有 `*Session`（已可访问 `s.opts.Host`）。
- Host 为 nil 时保持现状：`Select/Confirm/PromptInput` 返回 `ErrNotImplemented`，`Notify` 打 slog；避免破坏未提供 Host 的调用方。
- 扩展回调在运行协程中同步执行，宿主实现需响应 `ctx` 取消（用户 `Abort` 时审批/输入应返回 ctx 错误）。

#### 3.6.2 审批链路

- `Runtime` 用 `profile.Approval.buildApprover(cfg.PromptHandler)` 编译后放入 `session.Options.Approver`。
- `Approval == nil`（Profile 未配置 `approval`）：不安装 `Approver`，工具调用直接放行（与现有示例行为一致）。
- `Approval != nil` 且规则为 `ask`、`PromptHandler` 为空：保持 fail-closed（返回拒绝理由，不请求 Host）；显式 `deny` 恒拒绝、`allow` 恒放行。
- `example/cli_chat` 实现 `Host` 与 `ApprovalPromptHandler`（通过 readline 提示），并把 profile 的 `approval` 真正接入。
- 后续（M4）再引入会话级“记住允许”缓存与持久化规则。

---

### 3.7 队列输入与事件语义

#### 3.7.1 队列输入走扩展 `OnInput`

现状：`Steer/FollowUp` 直接 `inputMessage(in)` 入队；扩展 `OnInput` 仅对 `Prompt` 生效。

方案：

- 队列元素由 `agent.AgentMessage` 改为保存原始 `Input`（`[]Input` 或 `queuedInput` 结构），避免在 `enqueue` 持锁期间调用会重入 Session 锁的 `ext.Input`。
- `Session.poll`（由 Agent 回调调用）在锁内取出队首 `Input`，解锁后执行 `s.ext.Input(ctx, s.extCtx, ...)`，再调用 `inputMessage` 转成 `AgentMessage` 返回给 Agent。
- 这样：
  - 扩展回调不在持锁状态执行，避免与 `State()/SendSteer` 死锁；
  - 队列消息与首条输入语义一致（OnInput → 校验 → 建消息）；
  - `validInput` 在 `enqueue` 与 `OnInput` 后各校验一次（与 `prepareInput` 对齐）。

#### 3.7.2 统一 `AgentStart` / `AgentEnd` 语义

现状：

- 一次 `Prompt` 的 `settle` 可能执行多次 `runOnce`（如排空 followUp 后继续）。
- 每次 `agent.Run` 都发 `AgentStart`，Session 原样转发；Session 没有 `AgentEnd` 事件（只有 `AgentSettled`）；扩展 `OnAgentStart` 只在 `prepareInput` 调一次。

已决议：

- **Session 事件**：`AgentStart` 每个 `settle` 周期只发一次（首个 `agent.AgentStart`），后续内部 `runOnce` 的 `AgentStart` 不重复转发；`AgentSettled` 仍一次。保持 `AgentStart ... AgentSettled` 成对。
- **扩展 `OnAgentStart`**：保持每次 `Prompt` 一次（`prepareInput`），与事件对齐。
- 同步更新 `pkg/session` 与集成测试断言；订阅者按“一次 Prompt → 一次 AgentStart → 一次 AgentSettled”建模。

---

### 3.8 范围外：内置工具集与自动化 CLI（等待单独设计）

本方案**不实现** Claude Code 式内置工具集（`read_file`/`write_file`/`edit_file`/`bash`/`glob`/`grep` 等）以及自动化 CLI 入口（如 `-p` / JSON 事件输出），也不引入 `pkg/runtime/tools/workspace`。相关工具接口、路径安全、审批交互细节和 CLI 协议将在单独的技术方案中定义。

本方案仅保证 Runtime 层为这些能力预留正确的扩展点：

- `ToolRegistry` / `AgentProfile.Tools` / 审批策略已支持按工具名注册与筛选；
- `session.Options.ToolExecution` / Agent 限额与超时会透传，供后续工具方案直接使用；
- `session.Host` 提供审批与交互桥接，供后续 CLI 实现使用。

`example/cli_chat` 在本方案中仅迁移到 `runtime` 门面并沿用现有的只读工具，用于验证门面装配，不新增工具与非交互模式。

---

## 4. 兼容性与数据格式

| 项 | 兼容性 |
|-|-|
| JSONL v1 | `ModelChangeEntry.snapshot` 可选字段，旧文件可读；新文件旧代码忽略未知字段 |
| `Session.Options` | 仅新增字段，零值保持原行为（限额 0=不限，Host nil=未实现，StreamDefaults 零值=现状） |
| `AgentProfile.Approval` | 改为 `*ApprovalPolicy`（已决议）；未配置 nil 放行，显式配置走 normalizedDefault/ask；需同步 `ParseAgentProfile`、示例配置与测试 |
| `AgentStart` 事件 | 已决议改为每 settle 一次，同步更新现有订阅者/测试断言 |
| `ai.StreamDefaults.Env` | 新增字段，`buildRequest` 透传；不影响未使用方 |
| JSONL 默认 Sync | 已决议 `Sync=true`、`RecoverTruncatedTail=false`；Runtime/example 重开会话文件使用 `OpenWithOptions{RecoverTruncatedTail:true}` |
| `RunErrorKind` | 新增 `limit`，既有 Kind 不变 |

---

## 5. 测试方案

### 5.1 单元测试

- `pkg/runtime`：`New` 校验矩阵（缺失模型/未知工具/未知技能/重复 Profile/审批非法/模型未注册）；`OpenSession` profile 解析（header vs 入参、冲突）；`CreateSession` header 字段与失败清理；overrides 生效。
- `pkg/session`：StreamDefaults 透传（APIKey/GetAPIKey/Env、温度、采样参数、SessionID 覆盖优先级）；压缩摘要器使用凭证；模型快照恢复（catalog 命中/快照回退/匹配 opts/失败报错）；队列 OnInput 生效；AgentStart 每次 settle 一次。
- `pkg/agent`：MaxTurns / MaxToolCalls / MaxRepeatedToolCalls 触发与事件闭合（含连续 5 次相同调用、参数键序不同仍识别为同签名、不同调用打断计数）；工具超时（含忽略 ctx 的工具不阻塞主流程、无竞态）；MaxParallel 透传；`RunErrorLimit` 分类。
- `pkg/session`：默认值归一化（`ToolTimeout=60s`、`MaxRepeatedToolCalls=5`、`MaxTurns/MaxToolCalls=0`；负值禁用）。
- `pkg/session/store/jsonl`：写入失败回滚（注入 failing writer/临时目录权限）；尾部半行恢复；Sync 开关；跨平台锁编译（至少 unix；windows 使用 `GOOS=windows go build` 验证）。
- `pkg/ai`：`Models.Register` last-write-wins 覆盖顺序（提供方目录 < Register < Refresh）、并发安全、与 Refresh 合并。
- `pkg/runtime`：Profile 未配置 `approval` 时无 Approver（工具放行）；显式 `approval: {}` 归一化为 `ask` 且无 PromptHandler 时 fail-closed；凭证优先级 `GetAPIKey > StreamDefaults.APIKey > ProviderEnv > SDK env`。

### 5.2 确定性 E2E harness（默认测试运行）

目录：`test/e2e_*_test.go`（无 build tag，不访问网络）。

- `scriptedProvider`：实现 `ai.Provider`，按剧本轮次发送 `AssistantMessageEvent`（文本/思考/toolCall 增量/错误），并记录每次 `ai.RequestContext` 供断言。
- fixture：`t.TempDir()` + 测试内定义的轻量 fake 工具（不依赖后续独立设计的 workspace 工具包）。
- 场景：
  1. 单 Prompt 多轮工具调用（fake 工具读→改→再调用→总结）；
  2. 跨 Prompt 多轮记忆 + 关闭重开恢复（包括 SetModel 后恢复）；
  3. 压缩阈值触发 + 重开恢复；
  4. 审批 deny/ask + Host Confirm 拒绝/放行（使用测试 fake 工具）；
  5. Steer/FollowUp 队列触发 OnInput 与检查点交付；
  6. Abort/超时/流错误/工具 panic，断言事件成对与转录完整；
  7. 限额（MaxTurns/MaxToolCalls）与连续 5 次重复工具调用触发 `RunErrorLimit`；
  8. JSONL 尾部半行恢复。
- 复用并扩展 `assertEventPairs` 事件不变量检查。

### 5.3 真实 API 集成测试

- 将 `test/runtime_integration_test.go` 改为使用 `runtime.New` + `CreateSession/OpenSession`。
- 断言结果而非文风：文件最终内容、工具调用 trace、恢复后的上下文、审批阻断。
- 使用 `requireAnyEnv` 跳过无 key Provider；`-tags=integration` 运行。
- 新增一次真实模型下的 profile 端到端（含 `approval`/`compaction` 配置）。

### 5.4 手工验证

```bash
make check
make lint
go test -race ./...
go test -race ./test -run TestE2E -v
go test -tags=integration ./test -run 'TestRuntime|TestSession|TestAgent' -v
go run -C example/cli_chat .
```

---

## 6. 实施里程碑与验收标准

### M1：Runtime 门面与配置闭环

任务：

1. `ai.Models.Register`（last-write-wins）+ 模型快照字段与恢复逻辑（`pkg/ai`、`pkg/ai/providers`、`pkg/session/store`、`pkg/session`）。
2. `session.Options` 扩展与 `runOnce`/摘要器透传（`pkg/session`、`pkg/agent` Env）。
3. `runtime.New/OpenSession/CreateSession/Profile/Profiles/Skill/Tool` 实现，Profile 扩展字段与校验。
4. `test/e2e` 假模型 harness 初版 + 场景 1/2。

验收：

- `example/cli_chat` 删除手写装配，改用 runtime 门面后行为不回退。
- 调用方通过 `Models.Register` 注册模型（或 Provider 自身提供 `ChatModels()`），Profile 可直接按 `provider/model` 创建会话；历史会话恢复优先于 Register/目录。
- `SetModel` → 关闭 → 重开 → 下一轮对话成功（目录缺失时依靠快照恢复）。
- `go test -race ./...` 全绿，新增单测/E2E 覆盖上述行为。

### M2：可靠性与护栏

任务：

1. `agent` 限额、工具超时、MaxParallel 透传。
2. `session.Options`/Profile 暴露 ToolExecution/QueueMode/限额。
3. JSONL Sync/回滚/尾部恢复/跨平台锁。
4. 队列 OnInput 与 AgentStart 语义统一。
5. E2E 场景 3~8。

验收：

- 无限循环模型脚本在 `MaxTurns` 后以 `RunErrorLimit` 结束，事件成对、无悬挂 goroutine（`-race`）。
- 连续 5 次相同工具调用（含参数键序不同）以 `RunErrorLimit` 终止，不会执行第 5 次；不同调用可正确重置计数。
- Session 默认工具超时 60s，超时不阻塞主循环，模型可收到超时错误结果并继续。
- 写入失败后可重试且文件无半行；尾部半行恢复到上一条完整记录。
- `GOOS=windows go build ./...` 通过。

### M3：审批交互与示例迁移

任务：

1. `session.Host` 接口 + `extensionContext` 实现。
2. `runtime` 编译 ApprovalPolicy 并注入 `session.Options.Approver`。
3. `cli_chat` 实现 Host/审批并迁移 runtime（仅沿用现有只读工具，不新增工具、不增加非交互模式）。

验收：

- 示例 CLI 多轮对话行为不回退，Profile 的 `approval` 规则对现有工具生效（allow/ask/deny 可按策略拦截或放行）。
- `Host` 交互在 Abort 时能及时返回 ctx 错误。
- 所有新增包满足 `test/arch_test.go` 依赖红线。

### M4（后续规划，不在本期实现）

- 工具生态（内置 coding 工具集、MCP Client、自动化 CLI 入口）：按单独技术方案实施。
- 项目上下文自动加载（AGENTS.md/CLAUDE.md 等）。
- 子 Agent / 任务编排 / todo 列表。
- 会话级权限记忆与持久化规则。
- 模型目录远程自动发现与更新（`ModelRefresher`）。
- 观测性：调用级 tracing、成本/用量聚合、诊断 API。

---

## 7. 决策记录（已全部决议）

1. **Profile 审批字段类型**：`AgentProfile.Approval` 改为 `*ApprovalPolicy`。`nil` = 未配置（不安装 Approver）；显式配置（含 `approval: {}`）按 `default/rules` 归一化，空默认 → `ask`（fail-closed）。
2. **AgentStart 事件语义**：每个 settle 周期只发一次 `AgentStart`（首个内部 `agent.AgentStart`），`AgentSettled` 仍一次，保持成对；扩展 `OnAgentStart` 每次 Prompt 一次；同步更新现有测试。
3. **模型目录策略（v4 调整）**：不内置 Provider `models.json` 默认目录；由 `Models.Register` 静态注册与 `ModelChangeEntry` 模型快照组成两级兜底。解析顺序：快照（恢复会话时）→ Provider 静态目录 → Register → Refresh（同级同 ID 后者覆盖）。外部目录文件加载不在当前范围。
4. **JSONL 持久化默认值**：`Sync` 默认 `true`；`RecoverTruncatedTail` 默认 `false`（`Create`/`Open` 严格模式），仅 `OpenWithOptions{RecoverTruncatedTail:true}` 显式开启；Runtime/example 重开会话文件时使用恢复模式。
5. **工具超时默认值（已决议）**：Session 层统一默认 60s（`0→60s`，负值禁用）；Agent 层 `ToolTimeout=0` 表示不限；Profile 可覆盖。无 bash 工具，统一使用全局工具超时。
6. **限额与重复调用（已决议）**：`MaxTurns` / `MaxToolCalls` 默认 0（不限，对齐 Codex/Pi Core）；新增 `MaxRepeatedToolCalls` 默认 5，连续 5 次相同工具调用即终止（`0→5`，负值禁用；参考 `pi-loop-guard` 的 3 与 DSH 同签名计数）。
7. **`Approval` 未配置时的语义**：`Approval == nil` 放行所有工具（不安装 Approver，保持现有示例行为）；只有显式配置时才启用 fail-closed 的 `ask` 默认。
8. **工具并发模型**：本方案仅透传 `ToolExecution` / `MaxParallel`，具体工具的并发安全与路径/沙箱约束留给后续工具独立方案定义。
9. **API Key 传递方式**：优先级 `GetAPIKey(ctx, provider)` > `StreamDefaults.APIKey`（仅同 Provider/BaseURL）> `ProviderEnv`/`StreamOptions.Env` > Provider SDK 环境回退；M1 不新增独立 `CredentialProvider` 接口，由 `Runtime.Config.GetAPIKey` 转发。
10. **模型注册覆盖语义**：同 Provider/ModelID 重复 `Register` 采用 last-write-wins 覆盖（与 `Refresh` 行为一致）；校验非 nil、Provider 与 ID 非空。

---

## 8. 关键改动文件清单（参考）

```text
pkg/ai/models.go                     Register / ChatModels 合并
pkg/agent/agent.go                   RunRequest 限额字段
pkg/agent/loop.go                    turn/tool 预算检查
pkg/agent/tool_pipeline.go           工具超时重构
pkg/agent/tool_batch.go              batchConfig 透传 MaxParallel/ToolTimeout
pkg/agent/streamfn.go                StreamDefaults.Env
pkg/agent/request.go                 Env 透传
pkg/agent/errors.go / types.go       RunErrorLimit
pkg/session/options.go               Options 扩展与校验
pkg/session/run.go                   StreamDefaults/GetAPIKey/Limits 透传
pkg/session/session.go               队列 Input / poll 回调
pkg/session/settle.go                摘要器凭证 / 队列输入
pkg/session/compact.go               摘要 StreamFunc 注入
pkg/session/history.go               模型快照写入与恢复
pkg/session/extension_context.go     Host 交互实现
pkg/session/store/store.go           ModelChangeEntry.Snapshot
pkg/session/store/jsonl/jsonl.go     Options / Sync / 回滚 / 尾部恢复
pkg/session/store/jsonl/lock_*.go    跨平台文件锁
pkg/runtime/runtime.go               Runtime 门面实现
pkg/runtime/profile.go               Profile 字段与审批编译
pkg/runtime/profile_loader.go        YAML 扩展字段校验
example/cli_chat/*.go                runtime 迁移 / Host / 审批接线（不新增工具与 -p 模式）
test/e2e_*_test.go                   确定性 E2E harness
test/runtime_integration_test.go     改用 runtime API
```
