# MAgent Agent 中台服务设计方案

本文档为 MAgent 从“嵌入式 Go SDK”演进为“多业务线隔离 Agent 中台服务”的架构设计与开发基准。

---

## 1. 定位与核心边界

- **SDK 边界不变**：`pkg/*` 继续保持纯可嵌入 Go SDK 定位，严格遵守 `pkg/runtime → pkg/session → pkg/agent → pkg/ai → pkg/schema` 单向依赖边界。
- **服务层位置**：中台服务端代码放在本仓库 `cmd/server` 与 `internal/*` 下，不引入 `pkg/*` 对服务端框架或中间件的反向依赖。
- **业务接入模式**：业务方无需在 MAgent 仓库编写 Go 代码，只需部署自己的 MCP Server（业务工具），并在中台配置好 Agent 与 Skill，即可通过 HTTP/SSE 接入。
- **Phase 1 部署定位**：按**单实例**部署落地，活跃 `Session`、SSE 订阅通道及挂起的工具审批队列均在单进程内存中闭环，暂不引入 Redis 跨实例通信。

---

## 2. 整体架构与目录结构

### 2.1 系统边界与核心链路（概念视图）

![架构总览：Agent 中台与外部系统、核心引擎的关系](assets/arch-overview.png)

![核心链路：请求准入、对话审批与配置平滑切换](assets/arch-key-flows.png)

### 2.2 代码目录与模块边界映射

![中台内部与 SDK 边界契约](assets/server-sdk-contract.png)

```text
MAgent/
├── cmd/
│   └── server/
│       └── main.go                 # 服务入口：配置加载、DB/Nacos/Router 装配、CLI 子命令与优雅停机
├── internal/
│   ├── config/                     # 平台基础配置（MySQL、LLM Provider、Nacos 连接、平台硬上限）
│   ├── registry/                   # ConfigSource(MySQL/Nacos)、SkillSource 抽象、app_id -> *runtime.Runtime 隔离池
│   ├── service/                    # 会话编排、活跃 Session 池、PromptHandler 审批桥接、并发限流与超时控制
│   ├── auth/                       # AppToken 与 AdminToken 鉴权，提取 app_id / user_id / trace_id 注入 context
│   ├── storage/                    # 平台表访问（apps / app_configs / sessions / usage_logs）
│   └── httpapi/                    # REST + SSE 路由（事件流与审批双通道合并）、DTO 转换与错误码映射
└── configs/                        # 本地调试与示例配置（server.example.yaml 等）
```

---

## 3. 核心交互流程

![对话、高风险审批与断线续接闭环](assets/server-runtime-flow.png)

### 3.1 业务入驻与配置生效（一次性初始化 + 热更新）

![配置校验、Tool / Skill 注册与热切换流程](assets/server-config-registry-flow.png)

1. **开通业务**：管理员调用 `POST /admin/v1/apps`（或运维 CLI）开通 `app_id`，生成并一次性返回 `app_token`。
2. **登记并激活配置**（二选一，均当场校验）：
   - **上传模式（`inline`）**：调用 `POST /v1/configs` 上传 `runtime.yaml` 正文，存中台 MySQL；可通过 `POST /v1/configs/{id}/activate` 切换版本或一键回滚到历史配置内容。
   - **Nacos 绑定模式（`nacos`）**：调用 `POST /v1/configs` 传入 `{ "nacos_namespace", "nacos_group", "nacos_data_id" }`（受白名单校验），中台对 Nacos **永远只读不写**；Nacos 侧同坐标下的内容回滚在 Nacos 控制台完成并自动热推，中台 `activate` 仅用于切换绑定的 Nacos 坐标。
   - 业务可保留多份历史配置/版本，但同一时刻仅 `platform_apps.active_config_id` 指向的 **1 份配置生效**，不做多份 YAML 合并。
3. **Nacos 热更新与并发串行**：绑定模式下 Nacos 推送变更时，后台试构建新 `Runtime`；成功则原子切换并排空关闭旧 `Runtime`，失败则保留旧版本继续服务并记入 `GET /v1/runtime/status` 供业务自查。同 `app_id` 的配置激活、Nacos 热推与 `/reload` 均在 `internal/registry` 的 per-app 串行锁内顺序完成（构建新 `Runtime` → 更新 `active_config_id` → 原子替换内存指针），防止 DB 与运行态版本倒挂；旧 `Runtime` 的空闲驱逐、在途排空与 `Close()` 在锁外异步执行。

### 3.2 流式对话、断线续接与运行期干预
1. **发起对话**：
   - **多轮场景**：先 `POST /v1/sessions`（传 `agent_id`）建会话，再 `POST /v1/sessions/{id}/runs` 调用 `Session.Prompt` 发起 SSE 流式对话。运行中再次调用 `/runs` 透传 `ErrBusy` 返回 `409 Conflict`；运行中插话或排队统一显式调用 `/steer` 或 `/followup`，复用原 SSE 流输出。
   - **单轮场景**：直接调用 `POST /v1/runs`，支持 `ephemeral: true`（使用内存 `Store`，不写会话表，仅记用量日志）。`ephemeral` 会话在内存活跃池中记录 `(session_id, app_id, user_id, ephemeral)` 元信息，Run 结算前支持 `/events`、`/approvals` 与 `/abort` 鉴权路由，结算后释放；`/messages` 与 `GET /v1/sessions` 仅查持久化表。
2. **断线续接与上下文解耦**：发起 Run 时从服务生命周期派生独立 `runCtx`（携带 `app_id`、`user_id`、`trace_id`、`session_id`、`approvalNotifyCh`），与 HTTP `r.Context()` 彻底解耦。HTTP 层仅监听 `r.Context().Done()` 退出当前 SSE 推流循环，SSE 断线**不中止**后台 Run（仅 `/abort` 或服务优雅停机时取消 `runCtx`）。活跃 Run 在内存中维护带递增 `id:` 的事件缓冲窗口；前端重连后可通过 `GET /v1/sessions/{id}` 检查 `is_streaming`，先拉 `GET /messages` 恢复已落盘历史，再携带 `Last-Event-ID`（或 `?after_event_id=`）订阅 `GET /v1/sessions/{id}/events` 补发断线增量并接续实时流。

### 3.3 高风险工具异步审批（复用 `PromptHandler` + SSE 双通道合并）
由于 `pkg/session` 的 `Event` 接口含包内私有方法 `isEvent()`，外部包无法构造自定义 `session.Event`。中台复用 `pkg/runtime` 基于 `approval.rules` 编译出的规则匹配能力，在初始化 `Runtime` 时注册统一的 `Config.PromptHandler`：
- 发起 Run 时通过请求 `ctx` 传递当前 `session_id` 与专属 `approvalNotifyCh`；SSE 推流层通过 `select` 合并 `Session.Subscribe` 与 `approvalNotifyCh`。
- 仅当命中 Profile `ask` 规则时，`PromptHandler` 挂起工具协程并发送通知 → SSE 下发 `approval_required` → 前端确认后回调 `POST /v1/sessions/{id}/approvals/{tool_call_id}` 放行或拒绝；超时未确认按 fail-closed 自动拒绝。

### 3.4 动态工具刷新
业务 MCP Server 推送 `tools/list_changed` → `Runtime` 底层重新解析受影响的 Profile 并锁外调用 `Session.ScheduleTools` → 空闲会话立即生效，运行中会话自动延迟至下一轮 `Turn` 无感切换。

---

## 4. 多业务隔离与配置模型

### 4.1 四层隔离机制

![双层鉴权、归属校验与身份透传隔离](assets/server-auth-isolation-flow.png)

| 维度 | 隔离方案 |
|-|-|
| **配置隔离** | `inline` 模式配置正文存中台；`nacos` 模式只读监听指定坐标，强制校验 `nacos_group` 必须在 `platform_apps.allowed_nacos_groups` 白名单内（默认仅含 `app_id`），防止跨业务越权读取。 |
| **能力与工具隔离** | 每个 `app_id` 拥有独立 `runtime.Runtime`（平台公共 Go 工具通过 `cfg.Tools` 传入，业务专属 MCP 通过 `cfg.MCPServers` 传入，底层由 `runtime.ToolRegistry` 统一收口查找、通配与冲突校验）；系统保留工具 `load_skill` 与 `read_offload` 自动注入且禁止外部同名覆盖。 |
| **身份透传隔离** | `auth` 中间件解析 `app_id`、`user_id`、`trace_id` 写入 `context.Context`，通过 MCP `HeaderProvider` 按请求动态透传至业务 MCP Server。**严禁透传中台自身的 `Authorization` 头**，只允许透传 `X-User-Id`、`X-Trace-Id` 等用户上下文头。 |
| **会话数据隔离** | 转录持久化复用 `pkg/session/store/mysql`；平台侧通过 `platform_sessions` 强制绑定 `(app_id, user_id, session_id)` 归属权，防止跨业务越权读取。 |

### 4.2 配置格式示例（`runtime.yaml`）与校验护栏

```yaml
mcpServers:
  order_api:                                        # 业务 MCP 服务别名，引用其工具时作为前缀
    transport: http                                 # 远程中台仅允许 http / sse，静态预检禁止 stdio
    url: http://order-mcp.internal:8080/mcp         # 业务方自建 MCP 服务地址
    optional: false                                 # 仅作为运行态健康标识（传给 SDK 时统一设为 Optional: true 以允许后台重连，不阻断激活）
    forwardHeaders: ["X-User-Id", "X-Trace-Id"]     # 中台解析后转为 HeaderProvider，严禁透传中台 Authorization

profiles:
  after-sales:                                      # 对外暴露的 agent_id（创建会话/发起对话时传入）
    model: deepseek-chat                            # 调用模型，须在 platform_apps.allowed_models 白名单内
    systemPrompt: |                                 # 内联系统提示词（对齐 AgentProfile，远程模式禁用 systemPromptFile）
      你是售后客服助手...
    tools:
      - "order_api__*"                              # 通配引入 order_api 下全部工具（命名规范：<别名>__<工具名>）
    skills:
      - "refund-policy"                             # 挂载技能包，存在技能时自动注入 load_skill 工具
    maxTurns: 12                                    # 单次对话最大推理轮数（受平台全局上限 Clamp）
    approval:
      default: allow                                # 默认动作：allow / ask / deny
      rules:
        "order_api__refund": ask                    # 高风险工具规则：命中 ask 时挂起并通过 SSE 推送前端确认
```

- **预检规则与连通性解耦**：中台定义外层 YAML 结构并在边界解析后映射为 `mcp.ServerConfig` 与 `HeaderProvider`。静态校验（YAML 语法、`allowed_models` 白名单、保留工具名冲突、禁用 `systemPromptFile`、禁止 `transport: stdio`、`nacos_group` 白名单）作为阻断性校验；传给 SDK `mcp.NewManager` 时统一按 `Optional: true` 托管以支持后台重连，连通性状态通过 `Runtime` 只读状态查询暴露在 `GET /v1/runtime/status`，不阻断配置保存、激活或热更新。
- **平台硬上限**：`maxTurns`、`maxToolCalls` 由中台全局最大值收敛（Clamp）；`daily_token_limit` 在发起 `/runs` 入口做前置检查（允许当笔进行中的 Run 轻微超额），结算后写入 `platform_usage_logs`。
- **按 Run 排空与空闲会话淘汰**：切换新 `Runtime` 后，立即驱逐旧 `Runtime` 名下已空闲的内存 `Session` 缓存（不影响 MySQL 历史记录），待活跃中的 Run 全部结算后再关闭并释放旧 `Runtime`；用户下轮发消息时，自动通过新 `Runtime.OpenSessionByID` 从 MySQL 透明恢复会话并生效新配置。
- **停用与密钥轮换边界**：业务线置为 `disabled` 或执行 `rotate-token` 后，入口鉴权中间件立即拦截所有新 HTTP/SSE 请求（分别返回 `403` / `401`），已在后台执行的在途 `Run` 允许自然结算落盘。
- **密钥隔离**：不在 YAML 明文存放静态密钥，通过环境变量/KMS 占位符注入或按请求透传业务凭证。

### 4.3 Skill 接入与扩展设计

直接复用 `pkg/runtime.SkillRegistry` 作为唯一接缝（不将 Skill 正文塞进 MySQL）：
- **`CompositeSkillRegistry`**：实现 `runtime.SkillRegistry`，按层组合 **平台公共 Skill** 与 **业务私有 Skill**（按 `app_id` 隔离），预检严格拦截重名冲突。
- **可插拔 Skill Adapter**：兼容期通过 `NewSkillRegistryFromFS` 挂载目录或从 Nacos 只读拉取；升级 Nacos 3.2+ 后切换为 **`Nacos3xSkillAdapter`**，对接 Skill Registry OpenAPI 将完整 Skill 包（含 `SKILL.md` 及 `references/`、`scripts/`）同步至隔离缓存目录后交由 `NewSkillRegistryFromFS` 包装，上层无感替换。

---

## 5. 数据库增量表设计

复用 `pkg/session/store/mysql` 管理底层 `sessions` 与 `entries` 表，中台新增 4 张业务支撑表：

### 5.1 `platform_apps`（业务档案）

| 字段 | 类型 | 说明 |
|-|-|-|
| `app_id` | `VARCHAR(64)` PK | 业务唯一标识 |
| `name` | `VARCHAR(128)` | 业务名称 |
| `token_hash` | `VARCHAR(128)` | `app_token` 的 SHA-256 哈希（明文仅创建/轮换时返回一次） |
| `allowed_models` | `JSON` | 允许调用的模型白名单 |
| `allowed_nacos_groups` | `JSON` | 允许绑定的 Nacos Group 白名单（默认仅含 `app_id`） |
| `active_config_id` | `BIGINT` NULL | 当前唯一生效的配置 ID（关联 `platform_app_configs.id`） |
| `max_qps` | `INT` | 业务级并发/速率上限 |
| `daily_token_limit` | `BIGINT` | 日 Token 配额上限 |
| `status` | `VARCHAR(32)` | `active` / `disabled` |
| `created_at` | `DATETIME(3)` | 创建时间 |
| `updated_at` | `DATETIME(3)` | 更新时间 |

### 5.2 `platform_app_configs`（业务配置多版本存储）

| 字段 | 类型 | 说明 |
|-|-|-|
| `id` | `BIGINT` PK AUTO_INCREMENT | 配置版本 ID |
| `app_id` | `VARCHAR(64)` | 归属业务线 |
| `name` | `VARCHAR(128)` | 配置名称或版本标签（如 `v1`、`nacos-prod`） |
| `config_mode` | `VARCHAR(16)` | `inline`（存 YAML 正文）或 `nacos`（存 Nacos 元数据坐标） |
| `config_yaml` | `LONGTEXT` NULL | `inline` 模式下的 YAML 内容 |
| `nacos_namespace` | `VARCHAR(128)` NULL | `nacos` 模式下的 Namespace |
| `nacos_group` | `VARCHAR(128)` NULL | `nacos` 模式下的 Group |
| `nacos_data_id` | `VARCHAR(128)` NULL | `nacos` 模式下的 DataID |
| `created_at` | `DATETIME(3)` | 创建时间 |

- 索引：`idx_app_created (app_id, created_at DESC)`（激活态统一以 `platform_apps.active_config_id` 为唯一事实来源）。

### 5.3 `platform_sessions`（归属校验与会话列表）

| 字段 | 类型 | 说明 |
|-|-|-|
| `session_id` | `VARCHAR(128)` PK | 与 `pkg/session/store` 一致的会话 ID |
| `app_id` | `VARCHAR(64)` | 归属业务线标识 |
| `user_id` | `VARCHAR(128)` | 业务侧用户标识 |
| `agent_id` | `VARCHAR(64)` | 创建时使用的 Profile / Agent 标识 |
| `title` | `VARCHAR(255)` | 会话标题 |
| `status` | `VARCHAR(32)` | `active` / `archived` |
| `created_at` | `DATETIME(3)` | 创建时间 |
| `updated_at` | `DATETIME(3)` | 最近活跃时间 |

- 索引：`idx_app_user_updated (app_id, user_id, updated_at DESC)`
- **跨表写入顺序**：非 `ephemeral` 会话先调用 `store.Factory.Create` 落底层 `sessions` 表并由 `Runtime.OpenSession` 装配内存会话（恢复会话走 `Runtime.OpenSessionByID`），成功后再插入 `platform_sessions`；`ephemeral: true` 使用内存 `store.Store` 传给 `Runtime.OpenSession`；所有业务查询以 `platform_sessions` 为唯一归属入口。

### 5.4 `platform_usage_logs`（计量对账与排障）

| 字段 | 类型 | 说明 |
|-|-|-|
| `id` | `BIGINT` PK AUTO_INCREMENT | 主键 |
| `app_id` | `VARCHAR(64)` | 业务线标识 |
| `user_id` | `VARCHAR(128)` | 用户标识 |
| `session_id` | `VARCHAR(128)` | 会话 ID |
| `agent_id` | `VARCHAR(64)` | Agent 标识 |
| `model` | `VARCHAR(128)` | 实际调用模型 |
| `input_tokens` | `INT` | 输入 Token |
| `output_tokens` | `INT` | 输出 Token |
| `cache_tokens` | `INT` | 缓存命中 Token |
| `duration_ms` | `BIGINT` | 本次 Run 总耗时（毫秒） |
| `status` | `VARCHAR(32)` | `settled` / `aborted` / `error` |
| `trace_id` | `VARCHAR(128)` | 链路追踪 ID |
| `created_at` | `DATETIME(3)` | 记录时间 |

- 索引：`idx_app_created (app_id, created_at)`、`idx_session (session_id)`

---

## 6. 开放 API 规范（REST + SSE）

完整请求/响应示例、错误码与 SSE 载荷定义见 [server-api.md](server-api.md)。

- 业务接口统一请求头：`Authorization: Bearer <app_token>`，`X-User-Id: <user_id>`（由业务后端 BFF 透传，严禁在浏览器暴露 `app_token`），可选 `X-Trace-Id`。
- 管理接口统一请求头：`X-Admin-Token: <admin_secret>`（仅限内网/运维）。

### 6.1 业务入驻与管理（内部 Admin + 运维 CLI）

| 方法与路径 | 说明 |
|-|-|
| `POST /admin/v1/apps` | 开通业务线，返回一次性的明文 `app_token` |
| `GET /admin/v1/apps` | 查询已入驻业务列表及配额状态 |
| `PATCH /admin/v1/apps/{app_id}` | 修改模型白名单、Nacos Group 白名单、限额或启停状态 |
| `POST /admin/v1/apps/{app_id}/rotate-token` | 轮换生成新 `app_token` |

### 6.2 业务配置与状态自查

| 方法与路径 | 说明 |
|-|-|
| `GET /v1/configs` | 查看当前业务保存的所有配置版本及当前激活项 |
| `POST /v1/configs` | 创建新配置记录（`inline` YAML 或 `nacos` 坐标），可选 `activate: true` 校验后直接激活 |
| `POST /v1/configs/{id}/activate` | 校验指定配置并切换为当前激活版本（支持版本切换与一键回滚） |
| `POST /v1/configs/validate` | 仅做干跑预检（传配置 ID 或 YAML 原文），返回报错或最终装配工具列表 |
| `GET /v1/runtime/status` | 查询当前生效配置 ID、各 MCP 连接状态及最近一次 Nacos 推送加载报错 |

### 6.3 能力、会话与对话执行

| 方法与路径 | 说明 |
|-|-|
| `GET /v1/agents` | 列出当前 `app_id` 已加载的 Agent Profile 列表 |
| `POST /v1/sessions` | 入参 `{ "agent_id": "...", "title": "..." }`；校验归属并创建会话，返回 `session_id` |
| `GET /v1/sessions` | 按 `user_id` 分页查询历史会话列表 |
| `GET /v1/sessions/{id}` | 查询运行态快照（映射 `session.State`） |
| `GET /v1/sessions/{id}/messages` | 获取主分支历史消息，用于前端首屏恢复 |
| `DELETE /v1/sessions/{id}` | 归档会话并释放内存活跃实例 |
| `POST /v1/runs` | 单轮一步直达执行（支持 `ephemeral: true` 不写会话表；持久化模式通过 `X-Session-Id` 返回） |
| `POST /v1/sessions/{id}/runs` | 发起对话，响应 `text/event-stream`；若会话正在运行返回 `409 Conflict` |
| `GET /v1/sessions/{id}/events` | 只读订阅当前正在进行的 SSE 流，供断线重连后接续输出 |
| `POST /v1/sessions/{id}/steer` | 运行中插话纠偏（`Session.Steer`），返回 `200 { "disposition": "queued" }` |
| `POST /v1/sessions/{id}/followup` | 运行中追加排队（`Session.FollowUp`），返回 `200 { "disposition": "queued" }` |
| `POST /v1/sessions/{id}/abort` | 中止当前运行（`Session.Abort`） |
| `POST /v1/sessions/{id}/approvals/{tool_call_id}` | 提交 `{ "allow": true/false, "reason": "..." }`，唤醒挂起的高风险工具 |

### 6.4 内部运维探针

| 方法与路径 | 说明 |
|-|-|
| `POST /internal/v1/apps/{app_id}/reload` | 手动触发指定业务线配置重载并返回预检结果 |
| `GET /healthz` / `GET /readyz` | 存活与就绪探针（检查 MySQL 连通性与核心依赖状态） |

### 6.5 SSE 事件协议

- `message_delta`：对应 `MessageUpdate`，增量推送 assistant 文本与 thinking 内容。
- `message_end`：对应 `MessageEnd`，表示单条消息已完整落盘。
- `tool_start` / `tool_end`：对应 `ToolExecutionStart` / `ToolExecutionEnd`。
- `approval_required`：来自会话专属 `approvalNotifyCh`，携带 `tool_call_id`、`tool_name`、`arguments` 与超时时间。
- `run_settled`：对应 `AgentSettled`，携带完成状态或结构化错误，标志本次 SSE 流结束。

---

## 7. 分期演进路线

- **Phase 1（单实例 MVP 闭环）**：搭建 `cmd/server` 与 `internal/*` 骨架；跑通 `platform_apps`、`platform_app_configs`（`inline` + `nacos` 双适配器与版本切换）、`mysql.Store` + 扩展表、`POST /v1/runs`（含 `ephemeral`）与多轮会话/干预/续接/双通道审批闭环。
- **Phase 2（Nacos 3.2+ 全面打通与治理增强）**：对接 Nacos 3.2+ Skill Registry 与 MCP Registry；按需增强业务级预算统计、MCP 熔断与用量监控大盘。
- **Phase 3（按需横向扩展）**：若单实例承载达到瓶颈，再引入 Redis Pub/Sub 转发跨实例控制指令与审批唤醒信号。
