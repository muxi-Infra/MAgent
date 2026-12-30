# MAgent Agent 中台服务架构设计

- **文档状态**：已评审定稿（Phase 1 基线）
- **适用范围**：`cmd/server` 与 `internal/*`（不改变 `pkg/*` 纯 SDK 边界）
- **配套文档**：HTTP/SSE 接口契约见 [server-api.md](server-api.md)；SDK 接缝与研发任务清单见 [server-todo.md](server-todo.md)；SDK 内部约束见 [runtime.md](runtime.md) 与 [context-management.md](context-management.md)

> [!NOTE]
> 本文档正文反映最新架构评审决议。`assets/` 下部分历史配图仍保留评审前旧标注（如 `300s` 审批超时、`tools/list_changed` 推送、`/internal/v1` 与 `8 张表`），图文细节不一致处一律以本文正文与 [server-api.md](server-api.md) 为准。

---

## 1. 背景、目标与架构约束

### 1.1 背景与要解决的问题

MAgent 现有 `pkg/*` 是面向 Go 进程内嵌入设计的 Agent SDK。当多个业务团队同时接入大模型能力时，纯 SDK 嵌入模式暴露出三类瓶颈：

1. **接入技术栈受限且重复建设**：非 Go 业务团队无法直接嵌入 `pkg/*`；各业务若自行封装服务，需重复建设流式断线重连、多供应商密钥托管、Token 计量计费、上下文卸载与代码执行沙箱。
2. **安全与治理分散**：模型调用配额、出站 SSRF 防护、高风险工具人工审批与审计分散在各业务侧，缺乏统一的多租户安全基线。
3. **引擎升级耦合**：底层上下文压缩、工具调度与 Provider 适配迭代时，需推动所有业务方逐个升级 SDK 版本重新发版。

为此，在保持 `pkg/*` 纯净可嵌入的前提下，向上构建多业务线隔离的 **Agent 中台服务**，使业务方只需提供无状态业务工具服务并托管配置即可零代码接入。

### 1.2 Phase 1 设计目标（Goals）

- **业务零引擎代码接入**：业务方仅部署无状态 HTTP MCP 工具服务，通过中台与 Nacos 完成 Agent、提示词、工具 Schema 与 Skill 的声明式装配及热更新。
- **多租户强隔离**：在单套中台集群内实现跨业务线（`app_id`）与跨终端用户（`user_id`）的配置、凭据、会话历史、OSS 卸载数据与沙箱工作区隔离。
- **生产级流式交互**：支持后台推理与前端网络连接解耦、SSE 游标断线续接、在线高风险工具审批与审计，以及滚动发布时的在途请求优雅排空。
- **可平滑演进的单实例底座**：Phase 1 按单实例部署落地，但在内存状态与存储键设计上提前消除横向扩容障碍。

### 1.3 明确非目标（Non-Goals）

以下能力明确排除在 Phase 1 之外，不在首期引入过度设计：

- **不做跨实例实时流路由**：Phase 1 不引入 Redis 跨节点事件转发与分布式锁（留至 Phase 3）。
- **不做跨进程重启的审批暂停与恢复**：服务重启直接中止在途挂起审批并收敛状态，不引入重量级工作流持久化状态机。
- **不做用户文件上传与沙箱产物导出**：Phase 1 对话输入仅支持文本（`text`）与图片（`images`），通用文档输入及沙箱生成文件下载划归 Phase 2。
- **不做大规模工具 Schema 动态懒加载**：单 Agent 挂载数十个工具时的按需激活（Deferred Tool Loading）划归 Phase 2。

### 1.4 架构硬约束（Invariants）

1. **单向依赖红线**：严格维持 `cmd/server -> internal/* -> pkg/runtime -> pkg/session -> pkg/agent -> pkg/ai -> pkg/schema`，严禁 `pkg/*` 反向依赖任何服务端框架、存储中间件或多租户上下文。
2. **会话转录只追加**：底层对话历史沿用 `pkg/session/store` 的只追加（append-only）树形账本，不原地篡改历史节点。
3. **不在配置中暴露明文密钥**：YAML 配置与请求参数禁止携带静态密钥或读取宿主机环境变量，所有模型与下游服务凭据均由平台主密钥加密托管。

---

## 2. 系统上下文与模块拓扑

### 2.1 外部依赖与系统边界

![架构总览：Agent 中台与外部系统、核心引擎的关系](assets/arch-overview.png)

| 外部系统 / 角色 | 交互协议与方向 | 架构边界职责 |
|-|-|-|
| **业务后端 BFF** | 入站 HTTP / SSE | 认证终端用户身份，携带 `app_token` 与 `X-User-Id` 代理调用中台（禁止浏览器直连中台）。 |
| **平台管理端** | 入站 HTTP | 携带 `X-Admin-Token` 开通业务线、录入加密凭据、调整模型白名单与配额。 |
| **Nacos 3.2+** | 出站监听 / HTTP（只读） | Config 模块托管 `runtime.yaml`、提示词与 MCP 工具 Schema（实时热推）；Skill Registry 托管业务与公共技能包。中台对 Nacos 只读不写。 |
| **MySQL** | 出站 TCP | 持久化底层会话历史树（`sessions` / `entries`）与 9 张中台治理表（业务档案、配置快照、沙箱账号、Run 状态、配额计量与审批审计）。 |
| **对象存储 OSS** | 出站 HTTPS | 承载超长工具输出的上下文卸载存储（`OffloadStore`），以纯逻辑键隔离存储。 |
| **ShellBerth 沙箱服务** | 出站 HTTP + S3 | 基于 Bubblewrap + gocryptfs 提供应用级鉴权与租户级隔离的脚本执行工作区；新版 ShellBerth 默认开启联网，生产部署须在网络/防火墙层按需收紧出口。 |
| **业务无状态 MCP 服务** | 出站 Streamable HTTP | 业务方自建工具服务，接收中台注入的服务间鉴权头与用户身份头，无状态执行业务操作。 |
| **大模型供应商网关** | 出站 HTTPS / SSE | 按业务线独立凭据与 `base_url` 执行流式推理与上下文压缩摘要。 |

### 2.2 内部模块职责划分

![中台内部与 SDK 边界契约](assets/server-sdk-contract.png)

```text
MAgent/
├── cmd/server/              # 进程入口：配置加载、依赖装配、信号监听与优雅停机顺序编排
├── internal/
│   ├── config/              # 平台级静态配置解析（基础设施连接串、主密钥、平台模型目录、SSRF 白名单与全局硬限）
│   ├── auth/                # 双域令牌鉴权、租户身份注入 Context、出站自定义 Dialer 二次 IP SSRF 防护
│   ├── registry/            # 配置加载、Nacos 热推监听、Skill TTL 刷新与全局去重缓存、冷启容灾快照、per-app Runtime 池
│   ├── sandbox/             # 实现 pkg/runtime.WorkspaceProvider：ShellBerth 账号映射、Lazy Open、只读 Skill 挂载、清场与分片写
│   ├── service/             # 核心编排：按 Run 装载会话、RunBroadcaster 事件缓冲、四级限流、软上限配额熔断、在线审批与停机排空
│   ├── storage/             # 9 张平台增量表数据访问对象及带版本前缀的 AES-GCM 凭据加解密
│   └── httpapi/             # REST / SSE 传输适配、游标校验与错误码映射（不含业务逻辑）
└── configs/                 # 平台运行配置模板与全局模型元数据目录（models.yaml）
```

---

## 3. 核心架构决策与方案取舍

下表记录决定中台整体形态的 7 项关键技术选型、被放弃的备选方案以及主动接受的工程代价：

| 决策维度 | 选定方案 | 放弃的备选方案 | 选型依据与主动接受的代价 |
|-|-|-|-|
| **会话内存生命周期** | 按 Run 即用即装、结算即释放，内存仅保留在途 `activeRuns`，不缓存空闲 `Session` | 进程内常驻空闲 `Session` LRU 缓存池 | **依据**：长会话内存历史树常驻易引发 OOM，且在 Phase 3 多实例负载均衡下会造成状态脑裂。<br>**代价**：每轮对话多一次 MySQL 会话树装载查询（毫秒级 I/O，相比大模型秒级首字延迟可忽略）。 |
| **MCP 工具 Schema 与刷新** | 工具 Schema 放入 Nacos 普通配置（内联或独立 `schemaSource`），走 `ListenConfig` 实时热推并原子重建 `Runtime` | 启动期强依赖远程 `tools/list` + 业务 MCP 长连推送 `tools/list_changed` 或后台轮询 | **依据**：业务 MCP 定位为纯无状态 HTTP，无法维持 `Mcp-Session-Id` 长连推送；Nacos 热推可实现零轮询秒级生效，且避免启动期因下游抖动拿不到 Schema。<br>**代价**：业务发布工具变更时需由流水线同步更新 Nacos Schema，否则会产生参数定义漂移。 |
| **Skill 同步与沙箱共享** | Nacos 3.2+ Skill Registry + 5 分钟 TTL 异步校验（预检缺失时同步拉取）+ 宿主机按坐标去重缓存 + 按业务域只读挂载 `/skills` | 后台常驻高频轮询 + 每次用户开启沙箱时向 `/workspace` 复制一份 Skill 文件 | **依据**：官方 Go SDK 暂不支持 Skill Watch；TTL 异步刷新做到无流量不空转，缺失同步拉取消除发布竞态；只读挂载消除每轮文件拷贝与跨用户篡改风险。<br>**代价**：纯更新已有 Skill 内容（未改配置）时，最长有 5 分钟生效延迟（可通过重入激活接口立即强刷）。 |
| **上下文卸载存储（Offload）** | Phase 1 直接采用 OSS 存储 + 纯逻辑键 `<app_id>/<session_id>/<tool_call_id>` | Phase 1 写本地磁盘路径，Phase 3 再迁移至 OSS | **依据**：落库转录一旦写入宿主机本地路径就会污染持久化数据；一步到位直连 OSS 免去后续历史文件迁移，且方便宿主按前缀做跨租户防越权校验。<br>**代价**：Phase 1 部署即需具备可用对象存储环境。 |
| **沙箱打开与清场机制** | Lazy Open（首次调沙箱工具时才打开）+ 每次 Run 前后全量清空 `/workspace` + 按需 `stage_offload` 分片直传 | 会话启动即打开沙箱 + 仅清理子目录 + 控制面把所有 Offload 自动双写进沙箱 | **依据**：开启沙箱的 Agent 在纯问答轮次不应付出冷启延迟；共享 `/workspace` 根目录只删子目录会残留 `.bashrc` 等投毒隐患；按需直传避免绝大多数无需跑脚本的卸载内容白撞沙箱 `1 MiB` 写入限制。<br>**代价**：沙箱无法跨轮次持久化用户生成的临时文件。 |
| **高风险工具审批** | 在线实时挂起（默认 `120s` 超时 fail-closed）+ 独立协程去屏障 + `platform_approval_logs` 只追加审计 | 跨进程重启持久化挂起工作流，或拆分“推理槽 / 审批槽”双套并发配额 | **依据**：在线客服与助手交互要求用户在当前会话实时确认，`120s` 超时足以防止长期占死并发槽位，无需引入复杂状态机与双套槽位调度。<br>**代价**：中台发版重启时，正处于审批等待中的少量在途请求会被直接中止。 |
| **日配额控制模型** | `daily_token_limit` 软上限（入口核验当日已耗 + 每轮结束原子回写并在轮间熔断） | 请求入口按 `maxTokens * maxTurns` 悲观预扣冻结额度、结算多退少补 | **依据**：多轮 Agent 实际消耗远小于理论最大上限，悲观预扣会导致正常流量被严重误杀且增加热点行锁竞争。<br>**代价**：临近配额耗尽瞬间若有多个并发 Run 同时放行，存在最后一个流式单轮的微小超调窗口。 |

---

## 4. 领域模型与数据架构

### 4.1 业务声明式配置模型（`runtime.yaml`）

业务线通过单活生效的 `runtime.yaml` 声明私有 Skill 源、无状态 HTTP MCP 服务及 Agent Profile 装配关系。大段提示词与多工具 Schema 推荐拆分为独立 Nacos DataID 引用，保持主配置精简可读：

```yaml
skillSources:
  - from: nacos
    namespace: prod
    group: after-sales-cn                           # 须命中业务 allowed_nacos_groups 白名单

mcpServers:
  order_api:
    transport: http                                 # 仅允许无状态 http，禁用 stdio 与 sse
    url: http://order-mcp.internal:8080/mcp         # 受 SSRF 白名单校验；出站凭据配置于 server.yaml apps[].mcpConfigs
    optional: false
    toolTimeout: 20s                                # 平台默认 30s，硬上限 60s
    forwardHeaders: ["X-User-Id", "X-Trace-Id"]
    schemaSource:
      from: nacos
      namespace: prod
      group: after-sales-cn
      dataId: order-api-tools.yaml

profiles:
  after-sales:
    provider: mu-xi
    model: deepseek-chat                            # <provider>/<model> 须在业务 allowed_models 白名单内
    systemPromptSource:
      from: nacos
      namespace: prod
      group: after-sales-cn
      dataId: after-sales-prompt.md
    tools: ["order_api__*"]
    skills: ["refund-policy"]
    sandbox: false
    maxTurns: 12
    approval:
      default: allow
      rules:
        "order_api__refund": ask
```

### 4.2 状态分层存储模型

系统严格遵循“每个状态单一所有者”原则，按生命周期将状态切分至三层存储介质：

1. **进程内存态（瞬态，随 Run 或进程销毁）**：
   - `app_id -> *runtime.Runtime` 只读装配实例池（配置切换时走不可变指针替换 + 旧实例排空回收）。
   - 在途运行表 `activeRuns[session_id]` 及配套 `RunBroadcaster`（含固定容量环形事件缓冲、首轮未落盘消息暂存、待决审批通道）。
2. **MySQL 关系存储（强一致元数据、会话账本与计量审计）**：
   - 复用 `pkg/session/store/mysql` 的 `sessions` 与 `entries` 表保存持久化对话历史树（`ephemeral: true` 单轮无痕模式改用内存 `Store` 跳过此层）。
   - 新增 9 张 `platform_*` 治理表承载多租户归属、配置快照、沙箱账号、Run 状态收敛、日配额计数与审计流水。
3. **OSS 对象存储 + 宿主机只读缓存（大体积非结构化资产）**：
   - OSS 持久保存会话级超长工具卸载全文，随会话归档清理。
   - 宿主机本地磁盘仅存放按版本哈希命名的不可变 Nacos Skill 只读缓存目录，旧版本随旧 `Runtime` 排空自动回收。

### 4.3 数据库增量表总览

| 表名 | 核心职责 | 关键字段与索引约束摘要 |
|-|-|-|
| `platform_sandbox_apps` | 业务线到 ShellBerth 应用的隔离映射与加密 `app_key` | `app_id` (PK)、`sandbox_app_id`（唯一键）、`app_key_enc` (`v1:` AES-GCM+AAD 加密)、`updated_at` |
| `platform_sandbox_accounts` | 业务终端用户到 ShellBerth 用户的稳定映射（`u_<29位hex>`） | `account_id` (PK，`<sandbox_app_id>:<sb_user_id>`)、`app_id`、`user_id`、`updated_at`；唯一键 `(app_id, user_id)`（待 ShellBerth 开放删户接口后接入沉睡账号回收） |
| `platform_sessions` | 会话多租户归属权与列表索引 | `session_id` (PK)、`app_id`、`user_id`、`agent_id`、`title`、`status` (`active`/`archived`)、`updated_at`；索引 `(app_id, user_id, updated_at DESC)` |
| `platform_runs` | Run 生命周期与重启僵尸状态收敛 | `run_id` (PK)、`app_id`、`user_id`、`session_id`、`agent_id`、`ephemeral`、`instance_id`（Phase 3 预留）、`status` (`running`/`settled`/`aborted`/`error`)、`stop_reason`、汇总 Token、`started_at`、`settled_at` |
| `platform_daily_usage` | 业务按日 Token 消耗原子累加器 | `(app_id, stat_date)` 联合主键（固定平台时区切日）、`tokens_used`、`updated_at` |
| `platform_usage_logs` | 推理与 L2 压缩实耗对账流水 | `id` (PK)、`run_id`、`app_id`、`user_id`、`session_id`、`agent_id`、`usage_type` (`inference`/`compaction`)、`provider`、`model`、各维 Token、`duration_ms`、`status`、`trace_id` |
| `platform_approval_logs` | 高风险工具在线审批只追加审计表 | `id` (PK)、`run_id`、`app_id`、`user_id`、`session_id`、`tool_call_id`、`tool_name`、`arguments` (JSON)、`decision` (`approved`/`rejected`/`timeout`/`aborted`)、`reason`、`created_at`、`decided_at` |

---

## 5. 关键运行时设计

![核心链路：请求准入、对话审批与配置平滑切换](assets/arch-key-flows.png)

### 5.1 配置平滑热切换与冷启动分级容灾

![配置校验、Tool / Skill 注册与热切换流程](assets/server-config-registry-flow.png)

1. **声明式配置与防残血原子热切换**：业务线通过 `server.yaml` 的 `apps:` 声明式接入（配置 `token`、`allowedModels`、`mcpConfigs` 及 `file` / `nacos` 双模式配置源），启动期全量校验并探测 `optional: false` MCP（失败即 fail-fast）。当 Nacos 推送配置/提示词/MCP Schema 变更或 Skill 5 分钟 TTL 异步校验发现新版本时，中台先在锁外构建新 `Runtime` 并执行 MCP 探针；全部通过后在 per-app 串行锁内校验代际号并原子替换指针，任一环节失败则保留旧 `Runtime` 继续服务。
2. **平台统一网关托管与模型目录动态匹配**：
   - **平台统一网关是唯一模型入口（禁止业务直连上游）**：平台在 `server.yaml` 的 `providers` 中集中托管内部统一模型网关（配置协议 `api`、`baseUrl`、平台级 `apiKey` 及默认上下文参数 `defaultContextWindow` / `defaultMaxTokens`）。业务线不感知网关与上游密钥，也**不再拥有任何模型凭据/端点覆盖字段**（`provider_configs` 已移除，凭据仅剩 MCP `mcp_configs`）：Profile 编译期强制要求 provider 必须在 `server.yaml providers` 中托管，引用未托管 provider 的配置直接拒绝（422 `config_validation_failed`）；分账与日限额统一由中台 `platform_daily_usage` 承担。
   - **`models.yaml` 规格字典与 `/v1/models` 自动同步**：`models.yaml` 是纯网关规格字典（只含规格元数据，不含端点与凭据）。开启 `syncModels: true` 的平台供应商在冷启动及调用 `POST /admin/v1/models/sync` 时请求上游 `/v1/models` 发现可用模型，并按模型 ID 匹配 `models.yaml` 字典补全 `contextWindow`、`maxTokens`、`reasoning`、`input` 与 `cost`（同时支持在 `models.yaml` 中为特定别名如 `ark-code-latest` 显式覆写参数）；字典未命中时使用网关配置的默认窗口兜底。**网关 `/v1/models` 未返回的模型即使写在字典里也不生效**，杜绝"选了却调不通"。若冷启动拉取 `/v1/models` 失败，不阻塞进程启动，自动降级沿用 `models.yaml` 字典或上次成功缓存的模型目录（端点始终指向网关，调用期才可能失败）。
3. **模型目录与白名单解耦**：中台基于有效模型目录（网关同步结果 + `models.yaml` 字典）与网关 `baseUrl` 为每个 `app_id` 构建完整 `*ai.Models`（`models.yaml` 为纯规格字典，不含任何端点/凭据信息；业务端点覆盖已随 `provider_configs` 一并移除），不在构建期按 `allowed_models` 裁剪目录，仅在配置预检与运行准入入口拦截被撤回的模型。管理员动态撤回单个模型时，不会导致同业务线下使用其他正常模型的 Agent 重建失败。
4. **故障处理**：启动期配置或 `optional: false` MCP 探针不可达时直接 fail-fast；运行期后台热更新（Nacos 推送或 Skill TTL）失败则保留旧 `Runtime` 继续服务并记录同步报错。

### 5.2 无驻留 Run 生命周期与断线续接闭环

![对话、高风险审批与断线续接闭环](assets/server-runtime-flow.png)

1. **上下文解耦与先清后发屏障**：创建会话仅写元数据表。每次发起对话分配全局唯一 `run_id`，派生与 HTTP 请求生命周期解耦的独立 `runCtx`，前端网络断开或刷新页面不会中止后台推理。历史会话跨配置版本恢复时自动跟随当前激活 Profile 的最新模型（若原 Profile 已被删除则明确拒绝并引导重建会话）。Run 结束时必须严格按“落账计费 -> 关闭内存 Session -> 全量清空沙箱 `/workspace` -> 摘除 `activeRuns` -> 发送 `run_settled` 事件”的顺序收尾，确保客户端收到终态事件后立即发起下一轮请求不会撞上并发冲突。
2. **单消费者广播器与环形缓冲降级**：`RunBroadcaster` 作为当前 `Session` 的唯一事件消费者，异步将全量消息快照差分为带连续递增序号的事件帧，写入内存环形缓冲并扇出至所有活跃 SSE 订阅连接（避免慢客户端阻塞模型推理循环）。客户端重连时：
   - 携带游标仍在缓冲窗口内：先补发缺失帧再无缝接续实时流。
   - 断线过久游标已被淘汰：服务端显式拒绝补帧（返回 `410` 游标过期错误），引导客户端重新拉取会话运行态与原始主分支历史快照对齐最新游标后再续流，防止静默丢帧拼出残缺回复。

### 5.3 在线审批、优雅停机与启动收敛

1. **去屏障并行审批**：同一轮并行工具批次中，命中 `ask` 规则的高风险工具在各自独立协程内挂起并通过 `RunBroadcaster` 广播审批请求（默认 `120s` 超时），不阻塞同批次安全工具并发执行。审批超时或被拒均按 `fail-closed` 向模型注入禁止自动重试的拒绝结果，所有决策落盘至 `platform_approval_logs`。
2. **优雅停机排空（`svc.Drain`）**：进程收到 `SIGINT/SIGTERM` 后先停止接收新请求，对正处于审批等待中的会话立即触发 `Abort`（消除长时间空等），为正常推理中的在途 Run 保留宽限窗口（`shutdownTimeout - 5s`）自然收尾，截止前统一强停、落账并全量清空在途沙箱 `/workspace`，最后关闭 `Runtime` 池与数据库连接。
3. **单实例重启僵尸状态全量收敛**：容器重建后 Pod 主机名往往改变，Phase 1 单实例启动时不按 `instance_id` 过滤，直接将 `platform_runs` 中所有遗留的 `running` 记录全量收敛为 `error`。

---

## 6. 安全隔离与容量治理

### 6.1 四层多租户隔离边界

![双层鉴权、归属校验与身份透传隔离](assets/server-auth-isolation-flow.png)

| 隔离层 | 防护机制 |
|-|-|
| **租户鉴权与凭据托管** | 管理域与业务域令牌物理分离，`app_token` 仅存 SHA-256 哈希；大模型密钥与业务提交的下游 MCP 服务间凭据统一经平台主密钥加密存储，密文强制携带 `v1:` 版本前缀以支持无停机密钥轮换。 |
| **出站网络与传输防护** | 自定义 `base_url` 与业务 MCP `url` 须通过域名/CIDR 白名单及建连拨号期二次解析 IP 校验，硬禁访问回环、云元数据及中台自身基础设施网段。单次 MCP 调用强制施行平台超时上限（默认 `30s`，最高 `60s`）与响应体字节上限（`5 MiB`），单用户 `4xx` 业务报错不触发连接级断开。 |
| **下游身份与委托边界** | 严禁向下游透传中台自身的 `Authorization` 头。调用业务 MCP 时由中台自动注入解密后的 `mcp_configs` 服务间鉴权凭据，并按白名单动态透传 `X-User-Id` 与 `X-Trace-Id`。 |
| **会话与 OSS 数据防越权** | 所有会话操作先经 `platform_sessions` 校验 `(app_id, user_id, session_id)` 归属三元组。OSS 卸载回读工具在宿主侧硬校验目标 `ref` 必须以当前 `<app_id>/<session_id>/` 为前缀，阻断提示词注入跨会话或跨租户窃取数据。 |

### 6.2 沙箱与业务域共享 Skill 安全模型

- **应用级鉴权与租户级执行隔离**：MAgent 的每条业务线（`server.yaml` 的 `apps[]`）对应 ShellBerth 中一个独立 `app_id`（启动或首次使用时持 `X-Sandbox-Admin-Key` 自动 `POST /v1/apps` 注册并将加密 `app_key` 落库至 `platform_sandbox_apps`，支持通过 `apps[].sandboxAppKey` 覆盖，遇 `409` fail-fast 不自动轮换）；业务终端用户经确定性哈希 `u_<29位hex>` 映射至该应用下的独立 ShellBerth 用户，每次打开沙箱现签 15 分钟短期 Bearer 令牌并在关闭时主动撤销。依托 Bubblewrap 命名空间与 gocryptfs 加密目录隔离不同业务与不同用户，零宿主凭据注入。**部署注意**：ShellBerth v3 默认启用共享网络（`share_net=true`），若生产场景要求禁外网或防内网探测，须在宿主机防火墙或 Compose 网络层统一限制出口。
- **业务域只读共享 Skill 与路径解耦**：宿主机物理缓存按 Nacos 坐标与版本哈希全局去重；对于 ShellBerth，中台在业务加载或热更新通过编译与 MCP 探针校验后，在 per-app 串行锁内将**平台公共 Skill + 业务私有 Skill**覆盖同步至独立 `sandbox.shellBerth.appsS3` 桶的 `<shellberth_app_id>/official/`（先上传全部目标文件、再删过期文件并保留 `official/` 目录标记；冷启失败 fail-fast，热更新失败保留旧 Runtime 并记录 `skill_sync_error`，接受 rclone 15s 目录缓存延迟）。业务 `SKILL.md` 仅写相对路径，不写死 `/skills` 或 `/official`：运行时由 `load_skill` 动态注入 `Base directory in sandbox: <dir>/<skill>` 并在 `Exec` 注入 `$SKILLS_DIR`（本地沙箱为 `/skills`，ShellBerth 默认 `/official` 且可通过 `officialDir` 配置），彻底解耦业务资产与底层沙箱挂载名。
- **路径穿越、清场与大文件桥接**：`internal/sandbox` 在宿主侧对沙箱文件读写路径做规范化边界校验，拦截 `..` 穿越与越界写 `/official`；每次沙箱打开前与结算后通过 `bash` 全量清空 `/workspace`（ShellBerth v3 已取消 Bash 令牌桶限流）。当写入或 `stage_offload` 导出超过 `1 MiB` 的文件时，`ShellBerthProvider` 自动按 `1 MiB` 分片上传并在会话内原子合并（上限 `16 MiB`，对齐 ShellBerth `RLIMIT_FSIZE`）。

### 6.3 四级限流与软上限配额治理

中台在请求准入与轮间检查点实施四级容量保护，防止单一异常业务或异常用户（Noisy Neighbor）耗尽全局资源：

1. **业务级入口速率上限（`max_qps`）**：令牌桶控制瞬时突发请求速率。
2. **业务级总在途并发上限（`max_concurrent_runs`）**：控制单业务线同时占用的后台推理与 SSE 流总数（含挂起审批会话）。
3. **单用户非沙箱在途并发上限（`max_user_concurrent_runs`，默认 `3`）**：防止单个异常用户打满整条业务线并发池。
4. **单用户沙箱在途并发上限（固定 `1`）**：保障同一用户沙箱 `/workspace` 全量清场与脚本执行严格串行互斥。
5. **业务日配额软上限（`daily_token_limit`）**：汇总对话推理与 L2 上下文摘要压缩两类真实 Token 消耗，准入前置拦截已超额业务，运行中每轮结束实时回写并在超额时阻断进入下一轮推理。

---

## 7. 可观测性与运维基线

- **全链路追踪贯通**：入口提取或自动生成 `X-Trace-Id`，贯穿中台结构化日志、`platform_usage_logs` 计量表、SSE 响应头，并通过 `HeaderProvider` 透传至下游业务 MCP 服务。
- **双口径成本对账**：每次大模型推理与后台 L2 摘要压缩分别作为 `inference` 与 `compaction` 明细写入 `platform_usage_logs`（包含被中止或异常结束前已实际发生的消耗），支撑按业务线、Agent 与模型维度的精确成本核算。
- **运行时自省与探活分层**：`/healthz` 与 `/readyz` 服务于容器编排存活与流量摘除；业务方可通过运行时状态查询接口自助观测当前生效配置版本、冷启动 `degraded` 降级状态、各下游 MCP 探针连通性以及配置/提示词/Schema/Skill 最近一次后台同步报错。

---

## 8. 已知风险、架构局限与演进路线

### 8.1 Phase 1 已知风险与缓解措施

| 风险 / 架构局限 | 触发条件与潜在影响 | Phase 1 缓解措施与后续演进 |
|-|-|-|
| **Nacos 静态 Schema 与 MCP 代码漂移** | 业务方修改了 MCP 接口入参但未同步更新 Nacos `schemaSource`，导致模型按旧 Schema 生成参数调用报错 | 要求业务 CI/CD 发布流水线绑定同步推送 Schema；运行时调用失败由传输层捕获并封装为结构化工具错误交由模型感知，不中断进程。Phase 2 对接 Nacos MCP Registry 自动注册治理。 |
| **单实例发版中断长耗时在途审批** | 中台单实例滚动重启时，超过 `svc.Drain` 宽限期仍未完成推理或正处于审批挂起的少量 Run 会被强制中止 | 停机前提前摘除 `/readyz` 流量并留足自然收尾窗口，启动时全量收敛遗留 `running` 状态，客户端通过历史与状态快照感知中止并重发。 |
| **ShellBerth 共享宿主内核边界** | Bubblewrap 属于操作系统命名空间级沙箱，与宿主机共享 Linux 内核，不适用于面向公网开放任意不可信恶意代码对抗；且 ShellBerth v3 默认启用共享网络（`share_net=true`） | Phase 1 严格限制在受控业务场景，叠加零宿主凭据、cgroups 限额与 `<= 30s` 单命令超时，并在生产宿主机防火墙/网络层按需收紧沙箱出口；后续若开放高对抗公网代码执行，可沿 `WorkspaceProvider` 接口无缝切换至微虚拟机（gVisor / Firecracker / E2B）。 |
| **日配额软上限并发单轮超调** | 日配额临近耗尽瞬间并发放行的多个 Run 会各自跑完当前流式轮次，实际日耗略微超出设定阈值 | 通过 `max_concurrent_runs` 与单用户并发上限严格约束最大并发扇出度，将理论最大超调严格收敛在可控常数范围内。 |

### 8.2 分期演进路线

- **Phase 1（单实例生产闭环）**：按 [server-todo.md](server-todo.md) 完成 SDK 最小接缝与 9 张治理表落地；交付双层鉴权、Nacos 配置与静态 MCP Schema 热推、Skill 5 分钟 TTL 刷新与业务域只读共享沙箱、OSS `OffloadStore`、带游标过期降级的 `RunBroadcaster` 断线续接、`120s` 在线审批审计及优雅停机排空。
- **Phase 2（文件闭环与深度治理）**：开放用户文档上传至沙箱与产物导出下载（Run 结算清场前自动将约定输出目录持久化至 OSS 并签发短期下载链接）；支持多 MCP 工具集下的 Tool Schema 按需懒加载；打通 Nacos 3.2+ MCP Registry、下游自动熔断与多维预算监控大盘。
- **Phase 3（多实例水平扩展）**：依托 Phase 1 已就绪的无空闲 `Session` 驻留模型与 OSS 纯逻辑键 `OffloadStore`（无需迁移任何历史会话与卸载数据），启用 `platform_runs.instance_id` 结合实例心跳租约（Lease TTL）判定失联节点，并引入 Redis Streams / Pub/Sub 承载跨实例 SSE 增量补帧、`/steer` 与 `/abort` 指令转发及在线审批跨节点唤醒。
