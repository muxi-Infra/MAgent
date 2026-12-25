# MAgent Agent 中台服务设计方案

本文档定义 MAgent 从“嵌入式 Go SDK”演进为“多业务线隔离 Agent 中台服务”的架构边界、核心技术选型与数据模型。

- 接口协议、错误码与 SSE 字段契约见 [server-api.md](server-api.md)。
- 底层 SDK 改造接缝与工程实施清单见 [server-todo.md](server-todo.md)。

---

## 1. 定位与核心边界

- **SDK 边界保持纯粹**：`pkg/*` 维持纯可嵌入 Go SDK 定位，严格遵守 `pkg/runtime -> pkg/session -> pkg/agent -> pkg/ai -> pkg/schema` 单向依赖。服务端代码全部落在 `cmd/server` 与 `internal/*`。
- **业务零代码接入**：业务方不在 MAgent 仓库编写 Go 代码，只需部署完全无状态的 Streamable HTTP MCP Server，并在中台与 Nacos 托管配置、MCP 工具 Schema 及 Skill，即可通过 REST + SSE 接入对话能力。
- **Phase 1 单实例无状态会话底座**：按单实例落地，进程内存仅驻留**在途 Run（`activeRuns`）、每 Run 事件广播器（`RunBroadcaster`）与在线审批挂起表（默认 `120s` 超时）**，不常驻空闲 `Session` 缓存，暂不引入 Redis。
- **Phase 1 输入输出范围**：对话输入仅承载 `text` 与 `images`。用户文档上传、沙箱生成文件导出下载及大规模工具 Schema 懒加载统一划归 Phase 2。

---

## 2. 核心技术选型与设计取舍

| 决策维度 | 技术选型 | 核心理由与取舍 |
|-|-|-|
| **会话内存模型** | 按 Run 即用即装、结算即放，不缓存空闲 `Session` | 消除长会话历史树常驻内存引发的 OOM 风险，同时天然规避后续多实例扩容时的会话状态脑裂。 |
| **配置与 MCP Schema 托管** | `runtime.yaml`、提示词与 MCP 工具 Schema 统一放 Nacos 普通配置，走 `ListenConfig` 实时热推 | 业务 MCP Server 保持纯无状态 HTTP，无需维护 `Mcp-Session-Id` 长连推送 `tools/list_changed`，也无需后台定时轮询工具列表。 |
| **Skill 分发与共享** | Nacos 3.2+ Skill Registry + 5 分钟 TTL 异步刷新（预检缺失时同步拉取）+ 宿主机全局去重缓存 | 弥补 Go SDK 暂无 Skill Watch 的空白；无流量不空转，发布新 Skill 与新配置无竞态；沙箱按业务域只读挂载，免除每用户复制开销。 |
| **上下文卸载（Offload）** | Phase 1 直接采用对象存储 OSS + 纯逻辑键 `<app_id>/<session_id>/<tool_call_id>` | 免去本地磁盘暂存与后续跨机迁移成本；通过会话级前缀强校验阻断提示词注入跨租户读取。 |
| **代码执行沙箱** | ShellBerth（Bubblewrap + gocryptfs）+ Lazy Open + 每次 Run 前后全量清场 `/workspace` | 纯问答轮次不触发沙箱冷启；全量清场根除同用户跨会话残留文件串扰；通过宿主侧 `stage_offload` 按需分片直传大文件，不经模型上下文搬运。 |
| **高风险工具审批** | 在线实时审批（默认 `120s` 超时 fail-closed）+ `platform_approval_logs` 持久化审计 | 不做复杂的跨进程重启暂停恢复，缩短挂起超时防止长期占死并发槽位，所有放行与拒绝决策落库可追溯。 |
| **配额与限流治理** | 四级并发速率限流 + `daily_token_limit` 软上限（Soft Quota，轮间回写熔断） | 放弃难以准确预估的在途 Token 预扣，允许并发首轮微小超调，换取零锁竞争的入口吞吐与精确的实耗账单。 |

---

## 3. 整体架构与模块划分

### 3.1 系统边界与核心链路

![架构总览：Agent 中台与外部系统、核心引擎的关系](assets/arch-overview.png)

![核心链路：请求准入、对话审批与配置平滑切换](assets/arch-key-flows.png)

### 3.2 目录结构与模块职责

![中台内部与 SDK 边界契约](assets/server-sdk-contract.png)

```text
MAgent/
├── cmd/
│   └── server/
│       └── main.go          # 服务入口：配置加载、依赖装配与优雅停机
├── internal/
│   ├── config/              # 平台静态配置（MySQL、OSS、Nacos、ShellBerth、模型目录、主密钥、SSRF 白名单与全局硬限）
│   ├── auth/                # AppToken / AdminToken 鉴权、身份上下文注入与出站 SSRF 拨号校验
│   ├── registry/            # 配置源加载、Nacos 监听、Skill TTL 刷新与全局去重缓存、分级容灾快照、app_id -> *runtime.Runtime 池
│   ├── sandbox/             # ShellBerth WorkspaceProvider 适配、Lazy Open、业务只读 Skill 挂载、全量清场与分片写入
│   ├── service/             # 按 Run 编排、RunBroadcaster 环形缓冲、多级并发限流、软上限配额熔断、审批桥接与 Drain 排空
│   ├── storage/             # 9 张平台增量表访问与带版本前缀的凭据加解密
│   └── httpapi/             # REST + SSE 路由、游标续流与统一错误码映射
└── configs/                 # 平台配置模板与全局模型目录（server.example.yaml、models.yaml）
```

---

## 4. 关键运行机制

![对话、高风险审批与断线续接闭环](assets/server-runtime-flow.png)

### 4.1 配置热更新、Skill 同步与冷启动分级容灾

![配置校验、Tool / Skill 注册与热切换流程](assets/server-config-registry-flow.png)

1. **单活配置与双源托管**：每个 `app_id` 可保存多份配置版本，同一时刻仅 `platform_apps.active_config_id` 指向的 1 份生效。支持 `inline`（YAML 存中台 MySQL）与 `nacos`（只读绑定 Nacos 坐标）两种模式。
2. **实时热推与防残血切换**：
   - `runtime.yaml`、`systemPromptSource` 与 MCP `schemaSource` 均通过 Nacos `ListenConfig` 实时热推。
   - `skillSources` 采用 **5 分钟 TTL 后台异步版本校验（stale-while-revalidate）**；当配置预检发现本地缺失目标 Skill 时，立即触发一次同步按需拉取，消除“先发 Skill、紧接改配置”的发布竞态。
   - 热更新或调用 `POST /v1/configs/{id}/activate`（支持对当前生效配置幂等重入以强制全量刷新）时，先在后台完成静态校验与 `optional: false` MCP 连通性探针，通过后在 per-app 锁内原子替换 `Runtime` 指针并更新 MySQL `last_known_good` 快照；探针失败则保留旧 `Runtime` 继续服务，禁止残血实例覆盖线上。
3. **冷启动分级容灾**：服务重启初始化时按故障根因分流处理：
   - **Nacos 抖动超时或远端残留坏配置**：回退加载 MySQL `platform_app_snapshots` 中的 `last_known_good` 快照（含已展开的提示词、MCP Schema 与 Skill 版本映射）拉起服务。
   - **下游 `optional: false` MCP 启动期宕机**：直接基于静态 Schema 完成 `Runtime` 编译，将该 `app_id` 标记为 `degraded: true` 拉起并转入后台探活重连；在 `/runs` 请求入口仅对依赖该未就绪 MCP 的 Profile 返回 `503 Service Unavailable`，不拖死同业务线下其他正常 Agent。

### 4.2 按 Run 生命周期、断线续接与优雅停机

1. **无空闲缓存与结算屏障**：`POST /v1/sessions` 仅落库元数据，不预热 `Runtime` 或沙箱。发起 `/runs` 时分配唯一 `run_id` 并装载 `Session`，生命周期与 HTTP 连接解耦（客户端断开 SSE 不中止后台推理）。Run 结束完成账单落库、`Session.Close()`、沙箱清场并移出 `activeRuns` 后，才向订阅流发出 `run_settled` 终态帧。
2. **历史隔离与环形缓冲续流**：`RunBroadcaster` 作为单消费者异步将模型输出拆分为单调递增 `id` 的 `message_delta` 帧，写入固定容量内存环形缓冲。客户端断线重连订阅 `/events` 时：
   - 游标仍在缓冲窗口内：先补发缺失增量帧，再无缝接续实时流。
   - 断线过久导致游标已被环形缓冲淘汰：明确返回 `410 Gone`（`cursor_expired`），引导客户端重拉 `GET /v1/sessions/{id}` 与 `/messages` 快照对齐最新游标后再续流，杜绝静默丢帧拼出残缺文本。
3. **停机排空与重启异常收敛**：
   - 收到停机信号后先停接新请求，对挂起在审批等待中的会话立即触发 `Abort`，为正常流式推理预留宽限期自然收尾，全部落账并清空在途沙箱后再关闭底层资源池。
   - Phase 1 单实例启动时，直接将 `platform_runs` 表中所有遗留 `status = 'running'` 的记录全量收敛为 `error`，避免容器重建后主机名变化导致按 `instance_id` 漏收僵尸任务。

### 4.3 在线实时审批与持久化审计

- 仅面向用户在前端实时确认的在线交互场景，默认超时 `120s`，不做跨进程重启挂起恢复。
- 命中 `ask` 规则的高风险工具在独立并发协程中通过 `RunBroadcaster` 登记挂起状态并广播 `approval_required`，不阻塞同批次并行安全工具执行。
- 前端通过绑定 `(session_id, run_id, tool_call_id)` 的审批接口提交决定；超时未决按 `fail-closed` 自动拒绝并告知模型禁止重试。每次审批请求与最终决定（放行、拒绝、超时、中止）均以只追加方式写入 `platform_approval_logs` 审计表。

---

## 5. 多业务隔离、沙箱与配额治理

### 5.1 四层安全隔离

![双层鉴权、归属校验与身份透传隔离](assets/server-auth-isolation-flow.png)

| 隔离维度 | 核心机制 |
|-|-|
| **配置与模型凭据隔离** | 每个 `app_id` 拥有独立 `*ai.Models` 与 `*runtime.Runtime`；`nacos_group` 受业务白名单约束；`allowed_models` 在配置预检与 `/runs` 入口做实时准入拦截。业务大模型密钥与下游 MCP 服务间凭据由业务提供、中台以主密钥加密存储（密文统一带 `v1:` 版本前缀支持平滑轮换）。 |
| **出站网络与传输边界** | `provider_configs.base_url` 与 `mcpServers.url` 强制经 SSRF 白名单与拨号期二次 IP 校验（封禁回环、云元数据与中台内部中间件网段）。平台硬性钳制单次 MCP 调用超时（默认 `30s`，上限 `60s`）与单次 HTTP 响应体上限（`5 MiB`），并隔离单用户 `4xx` 报错不拖垮共享传输。 |
| **身份与出站鉴权隔离** | 严禁向下游透传中台自身的 `Authorization: Bearer <app_token>`。中台在调用业务无状态 HTTP MCP 时自动注入托管的 `mcp_configs` 服务间鉴权头，并按 `forwardHeaders` 动态注入 `X-User-Id`、`X-Trace-Id` 等用户上下文头。 |
| **会话与 OSS 卸载隔离** | 会话归属权由 `platform_sessions` 按 `(app_id, user_id, session_id)` 强校验。`OffloadStore` 直连 OSS，落库转录仅存纯逻辑键，回读工具（`read_offload`、`grep_offload`、`stage_offload`）在宿主侧强校验当前 `<app_id>/<session_id>/` 前缀。 |

### 5.2 业务配置结构示例（`runtime.yaml`）

```yaml
# 1. 业务私有 Skill 源（Nacos 3.2+ Skill Registry）
skillSources:
  - from: nacos
    namespace: prod
    group: after-sales-cn                           # 须命中 allowed_nacos_groups 白名单

# 2. 业务无状态 HTTP MCP 服务与工具 Schema（内联或引用 Nacos schemaSource）
mcpServers:
  order_api:
    transport: http                                 # 仅允许无状态 http，禁止 stdio 与 sse
    url: http://order-mcp.internal:8080/mcp         # 受 SSRF 白名单校验；服务间认证凭据托管于 platform_apps.mcp_configs
    optional: false
    toolTimeout: 20s                                # 平台默认 30s，硬上限 60s
    forwardHeaders: ["X-User-Id", "X-Trace-Id"]
    schemaSource:                                   # 推荐：独立 Nacos DataID 托管工具 Schema（或直接内联 tools 列表）
      from: nacos
      namespace: prod
      group: after-sales-cn
      dataId: order-api-tools.yaml

# 3. Agent Profile 装配
profiles:
  after-sales:
    provider: openai
    model: deepseek-chat                            # <provider>/<model> 须在 allowed_models 白名单内
    systemPromptSource:
      from: nacos
      namespace: prod
      group: after-sales-cn
      dataId: after-sales-prompt.md
    tools:
      - "order_api__*"
    skills:
      - "refund-policy"
    sandbox: false
    maxTurns: 12
    approval:
      default: allow
      rules:
        "order_api__refund": ask
```

### 5.3 Skill 全局缓存与沙箱工作区策略

1. **宿主机全局去重与业务域只读挂载**：
   - 宿主机拉取 Nacos Skill 包时按 `(namespace, group, skill_name, version_hash)` 全局去重存为不可变只读目录（配合 `singleflight` 防并发重拉），多业务引用同一公共或共享 Skill 时仅存一份物理文件。
   - 平台公共 Skill 置于沙箱只读 `/official`；业务域 Skill 按当前 `app_id` 授权集合以 **`ReadOnly: true` 挂载到 `/workspace` 外部的 `/skills`**，同业务线所有用户会话零拷贝共享且无法篡改，跨业务线完全不可见（注：若远端 ShellBerth 环境不支持动态只读挂载，兼容退回每次 Run 前写入 `/workspace/.skills/` 并限制单文件 `<= 1 MiB`）。
2. **沙箱安全边界、Lazy Open 与大文件直传**：
   - **租户与并发隔离**：按无歧义编码 `(app_id, user_id)` 映射独立 ShellBerth 加密账号（持久化于 `platform_sandbox_accounts`，30 天未活跃自动回收），默认禁外网、零宿主凭据注入。同 `(app_id, user_id)` 同时最多允许 `1` 个在途沙箱 Run。
   - **Lazy Open 与全量清场**：`/runs` 入口完成并发校验，但推迟至首次调用沙箱工具（`bash`、`read_file`、`write_file`、`stage_offload`）时才真正打开沙箱。**每次沙箱打开前与 Run 结算后均全量清空 `/workspace`**（保留外部只读 `/official` 与 `/skills`），并在 `internal/sandbox` 拦截 `..` 路径穿越与软链接逃逸。
   - **OSS Offload 按需入沙箱**：不采用高开销的自动双写。当模型需在沙箱内用脚本分析超长工具返回时，调用 `stage_offload` 由宿主从 OSS 读取并直接写入 `/workspace`（超过 `1 MiB` 自动分片写入并在沙箱内拼接），全程不占用模型上下文窗口。

### 5.4 多级限流与软上限配额

- **四级并发与速率保护**：
  1. 业务入口速率 `max_qps`（令牌桶）。
  2. 业务级总在途并发 `max_concurrent_runs`。
  3. 单用户 `(app_id, user_id)` 非沙箱在途并发 `max_user_concurrent_runs`（默认 `3`，防单用户打满业务池）。
  4. 单用户 `(app_id, user_id)` 沙箱在途并发固定上限 `1`。
- **日配额软上限（Soft Quota）**：`daily_token_limit` 定位为业务保护软上限。`/runs` 入口检查 `platform_daily_usage` 当日累计值；运行中每轮推理（`MessageEnd`）与 L2 压缩（`CompactionEnd`）结束实时原子累加，若超额则在进入下一轮前熔断中止（允许当前流式轮次自然输出完毕，并发场景下允许单轮超调窗口）。

---

## 6. 数据模型概览

底层会话树继续复用 `pkg/session/store/mysql` 的 `sessions` 与 `entries` 表，中台新增 9 张业务治理表：

| 表名 | 核心职责 | 关键字段与约束摘要 |
|-|-|-|
| `platform_apps` | 业务线档案、加密凭据与配额配置 | `app_id` (PK)、`token_hash`、`allowed_models`、`provider_configs` (`v1:` 加密)、`mcp_configs` (`v1:` 加密下游 MCP 凭据)、`allowed_nacos_groups`、`active_config_id`、`max_qps`、`max_concurrent_runs`、`max_user_concurrent_runs` (默认 `3`)、`daily_token_limit`、`status` |
| `platform_app_configs` | 业务配置多版本记录 | `id` (PK)、`app_id`、`name`、`config_mode` (`inline`/`nacos`)、`config_yaml`、`nacos_namespace`、`nacos_group`、`nacos_data_id` |
| `platform_app_snapshots` | 冷启动 `last_known_good` 容灾快照 | `app_id` (PK)、`config_id`、`resolved_yaml`（已展开提示词与 MCP `schemaSource`）、`skill_manifest`、`updated_at` |
| `platform_sandbox_accounts` | ShellBerth 沙箱租户凭据与活跃追踪 | `account_id` (PK)、`app_id`、`user_id`、`api_key_enc` (`v1:` 加密)、`updated_at`（唯一键 `(app_id, user_id)`，供 30 天沉睡回收） |
| `platform_sessions` | 会话多租户归属权与列表索引 | `session_id` (PK)、`app_id`、`user_id`、`agent_id`、`title`、`status` (`active`/`archived`)、`updated_at` |
| `platform_runs` | Run 生命周期与重启异常收敛 | `run_id` (PK)、`app_id`、`user_id`、`session_id`、`agent_id`、`ephemeral`、`instance_id`（Phase 3 预留）、`status` (`running`/`settled`/`aborted`/`error`)、`stop_reason`、汇总 Token、`started_at`、`settled_at` |
| `platform_daily_usage` | 按日 Token 消耗原子计数表 | `(app_id, stat_date)` 联合主键（固定平台时区切日）、`tokens_used`、`updated_at` |
| `platform_usage_logs` | 推理与 L2 压缩计量明细流水 | `id` (PK)、`run_id`、`app_id`、`user_id`、`session_id`、`agent_id`、`usage_type` (`inference`/`compaction`)、`provider`、`model`、输入/输出/缓存 Token、`duration_ms`、`status`、`trace_id` |
| `platform_approval_logs` | 高风险工具在线审批只追加审计表 | `id` (PK)、`run_id`、`app_id`、`user_id`、`session_id`、`tool_call_id`、`tool_name`、`arguments` (JSON)、`decision` (`approved`/`rejected`/`timeout`/`aborted`)、`reason`、`created_at`、`decided_at` |

---

## 7. 分期演进路线

- **Phase 1（单实例生产闭环）**：完成 [server-todo.md](server-todo.md) 所列 SDK 接缝与 9 张平台表落地；打通 Nacos 配置与静态 MCP Schema 热推、Skill 5 分钟 TTL 刷新与业务域只读共享沙箱、OSS `OffloadStore`、`RunBroadcaster` 断线续接（含 `410 cursor_expired` 降级契约）、`120s` 在线审批审计及 `svc.Drain` 优雅停机。
- **Phase 2（文件闭环与深度治理）**：开放用户文件输入与沙箱产物导出下载（Run 清场前自动转存 `/workspace/out/` 至 OSS 并签发下载链接）；支持多 MCP 场景下的 Tool Schema 按需懒加载；接入 Nacos 3.2+ MCP Registry、下游自动熔断与多维成本监控大盘。
- **Phase 3（多实例横向扩展）**：基于 Phase 1 已落地的无空闲 `Session` 驻留模型与 OSS 纯逻辑键 `OffloadStore`（零历史数据迁移），依托 `platform_runs.instance_id` + 实例心跳租约（Lease TTL）并引入 Redis Streams / Pub/Sub 实现跨实例 SSE 补帧、控制指令路由与审批唤醒。
