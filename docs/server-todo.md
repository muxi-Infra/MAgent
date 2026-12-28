# MAgent Agent 中台开发与 SDK 改造清单

本文档承接 [server-design.md](server-design.md) 与 [server-api.md](server-api.md)，汇总 Phase 1 落地所需的 `pkg/*` SDK 前置接缝改造、服务端各模块开发任务与 Phase 2 延后事项。

所有 `pkg/*` 改动必须严守 `pkg/runtime -> pkg/session -> pkg/agent -> pkg/ai -> pkg/schema` 单向依赖红线，并通过 `make check && make lint` 验证。

---

## 1. SDK 前置接缝改造（`pkg/*`）

### 1.1 `pkg/session`

- [x] **`OffloadStore` 纯逻辑键与检索扩展**：修复 `NewFileOffloadStore` 双重拼接 `sessionID` 目录的问题，确保落库转录 `entries.payload` 仅记录后端无关的逻辑 `ref`；补充只读检索接口以支撑 `grep_offload`。
- [x] **L2 压缩用量透出**：在 `CompactionEnd` 事件中补充 `Usage *ai.Usage` 与实际执行的摘要模型标识，供中台累加真实 Token 消耗并落库计费。
- [x] **内存版 `store.Store` 实现**：提供进程内纯内存 `store.Store`，供单轮 `POST /v1/runs`（`ephemeral: true`）跳过 `sessions` 与 `entries` 表落盘。
- [x] **会话恢复模型覆盖与空模型修复**：支持在打开已有会话时按当前激活 `AgentProfile` 的模型覆盖历史记录模型，并修复 `historyStore.BranchState` 在模型未注册时静默置 `nil` 的缺陷。
- [x] **主分支原始消息分页读取**：提供从指定 `leaf_id` 沿 `parent_id` 倒序回溯原始 `MessageEntry` 的分页读取方法，绕开 `TranscriptAt` 压缩裁剪以及流式运行期 `Session.ActivePath` 返回 `ErrBusy` 的限制。

### 1.2 `pkg/agent`

- [x] **消除并行工具批次的审批同步屏障**：在 `executeBatchParallel` 中，将单工具的 `prepareToolCall`（含审批挂起）、放行后发射 `ToolExecutionStart`、获取 `MaxParallel` 信号量与 `executePrepared` 收口到同一个单工具并发协程内，防止单个 `120s` 在线审批阻塞同批次其他安全工具执行，并保证前端事件严格按 `approval_required -> tool_start` 顺序到达。
- [x] **轮间配额熔断扩展点**：利用 `FinishTurn` 或 `PrepareNextTurn` 检查点支持外部注入日配额超额熔断判定，允许当前流式轮次自然收尾并在进入下一轮前中止返回结构化错误。

### 1.3 `pkg/runtime` 与 `pkg/runtime/mcp`

- [x] **MCP 静态 Schema 装配支持**：在 `mcp.ServerConfig` 中支持直接传入来自 Nacos 配置的静态工具 Schema 列表，跳过构建期强制远程 `tools/list` 拉取，支持首次 `tools/call` 懒建连与显式连通性探针（供 `activate` / `validate` 与后台重连探活使用）。
- [x] **MCP 传输边界硬限与错误隔离**：
  - 在 `mcp` HTTP 传输层对单次响应体增加硬性字节上限（默认 `5 MiB`，使用受限读取防止下游异常大包导致 OOM），并为 `ToolTimeout` 提供平台兜底钳制（默认 `30s`，上限 `60s`）。
  - 隔离单次用户调用返回的 HTTP `400/401/403` 等非 `2xx` 业务错误，转化为工具错误结果交还模型，不触发共享连接断开重连。
  - 修复 `mcp.Manager` 断线清理时未将 `ready` 置回 `false` 的状态滞后问题，并支持多 MCP Server 并行探针握手。
- [x] **沙箱工作区契约增强与 Lazy Open**：
  - `WorkspaceOpenRequest` 增加 `AppID` 与 `UserID` 字段，将临时目录清场动作与 `Workspace.Close()` 连接释放解耦。
  - 支持工作区 Lazy Open 包装（首次真正调用沙箱工具时通过 `sync.Once` 打开工作区，纯问答轮次零沙箱冷启开销）。
- [x] **内置保留工具补齐**：
  - 全局保留工具新增 `grep_offload`。
  - 沙箱保留工具（`sandbox: true` 时生效）新增 `stage_offload`，支持由宿主直接从 `OffloadStore` 读取内容并分片写入沙箱 `/workspace`，不经模型上下文搬运。
  - 更新 `ProfileTools` 只读查询结果，如实反映自动注入的 `read_offload`、`grep_offload` 与 `stage_offload`。
- [x] **运行时自省只读接口**：在 `Runtime` 上导出支撑 `GET /v1/skills`、`GET /v1/tools`（含 `scope` / `source` 标签）与 `GET /v1/runtime/status`（各 MCP 连通状态）的只读查询方法。

---

## 2. 中台服务端开发清单（`cmd/server` 与 `internal/*`）

### 2.1 存储与加密底座（`internal/storage`、`internal/config`）

- [ ] 编写并迁移 9 张平台增量表 DDL（`platform_apps`、`platform_app_configs`、`platform_app_snapshots`、`platform_sandbox_accounts`、`platform_sessions`、`platform_runs`、`platform_daily_usage`、`platform_usage_logs`、`platform_approval_logs`）。
- [ ] 实现带 `v1:` 密钥版本前缀的 AES-GCM 加解密工具，托管 `mcp_configs` 与 `platform_sandbox_accounts.api_key_enc`。
- [ ] 实现进程启动异常收敛逻辑：单实例启动时全量将 `platform_runs` 中遗留的 `status = 'running'` 记录更新为 `status = 'error'`（`error_message = 'server restarted'`）。
- [ ] 实现基于对象存储 OSS 的 `OffloadStore`，按 `<app_id>/<session_id>/<tool_call_id>` 生成逻辑键，并在会话包装层硬校验 `<app_id>/<session_id>/` 前缀防跨租户越权读取；会话归档（`DELETE /v1/sessions/{id}`）时异步或同步清理对应前缀对象。

### 2.2 双层鉴权与出站 SSRF 防护（`internal/auth`）

- [ ] 实现 `AdminToken`（`/admin/v1/*`）与 `AppToken` SHA-256 哈希鉴权中间件（`/v1/*`），校验业务线 `active` 状态；会话与执行接口强制提取 `X-User-Id`，配置与能力只读接口豁免 `X-User-Id`；自动补齐并回传 `X-Trace-Id`。
- [ ] 实现自定义 `net.Dialer` 二次 IP 校验的出站 SSRF 防护器，用于托管网关 `providers.baseUrl` 与 `mcpServers.url`（自动放行托管网关域名；IP 字面量网关须显式配置白名单），硬禁回环地址、云元数据网段及中台自身基础设施（MySQL / Nacos / ShellBerth / OSS 管理端），仅放行匹配平台域名与 CIDR 白名单的目标。

### 2.3 配置热更新、缓存与分级容灾（`internal/registry`）

- [ ] 实现 `inline`（MySQL）与 `nacos` 双配置源加载，校验 `nacos_group` 必须命中 `platform_apps.allowed_nacos_groups`。
- [ ] 接入 Nacos `ListenConfig` 实时监听 `runtime.yaml`、`systemPromptSource` 与 MCP `schemaSource` 变更；按 `app_id` 合并平台 `models.yaml` 字典与托管网关目录构建独立 `*ai.Models`（不在目录层按 `allowed_models` 裁剪）。
- [ ] 支持平台级托管网关 `providers` 作为**唯一模型入口**（`apiKey`、`baseUrl`、`api` 与默认上下文窗口；业务模型凭据覆盖 `provider_configs` 已移除，引用未托管 provider 在 Profile 编译期直接拒绝）、`models.yaml` 纯规格字典匹配，以及冷启动 / `POST /admin/v1/models/sync` 拉取 `/v1/models`（失败时降级用 `models.yaml` 字典或缓存目录兜底，不阻塞启动）。
- [ ] 实现 `Nacos3xSkillAdapter`：
  - 宿主机物理缓存按 `(namespace, group, skill_name, version_hash)` 全局去重落盘为只读不可变目录，配合 `singleflight` 消除并发重复下载。
  - 在流量入口按 5 分钟 TTL 触发后台异步版本检查（stale-while-revalidate），并在配置预检发现缺失 Skill 时同步按需拉取一次。
- [ ] 实现 per-app 串行锁与代际号保护的 `Runtime` 原子切换、旧实例在途 Run 排空回收，以及 `POST /v1/configs/{id}/activate` 对当前已激活配置的幂等重入强制刷新。
- [ ] 实现冷启动分级兜底：Nacos 超时或坏配置回退 `platform_app_snapshots` 快照；冷启期 `optional: false` MCP 探针不可达时允许以 `degraded: true` 拉起并后台重连，仅在 `/runs` 入口对依赖该 MCP 的 Profile 返回 `503`。

### 2.4 沙箱工作区适配（`internal/sandbox`）

- [ ] 对接 ShellBerth 实现 `WorkspaceProvider`：按无歧义编码 `(app_id, user_id)` 映射租户账号并持久化至 `platform_sandbox_accounts`，进程内缓存短期 Bearer 令牌，后台定期回收超过 30 天未活跃的沉睡账号。
- [ ] 实现业务域只读 Skill 挂载：将当前 `app_id` 授权的不可变 Skill 视图以 `ReadOnly: true` 挂载至 `/workspace` 外部的 `/skills`（兼容不支持动态挂载的远端部署退回写入 `/workspace/.skills/` 且校验单文件 `<= 1 MiB`）。
- [ ] 落实沙箱边界防护：
  - 每次沙箱 Run 首次打开前与结算关闭后全量清空 `/workspace`（保留只读 `/official` 与 `/skills`）。
  - 在 `ReadFile` / `WriteFile` 入口做路径规范化与前缀校验，拦截 `..` 路径穿越与软链接逃逸。
  - 在 `stage_offload` 写入超过 `1 MiB` 的卸载文件时，自动切分临时分片写入并在沙箱内合并落盘。

### 2.5 会话编排、广播器与配额治理（`internal/service`、`internal/httpapi`）

- [ ] 实现无空闲 `Session` 驻留的按 Run 装载编排、多级并发限流（`max_qps`、`max_concurrent_runs`、单用户非沙箱并发上限 `3`、单用户沙箱并发上限 `1`）及 `daily_token_limit` 软上限前置拦截与轮间回写熔断。
- [ ] 实现 `RunBroadcaster`：单消费者异步差分 `MessageUpdate`、维护固定容量环形事件缓冲、管理 `120s` 默认超时的在线审批挂起表并落库 `platform_approval_logs`、在落账与沙箱清场完成后驱动发射 `run_settled`。
- [ ] 实现断线重连契约：合并已落盘主分支 `MessageEntry` 与内存首轮未落盘消息；`GET /v1/sessions/{id}/events` 校验 `run_id` 与游标，当 `after_event_id` 已被环形缓冲淘汰时返回 `410 Gone`（`cursor_expired`）。
- [ ] 实现 `svc.Drain` 优雅停机：先停新流量并立即 `Abort` 所有挂起审批会话，保留 `shutdownTimeout - 5s` 自然收尾窗口，截止前强停落账、清空在途沙箱 `/workspace` 后再关闭 `Registry` 与数据库连接。
- [ ] 按 [server-api.md](server-api.md) 完成全部 REST + SSE 路由、15s 心跳保活、统一错误码映射与端到端集成测试。

---

## 3. Phase 2 延后事项（不在 Phase 1 范围内）

- [ ] **文件上传与沙箱产物导出闭环**：开放用户文档/表格上传至沙箱输入目录，并在 Run 结算清空 `/workspace` 前将约定输出目录（如 `/workspace/out/`）自动持久化至 OSS，通过 `run_settled` 返回签名下载凭据。
- [ ] **多 MCP 工具 Schema 按需懒加载**：针对单 Profile 挂载 30~50+ 工具的场景，支持 Deferred Tool Loading 或绑定 Skill 按需激活工具定义，降低首轮 Prompt Token 开销。
- [ ] **Nacos 3.2+ MCP Registry 深度集成与观测大盘**：对接 Nacos MCP Registry 服务治理、下游 MCP 自动熔断探活与业务多维成本统计大盘。
