# MAgent Agent 中台 API 规范

本文档定义 MAgent Agent 中台服务的 HTTP/REST 与 SSE 接口契约。架构背景、隔离模型与数据库设计见 [server-design.md](server-design.md)。

> [!NOTE]
> 本文档面向 Phase 1 单实例部署形态。接口路径与载荷基于 [server-design.md](server-design.md) 及 `pkg/session` 公开类型定义，随服务端 `cmd/server` 与 `internal/httpapi` 落地同步演进。

## 1. 通用约定

### 1.1 鉴权与请求头

中台按调用方角色区分两套鉴权体系。

| 接口分组 | 路径前缀 | 必填请求头 | 说明 |
|-|-|-|-|
| 业务接口 | `/v1/*` | `Authorization: Bearer <app_token>`、`X-User-Id: <user_id>` | 由业务后端 BFF 携带，禁止在浏览器端暴露 `app_token` |
| 管理与运维接口 | `/admin/v1/*`、`/internal/v1/*` | `X-Admin-Token: <admin_secret>` | 仅限内网管理端或运维脚本调用 |
| 健康探针 | `/healthz`、`/readyz` | 无 | 供负载均衡与容器编排探活使用 |

业务接口支持传入可选请求头 `X-Trace-Id: <trace_id>` 用于全链路追踪。未传入时服务端自动生成并在响应头与错误体中回传。

### 1.2 统一错误格式与状态码

所有非 `2xx` 响应均返回统一 JSON 错误体。

```json
{
	"error": {
		"code": "session_busy",
		"message": "session is currently streaming",
		"trace_id": "tr_01J..."
	}
}
```

常见 HTTP 状态码映射如下。

| HTTP 状态码 | 典型 `error.code` | 触发场景 |
|-|-|-|
| `400 Bad Request` | `invalid_argument` | 缺少必填字段、JSON 格式错误或分页参数越界 |
| `401 Unauthorized` | `unauthorized` | 缺少或无效的 `app_token`、`X-Admin-Token` 或 `X-User-Id` |
| `403 Forbidden` | `forbidden` | 业务线已停用、Nacos Group 不在白名单、模型不在白名单或跨用户/跨业务访问会话 |
| `404 Not Found` | `not_found` | `app_id`、配置版本、`agent_id`、`session_id` 或 `tool_call_id` 不存在 |
| `409 Conflict` | `session_busy` / `approval_expired` / `approval_already_resolved` | 会话运行中重复 `/runs`（`session.ErrBusy`），或工具审批已超时/已提交 |
| `422 Unprocessable Entity` | `config_validation_failed` | YAML 语法错误、保留工具名冲突、禁用 `systemPromptFile` 或禁用 `transport: stdio` |
| `429 Too Many Requests` | `rate_limit_exceeded` / `quota_exceeded` | 触发 `max_qps` 并发限流或 `daily_token_limit` 日配额上限 |
| `500 Internal Server Error` | `internal_error` | 数据库异常或未预期内部错误 |

---

## 2. 流式对话、审批与断线续接时序

```mermaid
sequenceDiagram
    autonumber
    actor BFF as 业务前端 / BFF
    participant API as internal/httpapi + auth
    participant Svc as internal/service
    participant Sess as pkg/session
    participant MCP as 业务 MCP Server

    BFF->>API: POST /v1/sessions/{id}/runs (text/event-stream)
    API->>Svc: 鉴权并获取活跃 Session
    Svc->>Sess: 发起 Run，合并订阅通道与 approvalNotifyCh
    Sess-->>API: message_delta (增量输出)
    API-->>BFF: SSE event: message_delta

    Sess->>Svc: 命中高风险规则，Config.PromptHandler 挂起工具协程
    Svc-->>API: approvalNotifyCh 推送审批通知
    API-->>BFF: SSE event: approval_required (tool_call_id, tool_name, arguments)

    Note over BFF,API: 若 SSE 意外断开，后台 Run 不中止
    BFF->>API: GET /v1/sessions/{id} 检查 is_streaming
    BFF->>API: GET /v1/sessions/{id}/messages 拉取历史消息
    BFF->>API: GET /v1/sessions/{id}/events (携带 Last-Event-ID) 接续实时 SSE 流

    BFF->>API: POST /v1/sessions/{id}/approvals/{tool_call_id} {allow: true}
    API->>Svc: 唤醒挂起工具协程
    Svc->>MCP: 透传 X-User-Id / X-Trace-Id 调用工具
    MCP-->>Svc: 返回工具结果
    Svc-->>API: tool_end -> message_end -> run_settled
    API-->>BFF: SSE event: run_settled
```

---

## 3. 业务入驻与管理接口（`/admin/v1`）

### 3.1 开通业务线

- **接口**：`POST /admin/v1/apps`
- **请求体**：

```json
{
	"app_id": "after-sales-cn",
	"name": "国内售后客服",
	"allowed_models": ["deepseek-chat", "deepseek-reasoner"],
	"allowed_nacos_groups": ["after-sales-cn"],
	"max_qps": 50,
	"daily_token_limit": 10000000
}
```

- **响应**（`201 Created`）：明文 `app_token` 仅在创建与轮换时返回一次，服务端仅持久化其 SHA-256 哈希。

```json
{
	"app_id": "after-sales-cn",
	"name": "国内售后客服",
	"app_token": "magent_app_xxxxxxxxxxxxxxxx",
	"status": "active",
	"created_at": "2026-12-23T03:00:00Z"
}
```

### 3.2 查询已入驻业务列表

- **接口**：`GET /admin/v1/apps`
- **查询参数**：`status`（可选：`active` / `disabled`）、`page`（默认 `1`）、`page_size`（默认 `20`）。
- **响应**（`200 OK`）：返回业务档案数组及配额设置，不返回 `token_hash`。

```json
{
	"items": [
		{
			"app_id": "after-sales-cn",
			"name": "国内售后客服",
			"allowed_models": ["deepseek-chat"],
			"allowed_nacos_groups": ["after-sales-cn"],
			"active_config_id": 102,
			"max_qps": 50,
			"daily_token_limit": 10000000,
			"status": "active",
			"updated_at": "2026-12-23T03:10:00Z"
		}
	],
	"total": 1
}
```

### 3.3 更新业务配额与白名单

- **接口**：`PATCH /admin/v1/apps/{app_id}`
- **请求体**（所有字段均可选，按传入字段局部更新）：

```json
{
	"allowed_models": ["deepseek-chat"],
	"allowed_nacos_groups": ["after-sales-cn", "shared-tools"],
	"max_qps": 100,
	"daily_token_limit": 20000000,
	"status": "active"
}
```

- **响应**（`200 OK`）：返回更新后的业务档案。

### 3.4 轮换业务密钥

- **接口**：`POST /admin/v1/apps/{app_id}/rotate-token`
- **说明**：立即作废旧 `app_token` 并生成新密钥。业务线置为 `disabled` 或轮换密钥后，入口鉴权中间件立即拦截所有新 HTTP/SSE 请求（分别返回 `403` / `401`），已在后台执行的在途 `Run` 允许自然结算落盘。
- **响应**（`200 OK`）：

```json
{
	"app_id": "after-sales-cn",
	"app_token": "magent_app_yyyyyyyyyyyyyyyy",
	"rotated_at": "2026-12-23T03:20:00Z"
}
```

---

## 4. 业务配置与状态自查（`/v1/configs`）

同一 `app_id` 可保存多份配置版本，但同一时刻仅 `platform_apps.active_config_id` 指向的一份配置生效，不做多份 YAML 合并。

### 4.1 查看配置版本列表

- **接口**：`GET /v1/configs`
- **响应**（`200 OK`）：

```json
{
	"active_config_id": 102,
	"items": [
		{
			"id": 102,
			"name": "prod-v2",
			"config_mode": "nacos",
			"nacos_namespace": "prod",
			"nacos_group": "after-sales-cn",
			"nacos_data_id": "runtime.yaml",
			"created_at": "2026-12-23T03:05:00Z"
		},
		{
			"id": 101,
			"name": "inline-v1",
			"config_mode": "inline",
			"created_at": "2026-12-23T02:50:00Z"
		}
	]
}
```

### 4.2 创建配置记录

- **接口**：`POST /v1/configs`
- **请求体（`inline` 模式）**：

```json
{
	"name": "inline-v2",
	"config_mode": "inline",
	"config_yaml": "mcpServers:\n  order_api:\n    transport: http\n    url: http://order-mcp.internal:8080/mcp\n...",
	"activate": true
}
```

- **请求体（`nacos` 绑定模式）**：

```json
{
	"name": "nacos-prod",
	"config_mode": "nacos",
	"nacos_namespace": "prod",
	"nacos_group": "after-sales-cn",
	"nacos_data_id": "runtime.yaml",
	"activate": true
}
```

- **校验护栏**：
  - 校验 `nacos_group` 必须在 `platform_apps.allowed_nacos_groups` 白名单内。
  - 静态预检（YAML 语法、`allowed_models` 白名单、保留工具名 `load_skill`/`read_offload` 冲突、禁用 `systemPromptFile`、禁止 `transport: stdio`）作为阻断性校验；MCP 连通性探测结果仅作为状态/告警返回，不阻断配置保存或激活。
- **响应**（`201 Created`）：返回新建配置 ID、激活状态与装配出的工具摘要。

### 4.3 激活或回滚指定配置

- **接口**：`POST /v1/configs/{id}/activate`
- **说明**：重新校验目标配置并试构建新 `Runtime`，成功后原子切换并排空关闭旧 `Runtime`；静态校验失败时保留旧版本继续服务并返回 `422`。`inline` 模式支持切回历史 YAML 内容实现回滚；`nacos` 模式仅切换绑定的 Nacos 坐标，同坐标下的内容回滚在 Nacos 侧操作并自动热推。
- **响应**（`200 OK`）：

```json
{
	"active_config_id": 101,
	"agents": ["after-sales"],
	"tools": ["order_api__query", "order_api__refund", "load_skill"]
}
```

### 4.4 干跑预检配置

- **接口**：`POST /v1/configs/validate`
- **请求体**：传入 `config_id` 或 `config_yaml` 二选一。

```json
{
	"config_yaml": "..."
}
```

- **响应**（`200 OK`）：返回 `valid: true/false`、报错明细或最终装配出的工具与 Agent 清单，不修改 `active_config_id`。

### 4.5 查询当前运行状态

- **接口**：`GET /v1/runtime/status`
- **响应**（`200 OK`）：返回当前生效配置 ID、各 MCP Server 连通状态以及最近一次 Nacos 推送热更新失败信息。

```json
{
	"active_config_id": 102,
	"mcp_servers": [
		{
			"name": "order_api",
			"optional": false,
			"ready": true,
			"tool_count": 4
		}
	],
	"last_reload_error": ""
}
```

---

## 5. 能力、会话与对话执行（`/v1/agents`, `/v1/sessions`, `/v1/runs`）

### 5.1 列出可用 Agent Profile

- **接口**：`GET /v1/agents`
- **响应**（`200 OK`）：

```json
{
	"items": [
		{
			"agent_id": "after-sales",
			"model": "deepseek-chat",
			"tools": ["order_api__query", "order_api__refund", "load_skill"],
			"skills": ["refund-policy"]
		}
	]
}
```

### 5.2 创建会话

- **接口**：`POST /v1/sessions`
- **请求体**：

```json
{
	"agent_id": "after-sales",
	"title": "订单退款咨询"
}
```

- **响应**（`201 Created`）：

```json
{
	"session_id": "sess_01J...",
	"agent_id": "after-sales",
	"title": "订单退款咨询",
	"status": "active",
	"created_at": "2026-12-23T03:30:00Z"
}
```

### 5.3 查询历史会话列表

- **接口**：`GET /v1/sessions`
- **查询参数**：`status`（默认 `active`，可选 `archived`）、`page`、`page_size`。服务端按 `(app_id, X-User-Id)` 过滤归属权。
- **响应**（`200 OK`）：

```json
{
	"items": [
		{
			"session_id": "sess_01J...",
			"agent_id": "after-sales",
			"title": "订单退款咨询",
			"status": "active",
			"updated_at": "2026-12-23T03:35:00Z"
		}
	],
	"total": 1
}
```

### 5.4 查询会话运行态快照

- **接口**：`GET /v1/sessions/{id}`
- **说明**：字段直接映射 `pkg/session.State`，前端重连时可通过 `is_streaming` 判断后台是否仍有 Run 在执行。
- **响应**（`200 OK`）：

```json
{
	"session_id": "sess_01J...",
	"agent_id": "after-sales",
	"model": "deepseek-chat",
	"thinking_level": "off",
	"tools": ["order_api__query", "order_api__refund", "load_skill"],
	"leaf_id": "entry_01J...",
	"is_streaming": true,
	"pending_tool_calls": ["call_01J..."],
	"error_message": ""
}
```

### 5.5 获取会话历史消息

- **接口**：`GET /v1/sessions/{id}/messages`
- **说明**：返回主分支历史消息列表，供前端首屏恢复或断线重连后补齐上下文。
- **响应**（`200 OK`）：

```json
{
	"session_id": "sess_01J...",
	"messages": [
		{
			"role": "user",
			"content": [{ "type": "text", "text": "我要申请退款" }]
		},
		{
			"role": "assistant",
			"content": [{ "type": "text", "text": "请提供您的订单号。" }]
		}
	]
}
```

### 5.6 归档会话

- **接口**：`DELETE /v1/sessions/{id}`
- **说明**：将 `platform_sessions.status` 置为 `archived` 并释放内存中活跃 `Session` 实例。
- **响应**（`200 OK`）：`{ "session_id": "sess_01J...", "status": "archived" }`。

### 5.7 单轮一步直达执行

- **接口**：`POST /v1/runs`
- **说明**：一步完成会话创建与单轮流式对话，响应 `Content-Type: text/event-stream`。
  - 无论 `ephemeral` 为 `true` 或 `false`，服务端均分配 `session_id` 并通过响应头 `X-Session-Id`（以及 `approval_required` 事件载荷）返回。
  - `ephemeral: true`：使用内存 `Store`，不写数据库会话表，仅记录 `platform_usage_logs`；内存活跃池保留 `(session_id, app_id, user_id, ephemeral)` 元信息至本轮 Run 结算后释放，期间支持 `/events`（断线重连）、`/approvals/{tool_call_id}` 与 `/abort`，不支持查 `/messages` 与会话列表。
  - `ephemeral: false`（默认）：持久化会话，支持后续多轮对话与历史查询。
- **请求体**：

```json
{
	"agent_id": "after-sales",
	"input": {
		"text": "帮我查询订单 20261223001 的状态",
		"images": []
	},
	"ephemeral": true
}
```

### 5.8 发起多轮流式对话

- **接口**：`POST /v1/sessions/{id}/runs`
- **说明**：在已有会话上发起一轮对话，响应 `Content-Type: text/event-stream`。若当前会话正在运行，透传 `session.ErrBusy` 返回 `409 Conflict`。
- **请求体**：

```json
{
	"input": {
		"text": "帮我给这笔订单发起退款",
		"images": []
	}
}
```

### 5.9 断线重连订阅实时流

- **接口**：`GET /v1/sessions/{id}/events`
- **请求头 / 参数**：支持传入 `Last-Event-ID` 请求头或查询参数 `?after_event_id=<id>`。
- **说明**：只读订阅当前正在执行的 SSE 流，响应 `Content-Type: text/event-stream`。SSE 连接断开不会中止后台 Run，前端重连时应先查 `GET /v1/sessions/{id}` 与 `GET /messages` 恢复已落盘历史，再带 `Last-Event-ID` 订阅本接口，服务端会先补发缓冲窗口内错过的增量帧再接续实时流。

### 5.10 运行中插话纠偏与排队

- **接口**：
  - `POST /v1/sessions/{id}/steer`（映射 `Session.Steer`，当前轮工具执行后优先注入）
  - `POST /v1/sessions/{id}/followup`（映射 `Session.FollowUp`，当前 Run 结束后追加执行）
- **请求体**：

```json
{
	"input": {
		"text": "先核对物流状态再退款",
		"images": []
	}
}
```

- **响应**（`200 OK`）：

```json
{
	"disposition": "queued"
}
```

### 5.11 中止当前运行

- **接口**：`POST /v1/sessions/{id}/abort`
- **说明**：触发 `Session.Abort`，中止当前模型流或工具执行并结算本次 Run。
- **响应**（`200 OK`）：`{ "session_id": "sess_01J...", "aborted": true }`。

### 5.12 提交高风险工具审批结果

- **接口**：`POST /v1/sessions/{id}/approvals/{tool_call_id}`
- **说明**：唤醒被 `Config.PromptHandler` 挂起的高风险工具协程；挂起队列对 `tool_call_id` 做原子摘除，首次提交返回 `200 OK`；若已超时（服务端 fail-closed 自动拒绝）或已被处理，重复提交返回 `409 Conflict`（`approval_expired` / `approval_already_resolved`）；仅不存在的会话或 `tool_call_id` 返回 `404`。
- **请求体**：

```json
{
	"allow": true,
	"reason": "用户已在前端弹窗确认退款"
}
```

- **响应**（`200 OK`）：`{ "tool_call_id": "call_01J...", "allow": true }`。

---

## 6. 内部运维与健康探针

### 6.1 手动触发配置重载

- **接口**：`POST /internal/v1/apps/{app_id}/reload`
- **鉴权**：`X-Admin-Token`
- **说明**：强制拉取当前激活配置并执行预检与 `Runtime` 热切换，返回预检结果与最新 `active_config_id`。

### 6.2 存活与就绪探针

- **`GET /healthz`**：进程存活返回 `200 OK` `{ "status": "ok" }`。
- **`GET /readyz`**：检查 MySQL 连通性与核心依赖状态，全部就绪返回 `200 OK`，否则返回 `503 Service Unavailable`。

---

## 7. SSE 事件协议

流式接口（`POST /v1/runs`、`POST /v1/sessions/{id}/runs`、`GET /v1/sessions/{id}/events`）统一使用标准 Server-Sent Events 格式输出，每条业务事件包含递增的 `id`、`event` 与 `data` 字段。超过 **15 秒**无业务事件输出时，服务端发送一条注释心跳帧 `: ping\n\n` 保活（不占用事件 `id`）。

```text
id: 12
event: message_delta
data: {"delta":"正在为您查询订单...","thinking":""}

```

| 事件名 | 来源 | 说明 | 关键载荷字段 |
|-|-|-|-|
| `message_delta` | `session.MessageUpdate` | 增量推送 assistant 文本与 thinking 内容 | `delta`、`thinking` |
| `message_end` | `session.MessageEnd` | 单条消息已完整生成并落盘 | `role`、`content` |
| `tool_start` | `session.ToolExecutionStart` | 工具开始执行 | `tool_call_id`、`tool_name`、`arguments` |
| `tool_end` | `session.ToolExecutionEnd` | 工具执行结束 | `tool_call_id`、`tool_name`、`is_error`、`result` |
| `approval_required` | `Config.PromptHandler` 通知 | 高风险工具挂起等待用户确认 | `session_id`、`tool_call_id`、`tool_name`、`arguments`、`timeout_seconds` |
| `run_settled` | `session.AgentSettled` | 本次 Run 结算完成，标志当前 SSE 流结束 | `status`（`settled` / `aborted` / `error`）、`error`（可选） |
