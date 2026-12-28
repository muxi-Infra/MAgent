# MAgent Agent 中台 API 规范

本文档冻结 MAgent Agent 中台服务 Phase 1 的 HTTP/REST 与 SSE 接口契约，作为业务方 BFF、前端与中台服务端共同遵守的对接基准。架构选型与数据模型见 [server-design.md](server-design.md)，底层改造清单见 [server-todo.md](server-todo.md)。

---

## 1. 通用契约约定

### 1.1 鉴权体系与公共请求/响应头

中台按调用角色切分鉴权域，禁止浏览器前端直连中台或持有 `app_token`，所有终端用户请求须经业务后端 BFF 鉴权后代理转发。

| 接口分组 | 路径范围 | 必填请求头 | 说明 |
|-|-|-|-|
| **业务会话与执行接口** | `/v1/sessions*`、`/v1/runs*` | `Authorization: Bearer <app_token>`<br>`X-User-Id: <user_id>` | `X-User-Id` 为业务侧终端用户唯一标识（长度 `1..128`），作为会话归属、沙箱隔离与单用户并发限流的唯一依据 |
| **业务配置与能力只读接口** | `/v1/configs*`、`/v1/runtime/status`、`/v1/agents`、`/v1/skills`、`/v1/tools` | `Authorization: Bearer <app_token>` | 应用级管理与自查操作，豁免 `X-User-Id` |
| **平台管理接口** | `/admin/v1/*` | `X-Admin-Token: <admin_secret>` | 仅对内网管理端或运维工具开放 |
| **健康探针** | `/healthz`、`/readyz` | 无 | 供负载均衡与容器编排探活使用 |

公共链路与流式响应头约定如下：

- **`X-Trace-Id`（可选请求头 / 必返响应头）**：调用方传入时原样透传至日志、计量流水与下游 MCP；未传入时服务端自动生成并在所有 HTTP 响应头及错误 JSON 体中回传。
- **`X-Run-Id`（流式必返响应头）**：`POST /v1/runs` 与 `POST /v1/sessions/{id}/runs` 在建立 `200 OK` SSE 响应时必返本次分配的全局唯一 `run_id`；`GET /v1/sessions/{id}/events` 建立 `200 OK` SSE 响应时亦同步回传实际订阅的 `run_id`（便于调用方省略 `run_id` 查询参数时直接获知目标 Run）。
- **`X-Session-Id`（单轮直达必返响应头）**：`POST /v1/runs` 在响应头中额外返回自动分配的 `session_id`（含 `ephemeral: true` 场景）。
- **密钥轮换与停用即时边界**：调用 `rotate-token` 或将业务置为 `disabled` 后，入口中间件立即拦截所有新 HTTP 与 SSE 请求（分别返回 `401` 与 `403`）；已在后台运行中的在途 `Run` 允许自然结算落盘。

### 1.2 统一错误格式与状态码字典

所有非 `2xx` 响应（以及流式接口在尚未写出 `200 text/event-stream` 响应头前发生的准入拦截）统一返回 `application/json` 错误体：

```json
{
	"error": {
		"code": "session_busy",
		"message": "session sess_01J... already has an active run run_01J...",
		"trace_id": "tr_01J..."
	}
}
```

> [!IMPORTANT]
> **SSE 流式错误分界规则**：准入校验失败（鉴权、限流、配额、模型白名单、冷启必填 MCP 未就绪、会话忙）均在 HTTP 握手阶段直接返回下表对应的 `4xx/5xx` JSON。一旦 HTTP `200 OK`（`Content-Type: text/event-stream`）响应头已发出，运行期发生的模型报错、配额轮间熔断或用户中止均通过终态 SSE 事件 `run_settled`（`status: "error"` 或 `"aborted"`）下发，不再篡改 HTTP 状态码。

| HTTP 状态码 | `error.code` | 精确触发条件 |
|-|-|-|
| `400 Bad Request` | `invalid_argument` | JSON 语法错误、顶层非 JSON 对象（如 `null`）、含未定义字段或尾随多余内容、请求体超过 `16 MiB` 上限、缺少必填字段、`input` 中 `text` 与 `images` 同时为空、非法枚举值、游标非合法非负整数或分页参数越界 |
| `401 Unauthorized` | `unauthorized` | 缺失或无效的 `app_token`、`X-Admin-Token`，或会话接口缺失 `X-User-Id` |
| `403 Forbidden` | `forbidden` | 业务线处于 `disabled` 状态；`nacos_group` 未命中 `allowed_nacos_groups`；目标 Profile 模型未命中 `allowed_models`（含管理员撤回模型）；或跨 `app_id` / `X-User-Id` 越权访问会话与 Run |
| `404 Not Found` | `not_found` | 请求路径未匹配任何接口，或目标 `app_id`、配置 ID、`agent_id`、`session_id`、`run_id`、`tool_call_id` 不存在（含访问已结算释放的 `ephemeral` 会话历史） |
| `405 Method Not Allowed` | `method_not_allowed` | 路径存在但使用了不支持的 HTTP 方法 |
| `409 Conflict` | `conflict` | 资源冲突（如 `app_id` 已存在，或对已归档会话发起新一轮 `POST /v1/sessions/{id}/runs`） |
| `409 Conflict` | `session_busy` | 会话存在活跃在途 Run（含等待工具审批）时重复发起 `POST /runs` 或调用 `DELETE /v1/sessions/{id}` |
| `409 Conflict` | `agent_profile_unavailable` | 历史会话绑定的 `agent_id` 在当前最新激活配置中已被删除或重命名，需前端引导新建会话 |
| `409 Conflict` | `run_not_active` | 订阅 `/events`、调用 `/steer`、`/abort` 或提交审批时，目标会话无活跃 Run 或指定的 `run_id` 已结算结束 |
| `409 Conflict` | `approval_expired` | 提交审批时，该 `tool_call_id` 已超过 `120s` 窗口并由服务端 `fail-closed` 自动拒绝 |
| `409 Conflict` | `approval_already_resolved` | 同一 `(run_id, tool_call_id)` 重复提交审批结果 |
| `410 Gone` | `cursor_expired` | 调用 `GET /v1/sessions/{id}/events` 传入的 `Last-Event-ID` 或 `after_event_id` 已被 `RunBroadcaster` 内存环形缓冲覆盖淘汰，需客户端先拉快照再续流 |
| `422 Unprocessable Entity` | `config_validation_failed` | YAML 语法非法、引用未注册模型或缺失供应商凭据、保留工具名冲突、使用禁用的 `stdio`/`sse`/`file` 配置、Skill 重名或不存在、或激活时 `optional: false` MCP 连通性探针失败 |
| `422 Unprocessable Entity` | `invalid_endpoint_url` | `provider_configs.base_url` 或 `mcpServers.url` 命中回环、云元数据、中台内部中间件地址或未命中出站 SSRF 白名单 |
| `429 Too Many Requests` | `rate_limit_exceeded` | 超过业务级入口速率上限 `max_qps` |
| `429 Too Many Requests` | `concurrency_limit_exceeded` | 超过业务级总在途并发上限 `max_concurrent_runs`，或超过单用户 `(app_id, X-User-Id)` 非沙箱在途并发上限 `max_user_concurrent_runs`（默认 `3`） |
| `429 Too Many Requests` | `sandbox_concurrency_exceeded` | 同一 `(app_id, X-User-Id)` 已有 `1` 个在途沙箱 Run（`sandbox: true`）时并发发起第 2 个沙箱 Run |
| `429 Too Many Requests` | `quota_exceeded` | 当日累计已用 Token 已达到或超过业务 `daily_token_limit` |
| `500 Internal Server Error` | `internal_error` | 数据库、对象存储或未预期的服务端内部异常 |
| `503 Service Unavailable` | `mcp_unavailable` | 冷启动降级期间，目标 `agent_id` 依赖的 `optional: false` 业务 MCP 尚未恢复就绪 |
| `503 Service Unavailable` | `service_unavailable` | 服务处于停机排空阶段（`Draining`）或 `/readyz` 核心依赖未就绪 |

### 1.3 输入边界、限流配额与下游超时硬约束

1. **用户输入对象 `Input`（Phase 1 边界）**：
   - 仅接受 `text`（UTF-8 字符串）与 `images`（图片数组，单元素结构为 `{ "mime_type": "image/png", "data": "<base64>" }`）。
   - `text`（去除首尾空白后）与 `images` 不能同时为空，否则返回 `400 invalid_argument`。
   - **Phase 1 不支持传入通用文档附件，也不提供沙箱生成文件下载接口**（文件输入与产物导出划归 Phase 2）。
2. **四级限流与软上限日配额（Soft Quota）**：
   - **并发限流**：同时校验业务总并发 `max_concurrent_runs`、同用户非沙箱并发 `max_user_concurrent_runs`（默认 `3`）与同用户沙箱并发（固定 `1`）。处于在线审批挂起等待中的 Run 仍计入在途并发槽位。
   - **日配额软上限**：`daily_token_limit` 为业务保护软上限（含对话推理与 L2 摘要压缩 Token，按平台统一固定时区切日）。`/runs` 准入时若当日已消耗 `>= daily_token_limit` 直接返回 `429 quota_exceeded`；Run 执行期间每轮结束实时回写增量，一旦累计超限则在进入下一轮前熔断并以 `run_settled`（`status: "error"`, `stop_reason: "quota_exceeded"`）收尾，正在流式输出的那一轮允许自然完成（高并发入口下存在单轮超调窗口）。
3. **下游 MCP 平台硬上限**：
   - 单次 MCP 工具调用超时默认 `30s`，业务配置上限钳制为 `<= 60s`。
   - 单次 MCP HTTP 响应体硬上限 `5 MiB`，超限直接截断并作为工具执行错误返回给模型，不中断会话。

---

## 2. 流式对话、审批与断线恢复时序

```mermaid
sequenceDiagram
    autonumber
    actor BFF as 业务 BFF
    participant API as internal/httpapi
    participant Svc as internal/service + RunBroadcaster
    participant Sess as pkg/session
    participant MCP as 业务无状态 HTTP MCP

    BFF->>API: POST /v1/sessions/{id}/runs (Accept: text/event-stream)
    API->>Svc: 校验归属/配额/并发，分配 run_id，装载 Session
    API-->>BFF: 200 OK (Headers: X-Run-Id, X-Trace-Id)
    Svc->>Sess: 启动异步推理 (runCtx 与 HTTP 连接解耦)
    Sess-->>Svc: MessageUpdate
    Svc-->>API: 块级差分写入环形缓冲 -> event: message_delta (id: 1..N)
    API-->>BFF: SSE event: message_delta

    Sess->>Svc: 命中 ask 规则挂起 (默认 120s 超时)
    Svc-->>API: 登记 pending_approvals 并落库审计 -> event: approval_required
    API-->>BFF: SSE event: approval_required

    Note over BFF,API: 场景：客户端网络闪断或页面刷新（后台 Run 继续运行）
    BFF->>API: GET /v1/sessions/{id}/events?run_id=... (Last-Event-ID: 12)
    alt 游标仍在环形缓冲窗口内
        API-->>BFF: 200 OK 先补发缓冲增量帧，再接续实时 SSE 流
    else 断线过久游标已淘汰
        API-->>BFF: 410 Gone {"error":{"code":"cursor_expired"}}
        BFF->>API: GET /v1/sessions/{id} + GET /v1/sessions/{id}/messages 拉全量快照与最新 last_event_id
        BFF->>API: GET /v1/sessions/{id}/events?run_id=...&after_event_id=<last_event_id> 重新接续
    end

    BFF->>API: POST /v1/sessions/{id}/runs/{run_id}/approvals/{tool_call_id} {"allow":true}
    API->>Svc: 持久化审批决定并唤醒工具协程 -> 发出 tool_start
    Svc->>MCP: POST /mcp (注入托管服务间鉴权 + X-User-Id / X-Trace-Id)
    MCP-->>Svc: 工具执行结果 (<= 5 MiB)
    Svc-->>API: tool_end -> message_end -> (落账、Close Session、全量清场 /workspace、摘除 activeRuns)
    API-->>BFF: SSE event: run_settled
```

---

## 3. 业务入驻与管理接口（`/admin/v1`）

本组接口统一要求请求头 `X-Admin-Token: <admin_secret>`。

### 3.1 开通业务线

- **方法与路径**：`POST /admin/v1/apps`
- **说明**：创建业务档案并一次性返回明文 `app_token`（服务端仅存 SHA-256 哈希）。`provider_configs` 为可选字段（不传则自动使用平台 `server.yaml` 托管的全局网关凭据，传入则作为该业务线的专属覆盖）。业务提交的大模型 `provider_configs` 与下游 MCP 服务间认证凭据 `mcp_configs` 均由中台使用主密钥加密落库（密文带 `v1:` 版本前缀），严禁通过环境变量占位符读取宿主机密钥。
- **请求体**：

```json
{
	"app_id": "after-sales-cn",
	"name": "国内售后客服",
	"allowed_models": ["openai/deepseek-chat", "openai/deepseek-reasoner"],
	"provider_configs": {
		"openai": {
			"api_key": "sk-xxxxxxxxxxxxxxxx",
			"base_url": "https://api.deepseek.com/v1"
		}
	},
	"mcp_configs": {
		"order_api": {
			"bearer_token": "mcp_svc_secret_xxxxxx",
			"headers": {
				"X-Caller-App": "magent-platform"
			}
		}
	},
	"allowed_nacos_groups": ["after-sales-cn"],
	"max_qps": 50,
	"max_concurrent_runs": 100,
	"max_user_concurrent_runs": 3,
	"daily_token_limit": 10000000
}
```

- **字段默认值与约束**：
  - `allowed_nacos_groups`：省略或为空时默认设为 `[app_id]`。
  - `max_user_concurrent_runs`：省略时默认 `3`（须 `>= 1` 且 `<= max_concurrent_runs`）。
  - `mcp_configs`：键名对应 `runtime.yaml` 中 `mcpServers` 的服务别名；`bearer_token`（自动组装为出站 `Authorization: Bearer <token>`）与自定义静态 `headers` 均可选，调用下游 MCP 时由中台自动解密注入。
- **响应**（`201 Created`）：

```json
{
	"app_id": "after-sales-cn",
	"name": "国内售后客服",
	"app_token": "magent_app_xxxxxxxxxxxxxxxx",
	"status": "active",
	"created_at": "2026-12-25T10:00:00Z"
}
```

### 3.2 查询已入驻业务列表

- **方法与路径**：`GET /admin/v1/apps`
- **查询参数**：`status`（可选：`active` / `disabled`）、`page`（默认 `1`）、`page_size`（默认 `20`，最大 `100`）。
- **响应**（`200 OK`）：所有托管密钥严格脱敏，仅返回存在性布尔标记与非敏感 Header 键名列表。

```json
{
	"items": [
		{
			"app_id": "after-sales-cn",
			"name": "国内售后客服",
			"allowed_models": ["openai/deepseek-chat", "openai/deepseek-reasoner"],
			"provider_configs": {
				"openai": {
					"has_api_key": true,
					"base_url": "https://api.deepseek.com/v1"
				}
			},
			"mcp_configs": {
				"order_api": {
					"has_bearer_token": true,
					"header_keys": ["X-Caller-App"]
				}
			},
			"allowed_nacos_groups": ["after-sales-cn"],
			"active_config_id": 102,
			"max_qps": 50,
			"max_concurrent_runs": 100,
			"max_user_concurrent_runs": 3,
			"daily_token_limit": 10000000,
			"status": "active",
			"updated_at": "2026-12-25T10:10:00Z"
		}
	],
	"total": 1
}
```

### 3.3 修改业务配置、配额或启停状态

- **方法与路径**：`PATCH /admin/v1/apps/{app_id}`
- **局部更新语义**：
  - 顶层未传入的字段保持原值不变。
  - 更新 `provider_configs`、`mcp_configs`、`allowed_nacos_groups` 或 `status` 时，服务端在 per-app 串行锁内联动重建并原子切换 `Runtime`。
  - 更新 `allowed_models`、限流参数或 `daily_token_limit` 立即在准入层生效，不中断或重建现有 `Runtime`。
- **请求体示例**：

```json
{
	"allowed_models": ["openai/deepseek-chat"],
	"mcp_configs": {
		"order_api": {
			"bearer_token": "mcp_svc_secret_rotated_yyyy"
		}
	},
	"max_concurrent_runs": 200,
	"max_user_concurrent_runs": 3,
	"daily_token_limit": 20000000,
	"status": "active"
}
```

- **响应**（`200 OK`）：返回与 `3.2` 单元素结构一致的脱敏业务档案。

### 3.4 轮换业务访问令牌

- **方法与路径**：`POST /admin/v1/apps/{app_id}/rotate-token`
- **说明**：立即作废旧 `app_token` 并返回一次性新明文令牌。
- **响应**（`200 OK`）：

```json
{
	"app_id": "after-sales-cn",
	"app_token": "magent_app_yyyyyyyyyyyyyyyy",
	"rotated_at": "2026-12-25T10:20:00Z"
}
```

### 3.5 手动同步平台模型目录

- **方法与路径**：`POST /admin/v1/models/sync`
- **说明**：立即从所有配置了 `syncModels: true` 的平台托管网关（`/v1/models`）拉取最新可用模型 ID，结合本地 `models.yaml` 规格字典与网关默认窗口完成规格匹配，更新平台内存模型目录并刷新受影响业务线的 `*ai.Models`。若上游网关不可达，返回同步失败明细并保持现有有效目录不变。
- **响应**（`200 OK`）：

```json
{
	"providers": {
		"mu-xi": {
			"synced": 25,
			"matched_catalog": 18,
			"fallback_default": 7
		}
	},
	"synced_at": "2026-12-28T14:40:00Z"
}
```

---

## 4. 业务配置与运行状态接口（`/v1/configs`, `/v1/runtime/status`）

本组接口使用 `Authorization: Bearer <app_token>` 鉴权，豁免 `X-User-Id`。同一业务线可保留多份配置记录，同一时刻仅 `active_config_id` 指向的 1 份配置生效。

### 4.1 查询配置版本列表

- **方法与路径**：`GET /v1/configs`
- **查询参数**：`page`（默认 `1`）、`page_size`（默认 `20`，最大 `100`）。
- **响应**（`200 OK`）：业务线尚未激活任何配置时，顶层仍恒定返回 `"active_config_id": null`（不省略该字段）；无配置记录时 `items` 恒为 `[]`。

```json
{
	"active_config_id": 102,
	"items": [
		{
			"id": 102,
			"name": "nacos-prod",
			"config_mode": "nacos",
			"nacos_namespace": "prod",
			"nacos_group": "after-sales-cn",
			"nacos_data_id": "runtime.yaml",
			"created_at": "2026-12-25T10:05:00Z"
		},
		{
			"id": 101,
			"name": "inline-v1",
			"config_mode": "inline",
			"created_at": "2026-12-25T09:50:00Z"
		}
	],
	"total": 2
}
```

### 4.2 创建配置记录

- **方法与路径**：`POST /v1/configs`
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

- **请求体（`inline` 上传模式）**：

```json
{
	"name": "inline-v2",
	"config_mode": "inline",
	"config_yaml": "mcpServers:\n  order_api:\n    transport: http\n    url: http://order-mcp.internal:8080/mcp\n    tools:\n      - name: query\n        description: 查询订单详情\n        inputSchema:\n          type: object\n          properties:\n            order_id: { type: string }\n          required: [order_id]\n...",
	"activate": true
}
```

- **阻断性预检规则（失败返回 `422` 或 `403`）**：
  1. **Nacos 越权校验**：`nacos_group`（含主配置、`systemPromptSource`、`schemaSource`、`skillSources`）必须全部在 `allowed_nacos_groups` 内，否则返回 `403 forbidden`。
  2. **MCP 协议与 Schema 校验**：仅允许 `transport: http`（禁用 `stdio`、`sse`），`url` 须通过 SSRF 白名单校验；每个 `mcpServers.<alias>` 必须内联声明 `tools` Schema 列表或绑定有效的 Nacos `schemaSource`；`forwardHeaders` 严禁包含 `Authorization`。
  3. **模型与工具冲突校验**：Profile 声明的 `<provider>/<model>` 须同时存在于平台有效模型目录（含网关 `/v1/models` 同步模型与 `models.yaml` 静态模型）及 `allowed_models`，且平台全局 `providers` 或业务 `provider_configs` 至少有一方为该 `provider` 提供有效 `api_key`；禁止自定义工具占用全局保留名（`load_skill`、`read_offload`、`grep_offload`）及开启 `sandbox: true` 时的沙箱保留名（`bash`、`read_file`、`write_file`、`stage_offload`）；禁用本地文件路径字段 `systemPromptFile` 与 `from: file`。
  4. **Skill 存在性与按需同步**：公共与私有 Skill 禁止重名；若本地缓存缺失配置引用的 Skill，预检自动触发一次 Nacos Skill Registry 同步拉取，仍不存在则返回 `422`。
  5. **激活期连通性探针**：当 `activate: true` 时，并行探测所有 MCP Server 连通性；任一 `optional: false` MCP 探针失败将直接阻断激活并返回 `422 config_validation_failed`。
- **响应**（`201 Created`）：

```json
{
	"id": 102,
	"name": "nacos-prod",
	"config_mode": "nacos",
	"activated": true,
	"active_config_id": 102,
	"agents": ["after-sales"],
	"tools": ["order_api__query", "order_api__refund", "load_skill", "read_offload", "grep_offload"]
}
```

### 4.3 激活、回滚或强制刷新配置

- **方法与路径**：`POST /v1/configs/{id}/activate`
- **行为契约**：
  - **版本切换与回滚**：将指定历史配置 `{id}` 重新做完整预检与 `optional: false` MCP 探针校验，通过后原子切换为当前 `active_config_id` 并更新 `last_known_good` 快照，旧 `Runtime` 等待在途 Run 排空后释放。
  - **幂等重入强制刷新**：允许对当前已生效的 `active_config_id` 再次调用本接口。重入调用会立即重拉 Nacos 配置与 `schemaSource`、绕过 5 分钟 TTL 立即核验同步最新 `skillSources`、重新执行 MCP 连通性探针并重建 `Runtime`。
- **响应**（`200 OK`）：

```json
{
	"active_config_id": 102,
	"agents": ["after-sales"],
	"tools": ["order_api__query", "order_api__refund", "load_skill", "read_offload", "grep_offload"]
}
```

### 4.4 干跑预检配置

- **方法与路径**：`POST /v1/configs/validate`
- **说明**：传入已保存的 `config_id` 或待测 `config_yaml`（严格二选一：两字段同时传入（即使 `config_yaml` 为空串）或同时缺省均返回 `400 invalid_argument`），执行与激活完全一致的静态预检与 MCP 连通性探测，但不修改 `active_config_id`、不影响线上流量。校验未通过时仍返回 `200 OK` 并在 `errors` 数组中列出结构化原因（仅入参格式本身非法时返回 `400`）。
- **请求体**：

```json
{
	"config_yaml": "..."
}
```

- **响应**（`200 OK`）：

```json
{
	"valid": true,
	"agents": ["after-sales"],
	"tools": ["order_api__query", "order_api__refund", "load_skill", "read_offload", "grep_offload"],
	"errors": []
}
```

### 4.5 查询当前运行时健康状态

- **方法与路径**：`GET /v1/runtime/status`
- **说明**：返回当前生效配置、冷启动降级标记、各 MCP Server 实时就绪状态以及配置、提示词、MCP Schema 和 Skill 最近一次后台同步的错误信息。
- **响应**（`200 OK`）：

```json
{
	"active_config_id": 102,
	"degraded": false,
	"config_source": "live",
	"mcp_servers": [
		{
			"name": "order_api",
			"optional": false,
			"ready": true,
			"tool_count": 2
		}
	],
	"last_reload_error": "",
	"prompt_sync_error": "",
	"schema_sync_error": "",
	"skill_sync_error": ""
}
```

- **关键字段枚举**：
  - `config_source`：`"live"`（实时源正常装配）、`"snapshot"`（冷启动因 Nacos 故障回退至 MySQL `last_known_good` 快照）或 `"none"`（业务尚未激活任何配置或冷启降级亦无可用快照）。
  - `degraded`：当 `config_source == "snapshot"`，或冷启动期存在 `optional: false` 的 MCP Server `ready == false` 时为 `true`；全部恢复后自动置回 `false`。

---

## 5. 能力、会话与对话执行接口

`/v1/agents`、`/v1/skills`、`/v1/tools` 仅需 `Authorization: Bearer <app_token>`；其余 `/v1/sessions*` 与 `/v1/runs*` 接口必须同时携带 `X-User-Id`。

### 5.1 列出可用 Agent Profile

- **方法与路径**：`GET /v1/agents`
- **响应**（`200 OK`）：

```json
{
	"items": [
		{
			"agent_id": "after-sales",
			"description": "国内售后订单查询与退款助手",
			"provider": "openai",
			"model": "deepseek-chat",
			"sandbox": false,
			"ready": true,
			"tools": ["order_api__query", "order_api__refund", "load_skill", "read_offload", "grep_offload"],
			"skills": ["refund-policy"]
		}
	]
}
```

### 5.2 列出可用 Skill

- **方法与路径**：`GET /v1/skills`
- **响应**（`200 OK`）：`scope` 取值为 `"public"`（平台公共）或 `"private"`（业务 Nacos 私有）。

```json
{
	"items": [
		{
			"name": "refund-policy",
			"description": "售后退款判断规范与流程",
			"scope": "private",
			"source": "nacos"
		}
	]
}
```

### 5.3 列出可用 Tool

- **方法与路径**：`GET /v1/tools`
- **响应**（`200 OK`）：`source` 取值为 `"builtin"`（内置元工具）、`"platform"`（平台公共 Go 工具）、`"mcp"`（业务 MCP 工具）或 `"sandbox"`（沙箱工具，含 `bash`、`read_file`、`write_file`、`stage_offload`）。

```json
{
	"items": [
		{
			"name": "order_api__refund",
			"description": "向订单系统发起退款申请",
			"scope": "private",
			"source": "mcp"
		},
		{
			"name": "read_offload",
			"description": "按行分页回读已卸载至 OSS 的超长工具输出",
			"scope": "public",
			"source": "builtin"
		},
		{
			"name": "grep_offload",
			"description": "在已卸载至 OSS 的超长工具输出中按模式检索匹配行",
			"scope": "public",
			"source": "builtin"
		},
		{
			"name": "stage_offload",
			"description": "将已卸载至 OSS 的超长输出按需分片直传至沙箱 /workspace 供脚本处理",
			"scope": "public",
			"source": "sandbox"
		}
	]
}
```

### 5.4 创建持久化会话

- **方法与路径**：`POST /v1/sessions`
- **说明**：校验 `agent_id` 在当前激活配置中存在，原子写入 `sessions` 与 `platform_sessions` 表，不提前分配沙箱资源。`title` 可选（默认空字符串，最多 `255` 字符）。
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
	"created_at": "2026-12-25T10:30:00Z"
}
```

### 5.5 分页查询用户会话列表

- **方法与路径**：`GET /v1/sessions`
- **查询参数**：`status`（默认 `active`，可选 `archived`）、`page`（默认 `1`）、`page_size`（默认 `20`，最大 `100`）。仅返回归属当前 `(app_id, X-User-Id)` 的持久化会话（不含 `ephemeral` 会话）。
- **响应**（`200 OK`）：

```json
{
	"items": [
		{
			"session_id": "sess_01J...",
			"agent_id": "after-sales",
			"title": "订单退款咨询",
			"status": "active",
			"created_at": "2026-12-25T10:30:00Z",
			"updated_at": "2026-12-25T10:35:00Z"
		}
	],
	"total": 1
}
```

### 5.6 查询单会话运行态快照

- **方法与路径**：`GET /v1/sessions/{id}`
- **说明**：用于页面刷新、跨端打开或 `410 cursor_expired` 后的状态恢复。当会话无在途 Run 时，`is_streaming` 为 `false`，`active_run_id` 为 `""`，`last_event_id` 为 `0`，`streaming_message` 为 `null`，`pending_approvals` 为 `[]`。
- **响应**（`200 OK`）：

```json
{
	"session_id": "sess_01J...",
	"agent_id": "after-sales",
	"provider": "openai",
	"model": "deepseek-chat",
	"thinking_level": "off",
	"tools": ["order_api__query", "order_api__refund", "load_skill", "read_offload", "grep_offload"],
	"leaf_id": "entry_01J...",
	"is_streaming": true,
	"active_run_id": "run_01J...",
	"last_event_id": 12,
	"streaming_message": {
		"role": "assistant",
		"content": [{ "type": "text", "text": "正在核对您的订单..." }]
	},
	"pending_tool_calls": ["call_01J..."],
	"pending_approvals": [
		{
			"run_id": "run_01J...",
			"tool_call_id": "call_01J...",
			"tool_name": "order_api__refund",
			"arguments": { "order_id": "20261223001" },
			"timeout_seconds": 120,
			"expires_at": "2026-12-25T10:38:00Z"
		}
	],
	"error_message": ""
}
```

### 5.7 分页获取会话历史消息

- **方法与路径**：`GET /v1/sessions/{id}/messages`
- **查询参数**：
  - `limit`：单页条数，默认 `50`，范围 `1..200`。
  - `before_id`：可选，向上翻页游标（传入上一页返回的首条消息 `entry_id`）。不传表示获取最新一页（含在途 Run 尚未落盘的首轮内存消息）。
- **返回顺序与对齐约定**：
  - 返回的 `messages` 数组内部按时间**正序**排列（可直接渲染对话流），`has_more: true` 表示更早之前仍有历史记录，取 `messages[0].entry_id` 作为下一次请求的 `before_id` 即可向上翻页。
  - 直接回溯主分支原始 `MessageEntry`，不受 L2 上下文摘要压缩影响，早期对话气泡不会丢失。
  - 若当前会话有活跃在途 Run，最新一页自动返回对齐游标 `active_run_id` 与 `after_event_id`（对应快照采集时刻的 `last_event_id`）。
- **响应**（`200 OK`）：

```json
{
	"session_id": "sess_01J...",
	"active_run_id": "run_01J...",
	"after_event_id": 12,
	"has_more": false,
	"messages": [
		{
			"entry_id": "entry_01J001",
			"role": "user",
			"content": [{ "type": "text", "text": "我要申请退款" }],
			"created_at": "2026-12-25T10:35:01Z"
		},
		{
			"entry_id": "entry_01J002",
			"role": "assistant",
			"content": [{ "type": "text", "text": "请提供您的订单号。" }],
			"created_at": "2026-12-25T10:35:04Z"
		}
	]
}
```

### 5.8 归档会话

- **方法与路径**：`DELETE /v1/sessions/{id}`
- **说明**：
  - 若会话仍有活跃在途 Run（含等待审批），拒绝归档并返回 `409 session_busy`，调用方须先调用 `/abort` 等待结算后再归档。
  - 归档成功后将 `platform_sessions.status` 置为 `archived`（幂等：对已归档会话重复调用仍返回 `200 OK`），并清理该会话在 OSS `OffloadStore` 下 `<app_id>/<session_id>/` 前缀的全部卸载对象。已归档会话不允许再发起 `POST /v1/sessions/{id}/runs`（返回 `409 Conflict`）。
- **响应**（`200 OK`）：

```json
{
	"session_id": "sess_01J...",
	"status": "archived"
}
```

### 5.9 单轮一步直达执行

- **方法与路径**：`POST /v1/runs`
- **说明**：一步完成会话初始化并发起首轮流式推理。成功通过准入后返回 `200 OK`（`Content-Type: text/event-stream`），并在响应头回传 `X-Session-Id`、`X-Run-Id`、`X-Trace-Id`。
- **请求体**：

```json
{
	"agent_id": "after-sales",
	"title": "快速订单查询",
	"ephemeral": true,
	"input": {
		"text": "帮我查询订单 20261223001 的状态",
		"images": []
	}
}
```

- **`ephemeral` 模式能力对照表**：

| 行为维度 | `ephemeral: false`（默认） | `ephemeral: true`（单轮无痕模式） |
|-|-|-|
| 会话与消息落库（`sessions` / `entries`） | 持久化写入 MySQL | 纯内存 `Store`，不写 MySQL 会话表 |
| Run 状态与计量落库（`platform_runs` / `usage_logs` / `approval_logs`） | 持久化写入 | 持久化写入 |
| Run 运行期间调用 `/events`、`/steer`、`/abort`、`/approvals` | 支持 | 支持 |
| Run 结算后继续发起下一轮 `/sessions/{id}/runs` 或查 `/messages` | 支持 | 不支持（返回 `404 not_found`） |

### 5.10 在已有会话上发起新一轮对话

- **方法与路径**：`POST /v1/sessions/{id}/runs`
- **说明**：按 Run 装载已有持久化会话并开启流式输出，响应头返回 `X-Run-Id` 与 `X-Trace-Id`。服务端在完成账单落库、`Session.Close()`、沙箱 `/workspace` 全量清场并移出 `activeRuns` 后才发出 `run_settled` 事件（同时对极短窗口内紧接到达的下轮请求做收尾等待屏障，避免前端收到 `run_settled` 立即发下轮消息时误触 `409`）。
- **准入拦截契约**：
  - 当前会话正在执行或挂起审批：返回 `409 session_busy`。
  - 会话已归档：返回 `409 Conflict`。
  - 历史会话绑定的 `agent_id` 在当前生效配置中已下线：返回 `409 agent_profile_unavailable`。
  - 历史会话自动跟随当前 `AgentProfile` 最新配置的模型；若该模型已被管理员移出 `allowed_models`：返回 `403 forbidden`。
  - 冷启动降级期间该 `agent_id` 依赖的 `optional: false` MCP 尚未恢复：返回 `503 mcp_unavailable`。
  - 命中速率、总并发、单用户非沙箱并发（`3`）、单用户沙箱并发（`1`）或日配额上限：返回对应 `429` 错误码。
- **请求体**：

```json
{
	"input": {
		"text": "帮我给这笔订单发起退款",
		"images": []
	}
}
```

### 5.11 断线重连只读订阅事件流

- **方法与路径**：`GET /v1/sessions/{id}/events`
- **查询参数与请求头**：
  - `run_id`（查询参数，推荐必传）：目标订阅的 `run_id`；省略时默认绑定当前会话正在执行的 `active_run_id`。
  - 游标参数（可选）：优先读取查询参数 `?after_event_id=<int>`，未传该查询参数时才回退读取标准请求头 `Last-Event-ID: <int>`；显式传入空值（如 `?after_event_id=`）或非合法非负整数一律返回 `400 invalid_argument`；两者均未传或为 `0` 时从当前环形缓冲最早可用帧开始推送（若缓冲尚未溢出则从 `id: 1` 开始）。
- **精确状态机契约**：
  1. **会话无活跃 Run 或 `run_id` 已结算结束**：返回 `409 run_not_active`（客户端此时直接调 `GET /v1/sessions/{id}/messages` 读取完整落盘结果即可）。
  2. **游标命中环形缓冲窗口**：返回 `200 OK`（`Content-Type: text/event-stream`，响应头附带 `X-Run-Id` 与 `X-Trace-Id`），先按序补发 `id > after_event_id` 的全部缓冲事件，随后无缝切换至实时推流直至 `run_settled`。
  3. **游标早于环形缓冲保留的最老事件（缓冲已溢出覆盖）**：返回 `410 cursor_expired`。客户端标准恢复流程为：
     - 调用 `GET /v1/sessions/{id}/messages` 获取已完成的轮次消息；
     - 调用 `GET /v1/sessions/{id}` 获取当前正在生成的半成品 `streaming_message`、`pending_approvals` 与最新 `last_event_id`；
     - 携带 `run_id` 与 `after_event_id=<last_event_id>` 重新订阅本接口。

### 5.12 运行中插话纠偏

- **方法与路径**：`POST /v1/sessions/{id}/steer`
- **说明**：向当前活跃 Run 注入高优先级纠偏消息（在当前轮工具执行完毕后立即消费并复用当前 Run 的 SSE 流输出）。中台不提供跨轮排队 `/followup` 接口，下一轮独立提问统一在收到 `run_settled` 后调用 `POST /v1/sessions/{id}/runs`。会话无活跃 Run 时返回 `409 run_not_active`。
- **请求体**：

```json
{
	"input": {
		"text": "先核对物流签收状态，未签收再发起退款",
		"images": []
	}
}
```

- **响应**（`200 OK`）：

```json
{
	"session_id": "sess_01J...",
	"run_id": "run_01J...",
	"disposition": "queued"
}
```

### 5.13 中止当前运行

- **方法与路径**：`POST /v1/sessions/{id}/abort`
- **说明**：取消当前活跃 Run 的 `runCtx`（同时立即唤醒任何挂起中的在线审批并记为 `aborted`），驱动后台结算落账并向 SSE 订阅端发出 `run_settled`（`status: "aborted"`）。若当前无活跃 Run，返回 `409 run_not_active`。
- **响应**（`200 OK`）：

```json
{
	"session_id": "sess_01J...",
	"run_id": "run_01J...",
	"aborted": true
}
```

### 5.14 提交高风险工具在线审批决定

- **方法与路径**：`POST /v1/sessions/{id}/runs/{run_id}/approvals/{tool_call_id}`
- **说明**：对指定 `(session_id, run_id, tool_call_id)` 挂起的高风险工具提交用户放行或拒绝决定，结果同步落库 `platform_approval_logs`。
- **状态码判定矩阵**：
  - `200 OK`：该审批处于待决窗口内（默认 `120s`），首次成功受理并唤醒工具协程。
  - `404 not_found`：`session_id` 不存在，或该 `run_id` 下从未产生过此 `tool_call_id` 审批请求。
  - `409 run_not_active`：目标 `run_id` 已整体结算或被中止。
  - `409 approval_expired`：目标审批已超过 `120s` 超时窗口，已被服务端按 `fail-closed` 自动拒绝。
  - `409 approval_already_resolved`：该 `tool_call_id` 此前已完成人工审批提交，禁止重复覆盖。
- **请求体**：

```json
{
	"allow": true,
	"reason": "用户已在前端弹窗确认退款金额无误"
}
```

- **响应**（`200 OK`）：

```json
{
	"run_id": "run_01J...",
	"tool_call_id": "call_01J...",
	"allow": true,
	"decided_at": "2026-12-25T10:36:15Z"
}
```

---

## 6. 健康探针接口

- **`GET /healthz`**：进程存活探针，固定返回 `200 OK` `{ "status": "ok" }`。
- **`GET /readyz`**：就绪探针，检查 MySQL 连通性、核心配置池初始化完成且进程未处于停机排空（`Draining`）状态；就绪返回 `200 OK` `{ "status": "ready" }`，否则返回 `503 Service Unavailable`。

---

## 7. SSE 事件协议（冻结 v1 载荷）

### 7.1 帧编码、心跳与时序不变量

1. **标准帧格式**：所有流式端点（`POST /v1/runs`、`POST /v1/sessions/{id}/runs`、`GET /v1/sessions/{id}/events`）输出 UTF-8 编码的标准 SSE 文本流。每条业务帧严格包含 `id`（当前 `run_id` 内从 `1` 开始单调连续递增的正整数）、`event` 与单行 JSON `data`，以 `\n\n` 结尾。
2. **保活心跳**：连接空闲超过 **15 秒**无业务事件产生时，服务端写出注释帧 `: ping\n\n`（不分配事件 `id`，不计入环形缓冲）。
3. **严格时序不变量**：
   - 无需审批的工具：`tool_start` -> `tool_end`。
   - 命中 `ask` 审批规则的工具：必定先发出 `approval_required`；若用户放行（`allow: true`），再发出 `tool_start` -> `tool_end`；若用户拒绝或 `120s` 超时（`allow: false`），不发出 `tool_start`，直接将拒绝说明作为工具失败结果交由模型总结。
   - `run_settled` 恒为单次 `run_id` 的最后一条业务事件；收到 `run_settled` 后服务端主动关闭当前 HTTP 响应流，且保证此时会话已解除锁定、可立即受理下一轮 `POST /v1/sessions/{id}/runs`。

### 7.2 事件类型总表

| `event` 名称 | 语义说明 |
|-|-|
| `message_delta` | Assistant 流式增量块（文本片段、推理思考片段或工具调用参数片段） |
| `message_end` | 单条完整消息生成完毕（用户消息、Assistant 回复或工具结果消息） |
| `tool_start` | 工具通过校验/审批，正式开始执行 |
| `tool_end` | 工具执行完毕并返回结果（含超长输出卸载后的预览文本） |
| `approval_required` | 高风险工具挂起，等待前端在 `timeout_seconds`（默认 `120` 秒）内确认 |
| `run_settled` | 本次 Run 完成账单结算与资源释放，携带终态、汇总 Token 用量与可选错误信息 |

### 7.3 各事件 `data` JSON 载荷规范

#### 1) `message_delta`

`content_type` 取值为 `"text"`、`"thinking"` 或 `"tool_call"`：

```text
id: 1
event: message_delta
data: {"run_id":"run_01J...","message_id":"msg_01J...","turn_index":0,"block_index":0,"content_type":"text","delta":"正在为您核实订单...","thinking":"","tool_call":null}

```

当 `content_type` 为 `"tool_call"` 时，`tool_call` 字段携带 `{ "id": "call_01J...", "name": "order_api__refund", "arguments_delta": "{\"order_id\":" }`。

#### 2) `message_end`

```text
id: 8
event: message_end
data: {"run_id":"run_01J...","message_id":"msg_01J...","turn_index":0,"role":"assistant","content":[{"type":"text","text":"正在为您发起退款申请。"},{"type":"tool_call","id":"call_01J...","name":"order_api__refund","arguments":{"order_id":"20261223001"}}]}

```

#### 3) `approval_required`

```text
id: 9
event: approval_required
data: {"run_id":"run_01J...","session_id":"sess_01J...","tool_call_id":"call_01J...","tool_name":"order_api__refund","arguments":{"order_id":"20261223001"},"timeout_seconds":120,"expires_at":"2026-12-25T10:38:00Z"}

```

#### 4) `tool_start`

```text
id: 10
event: tool_start
data: {"run_id":"run_01J...","tool_call_id":"call_01J...","tool_name":"order_api__refund","arguments":{"order_id":"20261223001"}}

```

#### 5) `tool_end`

```text
id: 11
event: tool_end
data: {"run_id":"run_01J...","tool_call_id":"call_01J...","tool_name":"order_api__refund","is_error":false,"result":[{"type":"text","text":"退款单 RF2026122509 已受理"}]}

```

#### 6) `run_settled`

- `status` 枚举：`"settled"`（正常完成）、`"aborted"`（调用 `/abort` 或停机中止）、`"error"`（模型故障、达到 `maxTurns` 上限或触发 `quota_exceeded` 轮间配额熔断）。
- `usage` 为本次 Run 内所有对话推理与 L2 摘要压缩轮次的实耗累加值。

```text
id: 18
event: run_settled
data: {"run_id":"run_01J...","session_id":"sess_01J...","status":"settled","stop_reason":"end_turn","leaf_id":"entry_01J006","usage":{"input_tokens":1420,"output_tokens":285,"cache_read_tokens":640,"cache_write_tokens":0},"error":null}

```

当 `status` 为 `"error"` 时，`error` 字段结构为 `{"code":"quota_exceeded","message":"daily token limit reached"}`。
