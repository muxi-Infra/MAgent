# MAgent 服务端全栈功能与接口测试报告

本文档记录 `cmd/server` 在本地全栈真实环境下的接口测试明细、业务场景验证步骤、完整请求与实测响应、联调修复的缺陷以及未覆盖边界。所有测试均面向真实运行的服务实例、数据库、配置中心、对象存储与模型网关执行，未使用 Mock 替代主链路。

## 1. 测试环境与前置配置

- 测试日期为 `2026-12-29`。
- 代码分支为 `refactor/decouple-prompt-handler`，基线提交为 `bed0517`，包含本轮联调中对 `internal/registry/nacos_skill.go`、`internal/registry/model_sync.go` 与 `docker-compose.yaml` 的修复。
- 运行平台为 Apple M4 macOS（`aarch64`），容器运行时为 Colima 与 Docker CLI。

| 组件 | 版本或镜像 | 监听地址 | 职责 |
| :--- | :--- | :--- | :--- |
| MAgent Server | `cmd/server` | `http://127.0.0.1:8080` | 被测 HTTP 与 SSE 服务中台 |
| MySQL | `mysql:8.0`（`magent-mysql`） | `127.0.0.1:3307` | 平台表与会话消息持久化 |
| Nacos | `nacos/nacos-server:v3.2.0`（`magent-nacos`） | `127.0.0.1:8848`、`9848`、`18080` | 业务 YAML 配置、提示词热推与私有 Skill 仓库 |
| S3 对象存储 | `rustfs/rustfs:latest`（`magent-oss`） | `127.0.0.1:9000`、`9001` | L0 超长工具输出卸载存储（bucket 为 `magent-offload`） |
| HTTP MCP 服务桩 | 本地 Go `StreamableHTTPHandler` | `http://[::1]:19090/mcp` | 提供订单查询 `get_order` 与退款写操作 `refund_order`（带 Bearer 鉴权） |
| 本地沙箱 | `sandbox.provider: "local"` | 宿主临时目录 `magent-sandbox` | 按需创建隔离 `/workspace`，只读挂载 `/skills` |
| 模型网关 | 平台托管 `mu-xi` 网关 | `mu-xi/glm-5.3-flash` | 实测真实流式对话与多轮工具调用 |

### 1.1 被测业务配置摘要（`demo-local`）

业务 `demo-local` 通过 `mode: nacos` 托管在 Nacos `demo-group/demo-local.yaml`，并绑定以下资源。

- **两个 Agent Profile**
	- `helper`：轻量纯对话助手，`sandbox: false`，无审批拦截。
	- `ops-assistant`：正式售后运营助手，`sandbox: true`，提示词来自 Nacos `demo-group/ops-assistant-prompt.md`，挂载 Nacos 私有 Skill `order-sop`（`v0.0.1`）与本地 HTTP MCP `order_api`。
- **工具审批策略（`ops-assistant`）**
	- `allow`（免审批）：`order_api__get_order`、`read_file`、`load_skill`、`read_offload`、`grep_offload`、`stage_offload`。
	- `ask`（必须人工审批）：`order_api__refund_order`、`bash`、`write_file`。
- **测试桩预置订单数据**
	- `ORD-2026-001`：买家张三，商品“机械键盘 K8 Pro”，实付 `499.00` 元，状态 `paid`，可退款。
	- `ORD-2026-002`：买家李四，商品“降噪耳机 Air”，实付 `1299.00` 元，状态 `refunded`，不可退款。

### 1.2 脱敏测试配置清单

以下为本次联调实际加载的完整配置结构，所有密钥、令牌、口令与上游网关域名均已脱敏。

#### 平台主配置（`configs/server.local.yaml`）

```yaml
server:
  addr: ":8080"
  shutdownTimeout: 30s
  adminToken: "<redacted_admin_token>"
  timezone: Asia/Shanghai
  masterKey: "<redacted_32byte_base64_key>"
  activeKeyVersion: v1

mysql:
  dsn: "<mysql_user>:<mysql_password>@tcp(127.0.0.1:3307)/magent?parseTime=true&loc=UTC"

nacos:
  serverAddr: "http://127.0.0.1:8848"
  namespace: ""
  username: ""
  password: ""
  accessKey: ""
  secretKey: ""
  cacheDir: "./data/nacos"
  skillTTL: 5m

oss:
  endpoint: "http://127.0.0.1:9000"
  bucket: "magent-offload"
  region: "us-east-1"
  accessKeyId: "<redacted_oss_access_key>"
  accessKeySecret: "<redacted_oss_secret_key>"
  prefix: "offload"
  forcePathStyle: true
  timeout: 30s

sandbox:
  provider: "local"
  local:
    rootDir: ""
    timeout: 30s

providers:
  mu-xi:
    api: openai-completions
    baseUrl: "https://<redacted_gateway_host>/v1"
    apiKey: "<redacted_gateway_api_key>"
    syncModels: true
    defaultContextWindow: 128000
    defaultMaxTokens: 16384

ssrf:
  allowedDomains: []
  allowedCidrs: ["198.18.0.0/15", "::1/128"]
  blockedCidrs: [169.254.0.0/16, "fe80::/10"]

limits:
  maxTurns: 24
  maxToolCalls: 48
  approvalTimeout: 120s
  sseHeartbeatInterval: 15s
  mcpToolTimeout: 30s
  maxMcpToolTimeout: 60s
  maxMcpResponseBytes: 5242880
  runEventBufferSize: 256
  defaultUserConcurrentRuns: 3
  userSandboxConcurrentRuns: 1

telemetry:
  enabled: false
  serviceName: "magent-platform"

modelsFile: configs/models.yaml
defaultProvider: mu-xi
defaultModel: glm-5.3-flash

apps:
  - appId: demo-local
    name: 本地调试业务
    token: "<redacted_app_token>"
    allowedModels:
      - "mu-xi/deepseek-v4.1-flash"
      - "mu-xi/glm-5.4"
      - "mu-xi/glm-5.3-flash"
      - "mu-xi/glm-5.3"
      - "mu-xi/ark-code-latest"
    allowedNacosGroups: ["demo-group"]
    mcpConfigs:
      order_api:
        bearerToken: "<redacted_mcp_bearer_token>"
    config:
      mode: nacos
      group: demo-group
      dataId: demo-local.yaml
```

#### Nacos 业务配置（`demo-group / demo-local.yaml`）

```yaml
skillSources:
  - from: nacos
    group: demo-group
    skills: ["order-sop"]

mcpServers:
  order_api:
    transport: http
    url: "http://[::1]:19090/mcp"
    optional: false
    connectTimeout: 5s
    toolTimeout: 15s
    tools:
      - name: get_order
        description: "根据订单号查询订单详情、实付金额与是否可退款"
        inputSchema:
          type: object
          properties:
            order_id:
              type: string
              description: "订单号，例如 ORD-2026-001"
          required: ["order_id"]
      - name: refund_order
        description: "对符合条件的已支付订单发起退款（高危资金写操作）"
        inputSchema:
          type: object
          properties:
            order_id:
              type: string
              description: "订单号"
            amount_cny:
              type: number
              description: "退款金额（人民币）"
            reason:
              type: string
              description: "退款原因"
          required: ["order_id", "amount_cny", "reason"]

profiles:
  helper:
    description: "轻量快速对话助手（免审批、供快速冒烟测试）"
    provider: mu-xi
    model: glm-5.3-flash
    sandbox: false
    systemPrompt: "你是一个简洁高效的中文助理，直接准确地回答用户问题。"

  ops-assistant:
    description: "电商售后运营助手（集成 Nacos Skill、订单 MCP 工具、本地沙箱与人工审批流）"
    provider: mu-xi
    model: glm-5.3-flash
    thinkingLevel: low
    temperature: 0.3
    maxTokens: 4096
    sandbox: true
    tools:
      - order_api__get_order
      - order_api__refund_order
    skills:
      - order-sop
    approval:
      default: allow
      rules:
        order_api__get_order: allow
        read_file: allow
        load_skill: allow
        order_api__refund_order: ask
        bash: ask
        write_file: ask
    systemPromptSource:
      from: nacos
      group: demo-group
      dataId: ops-assistant-prompt.md
```

#### Nacos 提示词与私有 Skill

`demo-group / ops-assistant-prompt.md` 内容如下。

```markdown
你是 MAgent 中台的正式售后运营助手（ops-assistant）。

## 工作准则
1. 处理任何订单查询或退款请求前，若涉及售后规范请先调用 `load_skill` 加载 `order-sop` 技能并严格遵循其中流程。
2. 查询订单使用 `order_api__get_order`；涉及资金退款操作必须先查明订单状态，确认可退后再调用 `order_api__refund_order`。
3. 严禁编造订单数据或跳过工具核验；回答应简洁、结构化、重点明确。
```

Nacos 3.2 私有 Skill `order-sop`（`v0.0.1`，包内路径 `order-sop/SKILL.md`）内容如下。

```markdown
---
name: order-sop
description: 电商售后订单查询与退款处理规范，处理订单状态核验、退款资格判断与风控审批。
---

# 售后订单处理规范（SOP）

1. **先查后退**：在执行任何退款操作前，必须先调用 `order_api__get_order` 核验订单状态与实付金额。
2. **金额校验**：退款金额不得超过订单实付金额，且已取消或已全额退款的订单禁止重复退款。
3. **高危审批**：调用 `order_api__refund_order` 属于资金变更，必须等待人工审批通过后再反馈最终结果。
4. **回复结构**：最终回复需包含订单号、当前状态、处理结果与后续指引。
```

## 2. 测试覆盖总览

本轮共覆盖 14 个独立 HTTP 路由（15 个标准请求用例与 3 组多步骤并发交互场景），全部通过。

| 模块 | 测试功能 | 涉及接口 | 结论 |
| :--- | :--- | :--- | :--- |
| 模块 1 | 探活、模型目录同步与非法 Token 拦截 | `GET /healthz`、`GET /readyz`、`POST /admin/v1/models/sync`、`GET /v1/agents`（负向） | 通过 |
| 模块 2 | 运行态自省、多 Profile、Skill、工具清单与 Nacos 热推 | `GET /v1/runtime/status`、`GET /v1/agents`、`GET /v1/skills`、`GET /v1/tools` | 通过 |
| 模块 3 | 持久化会话创建、分页列表、快照、流式对话、历史消息与归档 | `POST/GET/DELETE /v1/sessions*`、`POST /v1/sessions/{id}/runs` | 通过 |
| 模块 4 | 单轮无痕执行 + Nacos Skill 加载 + HTTP MCP 查询联动 | `POST /v1/runs` | 通过 |
| 模块 5 | 并发人工审批流与高危 MCP 写操作放行 | `POST /v1/sessions/{id}/runs`、`GET /v1/sessions/{id}`、`POST /v1/sessions/{id}/runs/{run_id}/approvals/{tool_call_id}` | 通过 |
| 模块 6 | 本地沙箱懒创建、读写执行、`/skills` 只读防篡改与结算清场 | `POST /v1/sessions/{id}/runs`、`POST .../approvals/{tool_call_id}` | 通过 |
| 模块 7 | L0 超长输出卸载进 S3、`grep_offload`、`stage_offload` 与归档清零 | `POST /v1/sessions/{id}/runs`、`GET /v1/sessions/{id}/messages`、`DELETE /v1/sessions/{id}` | 通过 |
| 基线校验 | 仓库静态检查、全量竞态测试与 Lint | `make check`、`make lint` | 通过 |

## 3. 模块 1 探活、模型同步与鉴权

### 3.1 存活与就绪探针

- **测试功能**：确认服务进程存活且 MySQL、模型目录与控制面处于就绪态。
- **具体测法**：无鉴权请求 `GET /healthz` 与 `GET /readyz`。
- **实测结果**：
	- `GET /healthz` 返回 `200 OK`（2 ms），响应体 `{"status":"ok"}`。
	- `GET /readyz` 返回 `200 OK`（3 ms），响应体 `{"status":"ready"}`。

### 3.2 管理员同步平台模型目录

- **测试功能**：验证管理员调用 `/admin/v1/models/sync` 拉取平台网关 `/v1/models`、匹配 `configs/models.yaml` 规格字典、重建业务 Runtime，且重建后已挂载 MCP 保持就绪不降级。
- **具体测法**：携带 `X-Admin-Token` 发送 `POST /admin/v1/models/sync`，紧接着查询 `GET /v1/runtime/status` 确认 `degraded=false`。
- **请求示例**：

```http
POST /admin/v1/models/sync HTTP/1.1
Host: 127.0.0.1:8080
X-Admin-Token: <admin_token>
```

- **实测响应**（`200 OK`，43 ms）：

```json
{
	"providers": {
		"mu-xi": {
			"synced": 25,
			"matched_catalog": 5,
			"fallback_default": 20
		}
	},
	"synced_at": "2026-12-29T02:01:57.81461Z"
}
```

### 3.3 非法 App Token 拦截（负向契约）

- **测试功能**：验证业务鉴权中间件拒绝未注册的 Bearer Token 并返回统一脱敏错误结构与 `trace_id`。
- **请求示例**：

```http
GET /v1/agents HTTP/1.1
Host: 127.0.0.1:8080
Authorization: Bearer invalid-token-should-401
```

- **实测响应**（`401 Unauthorized`，633 µs）：

```json
{
	"error": {
		"code": "unauthorized",
		"message": "invalid app token",
		"trace_id": "tr_f1c79d76cc623bde"
	}
}
```

## 4. 模块 2 运行态自省、能力清单与 Nacos 热更新

以下四个只读接口均携带请求头 `Authorization: Bearer <app_token>`，不要求 `X-User-Id`。

### 4.1 运行态健康度（`GET /v1/runtime/status`）

- **测试功能**：校验当前业务配置加载源、是否降级、各 MCP Server 连通与工具数、以及各同步通道错误字段。
- **实测响应**（`200 OK`，671 µs）：

```json
{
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

### 4.2 Agent 列表（`GET /v1/agents`）

- **测试功能**：校验多 Profile 编译结果、模型绑定、沙箱开关以及自动注入的工具和 Skill 清单。
- **实测响应**（`200 OK`，1 ms，开启 OSS 后）：

```json
{
	"items": [
		{
			"agent_id": "helper",
			"description": "轻量快速对话助手（免审批、供快速冒烟测试）",
			"provider": "mu-xi",
			"model": "glm-5.3-flash",
			"sandbox": false,
			"ready": true,
			"tools": ["read_offload", "grep_offload"],
			"skills": []
		},
		{
			"agent_id": "ops-assistant",
			"description": "电商售后运营助手（集成 Nacos Skill、订单 MCP 工具、本地沙箱与人工审批流）",
			"provider": "mu-xi",
			"model": "glm-5.3-flash",
			"sandbox": true,
			"ready": true,
			"tools": [
				"order_api__get_order",
				"order_api__refund_order",
				"load_skill",
				"read_offload",
				"grep_offload",
				"bash",
				"read_file",
				"write_file",
				"stage_offload"
			],
			"skills": ["order-sop"]
		}
	]
}
```

### 4.3 Skill 列表（`GET /v1/skills`）与工具列表（`GET /v1/tools`）

- **测试功能**：验证 Nacos 3.2.0 私有 Skill 下载、解压与索引，以及全量工具来源分类（`mcp`、`builtin`、`sandbox`）。
- **实测响应**（`GET /v1/skills`，`200 OK`，1 ms）：返回 `order-sop` 条目，`scope="private"`，`source="nacos"`。
- **实测响应**（`GET /v1/tools`，`200 OK`，970 µs，开启 OSS 后）：返回 9 个工具，覆盖 2 个 `mcp` 工具（`order_api__get_order`、`order_api__refund_order`）、3 个 `builtin` 工具（`load_skill`、`read_offload`、`grep_offload`）与 4 个 `sandbox` 工具（`bash`、`read_file`、`write_file`、`stage_offload`）。

### 4.4 Nacos 配置热推送验证

- **具体测法**：在 `cmd/server` 运行期间不重启进程，直接通过 Nacos 3.2.0 接口更新 `demo-group/demo-local.yaml` 内容，等待 1.5 秒后请求 `GET /v1/runtime/status`。
- **实测结果**：Nacos gRPC 监听收到推送并自动重新编译切流，本地 HTTP MCP 日志观测到新连接完成 `POST /mcp` 初始化与 `GET /mcp` SSE 建链，`GET /v1/runtime/status` 返回 `degraded=false` 与 `order_api.ready=true`。

## 5. 模块 3 持久化会话全生命周期

本模块所有请求统一携带 `Authorization: Bearer <app_token>` 与 `X-User-Id: tester-01`。

### 5.1 创建会话（`POST /v1/sessions`）

- **请求体**：

```json
{
	"agent_id": "helper",
	"title": "本地会话冒烟测试"
}
```

- **实测响应**（`201 Created`，11 ms）：

```json
{
	"session_id": "sess_4e24a15489ab2651",
	"agent_id": "helper",
	"title": "本地会话冒烟测试",
	"status": "active",
	"created_at": "2026-12-29T06:30:38Z"
}
```

### 5.2 分页查询会话列表（`GET /v1/sessions`）与运行态快照（`GET /v1/sessions/{id}`）

- **具体测法**：先查 `GET /v1/sessions` 校验刚创建的 `session_id` 出现在 `items` 中，再查 `GET /v1/sessions/sess_4e24a15489ab2651` 校验空闲态字段。
- **实测结果**：
	- `GET /v1/sessions` 返回 `200 OK`（6 ms），`total` 为 1，包含目标 `session_id`。
	- `GET /v1/sessions/{id}` 返回 `200 OK`（7 ms），`is_streaming=false`、`active_run_id=""`、`pending_approvals=[]`。

### 5.3 在已有会话上发起流式对话（`POST /v1/sessions/{id}/runs`）

- **请求体**：

```json
{
	"input": {
		"text": "请只回复：OK",
		"images": []
	}
}
```

- **实测结果**（`200 OK`，1,654 ms，接收 5.12 KB）：
	- 响应头包含 `Content-Type: text/event-stream`、`X-Run-Id` 与 `X-Trace-Id`。
	- SSE 流依次输出 `message_end`（用户消息）、多段 `message_delta`（`thinking` 与 `text`）及最终 `run_settled`（无错误）。

### 5.4 查询落库历史消息（`GET /v1/sessions/{id}/messages`）与归档会话（`DELETE /v1/sessions/{id}`）

- **实测结果**：
	- `GET /v1/sessions/{id}/messages` 返回 `200 OK`（5 ms），`has_more=false`，按时间正序返回用户提问与助手回复（共 2 条），证实消息已持久化到 MySQL。
	- `DELETE /v1/sessions/{id}` 返回 `200 OK`（7 ms），响应体为 `{"session_id":"sess_4e24a15489ab2651","status":"archived"}`。

## 6. 模块 4 单轮无痕执行 + Nacos Skill + HTTP MCP 联动

- **测试功能**：验证 `POST /v1/runs` 在 `ephemeral: true` 单轮无痕模式下不落会话表、按需加载 Nacos 私有 Skill `order-sop`、透传 `mcpConfigs.order_api.bearerToken` 调用本地 HTTP MCP 查询真实订单，并在流式响应中返回正确业务数据。
- **请求示例**：

```http
POST /v1/runs HTTP/1.1
Host: 127.0.0.1:8080
Authorization: Bearer <app_token>
X-User-Id: tester-01
Content-Type: application/json
```

```json
{
	"agent_id": "ops-assistant",
	"title": "订单核验测试",
	"ephemeral": true,
	"input": {
		"text": "请先调用 load_skill 加载 order-sop，再调用 order_api__get_order 查询订单 ORD-2026-001，告诉我商品名称和实付金额（不要发起退款）。",
		"images": []
	}
}
```

- **实测结果**（`200 OK`，19.6 s，接收 41.24 KB）：
	- 响应头返回 `Content-Type: text/event-stream`、`X-Session-Id`、`X-Run-Id` 与 `X-Trace-Id`。
	- SSE 流中完整出现 `load_skill` 与 `order_api__get_order` 工具调用及返回结果，最终回答准确给出商品名称与实付金额 `499`，并以无错误的 `run_settled` 结束。

## 7. 模块 5 并发人工审批闭环

- **测试功能**：验证 `approval.rules` 对查询类工具放行、对高危写操作 `order_api__refund_order` 挂起等待人工审批、挂起期间快照可见 `pending_approvals`、提交审批后唤醒工具协程执行真实 MCP 退款并落库。
- **具体测法**：
	1. 调用 `POST /v1/sessions` 创建 `ops-assistant` 持久化会话（实测创建 `sess_bcda341a42da65a7`）。
	2. 发起 `POST /v1/sessions/sess_bcda341a42da65a7/runs` 并保持 SSE 长连接逐行监听。
	3. 收到 `event: approval_required` 时，在同一时间另起并发 HTTP 请求查询 `GET /v1/sessions/sess_bcda341a42da65a7` 核验挂起状态。
	4. 再另起并发请求调用 `POST /v1/sessions/{id}/runs/{run_id}/approvals/{tool_call_id}` 提交放行决定，继续读取原 SSE 流直至 `run_settled`。
- **对话请求体**：

```json
{
	"input": {
		"text": "请先查询订单 ORD-2026-001，然后立即调用 order_api__refund_order 为该订单全额退款 499 元，原因填“审批流联调测试”。",
		"images": []
	}
}
```

- **审批提交请求体**（`POST /v1/sessions/sess_bcda341a42da65a7/runs/run_9bbf8cdf218a75bb/approvals/call_262c36c383b04bcaa935cc78`）：

```json
{
	"allow": true,
	"reason": "审批流联调测试放行"
}
```

- **实测结果**（总耗时 34 s）：
	- 实测事件顺序：`tool_start(order_api__get_order)` → `tool_start(load_skill)` → `tool_end(load_skill)` → `tool_end(order_api__get_order)` → `approval_required(order_api__refund_order)` → `tool_start(order_api__refund_order)` → `tool_end(order_api__refund_order)` → `run_settled(settled)`。
	- 挂起期间 `GET /v1/sessions/sess_bcda341a42da65a7` 返回 `is_streaming=true` 与 `pending_approvals` 长度 `1`。
	- 审批接口返回 `200 OK`：`{"run_id":"run_9bbf8cdf218a75bb","tool_call_id":"call_262c36c383b04bcaa935cc78","allow":true,"decided_at":"2026-12-29T06:32:22.688156Z"}`。
	- MCP 退款执行成功并返回退款单 `RF-ORD-2026-001`（金额 `499`），最终 `run_settled` 返回 `status="settled"`、`stop_reason="end_turn"`、`input_tokens=2951`、`output_tokens=1430`、`error=null`。
	- 历史消息接口查得 7 条持久化记录，归档返回 `200 archived`。

## 8. 模块 6 本地沙箱执行、只读挂载与自动清场

- **测试功能**：验证 `LazyWorkspace` 按需建目录、`read_file` 免审批读取 `/skills` 挂载、`write_file` 与 `bash` 触发审批、`/skills` 挂载只读防篡改，以及 Run 结算后自动清空 `/workspace`。
- **具体测法**：
	1. 测试前检查宿主临时根目录 `magent-sandbox` 确认目录不存在。
	2. 为 `ops-assistant` 创建会话 `sess_249be0f460de6329`，发起包含三步验证指令的 Run（`run_bceb23dc9962e84b`），并在收到 `write_file` 与 `bash` 的 `approval_required` 时分别并发放行。
	3. 收到 `run_settled` 后再次检查宿主 `magent-sandbox` 目录与会话落库记录。
- **对话请求体**：

```json
{
	"input": {
		"text": "请按顺序完成以下 3 个沙箱验证步骤，不要跳过：\n1. 使用 read_file 读取 /skills/order-sop/SKILL.md，确认能读到内容。\n2. 使用 write_file 创建 /workspace/hello.sh，内容为 `#!/bin/sh\\necho SANDBOX_OK_2026\\n`。\n3. 使用 bash 执行 `sh /workspace/hello.sh && (touch /skills/order-sop/ro_test 2>&1 || echo SKILLS_READONLY_CONFIRMED)`。\n最后简短汇报这 3 步的结果。",
		"images": []
	}
}
```

- **实测结果**（总耗时 23 s）：
	- `read_file` 未触发审批，直接读出 Nacos 挂载的 `/skills/order-sop/SKILL.md` 全文（`is_error=false`）。
	- `write_file`（`call_fbfb89e9a96049d4870f6cb7`）审批返回 `200 OK`，写入 `/workspace/hello.sh` 共 31 字节（`is_error=false`）。
	- `bash`（`call_7913f7676a944f6a9dc0a346`）审批返回 `200 OK`，脚本输出 `SANDBOX_OK_2026`；同命令执行 `touch /skills/order-sop/ro_test` 返回 `Permission denied` 并输出 `SKILLS_READONLY_CONFIRMED`，证实 `/skills` 只读隔离生效。
	- `run_settled` 返回 `status="settled"` 与 `stop_reason="end_turn"`；结算后检查 `magent-sandbox` 为空目录，无任何临时脚本残留；MySQL 落库 7 条消息，归档返回 `200 archived`。

## 9. 模块 7 L0 上下文卸载、检索、沙箱直传与归档清理

- **测试功能**：验证超长工具输出（超过默认 30,000 字符阈值）自动卸载至 S3 对象存储、MySQL 仅存紧凑预览与指针、`grep_offload` 零全文加载检索、`stage_offload` 旁路搬运到沙箱，以及会话归档后自动删除 S3 对象。
- **具体测法**：
	1. 测试前通过 S3 `ListObjectsV2` 确认 `magent-offload` 桶对象数为 `0`。
	2. 为 `ops-assistant` 创建会话 `sess_40b49dea044838c3`，发起 Run（`run_6257d5b0ea1adc32`），在 `bash` 审批弹窗到达时并发放行。
	3. Run 结算后、归档前先查一次 `magent-offload` 对象列表并读取 `GET /v1/sessions/{id}/messages` 检查落库体积。
	4. 调用 `DELETE /v1/sessions/{id}` 归档会话后再次查 `magent-offload` 对象列表确认清零。
- **对话请求体**：

```json
{
	"input": {
		"text": "请按顺序完成以下 3 步验证（触发超长输出卸载）：\n1. 调用 bash 执行：`awk 'BEGIN { for (i=1; i<=700; i++) { if (i==420) print \"LINE 420 NEEDLE_SECRET_CODE=MAGENT-OSS-9527 padding_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"; else printf \"LINE %04d log_payload_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\\n\", i } }'`\n2. 上述输出会超过阈值并卸载到 OSS，请用 grep_offload 在返回的卸载引用中搜索 `NEEDLE_SECRET_CODE`。\n3. 再用 stage_offload 把该卸载引用搬运到沙箱 `/workspace/offloaded.log`（然后无需再执行其他 bash）。\n最后只回复找到的 NEEDLE_SECRET_CODE 值和 stage_offload 是否成功。",
		"images": []
	}
}
```

- **实测结果**（总耗时 22 s）：
	- `bash` 输出 702 行共 `52,530` 字节，自动触发 L0 卸载并写入 RustFS 对象 `offload/demo-local/sess_40b49dea044838c3/call_47f7f6f0f61c4a12a9f43aec`（大小 `52,530` 字节）。
	- MySQL 中该条 `toolResult` 消息被压缩为 `2,257` 字节预览，首行包含指针 `[offloaded: ref="demo-local/sess_40b49dea044838c3/call_47f7f6f0f61c4a12a9f43aec" tool=bash lines=702 chars=52530]`。
	- 模型并发调用 `grep_offload` 与 `stage_offload` 均成功：`grep_offload` 定位第 420 行并返回 `MAGENT-OSS-9527`；`stage_offload` 将 `52,530` 字节直传写入 `/workspace/offloaded.log`（返回 `staged 52530 bytes from "..." to "/workspace/offloaded.log"`）。
	- 调用 `DELETE /v1/sessions/sess_40b49dea044838c3` 返回 `200 archived` 后复查 `magent-offload` 桶，对象数由 `1` 归零为 `0`。

## 10. 静态检查与竞态测试基线

在全部缺陷修复后于仓库根目录运行与 CI 一致的本地检查，耗时 18 秒。

- `make check` 全部通过（`gofmt` 检查、`go build ./...`、`go build -C example/cli_chat`、`go vet ./...`、`go vet -C example/cli_chat`、`go test -race ./...`、`go test -C example/cli_chat -race ./...`）。
- `make lint` 执行 `golangci-lint run ./...`，输出 `0 issues.`，退出码 `0`。

## 11. 联调发现并修复的缺陷

| 缺陷现象 | 根因 | 修复说明 | 回归验证 |
| :--- | :--- | :--- | :--- |
| Nacos 3.2.0 拉取私有 Skill 返回 404，解压目录多一层外壳 | `internal/registry/nacos_skill.go` 请求了不存在的 `/v3/ai/skill/detail` 与 `/download`；Nacos 3.2.0 实际接口为 `GET /v3/client/ai/skills` 且不带版本头，ZIP 内含 `<skillName>/` 顶层目录 | 切换至 `/v3/client/ai/skills`，无版本头时走包体 SHA-256 兜底且下载时不透传 `sha256-`/`md5-` 参数，并在安全解压前校验路径并剥离单层外壳目录 | 更新 `internal/registry/skill_and_nacos_test.go` 与 `test/server_phase_b_e2e_test.go`，真机 Nacos 3.2.0 实测加载 `order-sop` 通过 |
| 调用 `POST /admin/v1/models/sync` 后业务降级并报 `503 mcp_unavailable` | `internal/registry/model_sync.go` 中 `refreshRuntimesForProviders` 重建 Runtime 时漏传 `probeRequiredMCPs: true`，导致静态 Schema MCP 停留在未探活态 | 在 `refreshRuntimesForProviders` 重建参数中补上 `probeRequiredMCPs: true` | 红转绿新增回归测试 `TestSyncModelsPreservesMCPReadiness`（`internal/registry/model_sync_test.go`），修复前稳定失败，修复后全绿 |
| 管理员在 `ssrf.allowedCidrs` 显式放行网段仍被强行拦截 | `internal/auth/ssrf.go` 的 `hardBlockedPrefixes` 优先级高于 `allowedCidrs`，导致本地开发无法放行代理 fake-IP 或本地回环测试桩 | 合并为 `defaultBlockedPrefixes`，保持未配置时默认全禁与 `blockedCidrs` 最高优先级，显式 `allowedCidrs` 真实生效 | 更新 `internal/auth/ssrf_test.go` 并新增 `TestEndpointValidator_ExplicitAllowedCIDROverridesDefaultBlock` |
| 本地编排启动 Nacos 3.2.0 退出码 255，拉取 MinIO 镜像失败 | Nacos 3.2.0 强制要求 `NACOS_AUTH_TOKEN` 等变量；Docker Hub 已下架 `minio/minio:latest` | 在 `docker-compose.yaml` 补齐 Nacos 环境变量，并将 `--profile oss` 服务切换为 S3 兼容的 `rustfs/rustfs:latest` | `magent-nacos` 与 `magent-oss` 实测启动并完成全链路联调 |

## 12. 未覆盖接口与已知边界

以下场景在本次实测中尚未执行，需在后续专项测试中补齐。

- `GET /v1/sessions/{id}/events` 断线重连游标订阅与 `410 cursor_expired` 恢复。
- `POST /v1/sessions/{id}/steer` 运行中插话纠偏与 `POST /v1/sessions/{id}/abort` 主动中止。
- 审批拒绝路径（`{"allow": false}`）与 `120s` 超时自动拒绝（`409 approval_expired`）。
- 长多轮对话触发 L1 投影裁剪与 L2 摘要压缩。
- 云端沙箱 `sandbox.provider: "shellberth"`（当前仓库尚未实现远端对接，返回 `ErrNotImplemented`）。
- OpenTelemetry 追踪导出（`telemetry.enabled: true`）。

## 13. 通用复现步骤（`curl`）

启动本地依赖（MySQL、Nacos 3.2.0、RustFS S3）与服务端。

```bash
docker compose --profile nacos --profile oss up -d
go run ./cmd/server -config configs/server.local.yaml -auto-migrate
```

验证探活、模型同步与能力清单。

```bash
curl -s http://127.0.0.1:8080/healthz
curl -s http://127.0.0.1:8080/readyz
curl -s -X POST http://127.0.0.1:8080/admin/v1/models/sync \
	-H "X-Admin-Token: <admin_token>"
curl -s http://127.0.0.1:8080/v1/runtime/status \
	-H "Authorization: Bearer <app_token>"
curl -s http://127.0.0.1:8080/v1/agents \
	-H "Authorization: Bearer <app_token>"
curl -s http://127.0.0.1:8080/v1/skills \
	-H "Authorization: Bearer <app_token>"
curl -s http://127.0.0.1:8080/v1/tools \
	-H "Authorization: Bearer <app_token>"
```

验证单轮无痕执行（加载 Skill 并调用 MCP 查询订单）。

```bash
curl -N -X POST http://127.0.0.1:8080/v1/runs \
	-H "Authorization: Bearer <app_token>" \
	-H "X-User-Id: tester-01" \
	-H "Content-Type: application/json" \
	-d '{
		"agent_id": "ops-assistant",
		"title": "订单核验测试",
		"ephemeral": true,
		"input": {
			"text": "请先调用 load_skill 加载 order-sop，再调用 order_api__get_order 查询订单 ORD-2026-001，告诉我商品名称和实付金额。",
			"images": []
		}
	}'
```

验证持久化会话创建、发起对话、并发审批放行、查历史与归档。

```bash
# 1. 创建会话（记下返回的 session_id）
curl -s -X POST http://127.0.0.1:8080/v1/sessions \
	-H "Authorization: Bearer <app_token>" \
	-H "X-User-Id: tester-01" \
	-H "Content-Type: application/json" \
	-d '{"agent_id":"ops-assistant","title":"审批流联调"}'

# 2. 发起流式对话（记下响应头 X-Run-Id 及 approval_required 中的 tool_call_id）
curl -N -X POST http://127.0.0.1:8080/v1/sessions/<session_id>/runs \
	-H "Authorization: Bearer <app_token>" \
	-H "X-User-Id: tester-01" \
	-H "Content-Type: application/json" \
	-d '{"input":{"text":"请先查询订单 ORD-2026-001，再发起全额退款 499 元。","images":[]}}'

# 3. 另开终端提交人工审批放行
curl -s -X POST http://127.0.0.1:8080/v1/sessions/<session_id>/runs/<run_id>/approvals/<tool_call_id> \
	-H "Authorization: Bearer <app_token>" \
	-H "X-User-Id: tester-01" \
	-H "Content-Type: application/json" \
	-d '{"allow":true,"reason":"确认退款金额无误"}'

# 4. 查询落库历史并归档会话
curl -s http://127.0.0.1:8080/v1/sessions/<session_id>/messages \
	-H "Authorization: Bearer <app_token>" \
	-H "X-User-Id: tester-01"
curl -s -X DELETE http://127.0.0.1:8080/v1/sessions/<session_id> \
	-H "Authorization: Bearer <app_token>" \
	-H "X-User-Id: tester-01"
```

复跑仓库全量静态检查与竞态测试。

```bash
make check && make lint
```
