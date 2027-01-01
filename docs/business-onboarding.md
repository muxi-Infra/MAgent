# MAgent 业务线接入指南

本文档面向新接入 MAgent Agent 中台的业务研发与平台管理员，覆盖入驻申请、平台登记、Nacos 配置托管、HTTP MCP 开发、私有 Skill 发布、BFF 后端对接、上线验收与常见故障排查。

接口请求体字典与 SSE 帧结构见 [Agent 中台 API 规范](server-api.md)。架构分层与设计取舍见 [Agent 中台服务设计方案](server-design.md)。

## 1. 职责边界与入驻申请清单

接入过程由平台管理员与业务线研发协同完成，配置权与运行权按边界隔离。

| 角色 | 负责内容 | 不允许跨越的边界 |
| :--- | :--- | :--- |
| 平台管理员 | 维护平台 `server.yaml` 中的 `providers`、`apps[]`、模型白名单、Nacos Group 白名单、MCP 服务间凭据、`ssrf` 出站白名单与限流配额 | 不直接修改业务提示词与业务逻辑 |
| 业务配置（Nacos） | 维护本业务 `runtime.yaml`（`profiles`、`mcpServers`、`skillSources`）、系统提示词、MCP 工具 Schema 与私有 Skill | 不能直连上游模型、不能越权引用未授权模型或 Nacos Group |
| 业务 MCP Server | 实现业务内部查询与写操作工具，校验服务间鉴权并按 `X-User-Id` 做业务数据权限校验 | 仅开放 `transport: http`（StreamableHTTP），严禁透传中台管理员凭据 |
| 业务 BFF 后端 | 校验终端用户登录态，注入 `<app_token>` 与可信 `X-User-Id`，转发 SSE、审批回调、断线续接与错误降级 | 严禁将 `<app_token>` 下发给浏览器或让前端直连中台 |

### 1.1 业务入驻申请表

发起入驻前，业务方须向平台管理员提供以下 6 项信息。

1. `appId` 与业务名称（全局唯一标识，如 `mall`、`campus-qa`）。
2. 模型白名单 `allowedModels`（格式 `<provider>/<model>`，仅可从平台托管网关已同步的模型列表中选取）。
3. Nacos 归属组 `allowedNacosGroups`（如 `["mall-group"]`，主配置、提示词、MCP Schema 与 Skill 源均受此限制）。
4. 下游 HTTP MCP 端点域名、鉴权方式（Bearer Token 或静态请求头）以及是否需要透传 `X-User-Id` / `X-Trace-Id`。
5. 配额与限流预期（`maxQps`、`maxConcurrentRuns`、`maxUserConcurrentRuns`、`dailyTokenLimit`）。
6. 是否需要开启沙箱（`sandbox: true`）以及是否存在需要人工审批的高危写工具（开启 ShellBerth 沙箱时，`appId` 或可选 `sandboxAppId` 须符合 `^[a-z][a-z0-9_-]{0,30}$` 且跨业务唯一；如需复用外部预建 ShellBerth 应用可提供 `sandboxAppKey`）。

## 2. 第一步 平台侧登记业务线

平台管理员在 `server.yaml` 完成三处变更。

### 2.1 在 `apps[]` 注册业务档案

生产环境使用 `mode: nacos` 以支持配置热更新；仅本地联调可临时使用 `mode: file`。

```yaml
apps:
  - appId: mall
    name: 电商售后助手
    token: "${APP_TOKEN_MALL}"
    allowedModels:
      - "mu-xi/glm-5.3-flash"
      - "mu-xi/deepseek-v4.1-flash"
    allowedNacosGroups:
      - "mall-group"
    maxQps: 20
    maxConcurrentRuns: 50
    maxUserConcurrentRuns: 3
    dailyTokenLimit: 5000000
    mcpConfigs:
      order_api:
        bearerToken: "${MALL_MCP_TOKEN}"
        headers:
          X-Caller: "magent-platform"
    # 可选：ShellBerth 应用标识别名与预置密钥（默认自动用 adminKey 按 appId 注册并加密落库）
    # sandboxAppId: mall
    # sandboxAppKey: "${SHELLBERTH_APP_KEY_MALL}"
    config:
      mode: nacos
      group: mall-group
      dataId: mall-agent.yaml
```

### 2.2 放行下游 MCP 出站白名单

托管大模型网关域名会由 `EffectiveSSRF` 自动加入放行名单，业务 MCP 域名或内网网段必须在 `ssrf` 中显式配置。

```yaml
ssrf:
  allowedDomains:
    - "order-mcp.internal.example.com"
  allowedCidrs:
    - "10.20.0.0/16"
  blockedCidrs:
    - "169.254.0.0/16"
    - "100.100.100.200/32"
```

规则优先级如下。

1. `blockedCidrs` 优先级最高，命中即拦截（同时 `EffectiveSSRF` 会自动把 `mysql.dsn`、`nacos.serverAddr`、`oss.endpoint`、`sandbox.shellBerth.baseUrl`、`sandbox.shellBerth.appsS3.endpoint` 的字面量 IP 加入 `blockedCidrs`，防止业务 MCP 探测中台自身基础设施）。
2. 所有非公网与特殊网段（内网、回环、云元数据等）默认全部拦截，仅在显式配置于 `allowedCidrs` 且未命中 `blockedCidrs` 时放行。

### 2.3 同步模型目录并生效

新增业务或网关上线新模型后，重启服务加载新 `apps[]` 条目；若仅需刷新托管网关的模型清单，调用管理员同步接口即可。

```bash
curl -s -X POST http://<magent-host>:8080/admin/v1/models/sync \
	-H "X-Admin-Token: <admin_token>"
```

## 3. 第二步 编写并托管业务运行配置

业务研发在 Nacos 的授权 Group（例如 `mall-group`）下创建主配置 `mall-agent.yaml`。

### 3.1 完整配置模板

```yaml
skillSources:
  - from: nacos
    group: mall-group
    skills: ["order-sop"]
  # 可选：Nacos < 3.2 或自托管目录时使用本地只读目录源（需平台 server.yaml 配置 skills.localRootDir，可与 nacos 叠加但禁止重名）
  # - from: local
  #   dir: mall                 # 相对于 skills.localRootDir 的子目录路径，禁止绝对路径/".."/符号链接
  #   skills: ["local-sop"]

mcpServers:
  order_api:
    mcpName: mall-order-mcp        # 必填：Nacos 3.2+「AI 注册中心 → MCP 管理」中的服务名
    namespace: prod                # 可选：缺省复用平台 nacos.namespace
    version: "1.0.0"               # 可选：缺省拉取最新已发布版本
    optional: false
    connectTimeout: 5s
    toolTimeout: 15s
    forwardHeaders:
      - "X-User-Id"
      - "X-Trace-Id"
    circuitBreaker:
      failureThreshold: 5          # 可选：连续传输/5xx 失败阈值（默认 5）
      cooldown: 30s                # 可选：熔断冷却恢复窗口（默认 30s）

profiles:
  after-sales:
    description: "电商售后订单查询与退款助手"
    provider: mu-xi
    model: glm-5.3-flash
    thinkingLevel: low
    temperature: 0.3
    maxTokens: 4096
    maxTurns: 16
    maxToolCalls: 24
    toolTimeout: 15s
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
        load_skill: allow
        read_file: allow
        read_offload: allow
        grep_offload: allow
        stage_offload: allow
        order_api__refund_order: ask
        bash: ask
        write_file: ask
    systemPromptSource:
      from: nacos
      group: mall-group
      dataId: after-sales-prompt.md
```

### 3.2 编译期硬约束清单

以下任意一项违规都会在启动期报错退出，或在 Nacos 热更新时拒绝切换并保留旧版本继续服务。

- **模型越权**：`provider` 必须在平台 `providers` 中托管，且 `<provider>/<model>` 必须存在于有效模型目录并命中 `allowedModels`。
- **Nacos Group / MCP 白名单越权**：主配置、`systemPromptSource` 与 `skillSources` 的 `group` 必须在 `allowedNacosGroups` 内；若平台配置了 `allowedMcpServers`，`mcpServers.<alias>.mcpName` 必须命中白名单。
- **保留工具名冲突**：禁止任何自定义工具占用全局内置保留名（`load_skill`、`read_offload`、`grep_offload`）或沙箱保留名（`bash`、`read_file`、`write_file`、`stage_offload`）。
- **工具名格式**：MCP 工具统一按 `<alias>__<tool_name>` 暴露（双下划线），在 `profiles.<id>.tools` 与 `approval.rules` 中须使用完整带前缀名称。
- **数值钳制**：`maxTurns`、`maxToolCalls` 与 `toolTimeout` 不能超过平台全局 `limits` 硬上限（MCP 工具超时硬上限 60 秒）。

### 3.3 提示词托管与热更新

- `systemPrompt`（内联）与 `systemPromptSource`（Nacos 指针）二选一，推荐生产环境使用 `systemPromptSource` 单独维护 Markdown 文件。
- 发布新提示词到 Nacos 后，中台通过 gRPC 监听自动重建 Runtime 并平滑切流，在途 Run 沿用旧实例直至结束，新 Run 立即生效。

## 4. 第三步 开发与接入业务 HTTP MCP Server

### 4.1 协议与安全约束

- **统一注册与协议**：所有业务 MCP 统一托管在 Nacos 3.2+「AI 注册中心 → MCP 管理」，支持 `mcp-streamable`（Streamable HTTP）与 `mcp-sse`（SSE）两种协议，明确禁用 `stdio` 与非原生 MCP 的 `http`。
- **多实例路由与自动熔断**：当 Nacos MCP 管理返回多个 `backendEndpoints` 时自动轮询调度；仅对传输层故障（超时、连接拒绝、断流、5xx）计数触发节点级熔断（默认连续失败 `5` 次进入 `open`，`30s` 冷却后进入 `half_open` 探活恢复），业务级 `4xx` 不会误杀熔断。
- **动态端点 SSRF 边界**：从 Nacos MCP Registry 发现的私有内网地址与域名自动放行（免配 `ssrf.allowedCidrs` 白名单），但依然硬禁云元数据网段（`169.254.0.0/16`、`100.100.100.200/32`）与中台自身基础设施 IP。
- **服务间鉴权**：凭据仅配在平台侧 `apps[].mcpConfigs.<alias>`，由中台自动注入 `Authorization: Bearer <token>` 与自定义 `headers`。
- **业务上下文透传**：`forwardHeaders` 仅允许声明 `X-User-Id` 与 `X-Trace-Id`（严禁配置 `Authorization` 或其他未允许头）。业务 MCP 必须依据 `X-User-Id` 校验当前终端用户是否有权操作目标资源，不能仅凭中台服务间 Token 放行全部数据。
- **响应体上限**：单次 MCP 工具调用返回体硬上限为 `5 MiB`，超限将被截断并转为工具错误返回给模型。
- **容灾语义**：`optional: false` 的必填 MCP 探针失败会阻断冷启动或令依赖它的 Agent 不可用（返回 `503 mcp_unavailable`）；非核心辅助 MCP 应标记 `optional: true`。

### 4.2 在 Nacos MCP 管理中发布工具与端点

MAgent 直接从 Nacos 3.2+「MCP 管理」拉取 `protocol`、`backendEndpoints` + `exportPath` 与 `toolSpec.tools`（无需在 `runtime.yaml` 手写 `url` 或维护独立的 `schemaSource` 文件），并按 `nacos.mcpTTL`（默认 `1m`）在后台自动感知更新；如需立即生效，可调用管理员接口 `POST /admin/v1/mcp/refresh`。

```yaml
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
    description: "对符合条件的已支付订单发起退款"
    inputSchema:
      type: object
      properties:
        order_id:
          type: string
        amount_cny:
          type: number
        reason:
          type: string
      required: ["order_id", "amount_cny", "reason"]
```

### 4.3 最小 Go HTTP MCP 实现参考

基于 `github.com/modelcontextprotocol/go-sdk/mcp` 的最小可运行服务端骨架如下。

```go
package main

import (
	"context"
	"encoding/json"
	"net/http"

	sdkmcp "github.com/modelcontextprotocol/go-sdk/mcp"
)

func main() {
	srv := sdkmcp.NewServer(&sdkmcp.Implementation{Name: "order-mcp", Version: "1.0.0"}, nil)
	srv.AddTool(&sdkmcp.Tool{
		Name:        "get_order",
		Description: "查询订单状态",
		InputSchema: map[string]any{
			"type":       "object",
			"properties": map[string]any{"order_id": map[string]any{"type": "string"}},
			"required":   []string{"order_id"},
		},
	}, func(_ context.Context, req *sdkmcp.CallToolRequest) (*sdkmcp.CallToolResult, error) {
		var args struct {
			OrderID string `json:"order_id"`
		}
		if err := json.Unmarshal(req.Params.Arguments, &args); err != nil {
			return &sdkmcp.CallToolResult{
				IsError: true,
				Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: err.Error()}},
			}, nil
		}
		return &sdkmcp.CallToolResult{
			Content: []sdkmcp.Content{&sdkmcp.TextContent{Text: `{"order_id":"` + args.OrderID + `","status":"paid"}`}},
		}, nil
	})

	handler := sdkmcp.NewStreamableHTTPHandler(func(_ *http.Request) *sdkmcp.Server { return srv }, nil)
	http.HandleFunc("/mcp", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer <expected_mcp_token>" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		// 生产环境应在此读取 r.Header.Get("X-User-Id") 传入业务鉴权上下文。
		handler.ServeHTTP(w, r)
	})
	_ = http.ListenAndServe(":19090", nil)
}
```

## 5. 第四步 编写与发布私有 Skill（Nacos 3.2+）

### 5.1 Skill 目录规范

每个 Skill 打包为 ZIP，顶层包含 `<skillName>/SKILL.md` 及可选辅助目录 `scripts/`、`references/`、`assets/`。`SKILL.md` 必须包含合法 YAML Frontmatter（`name` 与 `description`）。

```markdown
---
name: order-sop
description: 电商售后订单查询与退款处理规范，处理订单状态核验、退款资格判断与风控审批。
---

# 售后订单处理规范

1. 执行退款前必须先调用 `order_api__get_order` 核验订单状态与实付金额。
2. 已取消或已全额退款的订单禁止重复发起退款。
3. 退款写操作必须经人工审批确认后反馈结果。
```

### 5.2 发布与审核流程

在 Nacos 3.2+ 控制台或通过控制台 API 完成三步上线。

1. **上传草稿**：调用 `POST /v3/console/ai/skills/upload`（`multipart/form-data`，字段 `file` 与 `namespaceId`），生成草稿版本（如 `0.0.1`）。
2. **提交审核**：调用 `POST /v3/console/ai/skills/submit`，等待内置 `skill-scanner` 安全管线检查通过（`status: "APPROVED"`）。
3. **正式发布**：调用 `POST /v3/console/ai/skills/publish`（设置 `updateLatestLabel=true`）上线。

### 5.3 运行期加载与沙箱挂载行为

- 中台通过 `GET /nacos/v3/client/ai/skills` 拉取 ZIP 包，自动剥离单层 `<skillName>/` 外壳并以只读权限缓存到本地。
- 默认每 5 分钟（`nacos.skillTTL`）在入口请求时异步探测新版本并后台热切换，旧版本在所有在途 Run 释放后自动回收。
- 模型可通过内置 `load_skill` 按需读取技能全文；若 Profile 开启 `sandbox: true`，中台会将该业务绑定的公共与私有 Skill 以只读方式暴露给沙箱（本地开发沙箱挂在 `/skills`，生产 ShellBerth 自动增量同步至独立应用 S3 桶 `<shellberth_app_id>/official/` 并挂载为 `/official`，受 rclone 目录缓存影响最多 15 秒生效）。
- 编写 `SKILL.md` 时请始终使用**相对路径**（例如 `scripts/gen.py`）或在命令中引用 `$SKILLS_DIR`：运行时 `load_skill` 会自动附加当前沙箱的真实技能目录（`Base directory in sandbox: ...`），避免业务 Skill 与底层沙箱挂载名耦合。

## 6. 第五步 业务 BFF 后端接入

业务前端禁止直连 MAgent，全部流量须经业务 BFF 后端中转。

```text
浏览器/移动端 --(业务登录态 Cookie/JWT)--> 业务 BFF --(Bearer <app_token> + X-User-Id)--> MAgent 中台
```

### 6.1 两种会话模式选型

| 场景 | 推荐接口 | 特点 |
| :--- | :--- | :--- |
| 单轮问答、搜索摘要、无历史诉求 | `POST /v1/runs`（设置 `ephemeral: true`） | 一步创建并发起 SSE 流；会话不落库，Run 结算即释放内存，仅保留计量与审批审计日志 |
| 多轮客服、连续研发助手、需历史回看 | `POST /v1/sessions` + `POST /v1/sessions/{id}/runs` | 会话与原始消息持久化至 MySQL，支持分页回查、页面刷新恢复与归档清理 |

### 6.2 四个必接交互链路

1. **SSE 逐帧透传**
   - BFF 代理 `POST /v1/runs`、`POST /v1/sessions/{id}/runs` 与 `GET /v1/sessions/{id}/events` 时必须关闭反向代理缓冲（如 Nginx `X-Accel-Buffering: no`）与过短写超时。
   - 服务端默认每 15 秒发送 `: ping` 心跳注释，客户端须忽略注释行并按 `event` 与 `data` 字段解析。
   - 仅在收到终态 `event: run_settled` 后判定本轮结束；不要仅靠 HTTP 200 判断成功，需检查 `data.status`（`"settled"`、`"error"` 或 `"aborted"`）。
2. **在线审批弹窗**
   - 收到 `event: approval_required` 时，读取 `run_id`、`tool_call_id`、`tool_name`、`arguments` 与 `expires_at`（默认 120 秒窗口）并向前端弹出确认框。
   - 用户点击同意或拒绝后，BFF 并发调用 `POST /v1/sessions/{id}/runs/{run_id}/approvals/{tool_call_id}` 提交 `{"allow": true|false, "reason": "..."}`，原 SSE 流会继续推送后续 `tool_start` / `tool_end` 直至 `run_settled`。
3. **页面刷新与断线续接**
   - 若已知最后收到的事件编号 `id`，优先直连 `GET /v1/sessions/{id}/events?after_event_id=<last_id>`（或携带 `Last-Event-ID` 头）无缝补放。
   - 若返回 `410 cursor_expired` 或页面全新加载，按两步恢复：先调 `GET /v1/sessions/{id}` 与 `GET /v1/sessions/{id}/messages` 渲染已落库历史和 `pending_approvals`，若 `is_streaming=true` 再拿响应里的 `last_event_id` 连接 `/events?after_event_id=<last_event_id>`。
4. **运行中干预与中止**
   - 用户追问纠偏时调用 `POST /v1/sessions/{id}/steer`；点击停止生成时调用 `POST /v1/sessions/{id}/abort`。
   - 归档会话（`DELETE /v1/sessions/{id}`）前须确保无在途 Run，否则先调用 `/abort` 等待结算后再归档。

### 6.3 关键错误码前端与 BFF 处理策略

完整错误字典见 [Agent 中台 API 规范第 1.2 节](server-api.md#12-统一错误格式与状态码字典)。业务 BFF 至少应显式处理以下 7 类错误。

| 状态码与 `error.code` | 含义 | BFF 与前端推荐动作 |
| :--- | :--- | :--- |
| `401 unauthorized` | `<app_token>` 失效或漏传 `X-User-Id` | 告警排查 BFF 鉴权注入逻辑，不直接暴露原始 token 细节 |
| `403 forbidden` | 业务停用、模型被撤回或跨用户越权 | 提示无权限或引导切换可用 Agent，记录 `trace_id` |
| `409 session_busy` | 同一会话已有在途 Run 或挂起审批 | 前端禁用重复发送按钮，或提示先处理待审批操作 / 中止当前回复 |
| `409 agent_profile_unavailable` | 历史会话绑定的 `agent_id` 已下线 | 将旧会话置为只读回看并引导用户新建会话 |
| `410 cursor_expired` | 断线过久导致事件游标被环形缓冲覆盖 | 重新拉取 `GET /v1/sessions/{id}` 与 `/messages` 后按新 `last_event_id` 续流 |
| `429 *_limit_exceeded` / `quota_exceeded` | 触发 QPS、并发、单用户沙箱并发或日 Token 配额限制 | 展示排队/额度提示，避免高频无退避重试 |
| `503 mcp_unavailable` / `service_unavailable` | 必填业务 MCP 不可用或中台正在优雅停机 | 提示服务短暂降级并按指数退避重试 |

## 7. 第六步 上线前验收清单

每条业务线切入生产流量前，按顺序逐项验收。

1. **运行态非降级**：`GET /v1/runtime/status` 返回 `degraded=false`、`config_source="live"`，所有 `optional: false` MCP 的 `ready=true` 且 `tool_count` 与预期一致。
2. **能力注册完整**：`GET /v1/agents` 所有 Profile 均为 `ready=true`；`GET /v1/skills` 包含目标私有 Skill；`GET /v1/tools` 包含目标 MCP、内置与沙箱工具。
3. **鉴权隔离有效**：使用无效 Token 调 `/v1/agents` 返回 `401`；用另一 `X-User-Id` 查已有 `session_id` 返回 `403`。
4. **工具分流正确**：查询类 MCP 免审批直出真实数据；写操作 MCP 或沙箱写命令准确触发 `approval_required`，放行后完成业务变更，拒绝或超时则不执行下游写操作。
5. **Nacos 热更新生效**：修改 `systemPromptSource` 或 `runtime.yaml` 后无需重启服务，新会话立即生效，且无 `last_reload_error`。
6. **大文本卸载与归档清场**（若启用 OSS）：超 30,000 字符工具输出成功卸载，会话归档（`DELETE /v1/sessions/{id}`）返回 `200 archived`。

最小 `curl` 验收命令如下。

```bash
# 1. 检查运行态与能力清单
curl -s http://<magent-host>:8080/v1/runtime/status -H "Authorization: Bearer <app_token>"
curl -s http://<magent-host>:8080/v1/agents -H "Authorization: Bearer <app_token>"
curl -s http://<magent-host>:8080/v1/skills -H "Authorization: Bearer <app_token>"
curl -s http://<magent-host>:8080/v1/tools -H "Authorization: Bearer <app_token>"

# 2. 单轮冒烟对话
curl -N -X POST http://<magent-host>:8080/v1/runs \
	-H "Authorization: Bearer <app_token>" \
	-H "X-User-Id: verify-user" \
	-H "Content-Type: application/json" \
	-d '{"agent_id":"after-sales","ephemeral":true,"input":{"text":"请说明你的职责与可用工具","images":[]}}'
```

## 8. 常见踩坑速查表

| 现象 | 原因 | 处理方式 |
| :--- | :--- | :--- |
| 启动报 `mcpServers.<alias>.url rejected`（`target IP is in blocked CIDR`） | 本地联调时 MCP 与 MySQL/Nacos 同在 `127.0.0.1`，`EffectiveSSRF` 自动将基础设施 IPv4 加入黑名单 | 本地测试桩监听 IPv6 回环 `http://[::1]:<port>/mcp` 并在 `ssrf.allowedCidrs` 放行 `::1/128`；生产环境独立部署域名并配 `ssrf.allowedDomains` |
| 启动报 `target IP requires explicit allowedCidrs` | 本地代理（如 Clash TUN fake-IP）将公网域名解析为 `198.18.0.0/15`，或访问了未授权内网 IP | 生产环境把合法内网网段配入 `ssrf.allowedCidrs`；本地开发可将 `198.18.0.0/15` 加入本地配置的 `ssrf.allowedCidrs` 或将网关域名加入代理 `fake-ip-filter` |
| Nacos 读不到默认 `public` 命名空间配置 | `nacos-sdk-go/v2` 对默认命名空间约定传空字符串 `""` | 在 `server.yaml` 的 `nacos.namespace` 保持 `""`（仅自定义命名空间填真实 ID） |
| 必填 MCP 启动通过但随后显示 `ready: false` | 下游 HTTP MCP 以纯 `Stateless: true` 拒绝持久 SSE 探测，导致 `watchLoop` 判定断开 | 业务 HTTP MCP 启用有状态 `StreamableHTTPHandler` 支持 `Mcp-Session-Id` 与 `GET /mcp` |
| 审批提交报 `409 approval_expired` | 超过默认 `120s` 审批超时窗口，服务端按 `fail-closed` 自动拒绝 | 缩短前端弹窗等待路径，或在平台 `limits.approvalTimeout` 调整合理窗口 |
| 历史会话发新一轮报 `409 session_busy` | 上一轮仍在执行、挂起审批或刚结束未完成结算 | 先提示用户处理审批或调用 `/abort`，待 `run_settled` 后再发起下一轮 |
