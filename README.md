# MAgent

MAgent 提供两种使用形态。底层的 `pkg/*` 是可嵌入的 Go Agent Runtime SDK，把一次用户请求转化为模型调用、工具编排与可恢复的会话记录。上层的 `cmd/server` 与 `internal/*` 是独立部署的多业务线 HTTP 与 SSE Agent 中台服务，通过统一的鉴权、配额与配置中心支撑多条业务线接入。

## 核心能力

- **多业务隔离与声明式接入**：在 `server.yaml` 声明业务档案、模型白名单、Nacos Group 白名单与四级限流配额，隔离各业务线与终端用户数据。
- **平台托管模型网关**：统一对接 OpenAI、Anthropic 与 Google 协议，支持冷启动与 `POST /admin/v1/models/sync` 从 `/v1/models` 动态同步模型目录。
- **Nacos 热更新与私有 Skill**：支持 Nacos 托管业务配置、提示词与 MCP Schema 并自动监听热推；对接 Nacos 3.2+ Skill Registry 拉取并按 TTL 刷新私有 Skill。
- **HTTP MCP 与在线审批**：接入业务 StreamableHTTP MCP Server，静态校验工具 Schema、强制出站 SSRF 防护，并支持高危工具挂起审批（`approval_required` 与 `/approvals`）。
- **沙箱隔离与三层上下文治理**：支持本地目录沙箱（`local`）按需懒创建与结算清场，结合 S3 兼容对象存储实现 L0 超长输出卸载（`read_offload`、`grep_offload`、`stage_offload`）、L1 投影裁剪与 L2 摘要压缩。
- **持久化与可观测**：MySQL 持久化会话树与计量审批日志，支持 SSE 断线游标续接与 OpenTelemetry OTLP/HTTP 链路追踪。

## 本地快速启动

### 启动中台服务（`cmd/server`）

1. 拉起本地依赖。默认仅启动 MySQL（端口 `3307`），按需附加 Nacos 3.2（`--profile nacos`）与 S3 兼容存储 RustFS（`--profile oss`）。

```bash
docker compose up -d
# 完整联调环境（MySQL + Nacos 3.2 + RustFS S3）
docker compose --profile nacos --profile oss up -d
```

2. 拷贝配置示例并填写 `adminToken`、32 字节 `masterKey`、`mysql.dsn`、托管网关 `providers` 及业务线 `apps`。

```bash
cp configs/server.example.yaml configs/server.local.yaml
```

3. 首次启动带 `-auto-migrate` 自动初始化 MySQL 表结构，然后验证探活。

```bash
go run ./cmd/server -config configs/server.local.yaml -auto-migrate
curl -s http://127.0.0.1:8080/healthz
curl -s http://127.0.0.1:8080/readyz
```

完整的 Nacos 配置、HTTP MCP 开发、私有 Skill 发布与业务 BFF 接入步骤见 [业务线接入指南](docs/business-onboarding.md)。

### 运行嵌入式 SDK 示例（`example/cli_chat`）

若只需体验嵌入式 Go SDK 对话循环，可直接运行命令行示例，配置说明见 [example/cli_chat/README.md](example/cli_chat/README.md)。

```bash
go run -C example/cli_chat .
```

## 仓库目录概览

| 路径 | 职责 |
| :--- | :--- |
| `cmd/server` | Agent 中台服务入口、配置校验、依赖装配与优雅停机 |
| `internal/*` | 中台服务端实现（`auth`、`config`、`httpapi`、`registry`、`sandbox`、`service`、`storage`、`telemetry`） |
| `pkg/*` | 可独立嵌入的 Go Agent SDK（`runtime`、`session`、`agent`、`ai`、`schema`） |
| `configs/` | 服务端配置模板（`server.example.yaml`）与模型规格字典（`models.yaml`） |
| `example/cli_chat` | 基于 `pkg/*` 构建的独立命令行交互示例 |
| `test/` | 架构依赖边界守卫（`arch_test.go`）与跨层端到端集成测试 |

## SDK 架构分层

`pkg/*` 的依赖方向严格单向：`pkg/runtime → pkg/session → pkg/agent → pkg/ai`，`pkg/schema` 为零兄弟依赖的基础包。

```mermaid
flowchart TD
    Runtime["pkg/runtime<br/>可选组装层：Profile 加载、ToolRegistry、SkillRegistry、MCP 接入"]
    Session["pkg/session<br/>会话层：持久化（Store/JSONL/MySQL）、转录、压缩、扩展、审批"]
    Agent["pkg/agent<br/>Agent 层：Turn 循环、工具编排、事件流"]
    AI["pkg/ai<br/>模型层：共享类型、模型注册表、Provider 协议翻译、认证、流归并"]
    Schema["pkg/schema<br/>基础层：JSON Schema 编译、校验与流式参数解析"]

    Runtime --> Session
    Session --> Agent
    Agent --> AI
    Session --> AI
    AI --> Schema
    Agent --> Schema
```

- `pkg/session` 可直接引用 `pkg/ai` 的共享数据类型（如 `Message`、`Tool`、`Model`、`ImageContent`），但不允许绕过 `pkg/agent` 驱动循环。
- `pkg/agent` 不接触 Provider 名称、认证与 HTTP/SSE 细节，仅通过 `StreamFn` 与 `pkg/ai` 交互。
- 跨层依赖红线由 `test/arch_test.go` 在测试阶段自动校验。

## 文档导航

- [Agent 中台服务设计方案](docs/server-design.md)：从嵌入式 Go SDK 演进为多业务线隔离 Agent 中台服务的架构与表结构设计。
- [Agent 中台 API 规范](docs/server-api.md)：中台 REST 与 SSE 接口契约、鉴权头、错误码及审批/断线续接时序。
- [业务线接入指南](docs/business-onboarding.md)：新业务从入驻申请、Nacos 配置、HTTP MCP 与私有 Skill 接入到 BFF 对接与验收的全流程操作手册。
- [服务器部署指南](docs/deployment.md)：基于阿里云 ACR、GitHub Actions、SSH + Docker Compose 与 Nacos 平台配置托管的自动化部署流程。
- [服务端全栈测试报告](docs/server-e2e-test-report.md)：本地全栈环境（MySQL、Nacos 3.2、RustFS S3、HTTP MCP、本地沙箱）实测明细与缺陷修复记录。
- [Runtime 装配约定](docs/runtime.md)：Profile 编译、模型回退、技能与工具暴露及 MCP 接入约定。
- [上下文治理设计](docs/context-management.md)：上下文卸载（`OffloadStore` / `read_offload`）、L1 裁剪与 L2 摘要压缩机制。
- [会话持久化扩展](docs/session-store.md)：`store.Entry`、`store.Factory` 与存储适配器（JSONL / MySQL）扩展规范。

## 常用命令

```bash
make fmt       # 格式化代码
make vet       # 静态检查
make test      # 运行全部测试（含 -race 与架构依赖边界检查）
make check     # 运行 fmt-check + build + vet + test
make lint      # 运行 golangci-lint（需本机已安装）
```
