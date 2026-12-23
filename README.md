# MAgent

可嵌入的 Go Agent Runtime。它将一次用户请求转化为模型调用、工具执行和可恢复的会话记录，并将不同模型 Provider 的协议差异收口在统一抽象层之后。

## 架构分层

依赖方向严格单向：`pkg/runtime → pkg/session → pkg/agent → pkg/ai`，`pkg/schema` 为零兄弟依赖的基础包。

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
