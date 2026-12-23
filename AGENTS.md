# MAgent 开发与架构约束

本文件面向所有人类开发者与 AI 编程助手，用于守住仓库的核心架构边界与工程规范。

## 1. 核心设计原则

- **依赖单向**：严格保持 `pkg/runtime → pkg/session → pkg/agent → pkg/ai`，`pkg/schema` 不依赖任何 `pkg/*` 兄弟包。
- **契约放在边界**：跨层交互只通过明确的公开类型与函数签名完成，不泄露内部实现细节（例如 `entry` 树、Store、HTTP/SSE 细节）。
- **失败编码成消息**：可恢复错误与工具/模型失败应按契约转化为结构化消息或事件，避免静默吞错或随意 panic。
- **会话只追加**：持久化转录采用只追加（append-only）模型，支持恢复、分支与压缩。
- **每个状态有单一所有者**：层内模块之间不共享可变状态，组装集中在 `pkg/session`（或可选的 `pkg/runtime`）。
- **上下文治理扩展**：修改上下文卸载（`OffloadStore` / `read_offload`）、L1 投影裁剪或 L2 摘要压缩前，先阅读 [context-management.md](docs/context-management.md)。
- **会话持久化扩展**：新增条目类型（`store.Entry`）、修改 `store.Factory` 或维护存储适配器（JSONL / MySQL）前，先阅读 [session-store.md](docs/session-store.md)。
- **Runtime 装配扩展**：修改 Profile 编译、默认模型回退、技能/工具暴露、MCP 接入、提示词覆盖或 `example/cli_chat` 接入前，先阅读 [runtime.md](docs/runtime.md)。

## 2. 依赖红线（由 `test/arch_test.go` 自动守护）

| 包 | 允许依赖的 `pkg/*` | 禁止依赖 |
|-|-|-|
| `pkg/schema` | 无 | 所有兄弟包 |
| `pkg/ai`（含子包） | `pkg/schema`、`pkg/ai/...` | `pkg/agent`、`pkg/session`、`pkg/runtime` |
| `pkg/agent` | `pkg/schema`、`pkg/ai`（及非 `providers/*` 子包） | `pkg/session`、`pkg/runtime`、`pkg/ai/providers/*` |
| `pkg/session`（含子包） | `pkg/agent`、`pkg/ai`（共享类型）、`pkg/schema` | `pkg/runtime` |
| `pkg/runtime` | `pkg/session`、`pkg/agent`、`pkg/ai`、`pkg/schema` | — |

## 3. Agent 层与模型层的三处跨层接触面

1. **共用类型**（`Message`、`Tool`、`Usage`、`Model`）：仅放共享语义，禁止引入特定 Provider 的私有字段、状态码或错误结构。
2. **`StreamFn`**：Agent 对模型层的唯一请求入口，认证、SSE 解析、传输重试与响应归一化均挡在 `StreamFn` 之后。
3. **参数校验**：模型返回的工具参数属于不可信 JSON，Agent 在 `Tool.Execute` 前统一通过 `pkg/schema` 按 `ai.Tool.Parameters` 校验。

## 4. 验证基线

每次提交前请先在本地运行与 CI 一致的完整检查（格式检查、构建、静态检查、竞态测试与 Lint）：

```bash
make check
make lint
```

其中 `make check` 等价于依次执行：

```bash
make fmt-check
go build ./...
go vet ./...
go test -race ./...
```
