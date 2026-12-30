# MAgent 服务器部署指南

本文档说明如何通过 **GitHub Actions → 阿里云 ACR → SSH + Docker Compose** 自动构建并部署 MAgent 中台服务，以及如何通过 Nacos 托管平台自身 `server.yaml`。

## 1. 部署链路总览

```text
push main (代码变更) / 手动 workflow_dispatch
  │
  ▼
GitHub Actions (build)
  ├─ 编译 linux/amd64 静态二进制并打包 Dockerfile
  └─ 推送镜像 ${ALIYUN_REGISTRY}/${ALIYUN_NAMESPACE}/magent:<7位SHA>
  │
  ▼
GitHub Actions (deploy)
  ├─ SSH 登录服务器（校验 .github/known_hosts）
  ├─ flock 串行更新 ~/magent/.env 中的 MAGENT_VERSION
  ├─ docker compose pull && docker compose up -d magent-server
  └─ 轮询 http://127.0.0.1:${MAGENT_PORT}/readyz 返回 200（30s 超时报错）
```

> [!IMPORTANT]
> 当前 Phase 1 架构下，MAgent 的 SSE 事件广播器与运行期状态位于单进程内存中，启动时会自动将 `platform_runs` 中遗留的 `running` 记录收敛为 `server restarted`。生产环境请保持**单实例部署**，不要直接挂载多副本负载均衡。

---

## 2. GitHub 仓库配置

### 2.1 配置 Repository Secrets

在仓库 `Settings → Secrets and variables → Actions` 中添加以下 7 个 Secret（与 `ccnubox-be` 命名保持一致）：

| Secret 名称 | 说明 |
| :--- | :--- |
| `ALIYUN_REGISTRY` | 阿里云 ACR 域名（如 `registry.cn-hangzhou.aliyuncs.com`） |
| `ALIYUN_NAMESPACE` | ACR 命名空间 |
| `ALIYUN_USERNAME` | ACR 登录用户名 |
| `ALIYUN_PASSWORD` | ACR 登录密码 |
| `SERVER_ADDR` | 目标服务器 IP 或域名 |
| `SERVER_USER` | SSH 登录用户名 |
| `SSH_PRIVATE_KEY` | 可免密登录目标服务器的 SSH 私钥 |

### 2.2 生成并提交 `.github/known_hosts`

工作流强制开启 `StrictHostKeyChecking=yes`，首次部署前在本地执行以下命令生成 `.github/known_hosts` 并提交到仓库：

```bash
ssh-keyscan -H <SERVER_ADDR> > .github/known_hosts
```

---

## 3. 在 Nacos 托管平台配置（`server.yaml`）

`cmd/server` 启动时优先检查环境变量 `MAGENT_NACOS_DSN`：

- **已设置 `MAGENT_NACOS_DSN`**：从 Nacos 拉取 `server.yaml`，再执行 `${ENV_VAR}` 展开与强校验。若 Nacos 连接失败、配置为空或校验不通过，进程直接 **fail-fast 退出**（配合 Docker `restart: unless-stopped` 自动重试），不会静默回退本地文件。
- **未设置 `MAGENT_NACOS_DSN`**：回退使用 `-config <本地文件>`（本地开发完全兼容）。

### 3.1 DSN 格式

```text
<host>:<port>?namespace=<ns>&username=<user>&password=<pass>&group=<group>&dataId=<dataId>
```

- 支持多节点逗号分隔（如 `10.0.0.1:8848,10.0.0.2:8848?...`）以及 `https://` 前缀。
- 若使用 Nacos 默认 `public` 命名空间，可填 `namespace=public` 或省略，程序会自动规范化为 Nacos 2.x/3.x gRPC API 所需的空 `namespaceId`。
- 密码若包含 `#`、`&`、`%` 等特殊字符，请先做 URL 编码。

### 3.2 Nacos 中的 `server.yaml` 注意事项

以 [configs/server.example.yaml](../configs/server.example.yaml) 为模板在 Nacos 创建配置（如 `group=MAGENT_GROUP`、`dataId=server.yaml`），注意以下几项：

1. **`nacos.cacheDir`**：容器内请填写 `/app/data/nacos`（已挂持久化卷）。
2. **`modelsFile`**：镜像已内置 `/app/configs/models.yaml`，保留默认 `configs/models.yaml` 即可。
3. **`server.masterKey`**：必须是 32 字节标准 Base64 或 64 位 Hex 随机密钥，**上线后务必离线备份**；丢失将无法解密库中的 MCP Token 与沙箱密钥。
4. **密钥存放方式**：Nacos 里的 `server.yaml` 支持直接填写值，也支持保留 `${MAGENT_MASTER_KEY}` 这类占位符并在服务器 `~/magent/.env` 中注入。
5. **SSRF 白名单**：如需访问内网或外部业务 MCP Server，请在 `ssrf.allowedDomains` / `ssrf.allowedCidrs` 中显式放行。

---

## 4. 服务器首次初始化

`docker-compose.yaml` 与 `~/magent/data` 目录会在每次 CI/CD 部署时自动从仓库的 [deploy/docker-compose.prod.yaml](../deploy/docker-compose.prod.yaml) 同步，因此服务器首次初始化**只需准备好 `~/magent/.env`**：

```bash
mkdir -p ~/magent
```

将仓库中的 [deploy/.env.example](../deploy/.env.example) 拷贝到服务器 `~/magent/.env`，填好 `ALIYUN_REGISTRY`、`ALIYUN_NAMESPACE`、`MAGENT_PORT` 与 `MAGENT_NACOS_DSN`（以及按需保留的敏感环境变量），并收紧权限：

```bash
chmod 600 ~/magent/.env
```

此后每次代码合并至 `main`（或在 GitHub Actions 页面手动运行 `Build and Deploy`），都会自动构建镜像、同步 `docker-compose.yaml`、更新 `MAGENT_VERSION` 并完成滚动重启与 `/readyz` 探活。

---

## 5. Nginx 反向代理（SSE 必配）

MAgent 的对话执行与事件订阅基于 SSE 长连接，Nginx 反代必须**关闭缓冲并拉长读超时**，否则流式输出会卡顿或在 120s 审批挂起期间被代理掐断：

```nginx
location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    proxy_set_header Connection "";
    proxy_set_header Host $host;
    proxy_set_header X-Real-IP $remote_addr;
    proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
    proxy_set_header X-Forwarded-Proto $scheme;

    # SSE 流式必需：关闭缓冲并延长读超时
    proxy_buffering off;
    proxy_cache off;
    chunked_transfer_encoding on;
    proxy_read_timeout 600s;
    proxy_send_timeout 600s;
}
```
