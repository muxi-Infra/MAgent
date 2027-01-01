#!/usr/bin/env bash
# 本地临时冒烟环境生命周期管理（仅负责起/毁依赖容器、Mock LLM 与 MAgent Server，不含接口断言）。
#
# 用法：
#   ./scripts/smoke-env.sh up      # 拉起临时 MySQL + MinIO + Nacos + Mock LLM + MAgent Server
#   ./scripts/smoke-env.sh down    # 销毁全部临时容器、进程与临时目录（幂等，可重复执行）
#   ./scripts/smoke-env.sh status  # 查看当前临时环境地址与状态

set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE_FILE="${SMOKE_STATE_FILE:-${TMPDIR:-/tmp}/magent-smoke.state}"

log() {
  printf '[smoke-env %s] %s\n' "$(date +%H:%M:%S)" "$*"
}

cmd_down() {
  set +e
  if [[ -f "$STATE_FILE" ]]; then
    # shellcheck disable=SC1090
    source "$STATE_FILE"
    log "销毁临时环境 (${RUN_ID:-unknown})..."
    [[ -n "${SERVER_PID:-}" ]] && kill "$SERVER_PID" >/dev/null 2>&1 && wait "$SERVER_PID" >/dev/null 2>&1
    [[ -n "${MOCK_LLM_PID:-}" ]] && kill "$MOCK_LLM_PID" >/dev/null 2>&1 && wait "$MOCK_LLM_PID" >/dev/null 2>&1
    local containers=()
    [[ -n "${MYSQL_CONTAINER:-}" ]] && containers+=("$MYSQL_CONTAINER")
    [[ -n "${MINIO_CONTAINER:-}" ]] && containers+=("$MINIO_CONTAINER")
    [[ -n "${NACOS_CONTAINER:-}" ]] && containers+=("$NACOS_CONTAINER")
    if [[ "${#containers[@]}" -gt 0 ]]; then
      docker rm -f -v "${containers[@]}" >/dev/null 2>&1
    fi
    if [[ -n "${TMP_DIR:-}" && -d "${TMP_DIR}" ]]; then
      rm -rf "$TMP_DIR"
    fi
    rm -f "$STATE_FILE"
    log "清理完成（容器、进程与临时目录已全部删除）"
  else
    log "无活跃临时环境，无需清理"
  fi
  set -e
}

cmd_status() {
  if [[ ! -f "$STATE_FILE" ]]; then
    echo "status=stopped"
    return 1
  fi
  # shellcheck disable=SC1090
  source "$STATE_FILE"
  echo "status=running"
  echo "BASE_URL=${BASE_URL:-}"
  echo "APP_TOKEN=${APP_TOKEN:-}"
  echo "RUN_ID=${RUN_ID:-}"
  echo "TMP_DIR=${TMP_DIR:-}"
}

cmd_up() {
  for cmd in docker go python3 curl; do
    if ! command -v "$cmd" >/dev/null 2>&1; then
      echo "缺少必要命令: $cmd" >&2
      exit 1
    fi
  done
  if ! docker info >/dev/null 2>&1; then
    echo "Docker 未运行，请先启动 Docker / Colima" >&2
    exit 1
  fi

  # 幂等：若已有旧的临时环境，先彻底清理再启动全新实例
  if [[ -f "$STATE_FILE" ]]; then
    log "检测到已有临时环境，先清理旧实例以保证幂等..."
    cmd_down
  fi

  local mysql_image="${SMOKE_MYSQL_IMAGE:-mysql:8.0}"
  local nacos_image="${SMOKE_NACOS_IMAGE:-nacos/nacos-server:v3.2.0}"
  local minio_image=""
  if [[ -n "${SMOKE_MINIO_IMAGE:-}" ]]; then
    minio_image="${SMOKE_MINIO_IMAGE}"
  elif docker image inspect shellberth-minio:latest >/dev/null 2>&1; then
    minio_image="shellberth-minio:latest"
  else
    minio_image="minio/minio:latest"
  fi

  RUN_ID="magent-smoke-$$-$(date +%s)"
  TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/${RUN_ID}.XXXXXX")"
  MYSQL_CONTAINER="${RUN_ID}-mysql"
  MINIO_CONTAINER="${RUN_ID}-minio"
  NACOS_CONTAINER="${RUN_ID}-nacos"
  MOCK_LLM_PID=""
  SERVER_PID=""
  APP_TOKEN="smoke-app-token"

  # 若 up 过程中任何一步失败，自动回滚清理已建资源，绝不留半成品
  on_up_err() {
    local code=$?
    log "启动失败 (exit=${code})，回滚清理已创建的临时资源..."
    save_state
    cmd_down
    exit "$code"
  }
  save_state() {
    cat > "$STATE_FILE" <<EOF
RUN_ID='${RUN_ID}'
TMP_DIR='${TMP_DIR}'
MYSQL_CONTAINER='${MYSQL_CONTAINER}'
MINIO_CONTAINER='${MINIO_CONTAINER}'
NACOS_CONTAINER='${NACOS_CONTAINER}'
MOCK_LLM_PID='${MOCK_LLM_PID}'
SERVER_PID='${SERVER_PID}'
BASE_URL='http://127.0.0.1:${SERVER_PORT:-0}'
APP_TOKEN='${APP_TOKEN}'
AGENT_ID='helper'
EXPECT_LOCAL_SKILL='local-smoke-skill'
EXPECT_TEXT='SMOKE_E2E_OK'
EOF
  }
  trap on_up_err ERR INT TERM

  # 分配 6 个不冲突的本机空闲端口（其中 NACOS_GRPC = NACOS_HTTP + 1000）
  read -r MYSQL_PORT MINIO_PORT NACOS_HTTP_PORT NACOS_GRPC_PORT MOCK_LLM_PORT SERVER_PORT < <(
    python3 - <<'PY'
import socket

def pick_port(exclude):
    while True:
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        if port not in exclude and port < 50000:
            return port

def can_bind(port):
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        s.bind(("127.0.0.1", port))
        return True
    except OSError:
        return False
    finally:
        s.close()

used = set()
mysql_p = pick_port(used); used.add(mysql_p)
minio_p = pick_port(used); used.add(minio_p)
while True:
    nh = pick_port(used)
    ng = nh + 1000
    if ng not in used and can_bind(ng):
        used.add(nh); used.add(ng)
        break
llm_p = pick_port(used); used.add(llm_p)
srv_p = pick_port(used); used.add(srv_p)
print(mysql_p, minio_p, nh, ng, llm_p, srv_p)
PY
  )
  save_state

  log "端口分配: MySQL=${MYSQL_PORT}, MinIO=${MINIO_PORT}, Nacos=${NACOS_HTTP_PORT}/${NACOS_GRPC_PORT}, MockLLM=${MOCK_LLM_PORT}, Server=${SERVER_PORT}"
  log "启动临时容器 (${mysql_image}, ${minio_image}, ${nacos_image})..."

  docker run -d --name "$MYSQL_CONTAINER" \
    --label "magent.smoke=${RUN_ID}" \
    -e MYSQL_ROOT_PASSWORD=smoke_root \
    -e MYSQL_DATABASE=magent_smoke \
    -p "127.0.0.1:${MYSQL_PORT}:3306" \
    "$mysql_image" \
    --character-set-server=utf8mb4 --collation-server=utf8mb4_unicode_ci >/dev/null

  docker run -d --name "$MINIO_CONTAINER" \
    --label "magent.smoke=${RUN_ID}" \
    -e MINIO_ROOT_USER=minioadmin \
    -e MINIO_ROOT_PASSWORD=minioadmin \
    -p "127.0.0.1:${MINIO_PORT}:9000" \
    "$minio_image" server /data >/dev/null

  docker run -d --name "$NACOS_CONTAINER" \
    --label "magent.smoke=${RUN_ID}" \
    -e MODE=standalone \
    -e NACOS_AUTH_ENABLE=false \
    -e NACOS_AUTH_TOKEN=c21va2VfdG9rZW5fMDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY= \
    -e NACOS_AUTH_IDENTITY_KEY=smoke \
    -e NACOS_AUTH_IDENTITY_VALUE=smoke \
    -e JVM_XMS=256m \
    -e JVM_XMX=512m \
    -e JVM_XMN=128m \
    -p "127.0.0.1:${NACOS_HTTP_PORT}:8848" \
    -p "127.0.0.1:${NACOS_GRPC_PORT}:9848" \
    "$nacos_image" >/dev/null

  # 编译 MAgent Server 并准备本地 Skill 夹具与 Mock LLM
  log "编译临时 magent-server 二进制..."
  local server_bin="${TMP_DIR}/magent-server"
  (cd "$ROOT_DIR" && go build -o "$server_bin" ./cmd/server)

  local skills_root="${TMP_DIR}/skills"
  mkdir -p "${skills_root}/smoke-app/local-smoke-skill/scripts"
  cat > "${skills_root}/smoke-app/local-smoke-skill/SKILL.md" <<'EOF'
---
name: local-smoke-skill
description: 本地冒烟测试技能
---
这是本地目录 Skill 冒烟测试正文。
EOF
  cat > "${skills_root}/smoke-app/local-smoke-skill/scripts/hello.sh" <<'EOF'
#!/bin/sh
echo "local-smoke-ok"
EOF

  cat > "${TMP_DIR}/mock_llm.py" <<'PY'
import json, sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

PORT = int(sys.argv[1])

class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        pass

    def do_GET(self):
        if self.path == "/v1/models":
            body = json.dumps({
                "object": "list",
                "data": [{"id": "smoke-model", "object": "model", "owned_by": "smoke"}],
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        self.send_response(404)
        self.end_headers()

    def do_POST(self):
        length = int(self.headers.get("Content-Length", "0"))
        _ = self.rfile.read(length)
        if self.path == "/v1/chat/completions":
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            chunks = [
                {
                    "id": "chatcmpl-smoke-1",
                    "object": "chat.completion.chunk",
                    "created": int(time.time()),
                    "model": "smoke-model",
                    "choices": [{"index": 0, "delta": {"role": "assistant", "content": "SMOKE_E2E_OK"}, "finish_reason": None}],
                },
                {
                    "id": "chatcmpl-smoke-1",
                    "object": "chat.completion.chunk",
                    "created": int(time.time()),
                    "model": "smoke-model",
                    "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
                    "usage": {"prompt_tokens": 12, "completion_tokens": 4, "total_tokens": 16},
                },
            ]
            for c in chunks:
                self.wfile.write(f"data: {json.dumps(c)}\n\n".encode())
                self.wfile.flush()
            self.wfile.write(b"data: [DONE]\n\n")
            self.wfile.flush()
            return
        self.send_response(404)
        self.end_headers()

ThreadingHTTPServer(("127.0.0.1", PORT), Handler).serve_forever()
PY

  python3 "${TMP_DIR}/mock_llm.py" "$MOCK_LLM_PORT" >"${TMP_DIR}/mock_llm.log" 2>&1 &
  MOCK_LLM_PID=$!
  save_state

  # 等待 MySQL / MinIO / Nacos 就绪
  log "等待 MySQL 就绪..."
  local ok=0
  for _ in $(seq 1 60); do
    if docker exec "$MYSQL_CONTAINER" mysqladmin ping -h 127.0.0.1 -uroot -psmoke_root --silent >/dev/null 2>&1; then
      ok=1; break
    fi
    sleep 1
  done
  if [[ "$ok" -ne 1 ]]; then
    docker logs --tail 30 "$MYSQL_CONTAINER" >&2 || true
    echo "MySQL 启动超时" >&2
    return 1
  fi

  log "等待 MinIO 就绪并创建测试桶 magent-smoke..."
  ok=0
  for _ in $(seq 1 30); do
    if curl -fsS "http://127.0.0.1:${MINIO_PORT}/minio/health/live" >/dev/null 2>&1; then
      ok=1; break
    fi
    sleep 1
  done
  if [[ "$ok" -ne 1 ]]; then
    docker logs --tail 30 "$MINIO_CONTAINER" >&2 || true
    echo "MinIO 启动超时" >&2
    return 1
  fi
  docker exec "$MINIO_CONTAINER" mkdir -p /data/magent-smoke

  log "等待 Nacos 就绪..."
  ok=0
  for _ in $(seq 1 90); do
    if [[ "$(docker inspect -f '{{.State.Running}}' "$NACOS_CONTAINER" 2>/dev/null || echo false)" != "true" ]]; then
      docker logs --tail 50 "$NACOS_CONTAINER" >&2 || true
      echo "Nacos 容器提前退出" >&2
      return 1
    fi
    local code
    code="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:${NACOS_HTTP_PORT}/nacos/v1/console/health/readiness" || true)"
    if [[ "$code" == "200" ]]; then
      ok=1; break
    fi
    # Nacos 3.x 8848 端口可用 v2/v3 接口探活（返回 200/400/404 即表示 HTTP 服务已就绪）
    code="$(curl -s -o /dev/null -w '%{http_code}' -H "smoke: smoke" "http://127.0.0.1:${NACOS_HTTP_PORT}/nacos/v3/admin/cs/config?dataId=probe&groupName=DEFAULT_GROUP" || true)"
    if [[ "$code" == "200" || "$code" == "404" ]]; then
      ok=1; break
    fi
    sleep 1
  done
  if [[ "$ok" -ne 1 ]]; then
    docker logs --tail 50 "$NACOS_CONTAINER" >&2 || true
    echo "Nacos 启动超时" >&2
    return 1
  fi

  # 写入业务配置至 Nacos
  log "写入 Nacos 业务配置 smoke-group/smoke-app.yaml..."
  local app_yaml
  app_yaml=$(cat <<'EOF'
skillSources:
  - from: local
    dir: smoke-app
    skills: ["local-smoke-skill"]

profiles:
  helper:
    description: "冒烟测试助手"
    provider: mu-xi
    model: smoke-model
    sandbox: false
    skills: ["local-smoke-skill"]
    systemPrompt: "你是一个冒烟测试助手。"
EOF
  )

  if ! curl -fsS -X POST "http://127.0.0.1:${NACOS_HTTP_PORT}/nacos/v1/cs/configs" \
    --data-urlencode "dataId=smoke-app.yaml" \
    --data-urlencode "group=smoke-group" \
    --data-urlencode "type=yaml" \
    --data-urlencode "content=${app_yaml}" >/dev/null 2>&1; then
    curl -fsS -X POST -H "smoke: smoke" "http://127.0.0.1:${NACOS_HTTP_PORT}/nacos/v3/admin/cs/config" \
      --data-urlencode "dataId=smoke-app.yaml" \
      --data-urlencode "groupName=smoke-group" \
      --data-urlencode "type=yaml" \
      --data-urlencode "content=${app_yaml}" >/dev/null
  fi

  cat > "${TMP_DIR}/models.yaml" <<'EOF'
models:
  - provider: mu-xi
    id: smoke-model
    name: Smoke Model
    api: openai-completions
    input: [text]
    contextWindow: 128000
    maxTokens: 4096
    reasoning: false
EOF

  cat > "${TMP_DIR}/server.yaml" <<EOF
server:
  addr: "127.0.0.1:${SERVER_PORT}"
  shutdownTimeout: 10s
  adminToken: "smoke-admin-token"
  masterKey: "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
  activeKeyVersion: v1
  timezone: Asia/Shanghai

mysql:
  dsn: "root:smoke_root@tcp(localhost:${MYSQL_PORT})/magent_smoke?charset=utf8mb4&parseTime=true&loc=UTC"

nacos:
  serverAddr: "localhost:${NACOS_HTTP_PORT}"
  identityKey: "smoke"
  identityValue: "smoke"
  cacheDir: "${TMP_DIR}/nacos-cache"
  skillTTL: 5m
  mcpTTL: 1m

skills:
  localRootDir: "${skills_root}"

oss:
  endpoint: "http://localhost:${MINIO_PORT}"
  bucket: "magent-smoke"
  region: "us-east-1"
  accessKeyId: "minioadmin"
  accessKeySecret: "minioadmin"
  prefix: "offload"
  forcePathStyle: true
  timeout: 10s

sandbox:
  provider: ""

providers:
  mu-xi:
    api: openai-completions
    baseUrl: "http://127.0.0.1:${MOCK_LLM_PORT}/v1"
    apiKey: "smoke-dummy-key"
    syncModels: true
    defaultContextWindow: 128000
    defaultMaxTokens: 4096

ssrf:
  allowedDomains: []
  allowedCidrs: ["127.0.0.1/32"]
  blockedCidrs: []

modelsFile: "${TMP_DIR}/models.yaml"
defaultProvider: mu-xi
defaultModel: smoke-model

apps:
  - appId: smoke-app
    name: 本地冒烟业务
    token: "${APP_TOKEN}"
    allowedModels: ["mu-xi/smoke-model"]
    allowedNacosGroups: ["smoke-group"]
    config:
      mode: nacos
      group: smoke-group
      dataId: smoke-app.yaml
EOF

  log "启动 MAgent Server (--auto-migrate)..."
  "$server_bin" -config "${TMP_DIR}/server.yaml" -auto-migrate >"${TMP_DIR}/server.log" 2>&1 &
  SERVER_PID=$!
  save_state

  ok=0
  for _ in $(seq 1 40); do
    if ! kill -0 "$SERVER_PID" >/dev/null 2>&1; then
      echo "MAgent Server 提前退出，日志如下：" >&2
      cat "${TMP_DIR}/server.log" >&2
      return 1
    fi
    if curl -fsS "http://127.0.0.1:${SERVER_PORT}/readyz" >/dev/null 2>&1; then
      ok=1; break
    fi
    sleep 0.5
  done
  if [[ "$ok" -ne 1 ]]; then
    echo "MAgent Server /readyz 超时，日志如下：" >&2
    cat "${TMP_DIR}/server.log" >&2
    return 1
  fi

  trap - ERR INT TERM
  log "临时环境已就绪: BASE_URL=http://127.0.0.1:${SERVER_PORT} (state=${STATE_FILE})"
}

case "${1:-}" in
  up)     cmd_up ;;
  down)   cmd_down ;;
  status) cmd_status ;;
  *)
    echo "用法: $0 {up|down|status}" >&2
    exit 2
    ;;
esac
