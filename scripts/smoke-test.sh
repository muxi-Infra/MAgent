#!/usr/bin/env bash
# 纯 HTTP/SSE 接口冒烟测试脚本（完全不依赖 Docker，可独立指向本地临时环境或任意远程部署实例）。
#
# 用法：
#   ./scripts/smoke-test.sh                                                 # 自动读取 smoke-env.sh up 生成的状态
#   BASE_URL=http://101.43.75.51:18090 APP_TOKEN=test666 ./scripts/smoke-test.sh  # 直连远程联调服务

set -euo pipefail

STATE_FILE="${SMOKE_STATE_FILE:-${TMPDIR:-/tmp}/magent-smoke.state}"

# 若未显式传入 BASE_URL，则从 smoke-env.sh 的状态文件加载默认目标
if [[ -z "${BASE_URL:-}" && -f "$STATE_FILE" ]]; then
  # shellcheck disable=SC1090
  source "$STATE_FILE"
fi

if [[ -z "${BASE_URL:-}" || -z "${APP_TOKEN:-}" ]]; then
  echo "缺少 BASE_URL 或 APP_TOKEN（请先运行 ./scripts/smoke-env.sh up，或显式传环境变量）" >&2
  exit 2
fi

AGENT_ID="${AGENT_ID:-helper}"
EXPECT_LOCAL_SKILL="${EXPECT_LOCAL_SKILL:-}"
EXPECT_TEXT="${EXPECT_TEXT:-}"

printf '[smoke-test] 目标服务: %s (agent=%s)\n' "$BASE_URL" "$AGENT_ID"

python3 - "$BASE_URL" "$APP_TOKEN" "$AGENT_ID" "$EXPECT_LOCAL_SKILL" "$EXPECT_TEXT" <<'PY'
import json, sys, urllib.error, urllib.request

BASE = sys.argv[1].rstrip("/")
TOKEN = sys.argv[2]
AGENT_ID = sys.argv[3]
EXPECT_LOCAL_SKILL = sys.argv[4]
EXPECT_TEXT = sys.argv[5]

AUTH = {
    "Authorization": f"Bearer {TOKEN}",
    "X-User-Id": "smoke-user",
    "Content-Type": "application/json",
}

def req(method, path, body=None, headers=None):
    data = json.dumps(body).encode() if body is not None else None
    r = urllib.request.Request(BASE + path, data=data, headers=headers or {}, method=method)
    try:
        with urllib.request.urlopen(r, timeout=30) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", errors="replace")

def check(name, cond, detail=""):
    if not cond:
        print(f"  [FAIL] {name}: {detail}", file=sys.stderr)
        sys.exit(1)
    print(f"  [PASS] {name}")

sid = ""
try:
    # 1. /healthz & /readyz
    st, _ = req("GET", "/healthz")
    check("GET /healthz -> 200", st == 200, f"status={st}")
    st, _ = req("GET", "/readyz")
    check("GET /readyz -> 200", st == 200, f"status={st}")

    # 2. /v1/runtime/status
    st, body = req("GET", "/v1/runtime/status", headers=AUTH)
    data = json.loads(body) if st == 200 else {}
    check("GET /v1/runtime/status -> live & healthy",
          st == 200 and data.get("degraded") is False and data.get("config_source") == "live",
          f"status={st} body={body}")

    # 3. /v1/skills
    st, body = req("GET", "/v1/skills", headers=AUTH)
    skills = json.loads(body).get("items", []) if st == 200 else []
    if EXPECT_LOCAL_SKILL:
        matched = [s for s in skills if s.get("name") == EXPECT_LOCAL_SKILL and s.get("source") == "local"]
        check(f"GET /v1/skills -> {EXPECT_LOCAL_SKILL} (source=local)",
              st == 200 and len(matched) == 1, f"status={st} body={body}")
    else:
        check("GET /v1/skills -> 200", st == 200 and isinstance(skills, list), f"status={st} body={body}")

    # 4. /v1/tools
    st, body = req("GET", "/v1/tools", headers=AUTH)
    tools = json.loads(body).get("items", []) if st == 200 else []
    if EXPECT_LOCAL_SKILL:
        check("GET /v1/tools -> contains load_skill",
              st == 200 and any(t.get("name") == "load_skill" for t in tools),
              f"status={st} body={body}")
    else:
        check("GET /v1/tools -> 200", st == 200 and isinstance(tools, list), f"status={st} body={body}")

    # 5. 创建 / 列表 / 查询会话
    st, body = req("POST", "/v1/sessions", body={"agent_id": AGENT_ID, "title": "smoke"}, headers=AUTH)
    sid = json.loads(body).get("session_id", "") if st == 201 else ""
    check("POST /v1/sessions -> 201", st == 201 and bool(sid), f"status={st} body={body}")

    st, body = req("GET", "/v1/sessions", headers=AUTH)
    check("GET /v1/sessions -> contains created session", st == 200 and sid in body, f"status={st} body={body}")

    st, body = req("GET", f"/v1/sessions/{sid}", headers=AUTH)
    check("GET /v1/sessions/:id -> 200", st == 200 and sid in body, f"status={st} body={body}")

    # 6. 发起 SSE Run
    st, body = req("POST", f"/v1/sessions/{sid}/runs",
                   body={"input": {"text": "回复 OK"}},
                   headers=AUTH)
    run_ok = st == 200 and "run_settled" in body and (not EXPECT_TEXT or EXPECT_TEXT in body)
    check("POST /v1/sessions/:id/runs -> 200 SSE settled", run_ok, f"status={st} body={body[:400]}")

    # 7. 查询持久化消息
    st, body = req("GET", f"/v1/sessions/{sid}/messages", headers=AUTH)
    msg_ok = st == 200 and (not EXPECT_TEXT or EXPECT_TEXT in body)
    check("GET /v1/sessions/:id/messages -> persisted", msg_ok, f"status={st} body={body[:400]}")

    # 8. 归档会话（接口级幂等清理）
    st, body = req("DELETE", f"/v1/sessions/{sid}", headers=AUTH)
    check("DELETE /v1/sessions/:id -> 200/204", st in (200, 204), f"status={st} body={body}")
    sid = ""

    # 9. 未授权拦截
    st, _ = req("GET", "/v1/agents")
    check("GET /v1/agents (no token) -> 401", st == 401, f"status={st}")
finally:
    if sid:
        try:
            req("DELETE", f"/v1/sessions/{sid}", headers=AUTH)
        except Exception:
            pass

print("[smoke-test] 全部接口校验通过")
PY
