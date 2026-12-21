#!/usr/bin/env bash
# autosys 镜像冒烟测试: SQLite 初始化、登录、中文界面、ansible / IaC 工具可用
# 用法: scripts/smoke-test.sh <镜像> [宿主机端口]
set -euo pipefail

IMAGE="${1:?usage: smoke-test.sh <image> [port]}"
PORT="${2:-13000}"
NAME=autosys-smoke
PASS=Smoke-Test-123

docker rm -f "$NAME" >/dev/null 2>&1 || true
trap 'docker rm -f "$NAME" >/dev/null 2>&1 || true' EXIT

docker run -d --name "$NAME" -p "${PORT}:3000" \
  -e SEMAPHORE_DB_DIALECT=sqlite \
  -e SEMAPHORE_ADMIN=admin \
  -e SEMAPHORE_ADMIN_PASSWORD="$PASS" \
  -e SEMAPHORE_ADMIN_NAME=Admin \
  -e SEMAPHORE_ADMIN_EMAIL=admin@localhost \
  "$IMAGE" >/dev/null

READY=0
for _ in $(seq 1 60); do
  if curl -fsS "http://127.0.0.1:${PORT}/api/ping" >/dev/null 2>&1; then READY=1; break; fi
  sleep 1
done
if [ "$READY" != 1 ]; then
  echo "ERROR: 服务未在 60 秒内就绪"
  docker logs "$NAME"
  exit 1
fi
echo "✅ /api/ping 正常"

# 管理员登录
JAR=$(mktemp)
trap 'rm -f "$JAR"; docker rm -f "$NAME" >/dev/null 2>&1 || true' EXIT
CODE=$(curl -s -c "$JAR" -o /dev/null -w '%{http_code}' -H 'Content-Type: application/json' \
  -d "{\"auth\":\"admin\",\"password\":\"${PASS}\"}" "http://127.0.0.1:${PORT}/api/auth/login")
[ "$CODE" = 204 ] || { echo "ERROR: 登录失败 HTTP $CODE"; docker logs "$NAME"; exit 1; }
echo "✅ 管理员登录正常"

# 自研增强功能: 功能开关全部打开, 对应接口不再是 404
INFO=$(curl -fsS -b "$JAR" "http://127.0.0.1:${PORT}/api/info")
echo "$INFO" | jq -e '.features
  | .workflows and .workflow_integrations_management and .audit_log_filters
    and .project_runners and .terraform_backend and .task_summary
    and .secret_storages and .secret_storage_management and .secret_storage_management_ex
    and .custom_roles_management and .global_roles_management
    and .docker_executor and .k8s_executor' >/dev/null \
  || { echo "ERROR: 功能开关未全部开启: $(echo "$INFO" | jq -c .features)"; exit 1; }
echo "✅ 功能开关正常"

expect_200() {
  local path="$1" method="${2:-GET}" data="${3:-}"
  local code
  if [ -n "$data" ]; then
    code=$(curl -s -b "$JAR" -o /dev/null -w '%{http_code}' -X "$method" -H 'Content-Type: application/json' -d "$data" "http://127.0.0.1:${PORT}${path}")
  else
    code=$(curl -s -b "$JAR" -o /dev/null -w '%{http_code}' -X "$method" "http://127.0.0.1:${PORT}${path}")
  fi
  [ "$code" = 200 ] || [ "$code" = 201 ] || { echo "ERROR: ${method} ${path} 返回 HTTP ${code}"; exit 1; }
}

# 角色 / 全局角色 / 角色映射 / Runner
expect_200 /api/roles
expect_200 /api/global-roles
expect_200 /api/global-roles/permissions
expect_200 /api/role_mappings
expect_200 /api/runners
expect_200 /api/runner_tags
# 审计日志筛选与导出
expect_200 '/api/audit/events?outcome=success'
expect_200 '/api/audit/events/export?format=csv'
expect_200 '/api/audit/events/export?format=jsonl'
# 工作流接口: 建一个项目后工作流列表应为 200 (实现前是 404)
PROJECT_ID=$(curl -fsS -b "$JAR" -H 'Content-Type: application/json' -d '{"name":"smoke"}' \
  "http://127.0.0.1:${PORT}/api/projects" | jq -r '.id // empty')
[ -n "$PROJECT_ID" ] || { echo "ERROR: 创建项目失败"; exit 1; }
expect_200 "/api/project/${PROJECT_ID}/workflows"
expect_200 "/api/project/${PROJECT_ID}/roles"
expect_200 "/api/project/${PROJECT_ID}/roles/all"
expect_200 "/api/project/${PROJECT_ID}/templates"
echo "✅ 增强功能接口正常 (roles / audit / runners / workflows)"

# 前端标题为中文, 只打包了中文国旗
curl -fsS "http://127.0.0.1:${PORT}/" | grep -q '<title>自动化平台</title>'
curl -fsS -o /dev/null "http://127.0.0.1:${PORT}/flags/zh_cn.svg"
CODE=$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:${PORT}/flags/en.svg")
[ "$CODE" != 200 ] || { echo "ERROR: 仍包含其他语言资源"; exit 1; }
echo "✅ 中文界面正常"

# 容器内工具链
docker exec "$NAME" sh -c '
  set -e
  # cryptography 的 DSA 弃用告警应已被抑制
  if ansible --version 2>&1 | grep -q CryptographyDeprecationWarning; then
    echo "ERROR: ansible --version 仍输出 CryptographyDeprecationWarning" >&2; exit 1
  fi
  autosys version
  ansible --version | head -1
  ansible-playbook --version | head -1
  tofu version | head -1
  terraform version | head -1
  terragrunt --version
  test -f /etc/autosys/config.json
  test -f /var/lib/autosys/database.sqlite
  date +%Z
'
echo "✅ 冒烟测试通过"
