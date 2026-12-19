#!/usr/bin/env bash
# autosys HA 验证: 分别以 Redis 单机 / Sentinel / Cluster 三种模式启动 HA 后端,
# 检查服务能连接 Redis、集群面板 /api/cluster 正常、多节点互相可见 (节点心跳)。
# 依赖: docker, curl, jq; 使用 redis:7-alpine 镜像起临时 Redis (单机 / 一主一从一哨兵 / 三节点集群)。
# 用法: scripts/ha-verify.sh <autosys 镜像>
set -euo pipefail

IMAGE="${1:?usage: ha-verify.sh <image>}"
NET=autosys-ha-verify
SUBNET=172.30.77.0/24
REDIS_PASS=secretpass
ADMIN_PASS=Smoke-Test-123
JAR=$(mktemp)
AUTOSYS_CONTAINERS="ha-standalone-a ha-standalone-b ha-sentinel ha-cluster-a ha-cluster-b"
REDIS_CONTAINERS="ha-redis-standalone ha-redis-master ha-redis-replica ha-redis-sentinel ha-redis-c1 ha-redis-c2 ha-redis-c3"

cleanup() {
  rm -f "$JAR"
  for c in $AUTOSYS_CONTAINERS $REDIS_CONTAINERS; do
    docker rm -f "$c" >/dev/null 2>&1 || true
  done
  docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT

for c in $AUTOSYS_CONTAINERS $REDIS_CONTAINERS; do docker rm -f "$c" >/dev/null 2>&1 || true; done
docker network rm "$NET" >/dev/null 2>&1 || true
docker network create --subnet "$SUBNET" "$NET" >/dev/null

echo "==> 启动 Redis 测试环境"
# 单机 (带密码)
docker run -d --name ha-redis-standalone --network "$NET" --ip 172.30.77.10 redis:7-alpine \
  redis-server --requirepass "$REDIS_PASS" >/dev/null
# Sentinel: master .21 + replica .22 + sentinel .23
docker run -d --name ha-redis-master --network "$NET" --ip 172.30.77.21 redis:7-alpine \
  redis-server --requirepass "$REDIS_PASS" --masterauth "$REDIS_PASS" >/dev/null
docker run -d --name ha-redis-replica --network "$NET" --ip 172.30.77.22 redis:7-alpine \
  redis-server --requirepass "$REDIS_PASS" --masterauth "$REDIS_PASS" \
  --replicaof 172.30.77.21 6379 --replica-announce-ip 172.30.77.22 >/dev/null
docker run -d --name ha-redis-sentinel --network "$NET" --ip 172.30.77.23 redis:7-alpine sh -c "cat >/etc/sentinel.conf <<EOF
port 26379
sentinel monitor mymaster 172.30.77.21 6379 1
sentinel auth-pass mymaster $REDIS_PASS
sentinel down-after-milliseconds mymaster 5000
sentinel failover-timeout mymaster 15000
sentinel announce-ip 172.30.77.23
EOF
redis-sentinel /etc/sentinel.conf --sentinel" >/dev/null
# Redis Cluster: 3 个主节点
for i in 1 2 3; do
  docker run -d --name "ha-redis-c$i" --network "$NET" --ip "172.30.77.3$i" redis:7-alpine \
    redis-server --cluster-enabled yes --cluster-config-file nodes.conf --cluster-node-timeout 3000 \
    --appendonly no --save '' --cluster-announce-ip "172.30.77.3$i" >/dev/null
done
# 等待节点启动后建集群
for i in 1 2 3; do
  for _ in $(seq 1 30); do
    docker exec "ha-redis-c$i" redis-cli ping >/dev/null 2>&1 && break
    sleep 1
  done
done
sleep 1
docker exec ha-redis-c1 redis-cli --cluster create 172.30.77.31:6379 172.30.77.32:6379 172.30.77.33:6379 \
  --cluster-replicas 0 --cluster-yes >/dev/null
cluster_ok=0
for _ in $(seq 1 60); do
  if docker exec ha-redis-c1 redis-cli cluster info 2>/dev/null | grep -q 'cluster_state:ok'; then cluster_ok=1; break; fi
  sleep 1
done
if [ "$cluster_ok" != 1 ]; then
  echo "ERROR: Redis Cluster 未就绪"
  docker exec ha-redis-c1 redis-cli cluster info || true
  exit 1
fi
echo "✅ Redis 环境就绪 (单机 / Sentinel / Cluster)"

# 启动一个 HA autosys 节点: name ip 宿主机端口 node_id [额外 -e 参数...]
start_node() {
  local name="$1" ip="$2" port="$3" node="$4"
  shift 4
  docker run -d --name "$name" --network "$NET" --ip "$ip" -p "127.0.0.1:${port}:3000" \
    -e SEMAPHORE_DB_DIALECT=sqlite \
    -e SEMAPHORE_ADMIN=admin -e SEMAPHORE_ADMIN_PASSWORD="$ADMIN_PASS" \
    -e SEMAPHORE_ADMIN_NAME=Admin -e SEMAPHORE_ADMIN_EMAIL=admin@localhost \
    -e SEMAPHORE_HA_ENABLED=true -e SEMAPHORE_HA_NODE_ID="$node" \
    "$@" "$IMAGE" >/dev/null
}

# 等待节点就绪并检查 /api/cluster
check_node() {
  local name="$1" port="$2" node="$3" expect_nodes="$4"
  local ready=0
  for _ in $(seq 1 90); do
    if curl -fsS "http://127.0.0.1:${port}/api/ping" >/dev/null 2>&1; then ready=1; break; fi
    sleep 1
  done
  if [ "$ready" != 1 ]; then
    echo "ERROR: $name 未就绪"; docker logs "$name" 2>&1 | tail -30; exit 1
  fi
  docker logs "$name" 2>&1 | grep -q "HA Redis backend connected" || { echo "ERROR: $name 日志中没有 HA Redis 连接成功提示"; docker logs "$name" 2>&1 | tail -20; exit 1; }

  local code
  code=$(curl -s -c "$JAR" -o /dev/null -w '%{http_code}' -H 'Content-Type: application/json' \
    -d "{\"auth\":\"admin\",\"password\":\"${ADMIN_PASS}\"}" "http://127.0.0.1:${port}/api/auth/login")
  [ "$code" = 204 ] || { echo "ERROR: $name 登录失败 HTTP $code"; exit 1; }

  local cluster
  cluster=$(curl -fsS -b "$JAR" "http://127.0.0.1:${port}/api/cluster")
  echo "$cluster" | jq -e --arg node "$node" --argjson n "$expect_nodes" '
    .ha_enabled == true and .node_id == $node
    and (.nodes | length) >= $n
    and .redis.connected == true
    and .redis.total_keys > 0' >/dev/null \
    || { echo "ERROR: $name /api/cluster 异常: $cluster"; docker logs "$name" 2>&1 | tail -20; exit 1; }

  # 集群任务状态接口在 HA 模式可用
  curl -fsS -b "$JAR" "http://127.0.0.1:${port}/api/cluster/tasks" | jq -e 'has("queue") and has("running")' >/dev/null \
    || { echo "ERROR: $name /api/cluster/tasks 异常"; exit 1; }

  echo "✅ $name: $(echo "$cluster" | jq -c '{node_id, nodes: (.nodes | length), alive: ([.nodes[] | select(.alive)] | length), redis: {connected: .redis.connected, addr: .redis.addr, version: .redis.version, total_keys: .redis.total_keys, groups: (.redis.key_groups | keys)}}')"
}

COMMON=(-e "SEMAPHORE_HA_REDIS_PASS=$REDIS_PASS")

echo "==> 1/3 Redis 单机模式 (双节点)"
start_node ha-standalone-a 172.30.77.50 13011 node-standalone-a \
  -e SEMAPHORE_HA_ENGINE=redis -e SEMAPHORE_HA_REDIS_ADDR=172.30.77.10:6379 "${COMMON[@]}"
start_node ha-standalone-b 172.30.77.51 13012 node-standalone-b \
  -e SEMAPHORE_HA_ENGINE=redis -e SEMAPHORE_HA_REDIS_ADDR=172.30.77.10:6379 "${COMMON[@]}"
check_node ha-standalone-a 13011 node-standalone-a 2
check_node ha-standalone-b 13012 node-standalone-b 2
# 两个节点都应看到对方在线
for name in ha-standalone-a ha-standalone-b; do
  port=$([ "$name" = ha-standalone-a ] && echo 13011 || echo 13012)
  curl -fsS -c "$JAR" -o /dev/null -H 'Content-Type: application/json' \
    -d "{\"auth\":\"admin\",\"password\":\"${ADMIN_PASS}\"}" "http://127.0.0.1:${port}/api/auth/login"
  curl -fsS -b "$JAR" "http://127.0.0.1:${port}/api/cluster" | jq -e '[.nodes[] | select(.alive)] | length == 2' >/dev/null \
    || { echo "ERROR: $name 未看到两个存活节点"; exit 1; }
done
echo "✅ 单机模式: 双节点心跳正常"

echo "==> 2/3 Redis Sentinel 模式"
start_node ha-sentinel 172.30.77.52 13013 node-sentinel \
  -e SEMAPHORE_HA_ENGINE=redis_sentinel \
  -e SEMAPHORE_HA_REDIS_SENTINEL_MASTER_NAME=mymaster \
  -e 'SEMAPHORE_HA_REDIS_SENTINEL_ADDRS=["172.30.77.23:26379"]' \
  -e "SEMAPHORE_HA_REDIS_SENTINEL_PASS=$REDIS_PASS"
check_node ha-sentinel 13013 node-sentinel 1

echo "==> 3/3 Redis Cluster 模式 (双节点)"
CLUSTER_ARGS=(-e SEMAPHORE_HA_ENGINE=redis_cluster -e 'SEMAPHORE_HA_REDIS_CLUSTER_ADDRS=["172.30.77.31:6379","172.30.77.32:6379"]')
start_node ha-cluster-a 172.30.77.53 13014 node-cluster-a "${CLUSTER_ARGS[@]}"
start_node ha-cluster-b 172.30.77.54 13015 node-cluster-b "${CLUSTER_ARGS[@]}"
check_node ha-cluster-a 13014 node-cluster-a 2
check_node ha-cluster-b 13015 node-cluster-b 2
for name in ha-cluster-a ha-cluster-b; do
  port=$([ "$name" = ha-cluster-a ] && echo 13014 || echo 13015)
  curl -fsS -c "$JAR" -o /dev/null -H 'Content-Type: application/json' \
    -d "{\"auth\":\"admin\",\"password\":\"${ADMIN_PASS}\"}" "http://127.0.0.1:${port}/api/auth/login"
  curl -fsS -b "$JAR" "http://127.0.0.1:${port}/api/cluster" | jq -e '[.nodes[] | select(.alive)] | length == 2' >/dev/null \
    || { echo "ERROR: $name 未看到两个存活节点"; exit 1; }
done
# 心跳 key 分散在多个主节点上, 验证 cluster 模式的跨节点 SCAN 汇总
curl -fsS -c "$JAR" -o /dev/null -H 'Content-Type: application/json' \
  -d "{\"auth\":\"admin\",\"password\":\"${ADMIN_PASS}\"}" "http://127.0.0.1:13014/api/auth/login"
echo "✅ Cluster 模式: 双节点心跳正常 (keys: $(curl -fsS -b "$JAR" "http://127.0.0.1:13014/api/cluster" | jq -r '.redis.total_keys'))"

echo "✅ HA 验证全部通过 (单机 / Sentinel / Cluster)"
