#!/usr/bin/env bash
# 一键运行 Kafka 的真实 broker 集成测试（自动通过 Docker 启动单节点 KRaft Kafka）。
# 覆盖两个 module：驱动 contrib/messaging/kafka 与 starter contrib/messaging/kafka/starter。
#
# 用法：
#   scripts/kafka-it.sh [-race]      # 可选传入额外的 go test 参数
#
# 环境变量：
#   KAFKA_IT_PORT   宿主机映射端口（默认 19092）
#   KAFKA_IT_KEEP=1 测试结束后保留容器（默认：若容器由本脚本创建则测试后自动删除）
set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
port="${KAFKA_IT_PORT:-19092}"
name="${KAFKA_IT_NAME:-orbit-kafka-it}"

created_by_script=0

cleanup() {
  if [[ "$created_by_script" == "1" && "${KAFKA_IT_KEEP:-0}" != "1" ]]; then
    echo "==> 清理测试容器 $name"
    docker rm -f "$name" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

# 1) 若已有运行中的同名容器则复用，否则新建
if docker ps --format '{{.Names}}' | grep -Fxq "$name"; then
  echo "==> 复用已运行容器 $name"
else
  docker rm -f "$name" >/dev/null 2>&1 || true
  echo "==> 启动单节点 KRaft Kafka 容器 $name (port=$port)"
  docker run -d --name "$name" \
    -p "$port:9092" \
    -e KAFKA_NODE_ID=1 \
    -e KAFKA_PROCESS_ROLES=broker,controller \
    -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
    -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:$port" \
    -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@localhost:9093 \
    -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER \
    -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
    -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1 \
    -e KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1 \
    -e KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0 \
    -e KAFKA_NUM_PARTITIONS=3 \
    -e CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk \
    apache/kafka:3.8.1 >/dev/null
  created_by_script=1
fi

# 2) 从宿主机探测映射端口可建立 TCP 连接（不能在容器内跑 kafka-topics.sh：advertised 是宿主机地址）
echo "==> 等待宿主机 127.0.0.1:$port 就绪..."
ready=0
for _ in $(seq 1 60); do
  if (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null; then
    exec 3>&- 3<&-
    ready=1
    break
  fi
  sleep 1
done
if [[ "$ready" != "1" ]]; then
  echo "Kafka 在 60s 内未就绪，容器最后日志如下：" >&2
  docker logs --tail 50 "$name" >&2
  exit 1
fi

# 3) 运行集成测试（驱动与它的 starter 各是独立 module，需分别进入目录执行；两个都跑完再汇总退出码）
modules=(
  "contrib/messaging/kafka"
  "contrib/messaging/kafka/starter"
)
status=0
for module in "${modules[@]}"; do
  echo "==> 运行 $module 的真实 broker 集成测试"
  (cd "$root/$module" && ORBIT_KAFKA_BROKERS="127.0.0.1:$port" go test "$@" -v -run Integration -timeout 180s ./...) || status=1
done
exit "$status"
