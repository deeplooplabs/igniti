# messaging-kafka：真实 Kafka 生产消费、DLQ 与位点提交

基于 `contrib/messaging-kafka`（`package kafka`，显式 import 路径）+ `contrib/messaging` 分层模型。

## 1. 一键启动本地 Kafka 并预建 topic

需要 Docker。在本目录（`_examples/messaging-kafka`）执行：

```bash
docker compose up -d
docker compose ps -a
```

`docker-compose.yaml` 做了三件事：

1. 起单节点 KRaft Kafka（`apache/kafka:3.8.1`），宿主机访问地址 `127.0.0.1:19092`（容器内部互访走 `kafka:29092`）；
2. **关闭 broker 的 `auto.create.topics.enable`**，防止探测或拼错 topic 名时隐式建出垃圾 topic；
3. `init-topics` 一次性容器自动预建 `orders-v1` 与 `orders-dlt-v1`（各 3 分区、副本因子 1）。

> 不想用 compose？用仓库 `scripts/kafka-it.sh` 的 `docker run` 参数起 broker 后，手动执行（在容器内 `bash` 或宿主机装有 Kafka 工具且连宿主机端口时把地址改为 `127.0.0.1:19092`）：
> `/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic orders-v1 --partitions 3 --replication-factor 1`
> `/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic orders-dlt-v1 --partitions 3 --replication-factor 1`

## 2. 运行示例

```bash
go run .
# 也可指定配置文件（或用环境变量覆盖 Group，例如新开一个独立消费组从头消费）：
CONFIG_FILE=config.yaml go run .
EX_GROUP=another-worker EX_DLQ_GROUP=another-dlq go run .
```

现象与 [`../messaging`](../messaging/) 内存示例一致：正常单成功、`flaky` 第 3 次成功、`poison` 重试耗尽进 DLQ、原消息才 Ack，框架零自动 header。观察完毕后按 `Ctrl+C` 优雅关停（排空在途 → `Receiver.Close` 做最终位点 Flush 并退组 → `pubs.Close` 关 Sender → `broker.Close` 关共享 Transport）。

重复执行 `go run .` 时，消费组会从上次提交的位点继续读本轮新追加的消息；想清空位点重新演示，执行 `docker compose down -v` 后再 `docker compose up -d`（或换 `EX_GROUP`）。

## 3. 关闭顺序与资源所有权（最容易写错的地方）

| 对象 | 类型轨道 | 交给谁管 | 正确写法 |
|---|---|---|---|
| `*kafka.Broker`（共享 Transport/Dialer） | `Closer`（用户拥有） | 用户 | `igniti.WithClosers(broker, pubs)` 中写前面 |
| `*messaging.Publishers`（接管 Sender） | `Closer` | 用户（`WithClosers`） | `igniti.WithClosers(broker, pubs)` 中写后面（LIFO 先关它） |
| `*messaging.Subscriptions`（接管 Receiver） | `Unit` | 框架（`igniti.Run`） | 放进 `[]igniti.Unit{subs, ...}`，**不要**放 `WithClosers` |
| 各个 `Receiver` 句柄 | 驱动句柄 | **`Subscriptions` 独有** | **绝不**单独放进 `WithClosers`（否则破坏“先排空后 Flush 位点再关连接”的顺序） |

## 4. 为什么消费者与生产者都不主动建 topic

- Kafka 消费组需要提前知道 topic 的分区数才能正确分配 partition 所有权；驱动用 kafka-go 的 `Client.Metadata`（只读，**不会**触发 kafka-go `ReadPartitions` 那种隐式 `AllowAutoTopicCreation=true` 副作用）探测 topic，在 `TopicReadyTimeout`（默认 30s，负数=只探测一次）预算内等不到就明确报错退出，而不是交给 `kafka.Reader` 永久空转卡死。
- 本目录 compose 特意关掉 `auto.create.topics.enable`，并在集成测试里验证了驱动探测不存在 topic 也不会在 broker 上建出 topic（见 `docs/MESSAGING.md` §8.6 的 kafka-go v0.4.51 踩坑备忘）。

## 5. 运行真实 Kafka 集成测试

测试文件 `integration_test.go` 在未设置 `IGNITI_KAFKA_BROKERS` 时自动跳过（所以日常 `scripts/test.sh` 不要求有 Kafka）。

设置环境变量后（compose 默认默认映射到 `19092`（可用环境变量 `KAFKA_PORT` 修改））：

```bash
# Linux / macOS
IGNITI_KAFKA_BROKERS=127.0.0.1:19092 go test -race -v -run TestKafka ./...

# Windows PowerShell
$env:IGNITI_KAFKA_BROKERS="127.0.0.1:19092"; go test -race -v -run TestKafka ./...
```

测试使用独立的 topic 名与 Group（每次运行用时间戳后缀），断言：

1. `Retry` 次数精确（正常 1 次、`flaky` 3 次、`poison` 各 3 次后进 DLQ）；
2. 线上传输的消息零自动 header（`len(Headers) == 1`）；
3. 优雅关停后通过 broker 管理 API `OffsetFetch` 直接核验：`order-worker` 与 `dlq-inspector` 两个消费组在所有分区上的已提交位点都已追平末端位点（证明 poison 已 Ack、停机 Flush 生效）。

## 清理

```bash
docker compose down -v   # 停止容器并删除卷数据
```
