# ignite 消息与投递模型（`contrib/eventbus` + `contrib/kafka`）

> 状态：已实现并通过真实 Kafka broker（Apache Kafka 3.8.1 KRaft）集成测试与跨模块端到端验证。
> 硬约束：**完全不依赖私有 `messaging-go` 模块**，传输、确认、重投、消费组、背压与死信机制全部在 ignite 内自建。

## 1. 为什么彻底重写而不是替换 `messaging-go` 的 import

在 lynx 中，`eventbus`（通用内核）、`contrib/messaging`（可路由持久 Bus）与 `contrib/messaging-kafka`（Kafka Transport）叠加 `messaging-go`（Sender/Receiver/Consumer 容器 + offset tracker/committer + middleware）后，长出了**四套各自为政的重试/重投循环与两套后端语义**：

| 层级 | lynx 代码位置 | 机制与参数 | 病灶 |
|---|---|---|---|
| ① handler 调用内 | `eventbus/invoke.go:99` | `Retry{MaxRetries, Backoff}` + `AutoAck(Once)` + `ContinueOnError(Swallow)` | `AutoAck` 只调一次吞错、`ContinueOnError` 重试完吞错、`panic` 不重试；4 个开关语义互相纠缠 |
| ② 订阅扇出裁决 | `contrib/messaging/subscription.go:260` | 全局 `redeliver` 表（`handler名 × 消息ID` 记账），超 `MaxRedeliveries` 单 handler 止损 | 任一 handler 失败触发 Nack，**同组里已成功的 handler 被连坐重跑**；按消息 ID 维护内存 map 有泄漏风险 |
| ③ Kafka lane 重投 | `messaging-kafka/subscribe.go:130` | `bridge` 把推式 handler 转 channel，Nack 后 sleep 在原 lane 内 for 循环重发 | 推式硬转拉式再传回信号（`ackResult` channel），控制流绕三层协程 |
| ④ 订阅重建 | `messaging-kafka/subscribe.go:60` | `ReconnectRetrySleep` + 快速失败指数退避 | 又一套退避参数，与上面三层退避叠加后用户无法预测“失败到底重试几次” |
| 内存 vs Kafka 分裂 | `invoke.go:49` / `memory.go:183` | 注释明确写“panic 内存丢弃、持久化重投”、“memory bus ignores max_in_flight” | 本地测试与线上行为不一致，需专门的 `parity_test.go` 硬凑对齐 |

外加 `messaging-go` 自带 `Consumer`（必须先 Subscribe 再 Start）、`Middleware.Retry`（第五处重试）、`_watermill_message_uuid` 历史 header、`bus:` 与 `kafka:` 双 map 按键名对齐路由。

**ignite 的重写结论**：
- 不抄 `messaging-go` 的 `Consumer`/`Receiver`/`internal/loop` offset tracker；**只把 kafka-go 的 `Writer` 和 `Reader`（公开、稳定的官方客户端）包在极薄的驱动层里**。
- 上层只保留**一个**投递重投循环，**内存与 Kafka 跑同一行代码**，从结构上不存在 `parity` 不一致。

---

## 2. 包与依赖边界

| 包 | Module | 依赖 | 职责 |
|---|---|---|---|
| `github.com/deeplooplabs/ignite/contrib/eventbus` | 独立 `go.mod` | **零第三方依赖、不 import `ignite` 核心** | `Topic[T]`/`Event[T]`/`RawEvent`/`Marshaler` 模型、`Driver` 接口、`Bus` 共享流与统一重投循环、`Middleware`、内置 `MemoryDriver`、泛型 `Publish`/`Subscribe`/`Publisher[T]`、`Subscription` 与 `SubscriptionUnit` |
| `github.com/deeplooplabs/ignite/contrib/kafka` | 独立 `go.mod` | 本地 `eventbus` + 公开 `github.com/segmentio/kafka-go v0.4.51` | `package kafka`，`New(cfg, opts...) (*Driver, error)` 实现 `eventbus.Driver`：Producer、按成员消费的 Reader、同步位移提交、SASL/TLS、底层重连退避、topic 就绪保障、`Ping` 健康探针 |

接入 `ignite.Run`：`eventbus` 提供 `SubscriptionUnit(sub)`（返回带 `Run(ctx)/Shutdown(ctx)` 的具体类型 `SubUnit`，结构化满足 `Unit`），`Bus` 本身实现 `Close(ctx) error`（满足 `Closer`）。因此资源关闭顺序为：订阅 `Shutdown` 等在途 → 全部 unit 退出后 `Closer` 关闭 `Bus`（`Bus.Close` 停掉所有底层流并关闭底层 `Driver`）。

---

## 3. 公开 API 速览

```go
var OrderCreated = eventbus.NewTopic[Order]("order.created") // 纯描述符，不绑定 Bus

// 创建 Bus（创建即用，无 Init/Start/pending 订阅阶段）
d, err := kafka.New(kafka.Config{Brokers: []string{"127.0.0.1:9092"}}, kafka.WithLogger(logger))
if err != nil { return err }
bus := eventbus.New(d, eventbus.WithLogger(logger)) // Bus 拥有 d，Close(bus) 会关闭 d
// 进程内开发与测试：bus := eventbus.NewMemory(eventbus.WithLogger(logger))

// 泛型发布（显式传 bus，绝不走 ctx 或全局查找）
id, err := eventbus.Publish(ctx, bus, OrderCreated, order,
    eventbus.WithKey(order.ID), eventbus.WithHeader("source", "checkout"))

// 绑定式发布器（适合作为业务 struct 字段注入）
pub := eventbus.NewPublisher(bus, OrderCreated)
id, err = pub.Publish(ctx, order, eventbus.WithKey(order.ID))

// 泛型订阅：同步建立，失败当场返回 error
sub, err := eventbus.Subscribe(ctx, bus, OrderCreated,
    func(ctx context.Context, e *eventbus.Event[Order]) error {
        return svc.OnOrderCreated(ctx, e.Payload)
    },
    eventbus.WithGroup("billing"),                 // 默认 DefaultGroup = "default"
    eventbus.WithMembers(2),                       // 消费成员数，默认 1（严格顺序）
    eventbus.WithMaxRedeliveries(5),               // 默认 5（负数 = 不限），超限后止损
    eventbus.WithRedeliveryBackoff(100*time.Millisecond, 5*time.Second), // 默认 100ms~5s
    eventbus.WithHandlerTimeout(3*time.Second),    // 单次 handler 超时，默认 0 不限
)
if err != nil { return err }

// 接入核心 ignite.Run
err = ignite.Run(ctx, []ignite.Unit{
    ignite.Named("order-consumer", eventbus.SubscriptionUnit(sub)),
}, ignite.WithClosers(bus), /* 其他 options */ nil)
```

底层非泛型入口也保留：`b.Publish(ctx, logicalTopic, *RawEvent, opts...) (string, error)` 与 `b.Subscribe(ctx, logicalTopic, HandlerFunc, opts...) (Subscription, error)`（`HandlerFunc = func(ctx, *RawEvent) error`）。

---

## 4. 核心契约（精确规则，没有隐藏分支）

### 4.1 消费分组与扇出

- **Group 就是 broker 里的消费组名**：未指定时为常量 `eventbus.DefaultGroup = "default"`；**框架绝不自动拼接 handler 名或应用名**。两个微服务要各自收到全量事件，显式配不同 `Group`（如 `"billing"` 与 `"notify"`）。
- **同 `(逻辑topic, Group)` 共享一条底层流**：同一 Bus 内对相同 `(topic, group)` 多次 `Subscribe` 共享一个 `driver.Consume` 并在进程内扇出（减少 broker 订阅连接）。
- **流级参数必须一致，冲突即报错**：共享流内的 `Members` / `MaxRedeliveries` / `RedeliveryBackoff` 只要不同，后到的 `Subscribe` **立即返回 `ErrStreamConfigConflict`**（绝不做“先建者生效、后配者静默忽略”的 lynx 式隐式覆盖）。不同策略请用不同 `Group` 隔离。`HandlerTimeout` 与 `WithSubscribeMiddleware` 是 handler 级参数，各 handler 独立不冲突。
- **不同 `Group` 各自独立底层流**：消费组间广播（各自收全量）；内存驱动的 `MemoryDriver` 原生支持同组多 `Consume` 竞争消费、异组各自独立队列广播。

### 4.2 单层统一重投循环（唯一重投点）

每个共享流从驱动收到一条消息后，在 `sh.deliver`（`stream.go`）里执行：

1. 取当前活跃 handler 快照作为初始 `pending`；并发调用 `pending` 中每个 handler（统一 recover panic 为带堆栈的错误；若设置了 `HandlerTimeout` 在独立 goroutine 执行并受超时约束，超时返回 `context.DeadlineExceeded` 并取消 handler ctx）。每个 handler 收到独立的 `RawEvent` 深拷贝且 `Topic` 为**逻辑 topic**。
2. 本轮结束：返回 `nil` 的 handler 从 `pending` 移除（**运行期内绝不重跑已成功的 handler**）。`pending` 为空 → 返回 `true` 确认消息。
3. 若流已取消（`ctx.Err() != nil || sh.ctx.Err() != nil`）→ 返回 `false` **不确认**，未完成的由下次启动重投。
4. 重投轮数达到 `MaxRedeliveries`（默认 5，0 表示只跑原始一次不重投，负数表示无限重投直到成功或关停）→ **毒消息止损**：
   - 记录 `Error` 日志（含逻辑 topic、msg_id、key、剩余失败 handler 数）。
   - 若配置了 `WithDLQ(fn)`：把原始消息（`Topic` 为逻辑 topic，方便直接 `b.Publish` 转发到死信 topic）和聚合 `cause` 交给 `fn`，最多尝试 3 次、每次独立 3s 预算。**DLQ 成功返回 `true` 确认跳过；DLQ 3 次均失败返回 `false` 不确认原消息（宁可下次重投也不丢死信）**。
   - 未配置 `WithDLQ`：直接返回 `true` 确认跳过（不永久卡死分区后续消息）。
5. 未达上限则按指数退避（`backoffMin << (n-1)` 封顶 `backoffMax`，±20% 抖动防同步重投）等待后进入下一轮，**只对剩余失败的 `pending` 重跑**；退避可被 `ctx.Done()` 立即打断。

**重试语义总结**：**只有这一层循环**；没有内层 `Retry` 循环，没有 `AutoAck`/`ContinueOnError` 开关。handler 里想忽略某类业务错误就显式 `if errors.Is(err, ErrAlreadyProcessed) { return nil }`。
**at-least-once 边界**：进程崩溃或关停导致未确认消息重启重投时，内存中的 `pending` 集合随进程消失，新进程从 broker 重新拉到该消息后**所有 handler 都会重新执行**（标准 at-least-once 语义，业务 handler 需保证幂等）。

### 4.3 `Driver` 接口契约（驱动只做纯 I/O）

```go
type DeliverFunc func(ctx context.Context, ev RawEvent) (ack bool)

type Driver interface {
    Publish(ctx context.Context, topic string, events ...RawEvent) error
    Consume(ctx context.Context, req ConsumeRequest, deliver DeliverFunc) error
    Close(ctx context.Context) error
}
```
- 驱动**禁止**实现业务重试、重投退避或确认聚合；驱动可负责底层网络断线重连。
- **同一消费成员内必须串行调用 `deliver`**（上一条 `deliver` 返回后才拉取下一条）。因此任意时刻单成员最多 1 条在途消息，`ack == true` 时提交该条位移必然连续——**不需要客户端 offset 区间追踪器（Tracker/Committer）**。
- `Consume` 阻塞直到 `ctx` 取消（返回 `nil`）或发生不可恢复致命错误（返回非 nil）。意外返回会被 Bus 视为流异常终止：关闭 `Subscription.Done()`、通过 `Subscription.Err()` 暴露，`SubscriptionUnit.Run` 随之返回该错误触发 `ignite.Run` 异常关停——**消费者挂了进程绝不装健康**。
- `ConsumeRequest.Ready`：驱动完成内部可消费初始化后非阻塞发送一次，Bus 在 `Subscribe` 新建共享流时同步等待该信号，确保 `Subscribe` 同步返回后 `Publish` 立即可达。

### 4.4 `Subscription` 与优雅关停

- `Close(ctx) error`：幂等发起关闭（从共享流注销本 handler，若它是最后一个则取消整条底层流）并等待本 handler 在途调用返回（受 `ctx` 预算约束）。第一次因 `ctx` 超时返回后，可再用新 `ctx` 调用继续等待；并发安全。
  - 并发正确性实现：`wg.Add(1)` 与 `closed` 检查在同一把 `stream.mu` 下原子完成，`Close` 标记 `closed=true` 也在同一把锁内 —— 杜绝 `wg.Wait()` 提前返回后又有新的 handler 调用启动的经典 Go 竞态。
  - 内部事件监听用 `context.AfterFunc`（零常驻 goroutine）：调用方 `Subscribe` 传入的 `parentCtx` 取消会自动触发本订阅关闭；底层流退出会自动关闭各订阅的 `Done()`。
- `Bus.Close(ctx)`：幂等（`sync.Once`），停止所有共享流、按预算等待流退出后关闭底层 `Driver`（若预算已耗尽则用 3s 兜底预算尽力关闭网络连接），之后所有 `Publish`/`Subscribe` 返回 `ErrClosed`。
- `Bus` 从不修改全局 `slog` 默认 logger，不往总线发任何 `lynx.*` 框架生命周期事件，不含 OTel 依赖（tracing/日志通过 `Middleware` 由外部包提供）。

---

## 5. Kafka 驱动实现要点（`contrib/kafka`）

1. **消费模型**：`Members` 个成员 = `Members` 个独立 `kafka.Reader`（同 `GroupID`，Kafka 原生负责分区分配与 rebalance）。每个成员跑单线程串行循环：`FetchMessage` → `deliver` → 若 `ack=true` 则 `CommitMessages`。
2. **同步位移提交**：`ReaderConfig.CommitInterval` 固定为 `0`（kafka-go 语义：`CommitMessages` 同步提交到 broker 并等应答）。绝不因异步提交窗口丢确认。
   - 若 `deliver` 完成后 `ctx` 恰好被取消：用 `context.WithoutCancel(ctx)` 派生 `CommitTimeout`（默认 3s）做最后一次提交尝试，减少优雅关停时的重复消费。
   - 单成员拉取失败（网络抖动/leader 切换）：在成员内关闭旧 Reader、指数退避（默认 100ms → 5s，带抖动）重建 Reader 继续消费；对 Kafka 客户端自身默认行为显式传参，不依赖隐式默认。
3. **Producer 模型**：单个 `kafka.Writer`（`Topic` 留空按每条消息物理 topic 发送，官方推荐的跨 goroutine 共享用法），默认 `RequiredAcks = -1`（全部 ISR）、`BatchSize = 100`、`BatchTimeout = 10ms`、`MaxAttempts = 5`、`WriteBackoffMin = 100ms` / `WriteBackoffMax = 1s`。0 值 `RequiredAcks` 视为未设置取 `-1`（防误配 fire-and-forget）。
4. **配置与启动期校验**：`Config` 强类型带 `yaml`/`json` tag（可直接被 `contrib/config.Load` 加载）。`New` 同步校验 brokers 非空、SASL 算法（PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512）与凭据、压缩格式、TLS CA 文件存在且为合法 PEM —— **CA 路径写错在 `New` 第一行就报错，绝不拖到运行期才暴雷**。
5. **`Ping(ctx)` 健康检查**：拨号到首个 broker 并执行一次 `conn.Brokers()` 元数据请求（强制完整 TCP/TLS/SASL 握手与协议交互），可直接 `h.Add("kafka", driver.Ping)` 注册到核心健康检查。
6. **消息头与 ID**：框架 header 只用 `x-ignite-id` 与 `x-ignite-topic`（无 `_watermill_message_uuid`）。`Publish` 自动生成 UUID v4 消息 ID 并写进 header；外部系统写入的无 ID 消息使用 `topic:partition:offset` 生成稳定确定性 ID 供日志追踪。

### 联调真实 Kafka 时发现并修掉的 3 个 kafka-go v0.4.51 原生边界坑（记录在案）

这些坑全部通过 Docker 真实 broker 集成测试暴露，单看文档注释发现不了：

1. **`&kafka.Writer{...}` 字面量的 `AllowAutoTopicCreation` 默认是 `false`（注释/常识易误认成 true），且 `Transport.MetadataTTL` 零值默认是 `6s`**：Producer 发的 metadata 请求明确禁止 broker 自动建 topic，且“topic 不存在”的响应会被缓存 6 秒。导致若重试预算小于 6s，整段重试都在读 negative 缓存。→ 我们显式设置 `AllowAutoTopicCreation`（默认 `true`，`*bool` 区分显式 false）与 `MetadataTTL: 3s`。
2. **`WriteMessages` 在批次重试循环之前先同步调用 `w.partitions()` 查元数据**：若 topic 正在异步自动创建，该前置查询直接返回 `UnknownTopicOrPartition` 并退出，**完全不进入 `Writer.MaxAttempts` 重试**。→ 我们在 `Driver.Publish` 中对 `UnknownTopicOrPartition` 增加有界退避等待（默认 `TopicReadyTimeout = 8s`、负数为不重试，可被 ctx 立即打断）。
3. **订阅时物理 topic 尚不存在会让 kafka-go `Reader` 进入“空分区 generation”黑洞**：`partitionWatcher` 首次读分区失败会导致短时间连续 rebalance（实测 70ms 内 generation 1→6），一旦某代拿到空分区列表进入 ticker 循环，即使随后 topic 被创建出来也不再可靠恢复拉取（20s 超时实测仍 0 消费）。→ 我们在 `Consume` 创建任何 Reader **之前**先执行 `waitTopicReady`（短连接轮询 `conn.ReadPartitions` 直到 `len > 0`，2s 未出现时若允许自动建 topic 则主动 `CreateTopics` 使用 broker 默认分区与副本参数），**topic 就绪后才发 `Ready` 信号并启动 Reader**。修复后 4 个真实集成测试均降至亚秒级完成（0.2s ~ 1.1s）。

---

## 6. 测试与验证

```bash
# 常规全模块测试（不依赖外部 broker，集成测试自动 skip）
bash hack/test.sh -race

# 真实 Kafka broker 集成测试（自动通过 Docker 起 KRaft Kafka，测完自动清理容器）
bash hack/kafka-it.sh -race

# 或已有 Kafka 集群时手动指定：
(cd contrib/kafka && IGNITE_KAFKA_BROKERS=127.0.0.1:9092 go test -race -run Integration ./...)
```

真实 broker 集成覆盖（Apache Kafka 3.8.1 KRaft 单节点实测通过，且 `-race -count=3` 连续多轮无抖动）：
- `Ping` 连通性与 `Subscribe` 后立即 `Publish` 收消息（字段/Header/Key/逻辑 topic 映射校验）。
- 同组两 handler 扇出重投（只重跑失败 handler 不连坐）+ 异组独立消费组隔离。
- 毒消息重投超限 → 钩子写入 Kafka 真实死信 topic（带 `x-dlq-cause` header）→ 后续正常消息不被卡死。
- 同一消费组跨进程重启：**已成功提交的位移不重投、在途未完成被取消的消息重新投递消费**（证明同步提交与 at-least-once 确认时机真实生效）。
- 跨模块端到端冒烟（外部消费者视角 `go.mod` + `GOWORK=off`）：核心 `ignite.Run` 协同 HTTP / gRPC / Health / Registry / `SubscriptionUnit(kafkaSub)` 真实消费 20/20 条后优雅摘流关停，`Closer` 关闭 Bus 连带关闭 Kafka Driver 零报错。

## 7. 本版刻意不做（留待后续按需扩展）

- 逻辑 topic → 多个物理 topic 的一对多扇出映射（当前 `WithTopicMapping` 为一对一字符串映射；需要多 topic 订阅可用底层 `Driver` 扩展）。
- consumer lag metrics 自动导出与内建 OTel tracing（后续在独立 `contrib/telemetry` 包通过 `Middleware` 与 `slog` 提供）。
- 其他消息中间件驱动（Redis Streams / NATS / SLS）：接口已收敛为 3 方法的 `eventbus.Driver`，有明确需求时各自以独立 module 实现即可。
