# ignite 消息与投递模型（`contrib/messaging` + `contrib/kafka`）

> 状态：已实现；本文件为 v0.2 修订版（包名 `eventbus` → `messaging`，并修复了一轮对抗性审查发现的语义缺陷，见 §8）。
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
| `github.com/deeplooplabs/ignite/contrib/messaging`（`package messaging`） | 独立 `go.mod` | **零第三方依赖、不 import `ignite` 核心** | `Topic[T]`/`Event[T]`/`RawEvent`/`Marshaler` 模型、`Driver` 接口、`Bus` 共享流与统一重投循环、`Middleware`、内置 `MemoryDriver`、泛型 `Publish`/`Subscribe`/`Publisher[T]`、`Subscription` 与 `SubscriptionUnit` |
| `github.com/deeplooplabs/ignite/contrib/kafka`（`package kafka`） | 独立 `go.mod` | 本地 `messaging` + 公开 `github.com/segmentio/kafka-go v0.4.51` | `New(cfg, opts...) (*Driver, error)` 实现 `messaging.Driver`：Producer、按成员消费的 Reader、同步位移提交、SASL/TLS、致命错误分类与有界重试、topic 就绪保障、`Ping` 健康探针 |

接入 `ignite.Run`：`messaging` 提供 `SubscriptionUnit(sub)`（返回带 `Run(ctx)/Shutdown(ctx)` 的具体类型 `SubUnit`，结构化满足 `Unit`），`Bus` 本身实现 `Close(ctx) error`（满足 `Closer`）。因此资源关闭顺序为：订阅 `Shutdown` 等在途 → 全部 unit 退出后 `Closer` 关闭 `Bus`（`Bus.Close` 停掉所有底层流，并关闭它**拥有**的 `Driver`；用 `WithoutDriverOwnership()` 声明外部管理时不关）。

---

## 3. 公开 API 速览

```go
var OrderCreated = messaging.NewTopic[Order]("order.created") // 纯描述符，不绑定 Bus

// 创建 Bus（创建即用，无 Init/Start/pending 订阅阶段）
d, err := kafka.New(kafka.Config{Brokers: []string{"127.0.0.1:9092"}}, kafka.WithLogger(logger))
if err != nil { return err }
bus := messaging.New(d, messaging.WithLogger(logger)) // Bus 拥有 d，Close(bus) 会关闭 d
// Driver 由外部管理（多 Bus 共享 / 上层统一关闭）：messaging.New(d, messaging.WithoutDriverOwnership())
// 进程内开发与测试：bus := messaging.NewMemory(messaging.WithLogger(logger))

// 泛型发布（显式传 bus，绝不走 ctx 或全局查找）
id, err := messaging.Publish(ctx, bus, OrderCreated, order,
    messaging.WithKey(order.ID), messaging.WithHeader("source", "checkout"))

// 绑定式发布器（适合作为业务 struct 字段注入）
pub := messaging.NewPublisher(bus, OrderCreated)
id, err = pub.Publish(ctx, order, messaging.WithKey(order.ID))

// 泛型订阅：同步建立，失败当场返回 error
sub, err := messaging.Subscribe(ctx, bus, OrderCreated,
    func(ctx context.Context, e *messaging.Event[Order]) error {
        return svc.OnOrderCreated(ctx, e.Payload)
    },
    messaging.WithGroup("billing"),                 // 默认 DefaultGroup = "default"
    messaging.WithMembers(2),                       // 消费成员数，默认 1（严格顺序）
    messaging.WithMaxRedeliveries(5),               // 额外重投次数，默认 5（负数 = 不限），超限后止损
    messaging.WithRedeliveryBackoff(100*time.Millisecond, 5*time.Second), // 默认 100ms~5s
    messaging.WithHandlerTimeout(3*time.Second),    // 单次 handler 的 ctx deadline，默认 0 不限
)
if err != nil { return err }

// 接入核心 ignite.Run
err = ignite.Run(ctx, []ignite.Unit{
    ignite.Named("order-consumer", messaging.SubscriptionUnit(sub)),
}, ignite.WithClosers(bus), /* 其他 options */ nil)
```

底层非泛型入口也保留：`b.Publish(ctx, logicalTopic, *RawEvent, opts...) (string, error)` 与 `b.Subscribe(ctx, logicalTopic, HandlerFunc, opts...) (Subscription, error)`（`HandlerFunc = func(ctx, *RawEvent) error`）。

---

## 4. 核心契约（精确规则，没有隐藏分支）

### 4.1 消费分组与扇出

- **Group 就是 broker 里的消费组名**：未指定时为常量 `messaging.DefaultGroup = "default"`；**框架绝不自动拼接 handler 名或应用名**。两个微服务要各自收到全量事件，显式配不同 `Group`（如 `"billing"` 与 `"notify"`）。
- **同 `(物理topic, Group)` 共享一条底层流**：同一 Bus 内对相同 `(topic, group)` 多次 `Subscribe` 共享一个 `driver.Consume` 并在**进程内扇出**（减少 broker 订阅连接）。
  - ⚠️ 语义随部署拓扑变化：**同一进程内**同 group 的多个 Subscribe = 每个 handler 都收到全量；**跨进程**同 group = 竞争消费（一条消息只给一个进程）。需要"每个 handler 都收到全量"时请显式用不同 `Group`，不要依赖进程内扇出。
- **流级参数必须一致，冲突即报错**：共享流内的 `Members` / `MaxRedeliveries` / `RedeliveryBackoff` 只要不同，后到的 `Subscribe` **立即返回 `ErrStreamConfigConflict`**（绝不做“先建者生效、后配者静默忽略”的 lynx 式隐式覆盖）。不同策略请用不同 `Group` 隔离。`HandlerTimeout` 与 `WithSubscribeMiddleware` 是 handler 级参数，各 handler 独立不冲突。
- **逻辑 topic 映射冲突即报错**：两个不同逻辑 topic 被 `WithTopicMapping` 映射到同一物理 topic 且使用同一 `Group` 时，第二个 `Subscribe` 返回 `ErrTopicMappingConflict` —— 它们会争抢同一个消费组，消息被随机分流且 topic 归属错乱。
- **不同 `Group` 各自独立底层流**：消费组间广播（各自收全量）；内存驱动原生支持同组多 `Consume` 竞争消费、异组各自独立队列广播。

### 4.2 单层统一重投循环（唯一重投点）

每个共享流从驱动收到一条消息后，在 `sh.deliver`（`stream.go`）里执行：

1. 取当前活跃 handler 快照作为初始 `pending`；并发调用 `pending` 中每个 handler：
   - 统一 recover panic 为带堆栈的错误（`IsPanic(err)` 可判）；handler 调用 `runtime.Goexit` 按**失败**处理（不是 panic，recover 抓不到，绝不能当成成功）。
   - `WithHandlerTimeout(d)` 为**本次调用**派生带 deadline 的 ctx；框架**一直等到 handler 真正返回**——绝不为了"超时"遗弃 goroutine（那会造成泄漏、同一条消息并发重入、`Subscription.Close` 提前返回）。因此忽略 ctx 的 handler 会阻塞该流（关闭预算由调用方 ctx 决定）。
   - 每个 handler 收到独立的 `RawEvent` 深拷贝，`Topic` 为**逻辑 topic**（优先取消息头 `x-ignite-topic`，否则取本流的逻辑 topic）。
2. 本轮结束：返回 `nil` 的 handler 从 `pending` 移除（**运行期内绝不重跑已成功的 handler**）。`pending` 为空 → 返回 `true` 确认消息。
3. **没有任何 handler 能处理这条消息**（快照为空，或剩余失败的 handler 全部已注销）→ 返回 `false` **不确认**（绝不静默丢消息）。
4. 若流已取消（`ctx.Err() != nil || sh.ctx.Err() != nil`）→ 返回 `false` **不确认**，未完成的由下次启动重投。
5. 已重投次数达到 `MaxRedeliveries`（默认 5 = 额外重投 5 次共 6 次调用；0 表示只跑原始一次不重投；负数表示无限重投直到成功或关停）→ **毒消息止损**：
   - 记录 `Error` 日志（含逻辑 topic、msg_id、key、剩余失败 handler 数）。
   - 若配置了 `WithDLQ(fn)`：把原始消息（`Topic` 为逻辑 topic，方便直接 `b.Publish` 转发到死信 topic）和聚合 `cause` 交给 `fn`，最多尝试 3 次、每次独立 3s 预算。**DLQ 成功返回 `true` 确认跳过；DLQ 3 次均失败返回 `false` 不确认原消息**（Bus 已关闭时同样不确认）。
   - 未配置 `WithDLQ`：直接返回 `true` 确认跳过（不永久卡死分区后续消息）—— 这是**默认丢弃毒消息**的行为，需要"绝不丢"请显式配置 `WithDLQ`。
6. 未达上限则按指数退避（`backoffMin << (n-1)` 封顶 `backoffMax`，±20% 抖动防同步重投）等待后进入下一轮，**只对剩余失败的 `pending` 重跑**；退避可被 `ctx.Done()` 立即打断。

**未确认消息的驱动侧后果（关键，v0.2 修正）**：`deliver` 返回 `false` 且 ctx 仍存活时，驱动**必须停止该成员继续推进**（不再拉取下一条、不提交任何后续位移），并让本次 `Consume` 返回包裹 `messaging.ErrUnacknowledged` 的错误 → Bus 关闭 `Subscription.Done()`、经 `Subscription.Err()` 暴露 → `SubscriptionUnit.Run` 返回该错误触发 `ignite.Run` 异常关停。该消息在下次启动时由后端重投（内存驱动无持久化，进程退出即丢失）。
> 原因：消费组每个分区只记录**最高位移**。若在未确认某条消息后继续拉取并提交后续消息，后一次提交会连带把未确认的那条一起提交 → 静默丢消息。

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
- **同一消费成员内必须串行调用 `deliver`**（上一条 `deliver` 返回后才拉取下一条）。因此任意时刻单成员最多 1 条在途消息。
- **`ack` 三种情形**：
  - `ack == true`：驱动可以提交该消息位移 / 从队列移除。
  - `ack == false` 且 ctx 已取消：正常关停，成员停止拉取，`Consume` 返回 `nil`。
  - `ack == false` 且 ctx 仍存活：消息不可确认 —— 驱动必须**停止该成员推进**并让 `Consume` 返回包裹 `ErrUnacknowledged` 的错误（见 §4.2）。
- `Consume` 阻塞直到 `ctx` 取消（返回 `nil`）或发生**不可恢复致命错误**（必须返回非 nil，**不得**无限重试让进程"装健康"）。意外返回（含 nil）会被 Bus 视为流异常终止：关闭 `Subscription.Done()`、通过 `Subscription.Err()` 暴露，`SubscriptionUnit.Run` 随之返回该错误触发 `ignite.Run` 异常关停。
- `ConsumeRequest.Ready`：驱动在**真正具备消费条件**后非阻塞发送一次，Bus 在 `Subscribe` 新建共享流时同步等待该信号，确保 `Subscribe` 同步返回后 `Publish` 立即可达。**初始化失败时不发 Ready**（`Consume` 返回错误本身就是"未就绪"的信号；直接使用 Driver 的调用方应同时 `select ctx.Done()`）。
- `Consume` 返回前必须确保其内部所有 `deliver` 调用均已退出（Bus 据此安全释放 handler）。

### 4.4 `Subscription` 与优雅关停

- `Close(ctx) error`：幂等发起关闭（从共享流注销本 handler，若它是最后一个则取消整条底层流）并等待本 handler **在途调用真正返回**（受 `ctx` 预算约束）。第一次因 `ctx` 超时返回后，可再用新 `ctx` 调用继续等待；并发安全。
  - 并发正确性实现：`wg.Add(1)` 与 `closed` 检查在同一把 `stream.mu` 下原子完成，`Close` 标记 `closed=true` 也在同一把锁内 —— 杜绝 `wg.Wait()` 提前返回后又有新的 handler 调用启动的经典 Go 竞态；`callOnce` 同步返回，因此 `wg` 覆盖 handler 的真实执行期。
  - 内部事件监听用 `context.AfterFunc`（零常驻 goroutine）：调用方 `Subscribe` 传入的 `parentCtx` 取消会自动触发本订阅关闭（收尾预算 5s）；底层流退出会自动关闭各订阅的 `Done()`。
- `Err()`：底层流异常退出**先于**本句柄关闭完成时为非 nil；本句柄先正常 `Close` 完成则为 `nil`，此后流再异常退出也不改写（`markDone` 由 `sync.Once` 保护，Close 不会抹掉已记录的流错误）。
- `Bus.Close(ctx)`：幂等（`sync.Once`），停止所有共享流、按预算等待流退出后关闭它**拥有**的底层 `Driver`（预算已耗尽则用 3s 兜底预算尽力释放网络连接），之后所有 `Publish`/`Subscribe` 返回 `ErrClosed`。构造时传 `WithoutDriverOwnership()` 则不关 Driver。
- `Bus` 从不修改全局 `slog` 默认 logger，不往总线发任何 `lynx.*` 框架生命周期事件，不含 OTel 依赖（tracing/日志通过 `Middleware` 由外部包提供）。

### 4.5 内存驱动的两处固有差异（无持久化，无法消除）

- **没有活跃消费者时 `Publish` 不积压**：消息不进队列、直接返回 `nil`；队列随活跃 `Consume` 引用计数创建与回收（最后一个 `Consume` 退出即删除，避免"孤儿队列"让后续 `Publish` 永久阻塞）。
- **未确认消息随进程退出丢失**（Kafka 下会在下次启动时由 broker 重投）。

---

## 5. Kafka 驱动实现要点（`contrib/kafka`）

1. **消费模型**：`Members` 个成员 = `Members` 个独立 `kafka.Reader`（同 `GroupID`，Kafka 原生负责分区分配与 rebalance）。每个成员跑单线程串行循环：`FetchMessage` → `deliver` → 若 `ack=true` 则 `CommitMessages`；**`ack=false` 且 ctx 存活 → 立刻停止该成员并返回 `ErrUnacknowledged`**（绝不继续提交后续位移）。
2. **同步位移提交**：`ReaderConfig.CommitInterval` 固定为 `0`（kafka-go 语义：`CommitMessages` 同步提交到 broker 并等应答）。绝不因异步提交窗口丢确认。
   - 若 `deliver` 完成后 `ctx` 恰好被取消：用 `context.WithoutCancel(ctx)` 派生 `CommitTimeout`（默认 3s）做最后一次提交尝试，减少优雅关停时的重复消费。
3. **错误处理（v0.2 修正）**：
   - **致命错误立刻返回**：认证/授权/协议/配置类（`TopicAuthorizationFailed` / `GroupAuthorizationFailed` / `ClusterAuthorizationFailed` / `SASLAuthenticationFailed` / `UnsupportedSASLMechanism` / `IllegalSASLState` / `UnsupportedVersion` / `InvalidTopic` / `InvalidSessionTimeout` / `InvalidReplicationFactor` / `UnknownTopicOrPartition`）不再重试，直接让 `Consume` 返回错误。
   - **可恢复错误在原 Reader 上退避重试**（默认 100ms → 5s，带抖动）：kafka-go `Reader` 自带重连与重平衡；贸然 `Close`+重建会触发 `leaveGroup`/`joinGroup`，引发组内 rebalance 风暴、重复投递与乱序。**只有 Reader 已关闭（`io.EOF`）才重建**。
   - **连续失败有上限**：`Consumer.MaxConsecutiveFailures`（默认 10；负数 = 不限）对连续拉取失败与连续提交失败**分别**计数，超限返回错误，绝不无限静默重试。
4. **topic 就绪保障（有界）**：创建任何 Reader 之前先 `waitTopicReady`（短连接轮询 `conn.ReadPartitions` 直到 `len > 0`；2s 未出现且 `Consumer.AllowAutoTopicCreation` 允许时主动 `CreateTopics`，分区/副本用 broker 默认 `-1`）。预算由 `Consumer.TopicReadyTimeout` 给出（默认 30s；负数 = 不等待，探测一次不满足即报错）—— **绝不无限阻塞 `Subscribe`**。就绪后才发 `Ready` 并启动 Reader。
5. **Producer 模型**：单个 `kafka.Writer`（`Topic` 留空按每条消息物理 topic 发送，官方推荐的跨 goroutine 共享用法），默认 `RequiredAcks = -1`（全部 ISR）、`BatchSize = 100`、`BatchTimeout = 10ms`、`MaxAttempts = 5`、`WriteBackoffMin = 100ms` / `WriteBackoffMax = 1s`。0 值 `RequiredAcks` 视为未设置取 `-1`（防误配 fire-and-forget）。
   - **分区策略（v0.2 修正）**：`Murmur2Balancer{}`（`Consistent` 保持 false）+ **空 Key 传 `nil`**。kafka-go 文档明确警告"空非 nil key 永远哈希到同一分区"，开启 `Consistent` 会让无 key 消息全部堆到一个分区（热分区 + 单成员串行 = 吞吐塌陷）；有 key 的消息仍按 murmur2 路由（同 key 同分区、保序）。
6. **配置与启动期校验**：`Config` 强类型带 `yaml`/`json` tag（可直接被 `contrib/config.Load` 加载）。`New` 同步校验 brokers 非空、SASL 算法（PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512）与凭据、压缩格式、TLS CA 文件存在且为合法 PEM，以及**消费者参数自洽**（`min_bytes <= max_bytes`、`heartbeat_interval < session_timeout`、`rebalance_timeout >= session_timeout`）—— kafka-go 的 `NewReader` 对非法配置直接 `panic`，这里在构造期拦下；`newReader` 另有 panic 兜底转 error，绝不让进程崩掉。
7. **`Ping(ctx)` 健康检查**：依次尝试**所有** broker（任一成功即通过），执行一次 `conn.Brokers()` 元数据请求（强制完整 TCP/TLS/SASL 握手与协议交互），可直接 `h.Add("kafka", driver.Ping)` 注册到核心健康检查。
8. **消息头与 ID**：框架 header 只用 `x-ignite-id` 与 `x-ignite-topic`（无 `_watermill_message_uuid`）。`Publish` 自动生成 UUID v4 消息 ID 并写进 header；外部系统写入的无 ID 消息使用 `topic:partition:offset` 生成稳定确定性 ID 供日志追踪。
9. **关闭**：`Driver.Close(ctx)` 幂等；注意 kafka-go 的 `Reader.Close()` 会阻塞等待 `leaveGroup` 完成，因此可能超出 ctx 预算（ctx 到期返回 `ctx.Err()`，后台继续完成）。

### 联调真实 Kafka 时发现并修掉的 3 个 kafka-go v0.4.51 原生边界坑（记录在案）

这些坑全部通过 Docker 真实 broker 集成测试暴露，单看文档注释发现不了：

1. **`&kafka.Writer{...}` 字面量的 `AllowAutoTopicCreation` 默认是 `false`（注释/常识易误认成 true），且 `Transport.MetadataTTL` 零值默认是 `6s`**：Producer 发的 metadata 请求明确禁止 broker 自动建 topic，且“topic 不存在”的响应会被缓存 6 秒。导致若重试预算小于 6s，整段重试都在读 negative 缓存。→ 我们显式设置 `AllowAutoTopicCreation`（默认 `true`，`*bool` 区分显式 false）与 `MetadataTTL: 3s`。
2. **`WriteMessages` 在批次重试循环之前先同步调用 `w.partitions()` 查元数据**：若 topic 正在异步自动创建，该前置查询直接返回 `UnknownTopicOrPartition` 并退出，**完全不进入 `Writer.MaxAttempts` 重试**。→ 我们在 `Driver.Publish` 中对 `UnknownTopicOrPartition` 增加有界退避等待（默认 `TopicReadyTimeout = 8s`、负数为不重试，可被 ctx 立即打断）。
3. **订阅时物理 topic 尚不存在会让 kafka-go `Reader` 进入“空分区 generation”黑洞**：`partitionWatcher` 首次读分区失败会导致短时间连续 rebalance（实测 70ms 内 generation 1→6），一旦某代拿到空分区列表进入 ticker 循环，即使随后 topic 被创建出来也不再可靠恢复拉取（20s 超时实测仍 0 消费）。→ 我们在 `Consume` 创建任何 Reader **之前**先执行 `waitTopicReady`（有独立预算，见 §5.4），**topic 就绪后才发 `Ready` 信号并启动 Reader**。

---

## 6. 测试与验证

```bash
# 常规全模块测试（不依赖外部 broker；kafka 单测已 hermetic：writer 与 topic 探测均被替换）
bash hack/test.sh -race

# 真实 Kafka broker 集成测试（自动通过 Docker 起 KRaft Kafka，测完自动清理容器）
bash hack/kafka-it.sh -race

# 或已有 Kafka 集群时手动指定：
(cd contrib/kafka && IGNITE_KAFKA_BROKERS=127.0.0.1:9092 go test -race -run Integration ./...)
```

单测覆盖（`contrib/messaging` 与 `contrib/kafka`，`-race` 全绿）：
- 确认语义：未确认消息停止推进并以 `ErrUnacknowledged` 退出（内存）、Kafka 侧不再 fetch/commit；全部确认时按序提交。
- 无人可处理时不确认；流取消时不确认；毒消息超限 + DLQ 成功/失败两条路径。
- handler 超时：ctx 真被取消、绝不并发重入、`Close` 等 handler 真正结束；`runtime.Goexit` 视为失败。
- 内存队列随最后一个消费者退出回收（Publish 不再阻塞）；topic 映射冲突报错；`WithoutDriverOwnership`；`Err()` 不被后续 `Close` 抹掉。
- Kafka：致命错误立即返回、连续失败上限、瞬时错误不重建 Reader、`io.EOF` 才重建、topic 未就绪不发 `Ready`、topic 就绪预算有界、无 key 消息 `Key == nil`、配置自洽性校验。

真实 broker 集成覆盖（`hack/kafka-it.sh`，Apache Kafka 3.8.1 KRaft 单节点）：
- `Ping` 连通性与 `Subscribe` 后立即 `Publish` 收消息（字段/Header/Key/逻辑 topic 映射校验）。
- 同组两 handler 扇出重投（只重跑失败 handler 不连坐）+ 异组独立消费组隔离。
- 毒消息重投超限 → 钩子写入 Kafka 真实死信 topic（带 `x-dlq-cause` header）→ 后续正常消息不被卡死。
- 同一消费组跨进程重启：**已成功提交的位移不重投、在途未完成被取消的消息重新投递消费**（证明同步提交与 at-least-once 确认时机真实生效）。

## 7. 本版刻意不做（留待后续按需扩展）

- 逻辑 topic → 多个物理 topic 的一对多扇出映射（当前 `WithTopicMapping` 为一对一字符串映射；需要多 topic 订阅可用底层 `Driver` 扩展）。
- consumer lag metrics 自动导出与内建 OTel tracing（后续在独立 `contrib/telemetry` 包通过 `Middleware` 与 `slog` 提供）。
- 其他消息中间件驱动（Redis Streams / NATS / SLS）：接口已收敛为 3 方法的 `messaging.Driver`，有明确需求时各自以独立 module 实现即可。
- 未确认消息的"原地重投"：驱动无法在不破坏后续消息的前提下安全地回退位移，因此选择**停止成员 + 应用关停 + 下次启动由后端重投**。

## 8. 修订记录

**v0.2（包改名 + 对抗性审查后的语义修复）**
- 包/模块 `contrib/eventbus` → `contrib/messaging`（`package messaging`），import 路径与文档同步。
- **确认契约补齐**：`ack=false` 且 ctx 存活时驱动必须停止推进并返回 `ErrUnacknowledged`（此前 Kafka 会继续提交后续消息把未确认那条连带提交掉，内存驱动直接丢弃返回值）。
- **handler 超时不再遗弃 goroutine**：改为派生带 deadline 的 ctx 并等待 handler 真正返回（此前会泄漏、并发重入、`Close` 提前返回，且文档声称的"取消 handler ctx"并未实现）。
- **没有任何 handler 可处理时不确认**（此前空快照/全部注销会静默确认 → Kafka 提交位移丢消息）。
- **Kafka 致命错误立即返回**（此前所有拉取错误都当可恢复 → 认证失败变成无限重建循环、进程装健康）；新增连续失败上限；瞬时错误不再重建 Reader（避免 rebalance 风暴），仅 `io.EOF` 重建。
- **topic 就绪等待有界**（`Consumer.TopicReadyTimeout`，此前不可达 broker 会让 `Subscribe` 永久挂起）；初始化失败不再发 `Ready`。
- **Reader 构造 panic 防护 + 消费者配置自洽校验**（此前 `min_bytes > max_bytes` 之类会让进程崩溃）。
- **无 key 消息不再全部落同一分区**（`Consistent` 改 false + 空 key 传 `nil`）。
- 内存驱动队列按引用计数回收（此前孤儿队列让 `Publish` 永久阻塞）；`Close` 不再每次泄漏等待 goroutine。
- 新增 `WithoutDriverOwnership()`（此前 `Bus.Close` 无条件关闭用户传入的 Driver）。
- 逻辑 topic 映射冲突显式报错（`ErrTopicMappingConflict`）；`Subscription.Err()` 不再被后续 `Close` 抹掉；`WithRedeliveryBackoff` 不再静默保留旧默认；`publishDLQ` 检查 Bus 已关闭；`runtime.Goexit` 不再被当成成功。
- kafka 单测改为 hermetic（此前会真的去拨 `127.0.0.1:9092`）。

**已知取舍（待后续 API 收敛版本处理）**
- 同 group 进程内扇出 vs 跨进程竞争（§4.1）。
- 默认 `MaxRedeliveries=5` 且未配 DLQ → 超限静默确认跳过（默认丢毒消息）；是否改为必须显式选择策略待定。
- 订阅即起 goroutine（与 `Unit` 生命周期解耦）、`Subscribe(ctx)` 把 ctx 当生命周期句柄、handler ctx 派生自 `context.Background()`（带不到 trace/request id）。
