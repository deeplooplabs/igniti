# orbit 消息模型（messaging v0.3 精简收敛版）

> 本文是消息包 `contrib/messaging`、内存驱动 `contrib/messaging/memory`、Kafka 驱动 `contrib/messaging/kafka` 及其 starter `contrib/messaging/kafka/start` 与薄桥接模块 `contrib/messaging/topicbridge` 的**唯一权威契约说明**。
> 设计蓝本来自生产验证过的 `messaging-go`（`PublisherManager`/`SubscriberManager`（本包对应类型命名为 `Publishers`/`Subscriptions`）分层、`Sender`/`Receiver` 泵式 SPI、核心 runner 顺序派发、`Tracker` 连续前缀位点提交），并按 orbit 硬规矩做了裁剪与改造（见 [`MESSAGING-REDESIGN.md`](./MESSAGING-REDESIGN.md)，其中 §7 为后续的 A 组精简收敛拍板、§8 为类型命名收敛记录、§9 记录 Kafka 驱动从 `contrib/kafka` 改名到旧路径 `contrib/messaging-kafka`、§10 记录当前适配器路径层级收敛；与早期行冲突处以本文与 §7/§8/§9/§10 为准）。
> **orbit 不依赖私有模块 `messaging-go`**：代码全部自建在 `github.com/deeplooplabs/orbit` 仓库内。

---

## 1. 模块边界与分层总览

| 包 | Module | 依赖 | 角色 |
|---|---|---|---|
| `contrib/messaging`（`package messaging`） | 独立 module `github.com/deeplooplabs/orbit/contrib/messaging` | **零第三方、零根包 require** | 核心：信封、TopicMapping、编解码、发送门面（`Publishers`）、订阅集合（`Subscriptions`）与 runner、Ack 协议、中间件、DLQ |
| `contrib/messaging/memory`（`package memory`） | 同上（`contrib/messaging` module 子包） | 只 import 核心 `messaging` | 进程内驱动，与 Kafka 消费组/位点确认语义同构，用于单测与本地验证 |
| `contrib/messaging/kafka`（`package kafka`） | 独立 module `github.com/deeplooplabs/orbit/contrib/messaging/kafka` | 本地 `messaging` + `segmentio/kafka-go v0.4.51` | Kafka 驱动：显式 `Broker`、单物理 topic `Sender` / `Receiver` |
| `contrib/messaging/kafka/start`（`package kafkastart`） | 独立 module `github.com/deeplooplabs/orbit/contrib/messaging/kafka/start` | 本地 `kafka` + `messaging` + `contrib/start` | Kafka 的 starter：按 `orbit.messaging.kafka` 配置段代建集群连接、发布器与订阅器（§8.7） |
| `contrib/messaging/topicbridge`（`package topicbridge`） | 独立 module `github.com/deeplooplabs/orbit/contrib/messaging/topicbridge` | 本地核心 `orbit` + `messaging` | 薄桥接：`orbit.Topic` ↔ messaging（只做编解码与转发，不是可靠消息桥，见 §13） |

前三者（核心 `messaging`、`memory`、`kafka`）都**不 import 根包 `orbit`**，靠 Go 结构化类型直接对接框架；`topicbridge` 是唯一同时 import 根包与 `messaging` 的独立 module，两者互不依赖它（starter 自己只直接 import `messaging`，根包经它 `require` 的 `contrib/start` 带入）：

- `*messaging.Subscriptions` 有 `Up(ctx) error` / `Down(ctx) error` → 直接放进 `[]orbit.Unit` 传给 `orbit.Run`。
- `*messaging.Publishers`、`*kafka.Broker` 有 `Close(ctx) error` → 可直接传给 `orbit.WithClosers(...)`（也可 `defer`）。
- `*kafka.Broker` 的 `Ping(ctx) error` 可显式注册到 `Health.Register("kafka", broker.Ping)`（框架不做接口断言自动挂载，守 R1）。

四层单向职责：

```
业务代码（注入 *Publisher 发消息；把 handler 注册给 Subscriptions 收消息）
   │
   ▼
核心门面层   Publishers（按逻辑名持有 *Publisher 的不可变集合，Close 统一关 Sender）
            Publisher（单逻辑 topic 发送门面，无后台 goroutine）
            Subscriptions（订阅注册表 + 核心 runner + Ack/ErrorHandler + 中间件；是 orbit.Unit）
   │        构造时注入 map[messaging.TopicMapping]Sender / map[messaging.TopicMapping]Receiver，接管句柄关闭
   ▼
驱动 SPI     Sender（绑定 1 个物理 topic：Send + Close(ctx)）
            Receiver（绑定 1 个物理 topic + Group 等驱动配置：Receive 返回消息流与错误流 + Close(ctx)）
   │        驱动只做"泵"：拉取、重连/会话、确认绑定、位点簿记；不认识业务 handler、并发度、顺序、排空
   ▼
驱动实现     kafka.Broker.NewSender / NewReceiver（Kafka）   memory.Broker.NewSender / NewReceiver（内存）
```

**一句话记住边界**：**topic 集合只出现在 `Publishers` / `Subscriptions` 和组装代码里；Group 固定在驱动 `Receiver` 配置里；并发、顺序、排空、`AckMode`、重试、中间件、DLQ 全部在核心。**

---

## 2. TopicMapping（逻辑名 vs 物理名）与 Group 铁律

### 2.1 `TopicMapping`：逻辑名与物理名的配对

```go
t1 := messaging.NewTopicMapping("order.created", "order.created")     // 逻辑名 = 物理名（固定双参，显式写两遍）
t2 := messaging.NewTopicMapping("order.created", "order-created-v1")  // 逻辑名 → 物理名
```

- `TopicMapping` 字段私有、可比较、可作 map key：`Logical()`、`Physical()`、`String()`（同名只显示逻辑名，否则 `logical(physical)`）。`NewTopicMapping` 是**固定双参数**（不用可变参数做隐式省略，传多个物理名静默丢弃的歧义不存在）。
- `logical` 与 `physical` 都必须非空（例如 `NewTopicMapping("a", "")` 在 `Publishers` / `Subscriptions` 构造时报带上下文的参数错误，不静默回退）。
- **驱动只认物理名**（`Sender` / `Receiver` 构造时绑定一个物理 topic）；**逻辑名只活在 `TopicMapping`、`Publishers` / `Subscriptions`、日志与 `Message.Destination`（进程内字段，不上线）里**。
- 真实物理 topic、分区、offset 等驱动信息从 `Metadata` 读取（Kafka 辅助函数：`kafka.Topic(m)`、`kafka.Partition(m)`、`kafka.Offset(m)`、`kafka.Timestamp(m)`；memory：`memory.Offset(m)`）。

### 2.2 Group 是驱动消费配置，不做"同 Group 跨调用合并 fanout"

- **没有 `WithGroup`**：`Group` 在 `ConsumerConfig` 里构造 `Receiver` 时固定。
- **每个逻辑 topic 在一个 `Subscriptions` 里只允许一条订阅**：重复 `Subscribe` 同一逻辑名报 `ErrDuplicateSubscription`；想换 handler 组合逻辑（例如一个入口分发多种处理）写在 handler 或中间件里，或由框架层外的普通函数组合。
- **不同 Group 各自全量；同 Group 跨进程/跨实例竞争分担分区**（消费组原生语义，不在进程内发明一套"伪广播"）。
- 广播/多份独立进度：用**不同 `Group`** 构造不同 `Receiver`，注册为不同逻辑 `TopicMapping`（如 `NewTopicMapping("order.billing", "order-created")` 与 `NewTopicMapping("order.audit", "order-created")`）。
- **Kafka 的 `Group` 必须非空**：`Broker.NewReceiver` 在构造时直接报 `ErrGroupRequired`（`kafka-go` 空 `GroupID` 会走非消费组模式只读分区 0 静默漏其余分区，绝不拖到运行期才暴露）。memory 允许 `""` 作为普通组名，但跨驱动代码应始终显式使用非空 Group。
- **不支持运行中动态 `Subscribe` / 退订**：`Up` 后调用 `Subscribe` 返回 running 状态错误，`Down` 后返回包装 `ErrClosed` 的错误。配置在启动装配期一次固定（局部可推理）。

---

## 3. 生产端：`Publisher` / `Publishers`

### 3.1 最小示例

```go
// 1) 显式 Kafka Broker（持有共享 Transport / Dialer，无包级全局连接池）
broker, err := kafka.NewBroker(kafka.Config{Brokers: []string{"127.0.0.1:9092"}},
    kafka.WithLogger(logger))
if err != nil { return err }

// 2) 每个 Sender 绑定一个物理 topic
sender, err := broker.NewSender(kafka.ProducerConfig{Topic: "order-created-v1"})
if err != nil { return err }

// 3) Publishers 按逻辑 topic 注册并接管 Sender 句柄关闭
pm, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
    messaging.NewTopicMapping("order.created", "order-created-v1"): sender,
}, messaging.WithPublisherLogger(logger)) // 未注入 logger 时读 slog.Default()（本包从不修改它）
if err != nil { return err }

// 业务代码注入 *Publisher，不关心底层是 Kafka 还是内存
p, ok := pm.Get("order.created")
if !ok { return messaging.ErrUnknownTopic }

err = p.MarshalAndPublish(ctx, OrderCreated{ID: "o-1"}, // 默认 JSONMarshaler，无需每次传 WithMarshaler
    messaging.WithKey("o-1"),
    messaging.WithHeader("trace-source", "order-svc"))

// 原始字节直接发（Publish 是可变参数，既能发单条也能一次发一批 / slice... 展开）：
err = p.Publish(ctx, messaging.NewMessage([]byte("raw")), messaging.NewMessage([]byte("raw2")))
```

### 3.2 `Publisher` 方法（共 3 个公开方法）

| 方法 | 说明 |
|---|---|
| `Topic() TopicMapping` | 返回配对的逻辑/物理 topic |
| `Publish(ctx, msgs ...*Message) error` | 发原始消息（单条或批量）。`msgs` 为空直接返回 `nil`（不调中间件也不调 Sender）；含 nil 消息整批拒绝返回错误且不修改任何消息；所属 `Publishers` 关闭后返回包装 `ErrClosed` 的错误 |
| `MarshalAndPublish(ctx, payload any, opts ...MessageOption) error` | 用 Publisher 的编码器编码后发送（默认 `JSONMarshaler`） |

发送选项 `MessageOption`（只用于 `NewMessage` / `MarshalAndPublish`，与订阅选项天然分属不同函数参数类型，不会误传）：

- `WithKey(key string)`：路由键（Kafka 相同 Key 哈希到同一分区）。
- `WithHeader(k, v string)` / `WithHeaders(Headers)`：后者覆盖同名键。

### 3.3 消息头与编码器策略：零自动注入（连开关都没有）

- **框架从不自动写任何 header**：不写 UUID `id`、不写 `timestamp`、不写 `content-type`，也**不提供 `WithStandardHeaders` / `WithIDGenerator` 开关**。线上格式完全由调用方显式给的 `WithHeader` / `WithHeaders` 决定——这遵守 orbit「不偷偷改用户数据、不提供替用户自动做的暗管」原则。
- 编码器由 `Marshaler` 接口定义，**只有两个方法**：`Marshal(v any) ([]byte, error)` 与 `Unmarshal(data []byte, dst any) error`（**没有 `ContentType()`**，自定义编码器不必多实现一个无人调用的方法）。内置 `JSONMarshaler`（`Publishers` / `Subscriptions` 默认）与 `RawMarshaler`（`[]byte`/`string`）。需要写 `content-type` 时调用方显式传 `WithHeader("content-type", ...)` 即可。
- 单 topic 换编码器：`WithTopicMarshaler("order.created", rawMarshaler)`。topic 级配置（`WithTopicMarshaler` / `WithTopicPublishMiddleware`）引用未注册的逻辑 topic 时，`NewPublishers` 直接报包装 `ErrUnknownTopic` 的错误。

### 3.4 发布中间件与部分失败 `SendError`

发布链顺序（自外向内）：`Publishers` 级 `WithPublishMiddleware` → `topic 级 WithTopicPublishMiddleware` → `Sender.Send`。中间件可从 `msgs[0].Destination` 读到逻辑名。`Publisher` 每次 Publish 每次组链，中间件内不做隐式重试。

部分批量失败由 `*messaging.SendError` 表达（`Errs []error` 与发送顺序一一对应，成功位为 `nil`）：

```go
err := p.Publish(ctx, m1, m2)
var se *messaging.SendError
if errors.As(err, &se) {
    failedCount := se.Failed() // 失败条数；Errs 保留驱动原始错误，errors.Is / errors.As 照常穿透
}
```

> **核心不提供"发布队列"（PublishQueue）**：`Publish` 返回 `nil` 的含义永远保持"已交给驱动并获确认"，不随配置悄悄变成"已进内存队列"。若需要非阻塞入队或自行攒批，在调用方自己的组件里先 `json.Marshal`（或自己的编码函数）组装 `messaging.NewMessage(data, opts...)` 放进自己的队列，再调 `p.Publish` 批量发出——少一个必须记得包装的全局句柄，漏包一处也不会悄悄绕过队列。

---

## 4. 消费端：`Subscriptions` 与订阅选项

### 4.1 组装与运行

```go
recv, err := broker.NewReceiver(kafka.ConsumerConfig{
    Topic:       "order-created-v1", // 物理 topic
    Group:       "billing-service",  // 消费组，构造时固定且必填
    StartOffset: "earliest",
})
if err != nil { return err }

sm, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
    messaging.NewTopicMapping("order.created", "order-created-v1"): recv,
},
    messaging.WithSubscriberLogger(logger),
    messaging.WithSubscribeMiddleware(messaging.Retry(3, 100*time.Millisecond)), // 可选：瞬时错误有限重试
    // messaging.WithErrorHandler(messaging.DLQErrorHandler(pm, "")),           // 可选：失败入死信
)
if err != nil { return err }

err = sm.Subscribe("order.created", myHandler,
    messaging.WithConcurrency(8),
    messaging.WithOrdering(messaging.OrderAuto),
    messaging.WithInflightTimeout(10*time.Second),
)
if err != nil { return err }

// 直接交给 orbit.Run：Up/Down 结构化满足 Unit
return orbit.Run(ctx, []orbit.Unit{sm}, orbit.WithClosers(broker, pm))
```

`Subscribe`（以及包级泛型 `SubscribeTyped`）**只返回 `error`**：它只做装配期静态登记（返回 `nil` 即成功），不返回订阅句柄——没有运行中退订、没有单订阅启停、没有 `Stats()` 句柄，生命周期 100% 归 `Subscriptions`。

### 4.2 `Subscribe` 选项与默认值（参数校验规则）

规则：**默认值在应用选项前预填，显式传值按实值校验**（"没传"和"显式传 0"绝不混淆；负数与非法枚举在装配期返回**带具体参数值的普通 error**，不静默钳制也不为参数错误导出成堆哨兵）。

| 选项 | 默认值（未传时） | 说明与非法值处理 |
|---|---|---|
| `WithAckMode(mode)` | `AckAuto` | `AckAuto`：handler 成功自动 Ack；`AckManual`：handler 返回前必须显式 `msg.Ack`。非法枚举装配期报错 |
| `WithOrdering(mode)` | `OrderAuto` | `OrderAuto` / `OrderByKey` / `OrderByPartition`，见 §4.3。非法枚举装配期报错 |
| `WithConcurrency(n)` | `1` | 核心 worker 数。显式 `n <= 0` 装配期报错 |
| `WithInflightTimeout(d)` | `30s`（`DefaultInflightTimeout`） | 停止时等在途 handler 的窗口；**显式传 `0` = 零等待立即取消未完成的在途 handler ctx**；`d < 0` 装配期报错 |
| `WithBuffer(n)` | `0` | 每个 worker slot 的额外排队缓冲，slot 容量 = `1 + n`。默认 0 表示 worker 忙直接背压到驱动。**满了只背压，绝不丢弃消息**。`n < 0` 装配期报错 |
| `WithMiddleware(mws...)` | `nil` | 订阅级消费中间件（在 `Subscriptions` 级中间件内层执行） |

`Subscriptions` 构造选项（`SubscriptionsOption`）：

- `WithSubscriberLogger(*slog.Logger)`：消费侧日志器，未注入（nil / 未传）时读 `slog.Default()`，本包从不修改它。
- `WithSubscriberMarshaler(Marshaler)`：给 `SubscribeTyped` 用的默认解码器（默认 `JSONMarshaler`）。普通 `Subscribe` 框架层不解码。
- `WithSubscribeMiddleware(...)`：`Subscriptions` 级消费中间件（对该集合所有订阅生效）。
- `WithErrorHandler(ErrorHandler)`：统一失败处理（默认原样返回错误 → 不 Ack 停订阅，保证至少一次）。
- `WithErrorIsolation(handler)`：开启订阅失败隔离。`handler` 必须非 nil，否则 `NewSubscriptions` 返回错误（**不允许静默隔离**）。
- `WithReceiverCloseTimeout(d)`：排空后单条订阅关闭 Receiver（Flush + 关会话）的等待预算，未传默认 `10s`（`DefaultReceiverCloseTimeout`）。**显式传 `0` = 零预算（立即到期），绝不折叠成默认 10s**；负数在 `NewSubscriptions` 报错并清理已接管的 Receiver。

### 4.3 顺序与并发模型（核心 runner）

驱动产出**一条**按分区内原始拉取顺序排列的无缓冲 `msgCh`；核心一个 dispatcher goroutine 按 `Ordering` 把消息落进 `N` 个 worker 各自的 slot channel（容量 `1 + buffer`）：

- **同一 slot 内严格串行，不同 slot 并行。**

| 模式 | 有 Key | 无 Key + 有分区（驱动声明了 `PartitionedReceiver`） | 无 Key + 无分区 | 有效并行度 |
|---|---|---|---|---|
| `OrderAuto`（默认） | 同 Key 哈希串行 | 同分区取模串行 | 轮询无顺序 | Key 流量 N；无 Key ≤ 分区数；无分区驱动 N |
| `OrderByKey` | 同 Key 哈希串行 | 轮询无顺序（忽略分区） | 轮询无顺序 | N |
| `OrderByPartition` | 按分区串行（忽略 Key） | 同分区严格串行 | **不可用**：`Subscribe` 装配期报错 | ≤ 分区数 |

**范围声明（务必理解）：**

1. **顺序保证范围是单个 Receiver 内**。跨实例顺序取决于驱动：Kafka 由消费组把分区固定给一个消费者 + 生产端同 Key 同分区，分配稳定期间跨实例同 Key 有序；重平衡瞬间/跨消费者全局顺序不承诺。
2. **`OrderAuto` 下同一分区若混有有 Key 和无 Key 消息**，两类之间不保证相对顺序（有 Key 走 Key 哈希、无 Key 走分区）。要分区全序请显式 `OrderByPartition`。
3. **无 Key 分区流量在 `OrderAuto` 下的并行度 ≤ 分区数**（有意取舍：要满 N 吞吐用 `OrderByKey`）。核心**不在派发热路径维护"空闲 worker"猜测采样或告警**，并行效率与分区配比请直接看驱动消费组 lag 监控。
4. **UUID / 随机 Key 也是非空 Key**：会被 `OrderAuto` 当有效 Key 打散（满吞吐、无分区顺序）。需要分区顺序请显式 `OrderByPartition`（框架不做"长得像 UUID 就忽略"的启发式）。
5. **零值陷阱防护**：分区号 `0` 是合法 Kafka 分区。核心只信任实现了 `PartitionedReceiver` 且 `Partitioned() == true` 的驱动给出的 `msg.Partition`；未声明该能力的 Receiver 消息一律按 `NoPartition` 处理。`OrderByPartition` 下若产出 `Partition < 0` 的消息，订阅立即失败返回分区错误。
6. **为什么只有纯背压、没有 `OverflowDrop`（溢出丢弃确认）**：orbit 消息底座承诺**至少一次、不静默丢业务消息**。"缓冲满就丢弃新消息并 Ack"会让框架替业务静默丢数据，还得多维护一套丢弃回调、丢弃计数和"丢弃为何必须 Ack"的补丁逻辑。因此核心只有背压：核心在途容量上界为 `concurrency × (1 + buffer)` 的槽位空间加 dispatcher 手中正在移交的 1 条消息；装满后 dispatcher 阻塞在槽位写入上，无缓冲 `msgCh` 上的拉取随之停止，背压自然传回驱动。**没有任何配置能让核心丢弃并确认业务消息**；确有采样/丢弃诉求请在业务自己的中间件里显式编写。停机时已进入核心但尚未开始执行的消息一律不处理、不 Ack，留给后端重投。

---

## 5. Ack 协议、重试、错误处理与 DLQ

### 5.1 处理链顺序（最关键的一张图）

```
stamp Destination（设为逻辑 topic）
  → Ack / ErrorHandler 协议（withAckProtocol）
      → Subscriptions 级中间件（WithSubscribeMiddleware）
          → 订阅中间件（WithMiddleware，例如 Retry）
              → 业务 handler（最内层内建 panic 捕获）
```

因为 **`Retry` 位于 Ack 协议内层**，重试重跑的是业务 handler，**重试期间不会 Ack，最终只触发一次 Ack 或一次 ErrorHandler**。

### 5.2 确认结局与 `ErrorHandler`

`Message` 提供 `Ack(ctx)`（互斥锁保护：重复调用幂等 no-op；`Ack` 底层失败返回 error 且保持未确认状态，可再次调用重试；驱动 `Close` 置 `closing` 后 `Ack` 为 no-op 返回 `nil`）：

1. **`AckAuto`（默认）**：handler 返回 `nil` → 自动 `Ack`（handler 内已自行 `Ack` 过的也不会重复）。
2. **`AckManual`**：handler 必须在返回前显式 `msg.Ack`；返回 `nil` 但从未调用 `Ack` → 视为 `ErrNotAcknowledged` 进入 `ErrorHandler`。
3. **出错后进入 `ErrorHandler(ctx, msg, err) error`**（触发条件：handler 返回非 nil error，或 `AckManual` 下 `ErrNotAcknowledged`）：
   - **返回 `nil`**：表示失败已被妥善处置（例如已投递到 DLQ，或业务明确决定跳过）→ 框架对原消息 `Ack`（确保位点推进），订阅继续运行后续消息。
   - **返回非 `nil`**：不 `Ack`，本条订阅以该错误结束（随后按 fail-fast 或隔离策略处理）。对至少一次驱动，未提交位点的消息会在下次消费（重启/重平衡）时重新投递。
4. **例外：排空超时/强制关停导致 `handlerCtx` 被取消时**，框架不再调用 `ErrorHandler`（也不拿已取消的 ctx 去发 DLQ）也不 `Ack`——消息直接留给后端重投，避免把"仅仅因为停机超时"的取消当成业务毒消息误投死信。

> **为什么没有 `Nack`？** Kafka 这类基于位点的日志驱动根本不存在单条"否定确认"——`messaging` 的两个驱动在底层 Acknowledger 上都无法执行 Nack。想表达"这条没处理好"，handler 直接 `return err` 就会走**完全相同**的 `ErrorHandler` → 不 Ack / DLQ Ack 路径。少一个 `Nack` 就少一套三态 `ackState` 与"Nack 后复位再 Ack"的状态机空转，`Acknowledger` SPI 也收敛为单方法 `Ack(ctx) error`。

### 5.3 为什么默认不在核心做"无限循环重投"，而是 `Retry` 中间件 + `ErrorHandler`？

拉式驱动（Kafka）的物理约束决定了：**单条否定确认并不存在，重投的本质是"不提交这条位点并结束当前消费会话（或重平衡）"**。

- 如果核心对失败消息做死循环重投，该消息会堵死其所在分区的连续前缀（后面的位点都无法提交），并掩盖下游真实故障。
- 因此 orbit 把关注点正交拆开：
  - **瞬时抖动**：显式挂 `Retry(maxAttempts, delay)` 中间件做有限次数重试。边界语义明确不做暗箱修改：`maxAttempts` 是含首次的总尝试次数（`<= 1` 即只执行 1 次不重试），`delay` 是重试前固定等待（`<= 0` 立即重试不等待，与 `time.Sleep` 一致；等待期间响应 ctx 取消）。要求 handler 幂等。
  - **持久失败/毒消息兜底**：交给 `ErrorHandler`——默认是保至少一次停订阅；业务可选择配 `DLQErrorHandler` 或自己的降级/跳过函数（返回 `nil` 则 Ack 推进）。
- 核心内建中间件只提供 `Retry` 和 `Logging(logger)`（`Logging(nil)` 视为未注入，读 `slog.Default()`）。

### 5.4 `DLQErrorHandler`

```go
messaging.WithErrorHandler(messaging.DLQErrorHandler(pm, "")) // 空 dest 默认 "<原逻辑目的地>.DLT"
```

- 死信 topic 是**注册在 `pm`（`Publishers`）中的逻辑 topic**，因此死信可以投递到与源完全不同的驱动/集群。
- 死信保留原 `Key`、`Payload`（独立拷贝）与全部 `Headers` 副本，追加两个头：
  - `dlq.original-destination`：原逻辑目的地；
  - `dlq.error`：错误字符串（panic 错误也不含堆栈，避免每条死信携带几 KB 栈信息）。
- **安全保证**：死信 topic 未注册（返回 `ErrUnknownTopic`）或投递失败时，`DLQErrorHandler` 返回非 nil error → 原消息**不会被 Ack**，订阅失败退出，绝不在死信没落盘前悄悄确认原消息。
- 死信 `Publisher` 必须用**同步确认**的发送端（内置 `kafka.Sender` 默认就是同步确认）。

### 5.5 Panic 安全（无需手动挂 Recover）

核心有三层 panic 防线，任何 handler 忘记做任何防护都**不会导致整个进程崩溃**：

1. 最内层包住业务 handler：panic 转为普通 `error`（同时通过 logger 写堆栈，未注入 logger 时用 `slog.Default()`）→ **外层 `Retry` 能像对待普通错误一样重试它**；重试仍失败则带着精简 panic 错误进入 `ErrorHandler` / DLQ。
2. Ack 协议外层包住整条中间件链：用户中间件 panic 同样被捕获转错误进入 `ErrorHandler`。
3. worker 最外层兜底：`ErrorHandler` 或 `Ack` 自身 panic 也会变成订阅失败错误停止本订阅，而不让进程崩掉。

### 5.6 强类型消息：`TypedMessage[T]` / `SubscribeTyped` / `HandleTyped`

```go
type TypedMessage[T any] struct {
    *Message          // 内嵌原始信封：Key / Headers / Destination / Partition / Metadata / Message.Payload / Ack
    Payload T         // 解码后的业务对象（原始线上字节直接读 tm.Message.Payload）
}
```

```go
// 用 Subscriptions 默认解码器（默认 JSON，可用 WithSubscriberMarshaler 改）：
err := messaging.SubscribeTyped(sm, "order.created",
    func(ctx context.Context, tm *messaging.TypedMessage[OrderCreated]) error {
        return handle(ctx, tm.Payload, tm.Header("trace"))
    }, messaging.WithConcurrency(4))

// 单个 topic 使用不同解码器（例如 Protobuf）：
err = sm.Subscribe("order.protobuf", messaging.HandleTyped(protoMarshaler, handler), opts...)
```

- 解码失败**作为普通错误返回给 `ErrorHandler`**（默认停订阅；配 DLQ 则进死信后 Ack），绝不会在框架里对格式错误的毒消息盲目重试到死。
- `RawMarshaler` 解码到 `[]byte` 时也会复制新切片，不共享底层数组。

---

## 6. 生命周期、关停时序与预算（与 `orbit.Run` 的配合）

### 6.1 状态机与错误报告归属（为什么 `Up` 和 `Down` 返回值不会重复）

状态机：`idle` --`Up`--> `running` --退出/停止--> `closed`（一次性对象，不可重启）。
- `idle` 下无订阅直接 `Up`：状态置 `closed`，关闭全部持有的 Receiver（不泄漏），返回 `ErrNoSubscriptions`。
- `Down` 在 `Up` 前调用：直接置 `closed` 并在 `ctx` 预算内关闭全部 Receiver；之后再 `Up` / `Subscribe` 返回包装 `ErrClosed` 的错误（`Up` 重复调用返回 already started 错误）。
- 每个 `Receiver` 的关闭都经内部 `receiverHandle` 包装：**全路径（runner 退出、Subscriptions 兜底清理、未订阅句柄清理、并发多次 Down）恰好调用一次 `Receiver.Close`**；关闭错误由首个发起者拿到并只上报一次。

**错误报告单一归属（专门对齐 orbit `run.go` 的 `runErrs` / `shutdownErrs` 聚合规则）：**

| 返回值来源 | 报告哪些错误 | 正常优雅停止时返回什么 |
|---|---|---|
| `Up(ctx)` 的返回值 | 订阅启动失败、handler/ErrorHandler 失败、驱动不可恢复错误、排空超时 `ErrInflightTimeout`、最终位点 `Flush` 失败、`Receiver.Close` 错误、未订阅句柄关闭错误 | `nil` |
| `Down(ctx)` 的返回值 | 仅报告"自身等待预算先耗尽"（返回 `ctx.Err()`）或（从未 Up 时）句柄关闭失败 | 等到全部清理完成为止时返回 `nil`（订阅错误由 `Up` 报告，不重复计入 `orbit` 的 `shutdownErrs`） |

这带来两个关键结果：

1. **正常优雅关停**：`orbit.Run` 干净返回 `nil`，没有任何误报的 `context.Canceled` 或重复错误。
2. **排空/冲刷真实失败**：`Down` 等到 `runDone` 返回 `nil`，`Up` 返回非 nil 的 `ErrInflightTimeout` / Flush 错误 —— 即使发生在框架停止阶段，orbit 也只归一化 `context.Canceled`，**这类真实失败依然会被 `orbit.Run` 的返回值看见，绝不会被静默吞掉**。

### 6.2 停止与排空的物理顺序（不可颠倒）

无论是外部取消 `Up(ctx)` 的 ctx、调用 `Down`、还是 fail-fast 触发内部停止，每条订阅的 runner 都执行**同一条序列**：

```
① 取消 subCtx（停止拉取信号）
     ↓
② dispatcher 退出；worker 跳过一切"尚未开始"的排队消息（不处理、不 Ack）
     ↓
③ 已在执行的 handler 使用 handlerCtx（context.WithoutCancel(subCtx) 派生，保留 trace values 但不被普通停止打断）
   继续运行，最长等 InflightTimeout
   （若 Down(ctx) 的外层预算先耗尽 → 立即触发 forceCancel 取消 handlerCtx）
     ↓
④ 排空窗口结束 / 全部在途 handler 返回之后，才调用 Receiver.Close(ctx)：
   驱动内部固定顺序：置 closing（之后 Ack 变 no-op）→ 停泵并等泵退出 → 停周期提交循环
   → 用独立预算做最后一次 Flush（提交连续已确认前缀）→ 关闭 Reader 退组
     ↓
⑤ 有界等待 worker 与错误通道收尾（对取消后仍死赖着不退出的 handler 给 5s 宽限，再宽限后放弃等待并记 Error 日志，
   绝不因单个忽略 ctx 的死循环 handler 把整个进程关停拖死；这些未 Ack 消息之后由后端重投）
```

**为什么必须先排空、后 `Close`？**
因为 `Close` 里包含最终位点 `Flush` 和退组。如果 `Close` 与在途 handler 并发跑，排空窗口内处理完并 Ack 的消息会因 Reader 已关或位点已提前冻结而**没被提交**，重启后整批重投。核心把 `Close` 放在排空之后，配合驱动 `Close` 第一步才置 `closing` 的规则，从物理上保证了**排空窗口内完成的 Ack 一定进入最终 Flush**。

### 6.3 预算协调建议

- 订阅自身上限：`InflightTimeout`（默认 30s）+ `ReceiverCloseTimeout`（默认 10s）。
- 框架总预算：`orbit.WithShutdownTimeout`（核心默认 10s）。
- 若你配置了 `InflightTimeout = 30s` 而框架 `ShutdownTimeout` 保持默认 `10s`：第 10s 时 `Down` 预算到期 → 立即强制取消所有在途 handler 的 ctx 并返回 `ctx.Err()`（超时会计入 `orbit.Run` 返回值），后台继续收尾关闭 Receiver。这是**诚实且有界**的行为。
- 想让窗口内 Ack 尽量全部提交：把 `ShutdownTimeout` 配得 ≥ `InflightTimeout + ReceiverCloseTimeout`（例如 `InflightTimeout=5s`、`ShutdownTimeout=20s`）。
- 想停机时立即丢弃未处理在途、靠后端重投：显式 `WithInflightTimeout(0)`。

### 6.4 `fail-fast` 与 `WithErrorIsolation`

| 场景 | 默认（fail-fast，不传 `WithErrorIsolation`） | 隔离模式（`WithErrorIsolation(fn)`，`fn` 非 nil 强制） |
|---|---|---|
| 一条订阅失败（启动错 / handler 错 / errCh 错 / 流意外关闭） | 记一条 Error 日志（带 topic / physical / error），取消全部订阅并等它们退出，`Up` 返回聚合非 nil 错误（**触发 `orbit` 全应用异常关停**） | 立即调用 `fn(topic, err)`（并发安全、须不 panic；框架也会 recover 防崩）并记 Error 日志，关闭该订阅自己的 Receiver，**其他订阅继续** |
| 订阅意外关闭消息流（非停止状态下无错误关流） | 视为意外停止失败（`Up` 返回非 nil error） | 同上按失败处理并回调 |
| 失败的订阅会自动重启吗？ | **不会**（库不自动重建订阅。启动失败多是配置/权限问题，重试会掩盖；运行期断连由驱动泵内部重连解决） | **不会** |
| 正常 `Down` 或外部取消 `Up` 的 ctx | 走 §6.2 排空流程，全部干净则 `Up` 返回 `nil` | 同样走排空流程，`Up` 返回 `nil`（历史失败已实时回调，不在停机时重报） |
| 隔离模式下全部订阅在没有任何停止信号时都失败了 | — | 所有失败均已回调后，`Up` 返回聚合非 nil 错误（不会空转假装健康） |

### 6.5 所有权与 `WithClosers` 顺序（唯一责任，不重复关闭）

| 对象 | 谁拥有 / 谁负责关闭 | 怎么关闭 |
|---|---|---|
| `*kafka.Broker`（底层共享 `Transport` / `Dialer`） | **用户**在组装代码里创建 | 传给 `orbit.WithClosers(broker)`（或 `defer broker.Close(...)`）。`Broker.Close` 会兜底关掉所有还没关的派生句柄并释放 Transport 空闲连接 |
| `Sender` 句柄（由 `broker.NewSender` 创建） | 交给 `Publishers` 后归 **`Publishers`** 所有 | `pm.Close(ctx)` 关闭全部 Sender（幂等并发安全；`WithClosers` 直接传 `pm` 即可）；**构造 `pm` 失败时 `NewPublishers` 已代关全部非 nil Sender，调用方不要再关** |
| `Receiver` 句柄（由 `broker.NewReceiver` 创建，kafka 与 memory 驱动同形） | 交给 `Subscriptions` 后归 **`Subscriptions`** 所有 | 由 runner 在排空后逐条关闭（未 `Subscribe` 的也归 `Subscriptions` 关）。**不要再把这些 Receiver 单独注册进 `WithClosers`**（虽然句柄内部也做了幂等保护，但排空后关闭必须由 runner 控制时机） |
| `memory.Broker` | **用户**在组装代码里创建 | `defer broker.Close(ctx)` 或 `orbit.WithClosers(broker)` |

**`WithClosers` 顺序提醒（LIFO）**：把 `broker` 写在前面、`pm` 写在后面 → `orbit.WithClosers(broker, pm)`。LIFO 会先执行 `pm.Close`（先关 Sender/Writer），再执行 `broker.Close`（后关共享 Transport）——顺序刚好正确！（其实 `Sender.Close` 本身不关共享 Transport，但保持这个习惯更清晰。）

用 starter（§8.7）时这套所有权不变，只是登记的人换成它：集群连接与发布器由 starter 登记进 `Bootstrap` 的收尾表，顺序同上面的 `WithClosers(broker, pm)`；订阅器是 unit，先于全部 closer 停止。

---

## 7. 驱动 SPI 契约（给新驱动实现者）

新增一种驱动只需实现 `Sender` 和 `Receiver` 两个接口，**不需要也不允许**自己实现 worker 池、按 Key 排序、中间件或业务重试循环。

### 7.1 `Sender`

```go
type Sender interface {
    Send(ctx context.Context, msgs ...*Message) error
    Close(ctx context.Context) error
}
```

- `msgs` 为空直接返回 `nil`；发送前最好复制/不持有用户传入的字节切片（`kafka.Sender` 在返回前已复制，调用方可立即复用 buffer）。
- `Send` 并发安全；返回 `nil` 表示已按驱动自身确认级别被接受。
- `Close(ctx)` 只释放发送句柄独占资源（不关闭外部共享的 `Transport`），幂等并发安全，尊重 ctx 预算。

### 7.2 `Receiver`（十条硬契约）

接口：

```go
type Receiver interface {
    Receive(ctx context.Context) (<-chan *Message, <-chan error, error)
    Close(ctx context.Context) error
}
```

可选能力接口（不实现的驱动不影响使用）：

```go
type PartitionedReceiver interface { Partitioned() bool } // 有分区/分片概念且总是填 Message.Partition 时实现并返回 true
```

契约：

1. **单次 `Receive` 与有界启动**：同一实例只允许调一次 `Receive`（由 `Subscriptions` 保证）。`Receive` 只做有界启动动作（校验、创建本地 Reader、有界等待 topic 物理可见），不做无界重试，也不等待"加入消费组"（放泵 goroutine）。
2. **启动失败立即报错（出口 1）**：启动期即可确定的失败（非法配置、topic 在预算内未就绪等）通过返回值 `err` 返回，此时 `msgCh == nil && errCh == nil`，且已释放本次获取的资源。启动被 `ctx` 取消或 `Close` 打断时返回**两个已关闭的空通道和 `nil` error**（核心据此走正常停止，不误报启动失败）。
3. **通道归属**：启动成功后两个通道非 nil，`msgCh` **无缓冲**、`errCh` **缓冲 1**；两个通道**只能由泵 goroutine 在退出路径关闭**，顺序固定为**先关 `msgCh`、再关 `errCh`**。`Close` 只发停止信号绝不直接 close 通道；核心从不写也从不 close 它们。
4. **运行期错误上报（出口 2）**：遇到不可恢复错误，先**非阻塞**写 `errCh`（最多一个值，后续丢弃并记日志），再关 `msgCh`、关 `errCh`。`ctx` 取消或 `Close` 引起的正常停止**不得**向 `errCh` 写错误；与停止无关的真实错误发生在停止中也照写（核心会收集）。可恢复错误在泵内退避重试并打 WARN，订阅不退出。
5. **可取消发送**：向 `msgCh` 发送必须同时 `select ctx.Done()`，绝不无限阻塞。
6. **确认随消息与失效边界**：每条消息发进 `msgCh` 前必须 `SetAcknowledger(...)`（无确认语义的驱动绑 `NopAcknowledger()`）。确认有效到 `Close` 第一步置 `closing` 为止，之后 `Ack` 是 no-op 返回 `nil`；`Close` 与 `Ack` 必须并发安全。`Ack(ctx)` 底层若失败应返回 error（核心让消息保持待确认）。
7. **分区与原始顺序**：实现 `PartitionedReceiver` 的驱动填实际分区号到 `msg.Partition`，其余填 `NoPartition`；同一分区/分片内记录必须严格按驱动原始顺序（Kafka offset 递增）写入 `msgCh`。
8. **`Close` 语义与顺序**：停止会话/拉取、冲刷位点、释放独占资源；按"停泵并等泵退出 → 停周期提交 → 冲刷位点 → 关闭会话"顺序；返回时泵已退出且两个通道已关闭，或在 `ctx` 预算到期时返回 `ctx.Err()`。幂等且并发安全（后到者等先到者完成返回 `nil`）；可在 `Receive` 前/中/后调用，从未 `Receive` 也要释放构造资源。**`Close` 不等待业务 handler**（核心保证排空后才调）。
9. **物理 topic 就绪保障（Kafka 类驱动特有）**：若客户端库在物理 topic 尚不存在时会创建"空分区消费代际"并永久卡住（kafka-go 已知行为），必须在 `Receive` 启动段内于 `TopicReadyTimeout` 预算内探测确认 topic 至少有一个分区可见后再创建 Reader，超预算按启动失败立即报错。
10. **不越界**：不决定 worker 数，不感知 `AckMode`、中间件、逻辑 topic、重试次数或 `InflightTimeout`。

### 7.3 驱动间语义一致性底线

| 语义 | 一致行为 |
|---|---|
| 无消费者时 `Publish` | 正常写入并返回 `nil`（Kafka 落盘、memory 写入 topic 日志；**内存绝不报"无消费者"错**） |
| 组内多条消息部分失败（默认 `ErrorHandler`） | 未确认消息不推进连续提交位点；该会话结束后未确认消息可被后续同组消费重投（至少一次） |
| 会话停机排空 | 已开始在途 handler 继续执行并可 Ack；未开始排队消息不处理也不确认，留给后端重投 |
| `AckManual` 未确认 | 核心统一判定 `ErrNotAcknowledged` 进 `ErrorHandler`，行为与驱动无关（无确认语义的驱动绑 `NopAcknowledger` 即可） |
| 空 Group | 驱动自身配置能力：Kafka 构造期报 `ErrGroupRequired`，memory 作为普通组名支持；跨驱动应用应统一显式写非空 Group |

---

## 8. Kafka 驱动（`contrib/messaging/kafka`）详解

> 导入路径：`import kafka "github.com/deeplooplabs/orbit/contrib/messaging/kafka"`。目录/module 名为 `messaging-kafka`（与 `contrib/messaging` 命名对齐），包名仍为 `kafka`，与 `messaging` 包同时默认导入不会冲突。

### 8.1 显式 `Broker`（无全局连接池）

```go
broker, err := kafka.NewBroker(kafka.Config{
    Brokers:  []string{"127.0.0.1:9092"},
    ClientID: "order-svc",
    // SASL / TLS / DialTimeout 见 Config
}, kafka.WithLogger(logger))
```

- `Config`、`ProducerConfig`、`ConsumerConfig` 全部带 `yaml`/`json` tag（`snake_case`），可直接用 `contrib/config.Load` 加载（严格未知字段报错同样生效）。
- `NewBroker` 同步校验：Brokers 非空非空白、`DialTimeout >= 0`（默认 10s）、SASL mechanism 支持（`PLAIN` 默认 / `SCRAM-SHA-256` / `SCRAM-SHA-512`，用户名必填）与 SCRAM 算法、TLS CA 文件存在且 PEM 有效。**不连接 broker**（惰性连接），也不读环境变量。需要确认集群连通显式调 `broker.Ping(ctx)`（依次尝试所有 broker，任一元数据握手成功即通过）。
- 同一个 `broker` 可派生任意多个 `Sender`：每个 `Sender` 有自己的 `Writer`，共享 `broker.transport`（`MetadataTTL` 已显式设为 `3s`）；派生多个 `Receiver`：各自独立的 Reader 会话。
- 日志：驱动内部统一走 `broker.logger`（`WithLogger` 未注入时读 `slog.Default()`，从不修改它）；kafka-go 自身的 `Logger`/`ErrorLogger` 也桥接到它上面（Debug / Warn 级别）。

### 8.2 `ProducerConfig` 字段与默认值

| 字段（yaml/json tag） | 默认值 | 说明 |
|---|---|---|
| `topic` | 必填（`ErrTopicRequired`） | 物理 topic 名 |
| `required_acks` | `-1`（全部 ISR） | 只允许 `-1` 或 `1`（leader）；`0` 视为未设置取默认 `-1`，防止误配 acks=0 丢消息 |
| `batch_size` | `100` | 单批最大条数，`<0` 报错 |
| `batch_bytes` | `0`（客户端默认 1MB） | 单批最大字节数，`<0` 报错 |
| `batch_timeout` | `10ms` | 攒批最长等待（`<0` 报错；低延迟调小） |
| `compression` | `none` | `none` / `gzip` / `snappy` / `lz4` / `zstd`（大小写不敏感） |
| `max_attempts` | `5` | 单批投递尝试次数含首次 |
| `write_backoff_min` / `write_backoff_max` | `100ms` / `1s` | 写重试退避范围（max 小于 min 时自动取 `max(1s, min)`） |
| `write_timeout` | `10s` | 单次写入超时 |
| `topic_ready_timeout` | `8s` | 遇 `UnknownTopicOrPartition` 的有界退避重试预算；负数表示不重试立即报错 |
| `allow_auto_topic_creation` | `false` | 普通 `bool`，默认关闭隐式建 topic；显式设 `true` 时开启，需 broker 端同时开启 `auto.create.topics.enable` |

发送端固定行为：
- Balancer 用 `Murmur2Balancer`（与 Java 客户端一致，同 Key 同分区）；`Key == ""` 时传 `nil` Key（由 balancer 打散到不同分区），非空 Key 哈希路由。
- 不修改 `Message.Headers` 内容、不注入任何额外 header；Headers 按 key 排序后写出保证顺序确定；`Payload` 与 `Key` 写出前复制。
- 部分失败 `kafka.WriteErrors` 映射为 `messaging.SendError`（同时把原始错误留在 `%w` 链中，两种 `errors.As` 都能取到）。
- `Send` 始终同步（无 fire-and-forget `Async` 选项，确保"返回 nil = broker 已按 acks 确认"，DLQ 因此安全）。

### 8.3 `ConsumerConfig` 字段与默认值

| 字段（yaml/json tag） | 默认值 | 说明 |
|---|---|---|
| `topic` / `group` | 均必填 | 物理 topic 与非空消费组（空 group 报 `ErrGroupRequired`） |
| `start_offset` | `earliest` | `earliest`（无提交位点从头读）或 `latest` |
| `session_timeout` / `heartbeat_interval` / `rebalance_timeout` | `15s` / `3s` / `30s` | 构造期强校验 `heartbeat < session` 且 `rebalance >= session`（防 `NewReader` panic） |
| `min_bytes` / `max_bytes` / `max_wait` | `1` / `10MB` / `200ms` | 拉取字节窗口与长轮询等待（`min <= max` 强校验；`max_wait` 不宜过大以免影响停止响应） |
| `commit_interval` | `0` | `0` = 连续已确认前缀一推进即提交（合并并发唤醒）；`>0` = 按周期攒批提交。底层 `CommitMessages` **始终同步** |
| `commit_timeout` | `5s` | 单次提交 RPC 超时及关闭时 `Flush` 预算上限 |
| `topic_ready_timeout` | `30s` | 消费启动前等物理 topic 可见的预算；负数 = 只探测一次不等待；耗尽即返回启动错误 |
| `reconnect_min_backoff` / `reconnect_max_backoff` | `100ms` / `5s` | 可恢复拉取失败的退避上下限 |

> **消费者绝不主动建 topic**：`ConsumerConfig` **没有 `allow_auto_topic_creation` 字段**（即便提供，消费端拿 `-1` 让 broker 用默认分区数/副本数去 `CreateTopics` 也是危险的基础设施暗管——topic 名拼错一个字母就会悄悄建出一个空 topic 然后永远收不到数据）。消费侧只通过 kafka-go 的 `Client.Metadata` 只读探测并等待运维/迁移流程预建 topic，超时明确报错。



### 8.4 位点追踪（内部类型 `offsetTracker`）与同步提交循环（`offsetCommitter`）

核心有 N 个并发 worker，完成顺序可能与拉取顺序不同。`contrib/messaging/kafka` 内部实现连续前缀簿记：

- 泵每 `FetchMessage` 到一条记录，先把 `(partition, offset)` 追加进该分区的 FIFO 队列，再给消息绑定 `recordAck` 并写入 `msgCh`。
- 消息 `Ack` 时只做**非阻塞内存操作**：把该 entry 标 `done`，从分区队首弹出连续已完成的 entry，把该分区 `pending` 的 `Next`（最后一条连续完成消息的 `offset + 1`）推进，然后唤醒 committer。**如果 `Ack` 在 `closing` 之后才到，直接 no-op 返回 `nil`。**
- `offsetCommitter` 在独立 goroutine 里**串行**执行 `reader.CommitMessages`：
  - 串行保证同一分区提交位点单调不减（并发提交可能让旧位点覆盖新位点）；
  - `ReaderConfig.CommitInterval` 强制为 `0`，因此每次 `CommitMessages` 都**同步等 broker 应答**，没有"以为已提交其实还在内存队列"的模糊窗口；
  - 提交失败：这批 offset 不丢弃，合并保留在 committer 的 pending 集合里，随下次唤醒/周期或 200ms 退避自动重试（同时打 WARN）。即使提交全部卡住，位点也只会停在未提交位置（重启重投），绝不会跳过未确认消息；
  - `Close` 时：先停泵并等泵退出 → 停周期 committer（中断在途提交）→ 用独立超时预算 `Flush`（把剩余连续前缀带 100ms 退避重试提交出去，直到成功或预算耗尽，预算耗尽返回错误让 `Up` 报告）→ **最后才** `reader.Close()` 退组。

### 8.5 拉取错误分类

| 类别 | 例子 | 行为 |
|---|---|---|
| 启动期立即失败（`Receive` 返回 error） | topic 在 `TopicReadyTimeout` 内不可见且无分区、配置导致 `NewReader` 报错/panic | 立即返回错误，不返回半可用通道、不泄漏资源；核心按 fail-fast 或隔离处理 |
| 可恢复运行期错误（泵内重试） | broker 暂时不可达、连接重置、rebalance 中、coordinator 未就绪、`UnknownTopicOrPartition`（topic 尚未创建/正在创建） | 打 WARN，指数退避（100ms→5s 封顶，响应停止信号）后继续拉取，**订阅不退出**；非 EOF 错误**绝不重建 Reader**（避免 leaveGroup/joinGroup rebalance 风暴） |
| 不可恢复运行期错误（写 `errCh`） | 认证/授权失败（`SASLAuthenticationFailed`、`TopicAuthorizationFailed`、`GroupAuthorizationFailed` 等）、协议/配置致命错误（`UnsupportedVersion`、`InvalidTopic`、`InvalidSessionTimeout` 等）、Reader 被外部意外关闭（`io.EOF` / `io.ErrClosedPipe` 且非停止） | 写一次 `errCh` 后停止泵并关通道 → 核心订阅失败退出（认证错误不会假健康无限空转） |
| 驱动内部 panic | kafka-go 或驱动在拉取、提交路径上 panic | 不打崩进程：泵的 panic 转成带堆栈的致命错误写一次 `errCh`（与上一行同样让订阅失败），通道照常关闭；提交循环的 panic 记带堆栈的 Error 日志并停止周期提交，Close 时的最后一次 Flush 仍会提交剩余位点，它再 panic 则作为 Close 的错误返回且 Reader 照常关闭 |

### 8.6 kafka-go v0.4.51 实测踩坑备忘（改动驱动前必读）

1. **裸 `&kafka.Writer{}` 的两个默认值陷阱**：`AllowAutoTopicCreation` 字面量零值是 `false`；`Transport.MetadataTTL` 零值默认缓存 negative metadata **6 秒**。驱动已显式设置 `MetadataTTL: 3s` 并按 `ProducerConfig` 显式传 `AllowAutoTopicCreation`。
2. **`WriteMessages` 的前置元数据查询不走 `MaxAttempts`**：遇 `UnknownTopicOrPartition` 会直接返回失败。因此驱动在 `Send` 外层对 UnknownTopic 加了 `TopicReadyTimeout` 有界退避重试。
3. **物理 topic 不存在就创建 Reader 会永久卡死**：`kafka.Reader` 会拿到 0 个分区的空 generation 然后不再拉取。驱动在 `Receive` 创建 Reader 前先 `ensureTopic` 等到至少一个分区可见。
4. **`conn.ReadPartitions` 会偷偷建 topic！** kafka-go v0.4.51 的 `Conn.ReadPartitions` 在 Metadata 协议 v6 中硬编码 `AllowAutoTopicCreation: true`。因此驱动探测分区**禁用 `conn.ReadPartitions`**，改用 `segkafka.Broker.Metadata`（协议字段默认 `false`）并显式传共享 `c.transport`（保证 SASL/TLS 生效），确保"只探测、绝不隐式建 topic"。

### 8.7 starter：按配置代为装配（`contrib/messaging/kafka/start`）

> 导入路径：`import kafkastart "github.com/deeplooplabs/orbit/contrib/messaging/kafka/start"`（包名是 `kafkastart`，与路径末段 `start` 不同，导入时写上别名）。它是独立 module：只用驱动、自己装配的不必 `go get` 它。装配契约（provider 容器、收尾表）见 [DESIGN.md](./DESIGN.md) §16。

§6.5 那套手工装配——建 `Broker`、派生 `Sender` / `Receiver`、组 `Publishers` / `Subscriptions`、`WithClosers(broker, pm)`、`Health.Register`、启动期 `Ping`——由 starter 代劳。应用把 `New` 登记进 `start.Provide`，再把订阅的 handler 挂上。

配置段是应用配置里类型为 `Config` 的那一个字段（装配层按类型找到它），习惯上放在 `orbit.messaging.kafka`。它是以逻辑 topic 名为键的映射，名字由应用自定：

```yaml
orbit:
  messaging:
    kafka:
      orders:
        brokers: [kafka-1:9092, kafka-2:9092]
        topic: prod-orders
        producer: {}                 # 本进程往它发布；生产参数取 §8.2 的默认值
      order_events:
        brokers: [kafka-1:9092, kafka-2:9092]   # 与 orders 同一个集群：共用一份连接
        topic: prod-order-events
        producer: {}
        consumer:                    # 本进程订阅它；group 必填，其余留空取默认值
          group: billing
          concurrency: 4
          dead_letter: order_events_dlt
      order_events_dlt:
        brokers: [kafka-1:9092, kafka-2:9092]
        topic: prod-order-events-dlt
        producer: {}
```

- **端点（`Endpoint`）**：`brokers` 与物理 `topic` 必填，`producer` / `consumer` 至少写一个。`producer: {}` 表示"往它发布、参数全取默认值"；写成 `producer:`（null）等于没写。块里的 `topic` 不用写（取端点的），写了必须与它相同。`brokers` 相同（不计顺序与重复）的端点共用一个 `kafka.Broker`，它们的 `client_id` / `sasl` / `tls` / `dial_timeout` 必须一致。
- **消费参数（`Subscription`）**：驱动的 `ConsumerConfig` 字段（`group`、`start_offset`、`session_timeout` …，§8.3）与处理语义写在同一个块里，键不重复。处理语义留空一律取核心的默认行为：`concurrency`（默认 1）、`ordering`（`auto` / `key` / `partition`）、`ack_mode`（`auto` / `manual`）、`inflight_timeout`（默认 30s）、`buffer`（默认 0）、`retry: {attempts, delay}`（§5.3 的 `Retry` 中间件，`attempts` 含首次）、`dead_letter`。
- **`dead_letter`**：死信的逻辑 topic 名。handler 处理失败的消息经 §5.4 的 `DLQErrorHandler` 转投到它——它必须是另一个带 `producer` 的端点；没配的端点沿用核心默认（§5.2：不确认，订阅以失败退出）。

`Build` 在 `start.New` 这一行同步执行，按逻辑名排序（映射的迭代顺序不确定，排序让日志、报错与收尾顺序可复现）：先校验全部配置（任何一个端点写错都不打开连接），再逐个打开集群并登记关闭，全部集群共用一份 10s 预算 Ping 一遍，然后建发布器与订阅器，最后登记名为 `kafka` 的消费 unit（有订阅端点时）与同名的健康检查（一个检查项盖住全部集群；`WithoutReadinessCheck()` 时不登记）。配置写错、Kafka 连不上都在 `start.New` 报错，已建好的资源在那里逆序回滚。

```go
boot, abort, err := start.New(ctx, cfg, start.Provide(
    kafkastart.New,
    start.Value([]kafkastart.Option{kafkastart.WithLogging()}), // 要定制就再登记一个 []Option 的 provider
))
if err != nil {
    return err // 配置写错、Kafka 连不上都在这一行
}
defer abort()

k := start.Resolve[*kafkastart.Kafka](boot) // 依赖 *Kafka 的动作函数也能挂 handler，见下
if err := kafkastart.SubscribeTyped(k, "order_events", handleOrderEvent); err != nil {
    return err
}
publisher, err := k.Publisher("orders") // 按逻辑名取发布器；端点没配 producer 时报错
if err != nil {
    return err
}
return boot.Run()
```

- **handler 要在 `Run` 之前挂齐**：`Subscribe` / `SubscribeTyped` 只能挂在配了 `consumer` 的端点上，每个逻辑 topic 一次（重复报 `ErrDuplicateSubscription`）；`consumer` 块推出的选项先作用，调用时传的 opts 排在它们之后，可以覆盖。配成 consumer 的端点只要有一个没挂 handler，消费 unit 启动即失败，错误里列出缺的逻辑名。
- **定制**（经 `[]kafkastart.Option` 的 provider 带上）：`WithLogging()` 给每条订阅挂日志中间件（处理成功记 Debug、失败记 Error，排在最外层）；`WithPublishMiddleware` / `WithSubscribeMiddleware` 作用于全部发布器 / 订阅；`WithPublisherMarshaler` / `WithSubscriberMarshaler` 换掉两侧默认的 JSON 编解码器；`WithErrorIsolation` 见 §6.4；`WithErrorHandler(fn)` 换掉处理失败的默认动作，与任何 `dead_letter` 互斥（两者都在定义"处理失败怎么办"）；`WithReceiverCloseTimeout` 调每条订阅关闭 Receiver 的预算；`WithoutPing()` 关掉启动期 Ping——Kafka 在启动时未必可达时用，连通性交给就绪探针；`WithoutReadinessCheck()` 不把 `kafka` 登记进健康检查表——入口不走 Kafka 的服务（HTTP 接单、事件经 outbox 补发）用它：Kafka 故障不再把实例摘出流量，代价是就绪探针的响应体里不再出现 kafka 项。两个开关互相独立，启动期 Ping 照旧。
- **预算**：关停时消费 unit 先排空（至多 `inflight_timeout`）再关订阅器（至多 receiver close timeout），之后才轮到 closer。`orbit.shutdown_timeout` 盖不住这两段之和时，`Build` 记一条 Warn 并给出需要的值，只告警不改配置（§6.3）。
- **机密**：映射不参与环境变量覆盖（`contrib/config` 的 env tag 进不了 map），`sasl.password` 在 YAML 里用 `${VAR}` 引用。

业务构造函数直接把 `*kafkastart.Kafka` 声明成参数（容器把它排在 `New` 之后调用）；只要发布器时用 `k.Publishers()`。订阅的 handler 挂在依赖 `*Kafka` 的动作函数里——登记进 `start.Provide` 的动作函数都会被调用，不存在"返回值没被用到就不构造"的问题。

---

## 9. 内存驱动（`contrib/messaging/memory`）详解

内存驱动不是"玩具 channel"：它刻意做成**与 Kafka 消费组/位点确认模型同构**的进程内驱动，确保你的单测能真实测出"没 Ack 会不会重投、并发会不会跳位点"。

```go
b, err := memory.NewBroker(memory.WithCapacity(1024)) // 容量未传时默认 1024；n <= 0 在构造期报错
if err != nil {
	return err
}
sender := b.NewSender("orders")                  // 绑定物理 topic
recv := b.NewReceiver("orders", memory.ConsumerConfig{
    Group:           "billing",                  // 消费组名（空串也可作为普通组名）
    StartFromLatest: false,                      // false（默认）从头读保留日志；true 只读建组之后的新消息
})
defer b.Close(context.Background())
```

### 9.1 语义规则

- **日志与组游标**：每个物理 topic 是一条追加日志；组首次在 `Receive` 注册时创建，初始位点按 `StartFromLatest` 选 `base`（当前最早保留位置）或 `tail`（当前尾部），此后组的提交进度一直保留到 `Broker.Close`——**即使某个组最后一个消费者退出，未消费积压和组进度也不会销毁**。
- **无消费者发送**：`Send` 直接写入 topic 日志并返回 `nil`（绝不报"无消费者"）。后续建的新组若 `StartFromLatest=false` 能读到这些历史消息（容量上限内）。
- **连续前缀提交与确认失效**：组级 `committed` 只越过连续已 Ack 的位点；乱序完成的靠后位点先记在 `acked` 集合里，前面补齐后一次性推进。会话 `Close` 的第一步就置 `sess.closed`（此后该会话 `Ack` 变 no-op），与核心"先排空后 Close"配合，保证排空窗口内的 Ack 一定生效。
- **未确认重投**：会话关闭/取消时，该会话尚未 Ack 的 `inflight` 全部释放回组可投递池——同组其他存活会话立即可以接手，或下次同组新会话启动时重投。
- **组内竞争**：同一 `(topic, group)` 的多个活跃会话各自分到不同在途位点（一条消息同一时刻只给一个会话）；不同 group 各自收到全量消息且互不影响（每次投递深拷贝 `Payload`/`Headers`，改 handler 收到的字节不会污染日志模板或其他组）。
- **容量背压**：日志只回收所有现存 Group 的 `committed` 都已越过（且 `min committed` 之后）的前缀。若日志因慢消费组积压达到 `WithCapacity` 上限，`Send` 阻塞等待，直到腾出空间、`ctx` 取消或 Broker 关闭（返回对应错误）。这与 Kafka 队列背压一致，但注意**组必须消费并 Ack 才能腾出容量**。
- **无分区能力**：`Partition` 恒为 `messaging.NoPartition`，不实现 `PartitionedReceiver`。配 `OrderByPartition` 在 `Subscribe` 装配期直接报错；`OrderAuto` 下无 Key 消息轮询到 `N` 个 worker（满 N 并发）。
- **顺序边界**：同一 Receiver 内同 Key 由核心顺序模式保证串行；同组多个竞争 Receiver 之间不承诺同 Key 全局顺序（与 Kafka 跨分区/重平衡边界一致）。
- `WaitSubscribed(ctx, physicalTopic, n)`：阻塞直到指定物理 topic 上至少注册了 `n` 个**不同消费组**（同组多会话只算 1 个组），测试中发消息前同步用（尤其配合 `StartFromLatest=true` 时防止漏掉发送窗口）。
- `Broker.Close(ctx)`：关闭后 `Send`/`Receive` 返回包装 `messaging.ErrClosed` 的错误，并取消所有活跃泵在预算内退出。

---

## 10. 完整示例（内存版可直接单测，换 Kafka 只改构造三行）

```go
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"time"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/contrib/messaging"
	"github.com/deeplooplabs/orbit/contrib/messaging/memory"
)

type OrderCreated struct {
	ID string `json:"id"`
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	if err := run(context.Background(), logger); err != nil {
		logger.Error("exited with error", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, logger *slog.Logger) error {
	// —— 组装期：后端只在这一段可见 ——
	broker, err := memory.NewBroker()
	if err != nil {
		return err
	}
	defer broker.Close(context.Background())

	// 换 Kafka 时替换为：
	// broker, err := kafka.NewBroker(kafka.Config{Brokers: cfg.Brokers}, kafka.WithLogger(logger))
	// sender, _ := broker.NewSender(kafka.ProducerConfig{Topic: "orders-v1"})
	// recv, _ := broker.NewReceiver(kafka.ConsumerConfig{Topic: "orders-v1", Group: "billing"})
	// 并改用 orbit.WithClosers(broker, pm) 替代 defer broker.Close
	// 用装配层（contrib/start）时这几行由 kafkastart 代劳：按配置建好，业务只挂 handler，见 §8.7

	topic := messaging.NewTopicMapping("orders", "orders")
	sender := broker.NewSender(topic.Physical())
	recv := broker.NewReceiver(topic.Physical(), memory.ConsumerConfig{Group: "billing"})
	defer sender.Close(context.Background()) // 内存 Sender Close 为 no-op；Kafka 下由 pm 管理

	pm, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
		topic: sender,
	}, messaging.WithPublisherLogger(logger))
	if err != nil {
		return err
	}

	p, _ := pm.Get("orders")
	sm, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
		topic: recv,
	},
		messaging.WithSubscriberLogger(logger),
		// 瞬时错误重试 3 次仍失败则走默认 ErrorHandler（不 Ack 停订阅，消息未确认重启重投）；
		// 若希望失败进死信后继续，改挂 messaging.WithErrorHandler(messaging.DLQErrorHandler(pm, "..."))。
		messaging.WithSubscribeMiddleware(messaging.Retry(3, 100*time.Millisecond)),
	)
	if err != nil {
		return err
	}

	err = messaging.SubscribeTyped(sm, "orders", func(c context.Context, tm *messaging.TypedMessage[OrderCreated]) error {
		logger.Info("got order", "id", tm.Payload.ID, "key", tm.Key)
		return nil
	}, messaging.WithConcurrency(4))
	if err != nil {
		return err
	}

	// 示例生产者 Unit：Up 启动后把消息发出去，然后阻塞直到框架停止
	producerUnit := orbit.UnitFunc(func(uCtx context.Context) error {
		for i := range 10 {
			if err := p.MarshalAndPublish(uCtx, OrderCreated{ID: string(rune('a' + i))},
				messaging.WithKey(string(rune('a'+i)))); err != nil {
				return err
			}
		}
		<-uCtx.Done()
		return nil
	})

	// 外部 2 秒后优雅关停（真实服务中通常是 OS 信号触发，这里用定时器演示取消父 ctx）
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-time.After(2 * time.Second):
			cancel()
		case <-runCtx.Done():
		}
	}()

	if err := orbit.Run(runCtx, []orbit.Unit{sm, producerUnit},
		orbit.WithLogger(logger),
		orbit.WithShutdownTimeout(10*time.Second),
		orbit.WithClosers(pm),
	); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}
```

---

## 11. 错误模型（6 个公开哨兵 + 上下文普通错误）

`contrib/messaging` **只导出 6 个哨兵**——只保留调用方有真实 `errors.Is` 判断价值的运行期类别（对齐 orbit 根包只有 `ErrNoUnits` 一个哨兵的风格）：

| 哨兵 | 触发场景 |
|---|---|
| `ErrClosed` | `Publishers` 关闭后 `Publish`；`Subscriptions` 关闭后 `Subscribe` / `Up`；底层驱动/Broker/Sender/Receiver 关闭后的操作 |
| `ErrUnknownTopic` | `Subscribe` 未注册的逻辑 topic；topic 级发布选项或 DLQ 引用了未注册逻辑 topic（注：`pm.Get(name)` 找不到时返回 `(nil, false)`，不返回 error） |
| `ErrDuplicateSubscription` | 同一逻辑 topic 重复 `Subscribe`（装配期幂等检查可用） |
| `ErrNoSubscriptions` | 没有任何订阅时调用 `Up` |
| `ErrNotAcknowledged` | `AckManual` 下 handler 返回时未调用 `Ack`（作为 error 传给 `ErrorHandler`） |
| `ErrInflightTimeout` | 在途 handler 超过 `InflightTimeout` 未完成被取消 ctx（经 `Up` 返回，`errors.Is` 可穿透 `errors.Join`） |

**其余装配期 / 一次性错误一律返回带具体上下文的普通 error（`fmt.Errorf`），不导出哨兵**：例如 `TopicMapping` 空名或重复逻辑名、nil 句柄/typed-nil 句柄、同一实例重复绑定多个 topic、选项非法（`WithConcurrency(0)`、负 `WithInflightTimeout`、负 `WithBuffer`、不支持分区排序的驱动配 `OrderByPartition` 等）、负 `WithReceiverCloseTimeout`、`WithErrorIsolation(nil)`、运行中调用 `Subscribe`、重复调用 `Up`、消息流意外关闭或返回 nil 通道、`Message` 含 nil 等。它们都在启动装配期直接阻断，没有人会对"Buffer 传了负数"写 `errors.Is` 分支恢复，错误消息里已带 `topic` 名与实收参数值。

`contrib/messaging/kafka` 配置/装配哨兵（3 个，保留）：`ErrNoBrokers`、`ErrTopicRequired`、`ErrGroupRequired`。

`contrib/messaging/kafka/start` 不导出哨兵：装配期与取用时的错误都是带上下文的普通 error，前缀 `kafkastart: `，出错的端点带逻辑名（`kafkastart: endpoint "orders": brokers are required`、`kafkastart: topic "nope" is not configured (configured: orders)`）；它交给 `Subscriptions` 的错误（如 `ErrDuplicateSubscription`）经 `%w` 原样穿透。

---

## 12. 明确不做的事（设计红线）

- 不做 `Bus` / `Router` 胖对象、不做 `topic -> Broker` 字符串路由表（逻辑/物理配对由 `TopicMapping` 与 Publishers / Subscriptions 显式表达）；也不把 `Publishers` 和 `Subscriptions` 合并成单一生命周期的 `Broker`（`Unit` 主动负载与 `Closer` 被动资源在 `orbit.Run` 中属于不同阶段，合并会提前关掉其他 Unit 收尾要用的 Publisher）。
- 不做"同 `(topic, Group)` 跨多次 `Subscribe` 在进程内合并 fanout"（消灭进程内广播与跨进程竞争分裂的假象）。
- 不做 `Members` 多 Reader 模拟 worker 池（并发由核心 `WithConcurrency` 控制）。
- 不做核心内建无限/有限 `MaxRedeliveries` 重投循环与 `OnExhausted` 回调（瞬时重试用 `Retry` 中间件，最终兜底用 `ErrorHandler` + DLQ）。
- **不做 `OverflowDrop` 溢出丢弃确认**（只背压，绝不替业务丢消息并 Ack）；不做 `Stats` 订阅句柄统计壳（`Subscribe` 只返回 `error`）。
- **不做 `WithStandardHeaders` 自动补头**（连开关都不提供，彻底零注入，`Marshaler` 也只有 `Marshal`/`Unmarshal`）；不做 `Nack` 状态机空转（失败直接 `return err`）。
- **消费者绝不主动建 topic**（`ConsumerConfig` 无 `allow_auto_topic_creation` 字段；生产端 `AllowAutoTopicCreation` 为普通 `bool` 默认 `false`）。
- 不支持运行中 `Subscribe` / 动态退订句柄；失败的订阅不自动重启（重连用驱动泵内部恢复）。
- 不做发布队列 `PublishQueue`；不提供 `Async` 假确认发送端。
- 不用包级全局 `Transport` 连接池、不调用 `slog.SetDefault`（未注入 logger 时只读 `slog.Default()`）、不 import 私有 `messaging-go` 模块。

---

## 13. 与 `orbit.Topic` 的薄桥接（`contrib/messaging/topicbridge`）

> 导入路径：`github.com/deeplooplabs/orbit/contrib/messaging/topicbridge`（`package topicbridge`，独立 module）。
> 定位：只做类型转换、编解码与转发调用，**不是可靠消息桥**。需要跨进程可靠投递或“下游处理成功才 Ack”时，不要把 `orbit.Topic` 放进消息链路。

依赖方向：`topicbridge` 同时 require 根包 `orbit` 与 `contrib/messaging`，根包保持零依赖、`messaging` 保持零根包 require；发版顺序排在两者之后。

### 13.1 Topic → messaging：`topicbridge.Forward`

```go
em := orbit.NewEmitter()
topic, err := orbit.NewTopic[OrderCreated](em, "order.created")
if err != nil {
	return err
}

// 装配期（orbit.Run 之前）订阅；pub 是已构造好的 *messaging.Publisher
if err := topicbridge.Forward(topic, pub,
	// 可选：为每个事件显式补 Key / Headers；默认零注入
	topicbridge.WithMessageOptions(func(ctx context.Context, event any) []messaging.MessageOption {
		ev := event.(OrderCreated)
		return []messaging.MessageOption{messaging.WithKey(ev.ID)}
	}),
	// 可选：发送/编码失败回调；不传时用 WithLogger 或 slog.Default() 记 Error 日志
	topicbridge.WithPublishError(func(ctx context.Context, event any, err error) { /* 上报 */ }),
); err != nil {
	return err
}
```

- 每个事件经 `Publisher.MarshalAndPublish` 发送，因此 Publisher 的 topic 级编码器与发布中间件照常生效。
- 同一 Topic 的事件按 Topic 的 FIFO 顺序转发；失败只能在 `WithPublishError` 或日志中观测，**不能回传给 `Topic.Publish` 调用方**（`Publish` 无返回值且不等待 handler）。
- 只在装配期订阅；Emitter 封口后的 `Topic.Subscribe` 是 no-op。`orbit.Run` 在所有 Closer 完成后封口，再排空已接收的 Topic 投递；封口不是一个可转发的终态事件。只桥自定义 Topic，不建议转发框架生命周期 Topic。

### 13.2 messaging → Topic：`topicbridge.Handler`

```go
handler, err := topicbridge.Handler[OrderCreated](topic) // 默认 JSON；可用 topicbridge.WithMarshaler 覆盖
if err != nil {
	return err
}
if err := sm.Subscribe("orders", handler); err != nil {
	return err
}
```

- 解码失败（含 nil 消息）作为普通 handler error 返回，`Retry` / `ErrorHandler` / DLQ 流程照常生效。
- 解码成功后调用 `topic.Publish(ctx, event)` 并立即返回 nil。**Ack 只代表消息已交给 Topic，不代表 Topic 回调成功**：Topic 回调的错误与 panic 只由 Topic 记日志；Topic 正忙或启用 `WithAsyncDelivery` 时 `Publish` 入队即返回；Emitter 封口后 `Publish` 静默丢弃。
- 需要至少一次语义的业务处理应留在 messaging handler 内；Topic 仅用于进程内通知与观测。
