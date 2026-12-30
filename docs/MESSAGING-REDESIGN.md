# messaging v0.3 重设计定稿与拍板记录

> 日期：2026-12-25
> 状态：**已实现并验证**（分支 `refine/messaging-v3`，从最新 `origin/main` 拉出；替代未合并即废弃的 `refine/messaging-v2`）。
> 面向使用者的契约说明见 [`MESSAGING.md`](./MESSAGING.md)。本文记录为什么推翻旧方案、参考了什么、用户拍板了什么，以及哪些地方刻意没有照搬参考库。
> **注意（后续精简与改名）**：§3–§6 记录了 v0.3 初版（`34abde8`/`58ba3c4`）落地时的状态，正文中的 `PublisherManager`/`SubscriberManager` 均指当时命名。随后用户拍板了 **A 组精简收敛**（见文末 §7，分支 `refine/messaging-slim`）与**类型改名收敛**（见文末 §8，分支 `refine/messaging-naming`）：`PublisherManager`/`SubscriberManager` 已改名为 **`Publishers`/`Subscriptions`**，`OverflowDrop`、`Nack`、自动标准头等已移除——**现行契约一律以 `MESSAGING.md` 以及 §7、§8 为准**。
> **注意（后续全库约定改名）**：正文中的 `WithDrainTimeout` / `DefaultDrainTimeout` / `ErrDrainTimeout` 已按 [DESIGN.md](./DESIGN.md) §15 的词汇约定改名为 **`WithInflightTimeout` / `DefaultInflightTimeout` / `ErrInflightTimeout`**（`drain` 只留给核心的摘流阶段）；"引擎"统一称"驱动"；§4 表第 4 行的 logger 默认（nil/Discard）已改为**未注入时读 `slog.Default()`、从不修改它**。
> **注意（目录改名）**：`hack/` 目录已改名为 `scripts/`，正文里的 `hack/test.sh`、`hack/kafka-it.sh` 即现在的 `scripts/test.sh`、`scripts/kafka-it.sh`。
> **注意（驱动句柄改名）**：正文中的 `kafka.Client` / `NewClient` / `client.NewSender` 已改名为 `kafka.Broker` / `NewBroker` / `broker.NewSender`（与 `memory.Broker` 对称）。§8.2 里"不用 `Broker` 命名核心门面"的理由针对的是核心的 `Publishers` / `Subscriptions`，不受影响。

---

## 1. 为什么推翻重做（历史脉络与物理根因）

### 演进时间线

1. **lynx 时期**：lynx `contrib/messaging` 包装私有 `messaging-go` 并叠加了 4 层重试（`Invoke` 内层 Retry、redeliver 全局 msgID 计数表连坐重投、bridge lane Nack 重发、订阅重建退避），且内存 Bus 与 Kafka Bus 行为分裂。
2. **igniti `eventbus` → `messaging` v0.1（已合入 main，`689d323`）**：拍板"不再依赖私有 `messaging-go` 模块"，`Bus` + `Driver{Publish, Consume(ctx, req, deliver) bool}` 自建。对抗性审查发现回调式确认无法防止 Kafka 后续位移连带提交未确认消息，补丁式修成 v0.1.1（`ack=false` 停成员推进）后模型仍然笨重。
3. **v0.2（分支 `refine/messaging-v2`，未合 main）**：改成 `Router`（Unit）+ `map[string]Broker` + 拉式 `Stream{Next,Ack,Close}` + 同 `(topic, Group)` 跨调用合并 fanout + handler 级重投 + `Members` 多成员 + A+B 两层与 `SubscribeBatch`。多轮局部拍板叠加后概念失控，用户决定参考 `D:\Works\dandan\dstack\messaging-go` 重新设计。

### v0.2 五个结构性死结（物理约束层面，不是实现细节）

1. **"单在途 Stream" 撞 "进程内 fanout"，逼出伪并发 `Members`**：`Stream` 规定未 Ack 不 Next，`ch.loop` 每拉一条 fanout 给全部 handler 死等所有 barrier 才 Ack → 同一 `(topic, Group)` 全局一次只处理一条消息，队头阻塞是结构性的。补并发只能靠 `WithMembers(n)` 开 n 个后端 Stream（Kafka 里 n 个 Reader/消费组成员），把消费组分区分配当 worker 池用，还引入 channel 级 `Members` 冲突。根因是**没有连续前缀位点追踪（Tracker）**，只能靠"单在途"防跳位点。
2. **`Group` 一身三职，进程内广播与跨进程竞争精神分裂**：进程内同 Group 合并 fanout（广播），跨进程同 Group 在 Kafka 是竞争分区；空 Group `""` 在内存合法、在 Kafka 报 `ErrUnsupported` 且推迟到 `Run` 才炸（违反驱动一致性）。
3. **核心扛重投阻塞整条流，"超时"是假的，关停顺序还反了**：`WithHandlerTimeout` 到期仍 `<-done` 死等 handler 返回；per-handler 重投循环卡死下一次 `Next`；收尾在 `Shutdown` 里并发执行 `Stream.Close`（触发退组/关闭 Reader）与等在途 handler —— **排空窗口内完成的 Ack 来不及进最终提交就失效**。
4. **内存后端另立违背 Kafka 的法则**：无消费者默认报 `ErrNoConsumer`、`Buffer` 暂存"只移交下一个新建组一次"、最后一个 Stream 关闭引用计数归零销毁整组队列丢掉积压、`Message.ID` 内存有序号而 Kafka 恒空。
5. **API 与类型系统在为错误模型打补丁**：`PublishOption`/`SubscribeOption`/`Option` 三接口只为让 `WithMarshaler` 双端可用；`SubscribeBatch` 用 slice 绕可变参数限制；泛型必填 `WithMarshaler`；`TypedMessage` 手工抄字段再塞 `PayloadBytes`；订阅返回 `igniti.Closer` 迫使 `contrib/messaging` 反向依赖根包（丢掉 `GOWORK=off` 独立编译）；`map[string]Broker` 逻辑/物理名不分。

---

## 2. 参考 `messaging-go` 吸收的领域资产

阅读了 `messaging-go` 当前 main（`47cba69`）核心源码、三篇演进设计文档（`publisher-subscriber-refactor.md`、`receiver-stream-model.md`、`subscribe-buffer-and-topic-config.md`）、`internal/offset`、`contrib/kafkago` 与 `memory`。

吸收的机制（全部是在它自身演进中经过多轮对抗性审查和实测验证的）：

- **三层分离与单物理 topic 句柄**：`Sender` / `Receiver` 各绑定一个物理 topic；`Group` 归引擎 `ConsumerConfig`；Manager 做逻辑名注册表与句柄所有权；`Topic{logical, physical}` 值对象分离逻辑名与物理名。
- **Receiver 只做泵**：`Receive(ctx) (<-chan *Message, <-chan error, error)`，无缓冲单流，两个错误出口（启动失败立即 `error` 返回 + 运行期不可恢复错误 `errCh` 缓冲 1，先写错误再按 `msgCh`→`errCh` 顺序关通道）；通道只由泵关闭；确认有效到 `Close` 置 `closing` 为止。
- **核心 runner 统一并发与顺序**：1 个 dispatcher + N 个 worker slot，顺序模式 `OrderAuto` / `OrderByKey` / `OrderByPartition`（`OrderByPartition` 装配期按 `PartitionedReceiver` 能力声明校验、未声明分区能力的一律按 `NoPartition` 归一化防零值陷阱）；`Concurrency` / `DrainTimeout` 全部在订阅选项，不进引擎配置。
- **连续前缀位点提交（`Tracker` + `Committer`）**：并发 worker 乱序完成时只提交"从头连续已确认"的前缀，提交串行化防旧位点覆盖新位点，失败合并重试。
- **正交失败处理**：`AckAuto`/`AckManual` 确认协议 + `ErrorHandler`（返回 nil → Ack 推进；返回非 nil → 不 Ack 停订阅）+ `Retry` 中间件（在 Ack 协议内层）+ `DLQErrorHandler`。Nack 在 Kafka 上的物理含义就是"不提交 + 结束会话/重平衡后重拉"。
- **先排空后关 Receiver**：停止时丢弃未开始消息（不 Ack）→ 在途 handler 用 `WithoutCancel` 继续跑最多 `DrainTimeout` → 之后才关 Receiver（停泵 → 停周期提交 → 最终 Flush → 关 Reader 退组），保证窗口内的 Ack 全部进入最终提交。
- **错误策略不静默**：默认 fail-fast；隔离必须显式传非 nil `SubscriptionErrorHandler`；**不自动重启失败订阅**。
- **它自己踩坑后删掉的东西，我们坚决不捡回来**：`SubscriberSupervisor`（自动重建订阅）、`PublishQueue`（把 `Publish` 语义改成"已入队"）、`SenderRouter`/`ReceiverRouter`（动态路由表）、多流 `[]<-chan *Message` 派发。

---

## 3. 用户拍板的四项关键分叉（2026-12-25，全部推翻 v0.2 对应拍板）

| # | 议题 | 用户拍板结果 | 被推翻的 v0.2 决定 |
|---|---|---|---|
| 1 | Group 与订阅模型 | **全部废除，对齐 `messaging-go`**：Group 固定在 `Receiver` 构造配置；一个逻辑 topic 只允许一条订阅（重复报 `ErrDuplicateSubscription`）；仅 `Up` 前静态 `Subscribe`；不支持运行中退订句柄；广播用不同 Group 的 Receiver | 推翻 `WithGroup`/`WithMembers`、同 `(topic, Group)`（含空 Group）跨多次 Subscribe 合并 fanout、运行时退订 `Closer`、`SubscribeBatch` |
| 2 | 失败与重试模型 | **`Ack` 协议 + `Retry` 中间件 + `ErrorHandler`/DLQ**：默认失败返回错误不 Ack、停订阅、靠后端位点重投（fail-fast 保至少一次）；瞬时重试用显式 `Retry` 中间件；`ErrorHandler` 返回 nil 才 Ack（可配 DLQ） | 推翻核心内建 `MaxRedeliveries`/`Backoff`/`OnExhausted` 按 handler 重投循环（及 handler 级 `WithHandlerTimeout` 假超时） |
| 3 | 公开 API、泛型与编解码 | **门面方法 + 泛型适配**：`p.Publish`/`p.MarshalAndPublish` 方法发送；`sm.Subscribe` + `SubscribeTyped`/`HandleTyped`；`TypedMessage[T]` 内嵌 `*Message` 只加 `Payload T`；默认 `JSONMarshaler` 免填 Marshaler；Option 用标准 `func(*options)`；默认不自动写任何 header | 推翻 `r.Publish` + 包级 `Publish[T]`/`Subscribe[T]` 双层同名 API、`PublishOption`/`SubscribeOption`/`Option` 三接口、`TypedMessage` 手工抄字段加 `PayloadBytes`、`WithMarshaler` 每次必填 |
| 4 | 连接所有权与内存驱动 | **`Client` 显式连接 + Manager 接管句柄 + 独立 `memory` 子包**：`kafka.Client` 显式持有连接（`Close(ctx)` 交用户 `WithClosers`/`defer`）；Manager 接管并关闭传入 `Sender`/`Receiver` 句柄；内存放 `contrib/messaging/memory` 子包（`package memory`，实现同构组位点/Ack/重投语义）；从最新 `main` 拉新分支 | 推翻 `Broker` 接口与 `MemoryBroker` 留在根包、`Members` 分片队列、`igniti.Closer` 返回值导致 `messaging` 依赖根包 |

---

## 4. 刻意不照搬 `messaging-go` 的 5 处（守 igniti 硬规矩 + 更严的一致性）

| # | `messaging-go` 的做法 | igniti 的改造与理由 |
|---|---|---|
| 1 | 生命周期为 Kratos 风格 `Start`/`Stop(ctx)`/`Close()` 三方法；`Close()` 无 ctx；`Close` 超时兜底用无 ctx 的 `recv.Close()` 与固定 `DrainTimeout+10s` 宽限 | **适配为 `Up(ctx)` / `Down(ctx)`（带预算）与 `Close(ctx)`**：零依赖结构化满足 `igniti.Unit`/`igniti.Closer`；错误只经 `Up` 返回（`Down` 正常等完返回 nil，超时返回 `ctx.Err()` 并立即 forceCancel 在途 handler），不在 `igniti.Run` 里重复计错；所有内部 goroutine 不持有过期 `ctx` 假装关闭（runner 用独立有界 `closeHandleBounded` 完成 Flush 与释放） |
| 2 | 包级全局引用计数池 `sharedTransports` 自动共享 Kafka `Transport` | **违反 R2（禁全局资源暗管）→ 改为显式 `kafka.Client`**：由用户在组装代码显式 `NewClient` 并负责关闭；`Sender`/`Receiver` 只从 `client.NewSender/NewReceiver` 派生；`Sender.Close` 不关共享 Transport，`Client.Close` 兜底清理存活句柄并关空闲连接 |
| 3 | `memory` 绑 `NopAcknowledger` 放弃确认语义（停机丢未开始已取出消息、无位点重投）；无消费者暂存交给"第一个订阅者" | **守"驱动间语义必须一致"→ 内存实现 Kafka 同构语义**：按 `(topic, group)` 维护日志、`committed` 与连续已 Ack 前缀推进（乱序 Ack 暂存 `acked`）；会话退出释放未确认 `inflight` 供重投；组进度跨会话存活不随最后消费者退出销毁；无消费者正常写日志；新组按 `StartFromLatest` 定位；容量满按"所有组最小已提交位点"回收与背压 |
| 4 | 默认 `WithStandardHeaders: true` 自动注入 UUID `id` / `timestamp` / `content-type`；`slog.Default()` 兜底写日志 | **默认 `standardHeaders: false`（零自动 header 注入）**，`WithStandardHeaders(true)` 显式开启才补全；**logger 默认 nil/Discard（绝不调用或依赖 `slog.Default`）**，`Recover` 内建兜底后栈也只写显式 logger |
| 5 | 用户必须手动挂 `Recover()` 中间件防 panic，否则 worker goroutine panic 直接崩整个进程；`Recover` 内写死 `slog.Default()` | **panic 捕获内建且分三层**（最内层包业务 handler 使 `Retry` 可重试 panic、中间层包中间件进 `ErrorHandler`、worker 外层兜底 `ErrorHandler` panic），无需导出 `Recover` 中间件，不会忘挂就崩进程，DLQ 错误串始终精简不带堆栈 |

另外两处针对 igniti 具体库的细节收敛：
- **Timeout/并发零值语义统一**：`concurrency`、`drainTimeout` 默认值在选项前预填，因此 `WithConcurrency(0)` 明确报错（而不是悄悄当 1；初版曾用哨兵 `ErrInvalidConcurrency`，已在 §7 收敛为普通错误），`WithDrainTimeout(0)` 明确表示"零排空预算"（而不是偷偷折成 30s），负数值报错不忽略。这与核心"显式 0 生效"精神一致且更严格防呆。
- **Kafka 位点提交确认**：保留 `ReaderConfig.CommitInterval = 0` 强制同步提交（`CommitMessages` 等 broker 应答），由我们自己的 `offsetCommitter` 控制节奏（默认推进即提交合并并发唤醒，`CommitInterval > 0` 周期攒批），失败位点保留重试并在 `Close` 里 `Flush` 后返回错误 —— 不依赖 kafka-go 异步提交队列在 `Close` 时"失败不返回"的黑盒。
- **Kafka `Close` 预算与 Pump 停止**：`Close(ctx)` 调用方按 `ctx` 预算等待（超时返回 `ctx.Err()`），后台 `shutdown()` 按内部独立有界预算（`CommitTimeout`）完成停泵、停 committer、Flush、关 Reader，顺序固定不可颠倒。

---

## 5. 落地过程中新发现并修掉的 kafka-go v0.4.51 第 4 个坑

除原有 3 个坑（`Writer` 字面量 `AllowAutoTopicCreation=false` 与 `MetadataTTL` 6s negative 缓存、`WriteMessages` 前置 UnknownTopic 不走 MaxAttempts、topic 物理不存在建 Reader 空分区 generation 永久卡死）之外，真实集成测试抓到了**第 4 个隐蔽坑**：

- **现象**：测试预建不存在的 topic 并设置 `AllowAutoTopicCreation: false`、`TopicReadyTimeout: 300ms`，期望 `Receive` 在预算内报错；实测 90ms 就返回成功（topic 竟然存在了）。
- **根因**：kafka-go v0.4.51 的 `conn.ReadPartitions` 在协议 v6 分支硬编码 `topicMetadataRequestV6{Topics: topics, AllowAutoTopicCreation: true}` —— **只要调它探测，broker 开着 `auto.create.topics.enable` 就会被隐式触发建 topic**。
- **修复**：改用 `segkafka.Client.Metadata`（其构造 `metadataAPI.Request` 不设置 `AllowAutoTopicCreation`，布尔零值为 `false`）并显式传入 `c.transport`（确保 SASL/TLS/ClientID 生效），在锁外遍历 broker 地址查询，只读不建。修正后真实集成测试在 `300ms` 内按预期报 topic 未就绪错误且不创建 topic。

---

## 6. 验证结果（本分支实测）

1. **全模块测试**：`bash hack/test.sh -race` —— 全部 11 个 module 全部通过（含 `-race`）。
2. **独立编译恢复**：`contrib/messaging` 恢复 `GOWORK=off go build ./...`（在 `hack/test.sh` 的 6 个独立编译模块列表内，涵盖 `messaging` 与 `messaging/memory` 子包）。`contrib/messaging` 与 `memory` 的 `go.mod`/`go.sum` 零第三方依赖，不 import 根 `igniti`。
3. **核心与内存 `-race` 压测**：`contrib/messaging`（含 `memory`）`-race -count=3` / `-count=2` 多轮通过，测试用 channel 栅栏做时序断言（先排空后 Close 顺序、未开始消息不 Ack、连续前缀不跳位点、panic 带栈日志与精简错误、隔离停机返回值等）。
4. **真实 Kafka 集成**：`bash hack/kafka-it.sh -race`（Docker `apache/kafka:3.8.1` KRaft）4 组集成测试全部通过：
   - 逻辑/物理名映射与组位点重启续读（60 条多分区并发消费、重启不重投已提交消息、`pm.Close` 后拒绝发送）；
   - 单分区失败重启精确重投（`m0` 确认不重投、`m1` 失败不跳过、第二轮严格收到 `m1..m7`）+ DLQ 死信入真实 topic（带原逻辑名/错误头）后原组继续消费；
   - `OrderByPartition` 200 条 4 分区 offset 严格递增、空 Group 装配期报错、不自动建 topic 时生产/消费有界报错；
   - 不同 Group 各自全量 + 同 Group 两个独立消费实例竞争全量覆盖不丢。
5. **真实 `igniti.Run` 端到端冒烟（`.workbuddy/e2e`，gitignored，`GOWORK=off -race`）**：连接真实 Docker Kafka 跑通三场景 —— `contrib/config` 加载三类 Kafka yaml 配置；`igniti.Run` + `SubscribeTyped` + `WithStandardHeaders(true)` 100 条跨 3 分区消费后外部带因优雅取消返回干净、`WithClosers(kc, pm)` LIFO 关闭顺序正确；单条坏消息触发 fail-fast → 旁路 unit 收到 Down、全应用带原始错误退出。

---

## 7. 精简收敛记录（用户拍板：A 组全做，B 组不做；分支 `refine/messaging-slim`）

### 7.1 为什么 v0.3 初版还需要再收敛一轮

v0.3 初版解决了 v0.2 的语义撕裂（分层、`Unit`/`Closer` 分离、Ack 内 `Retry`、连续前缀位点、先排空后关 Receiver 都正确），但为了对齐 `messaging-go` 蓝本，仍带进了一批**为"多引擎、多范式通用消息库"设计的偶然复杂度**：
- **错误目录水土不服**：导出 **29 个哨兵**（igniti 根包只有 `ErrNoUnits` 1 个，其余模块加起来共 6 个）；关闭错误还分 `ErrClosed`/`ErrPublisherClosed`/`ErrSubscriberClosed` 三个。
- **死代码链**：`Marshaler.ContentType()` 在全仓库唯一调用点是默认 `false` 的 `if p.standardHeaders` 分支——为了一个关着的开关逼所有自定义编码器实现一个方法，还附带一个 `rand.Read` 失败退化成非 UUID 字符串的 `newMessageID`。
- **与至少一次自相矛盾**：`OverflowDrop` 在缓冲满时把消息 Ack 掉再丢弃，还被迫附带"不 Ack 会卡死连续前缀"的补丁说明、丢弃回调和 `Stats.Dropped`。
- **底层空转的状态机**：Kafka 与 memory 都用 `AcknowledgerFunc`（其 `Nack` 是空函数）绑定确认，`msg.Nack()` 从未到达引擎，只是本地置 `ackNacked` → 核心造 `ErrNacked` → ErrorHandler 成功后再 `resetNackForAck` 改回来 Ack。直接 `return err` 效果完全一样。
- **没被使用的公开壳**：全仓库与文档所有 `Subscribe` 调用都写 `_, err :=` 丢弃返回的 `*Subscriber`；`Marshaler()` getter 只被同包 `SubscribeTyped` 调用；`Topics()` 零调用；`PublishBatch` 是一行别名。
- **"先制造陷阱再写代码告警"**：`partitionUsage`（约 62 行采样/冷却/`seen` map，仅在配 logger 时启用）用于告警空闲 worker；`WithReceiverCloseTimeout(0)` 静默折叠成默认 10s 违背显式 0 规则；消费端 `AllowAutoTopicCreation` 用 `-1` 分区/副本参数主动建 topic 属于基础设施暗管。

### 7.2 拍板边界

- **A 组（1–8）全做**：删自动标准头与 `Marshaler.ContentType()`；删 `OverflowDrop` 只留纯背压；`Subscribe`/`SubscribeTyped` 只返回 `error`（内部改未导出 `subscriber`）；砍 `Nack`（`Acknowledger` 变单方法，保留 `AckManual` 与 `Ack` 幂等/失败重试）；删 `Marshaler()`/`Topics()`/`PublishBatch`/`Message()`/`IsZero()`；公开哨兵收敛到 **6 个**并统一超时/数值零值规则、`NewTopic(logical, physical string)` 固定双参；删 `partitionUsage` 空闲 worker 观测；kafka 删消费端主动建 topic 并把生产端 `AllowAutoTopicCreation` 改普通 `bool`。
- **B 组不做（明确保留）**：
  - 保留 `OrderAuto`（默认）/`OrderByKey`/`OrderByPartition` 与 `PartitionedReceiver` 能力声明（覆盖跨 Key 的分区严格顺序需求）；
  - 保留 `PublishMiddleware`、`WithPublishMiddleware`、`WithTopicPublishMiddleware`、`WithTopicMarshaler` 发送侧扩展能力；
  - 保留 `SubscribeTyped` 与 `WithSubscriberMarshaler`（仅把 `SubscribeTyped` 内部改为直接读私有 `m.marshaler`，去掉多余的公开 `Marshaler()` getter）。

### 7.3 收敛效果与验证

| 指标 | v0.3 初版 | 精简收敛后 |
|---|---|---|
| 核心包非测试代码行数（不含 memory） | 2,600 行 | 2,194 行 |
| 公开哨兵错误 | 29 | **6**（`ErrClosed`/`ErrUnknownTopic`/`ErrDuplicateSubscription`/`ErrNoSubscriptions`/`ErrNotAcknowledged`/`ErrDrainTimeout`） |
| 导出类型 | 32 | 29（去掉 `OverflowPolicy`、`Subscriber`、`SubscriberStats`） |
| 导出方法 | 44 | 30 |
| `With*` 选项函数 | 24 | 20 |
| `Marshaler` / `Acknowledger` 接口方法数 | 3 / 2 | **2 / 1** |
| `Publisher` 公开方法 | 5 | **3**（`Publish`/`MarshalAndPublish`/`Topic`） |
| `Subscribe` 返回值 | `(*Subscriber, error)` | `error` |

验证：
- `bash hack/test.sh -race` 11 个 module 全部通过（`messaging` + `memory` 额外 `-race -count=3` 通过），6 个独立模块 `GOWORK=off go build ./...` 通过；`go.mod`/`go.work` 零改动。
- `bash hack/kafka-it.sh -race -count=1`（Docker `apache/kafka:3.8.1`）4 组真实集成测试全部通过；其中新增硬断言：消费端在缺失 topic 上 `Receive` 预算超时失败后，用 `Client.Metadata` 复查 broker 确认该 topic **未被创建任何分区**。
- 测试补强点：纯背压精确上界（`concurrency × (1+buffer) + 1` 之外的第 N+1 条卡在引擎侧，停机时不处理不 Ack）、`WithReceiverCloseTimeout(0)` 立即到期不折叠与负值构造失败清理、`Message.Ack` 底层失败可重试且幂等、`Retry` 的 `maxAttempts<=1` 与 `delay<=0` 边界语义。

---

## 8. 命名收敛记录（用户拍板：按 `Publishers` + `Subscriptions` 推荐方案改名；分支 `refine/messaging-naming`）

### 8.1 为什么要去掉 `Manager` 后缀

1. **在 igniti 全框架是孤例**：`schedule` 管一组任务叫 `Scheduler`，`registry` 管注册心跳叫 `Registrar`，`health` 管检查项叫 `Health`，`config` 叫 `Store`——全仓库除 `messaging` 外没有任何一个 `*Manager` 类型。`Manager` 后缀是 `messaging-go` 对齐 Kratos 风格带进来的习惯。
2. **A 组精简后 `SubscriberManager` 字面悬空**：§7 删除了公开的 `Subscriber` 类型与 `Subscribers()`，`Subscribe` 只返回 `error`。包内对外已不存在名为 `Subscriber` 的东西，`SubscriberManager` 却声称在管理它。
3. **它装的不是"订阅者"而是"订阅关系"**：内部字段本来就是 `publishers map[string]*Publisher` 与 `subs []*subscriber`。按 igniti「按它是什么命名」的原则，直接命名为 `Publishers`（一组命名 `Publisher` 的集合 + 统一 `Close`）与 `Subscriptions`（一组订阅关系的注册表 + `Up`/`Down` 运行时）。

### 8.2 候选排除理由

- **不用单数 `Subscriber`**：① 刚在 §7 删掉"单条订阅"含义的公开 `Subscriber` 类型，立刻复活为"全部订阅运行时"属于词义翻转；② 它同时跑多条不同 topic/Group 的订阅，还可按隔离策略拆成 `subsCore`/`subsLog` 多个实例，单数"一个订阅者"名不副实。
- **不用 `Subscribers`**：字面是多个订阅者（消费实体），而这里装的是一条条订阅关系（消费组身份在 `Receiver` 的 `Group` 配置里）。
- **不用 `Broker` / `Bus` / `Router` / `Client`**：撞 `memory.Broker`、旧 `Bus` 模型、`kafka.Client`，且误导它们持有 MQ 连接（连接在 `kafka.Client` 的共享 `Transport` 里）。
- **不用 `Producer` / `Consumer`**：`Producer` 暗示自身可直接发送（实际只是查 `*Publisher` 的表）；`Consumer` 打断包内整套 `Subscrib-` 词根（`Subscribe`/`SubscribeOption`/`SubscribeMiddleware`/`ErrDuplicateSubscription`）。

### 8.3 最终映射与防混淆细节

| 项 | 旧名 | 新名 |
|---|---|---|
| 发布端集合类型 / 构造函数 | `PublisherManager` / `NewPublisherManager` | `Publishers` / `NewPublishers` |
| 订阅集合类型 / 构造函数 | `SubscriberManager` / `NewSubscriberManager` | `Subscriptions` / `NewSubscriptions` |
| Option 类型 | `PublisherManagerOption` / `SubscriberManagerOption` | `PublishersOption` / `SubscriptionsOption` |
| 逻辑名查找方法 | `PublisherManager.Publisher(logical)` | `Publishers.Get(logical)`（避免 `pubs.Publisher(...)` 叠字，对齐 `config.Store.Get`） |
| 源文件 | `publisher_manager.go` / `subscriber_manager.go` | `publishers.go` / `subscriptions.go` |

- **Option 命名避坑**：刻意不叫 `SubscriberOption`——它与单条订阅选项 `SubscribeOption` 仅差两个字母，传错层级时肉眼极易漏看。新名 `SubscriptionsOption`（复数集合名 + `Option`，传给 `NewSubscriptions`）与 `SubscribeOption`（动词原形 + `Option`，传给 `subs.Subscribe`）形成工整的语义区分。
- **零行为变化**：`Sender`/`Receiver` SPI、`Up`/`Down`/`Close` 生命周期、全部 `With...` 函数名均未改动（方法名 `Run`/`Shutdown` 后来统一更名为 `Up`/`Down`，见 DESIGN.md §10）。蓝本 `messaging-go` 自身的类名仍叫 `PublisherManager`/`SubscriberManager`，文档引用蓝本时保留原名并注明本包映射。

---

## 9. Kafka 驱动模块改名记录（用户拍板：`contrib/kafka` → `contrib/messaging-kafka`；分支 `rename/messaging-kafka`）

- **动机**：与 `contrib/messaging` 形成直观的归属命名（对齐 lynx 的 `contrib/messaging-kafka` 布局），避免在 `contrib/` 平铺列表里把 Kafka 驱动看成与 `messaging` 无关的独立设施。
- **只改目录与 module path，不改包名与 API**：
  - 目录 / module path：`contrib/kafka` → `contrib/messaging-kafka`（`module github.com/deeplooplabs/igniti/contrib/messaging-kafka`，遵守「module path == 目录路径」）。
  - 包名仍为 `package kafka`（与 lynx `contrib/messaging-kafka` 一致），所有导出类型、函数、哨兵、`kafka.` 限定符引用均不变；建议调用方显式 `import kafka "github.com/deeplooplabs/igniti/contrib/messaging-kafka"`。
- **同步面**：`go.work` 的 `use`、集成测试里的 `ignitikafka` import、`hack/kafka-it.sh` 执行目录、包注释（`config.go`）、`README.md`、`DESIGN.md`、`MESSAGING.md`、`COVERAGE.md` 以及 `MIGRATION.md` §7 迁移对照表全部同步；现行契约与脚本中不留 `contrib/kafka` 旧路径（历史记录中的 `contrib/kafkago` 属于外部 `messaging-go` 仓库，不受影响）。

---

## 10. contrib 后端按能力域嵌套

后续确认这几类适配器的目录与 module path 统一按“能力域 / 后端”组织：

- Kafka：`contrib/messaging/kafka`
- Redis registry：`contrib/registry/redis`
- 日志后端：`contrib/log/zap`、`contrib/log/zerolog`

这次只调整目录、Go module path 与引用位置；包名、导出 API 和模块依赖边界不变。命名按「module path == 目录路径」保持一致，且与 `contrib/sql/otel`、`contrib/messaging/otel` 等现有嵌套模块对齐。
