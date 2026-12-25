# messaging：进程内消息收发、Retry + DLQ 与顺序并发（零外部依赖）

使用内置内存引擎 `contrib/messaging/memory`（与 Kafka 驱动实现同一套 Sender/Receiver SPI 和同构位点语义），不需要 Docker 或 Kafka 即可直接跑。

## 运行

```bash
go run .
```

你会看到：

- 生产者 Unit 发出 6 条演示订单后**自然完成（返回 `nil`）**，日志明确打印 `producer returns nil; consumers keep running`——消费者不会因此退出；
- `o-flaky-1` 前 2 次报 `temporary downstream timeout`、第 3 次成功（`Retry` 中间件在进程内重跑，**期间不 Ack**）；
- `o-poison-1` / `o-poison-2` 各尝试 3 次仍失败 → 投递到 `<原逻辑 topic>.DLT`（即逻辑名 `order.created.DLT`、物理名 `orders-dlt-v1`）→ DLQ 投递成功后才 Ack 原消息，**后续正常订单 `o-ok-3` 照常消费**，不被毒丸卡死；
- 每条正常业务消息 `headers_total` 都是 **1**（只有你显式写的 `source: checkout`）——框架零自动 header 注入。

处理完后按 `Ctrl+C` 优雅退出，观察 drain（等在途 handler）→ 提交位点/关 Receiver → 关 Publisher → 关 Broker 的完整收尾。

## 接线要点（别踩坑）

1. **两类对象走两条轨道**：
   - `*messaging.Subscriptions` 有 `Run`/`Shutdown` → 是 `ignite.Unit`，放进 `[]ignite.Unit{subs, ...}`；
   - `*messaging.Publishers` 只有 `Close` → 是 `ignite.Closer`，放进 `ignite.WithClosers(...)`，**不要**放进 `units`。
2. **为什么 `pubs` 要在 `subs` 之后关闭**：`WithClosers` 按 LIFO 执行，示例写 `WithClosers(broker, pubs)` → 先关 `pubs`（关 Sender）再关 `broker`。其他业务 Unit 在收尾时仍可能要发补偿消息，DLQ 的 `DLQErrorHandler` 也依赖 `pubs` 活着。`memory.Broker` 放最前最后关。
3. **Receiver 不要再单独注册进 `WithClosers`**：所有 Receiver 交给 `Subscriptions` 接管，由它在排空完成后逐个关闭（保证 `Close` 里的位点 Flush 排在排空之后）。
4. **Group 与静态订阅**：Group 在 `NewReceiver` 时固定；`Subscribe`/`SubscribeTyped` 只能在 `Run` 前调用，只返回 `error`；不支持运行中动态退订或自动重启失败订阅。

## 重试、错误处理与 DLQ 的心智模型

处理链由内到外（`Retry` 位于 Ack 协议内层）：

```
业务 handler 出错/panic → 内建 recover 转 error → Retry 重跑（最多 maxAttempts 次，期间不 Ack）
   ├─ 某次成功 → Ack 原消息（一次）
   └─ 仍失败 → 交给 ErrorHandler（外层只调一次）：
        ├─ 默认 ErrorHandler：返回非 nil → 不 Ack，本订阅退出 → 默认 fail-fast 触发全应用关停
        │     （日志里不确认位点，重启/重平衡后由引擎从上次提交位点重投 → 至少一次）
        └─ DLQErrorHandler（本示例）：把原消息（含 Key/原 Header/Payload 副本）发到死信 topic
              ├─ 死信发成功 → 返回 nil → 原消息 Ack，订阅继续
              └─ 死信发失败/死信逻辑 topic 未注册 → 返回非 nil → 原消息绝不 Ack，订阅失败退出
```

配套选项：

- `WithErrorIsolation(fn)`（可选）：开启订阅失败隔离——某条订阅彻底失败只停它自己、回调 `fn(topic, err)`，其他订阅继续；不传则默认 fail-fast。
- **停机预算公式**：`ignite.WithShutdownTimeout` ≥ `DrainTimeout`（订阅级，默认 30s）+ `ReceiverCloseTimeout`（默认 10s）。否则在 drain 窗口快结束时完成的 Ack 可能来不及在 `Receiver.Close` 中 Flush 提交。示例配置 `3s + 5s ≤ 12s` 保证宽裕。

## 切换到 Kafka

业务 handler、`Subscribe`/`SubscribeTyped` 选项、Retry/DLQ 装配完全不变，只需要把「构造 Sender / Receiver」这一段换成 `kafka.Client`（见兄弟目录 [`../messaging-kafka`](../messaging-kafka/)）。

## 测试

```bash
go test -race ./...
```
