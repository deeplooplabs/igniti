# schedule：定时任务调度（Scheduler 即 Unit）

`contrib/schedule` 的 `Scheduler` 本身就是 `ignite.Unit`，直接放进 `ignite.Run` 的 `units` 里即可。

## 运行

```bash
go run .
```

观察日志现象：

1. `heartbeat`（`WithImmediate`）启动立即执行一次，之后每 2s 一次；
2. `slow-exclusive` 每 1s 触发一次，但每次要干 **1.5s** 的活（故意超过触发周期）：
   - 因为挂了 `WithExclusive()`，上一轮还在跑时本轮**直接跳过、不并发叠加**；
3. `locked-cleanup` 用 `Cron("@every 5s", ..., WithLock(locker, "cleanup-lock"))` 注册：拿到锁才执行，拿不到锁跳过。

按 `Ctrl+C` 优雅退出：停止触发新任务并取消在途任务的 `ctx`（日志里能看到 `slow task interrupted by ctx`），在预算内等在途任务退出。

## 关键契约

| 能力 | API | 说明 |
|---|---|---|
| 固定间隔 | `Every(d, fn, opts...)` | 最小间隔与参数校验在装配期完成；需要秒级精度用 `Every` |
| Cron 表达式 | `Cron(spec, fn, opts...)` | 底层用 `robfig/cron/v3` 的 `ParseStandard`：**标准 5 段**（分 时 日 月 周）或 `@every 5m` / `@daily`。**不支持 6 段“秒级 cron”**，写了会当场返回解析错误 |
| 首次立即执行 | `WithImmediate()` | 默认先等第一个周期；加了它 `Run` 启动后立刻执行第一次 |
| 本机防重入 | `WithExclusive()` | 同一实例内上一轮还在执行则跳过本轮（不排队、不堆 goroutine）；不同实例之间仍需 `WithLock` |
| 单次超时 | `WithTaskTimeout(d)` | 给单次任务派生带 deadline 的 `ctx`；**任务函数必须监听 `ctx.Done()`** 才能被及时取消 |
| 跨实例锁 | `WithLock(l Locker, key)` | `TryLock` 返回 `ok=false` 表示他人持有，本轮跳过。锁释放回调拿到的是 **`context.WithoutCancel` 派生的 5s 预算 ctx**——即使任务超时或停机被取消，释放锁动作也保证能发出去（前提是 `release` 用传入的 ctx 发请求，不要换成 `context.Background()` 之外再传一个已取消的 ctx） |
| 停机等待预算 | `schedule.WithInflightTimeout` / `ignite.WithShutdownTimeout` | 任务错误（非 `context.Canceled`）只记 Warn 日志**不会停掉 Scheduler**；任务 panic 由调度器 recover 记 Error 日志，也不影响其他任务 |

### 多任期场景必须每次新建 `Scheduler`

`Scheduler` 的内部状态（`done`、循环协程、在途计数）只服务一次 `Run`——同一个实例调用第二次 `Run` 会直接报错。
在 `cluster.Singleton` 的任期函数里跑调度任务时，**务必在 `termFunc` 内每次新建 `schedule.New(...)`**，并用任期传入的 `termCtx` 作为任务 ctx（参考 [`../ha`](../ha/) 示例），这样租约丢失时任务一定会收到取消，不会出现 lynx 式的“失联节点还在跑任务、新主也在跑”的双跑问题。

## 测试（`schedule_test.go`）

- `TestEveryWithFakeClockNoSleep`：用 `clock.NewFake` 包一层带 `armed` 信号的 `spyClock`（只用公开的 `clock.Clock` 两方法接口），在确认定时器注册后再 `Advance`，**全程零 `time.Sleep`**。
- `TestExclusiveSkipsOverlappingRuns`：对照实验验证有/无 `WithExclusive` 时最大并发峰值分别为 `1` 与 `>1`。
- `TestTaskTimeoutCancelsTaskContext`：验证 `WithTaskTimeout` 让任务 ctx 返回 `context.DeadlineExceeded`。
- `TestSharedLockPreventsOverlapAcrossSchedulers`：两个 `Scheduler` 共享一个 `memLocker` 跑同一锁键，断言临界区并发峰值恒为 1。

```bash
go test -race ./...
```
