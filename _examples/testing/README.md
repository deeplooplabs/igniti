# testing：用 `ignititest` + `clock.Fake` 写出不抖的测试

本目录核心在 `app_test.go`（`app.go` 是被测服务，`main.go` 仅用于演示可以直接 `go run .` 并把探针挂在 `127.0.0.1:18081`）。推荐直接 `go test -v -race` 边读输出边看测试。

## 运行

```bash
go run .                 # 可选：curl http://127.0.0.1:18081/healthz/ready
go test -v -race ./...   # 重点
```

## 5 个测试范式速查

| 范式 | 工具 | 适用场景 | 关键注意点 |
|---|---|---|---|
| **1. 时间逻辑零 sleep**（`TestHeartbeatWithFakeClock`） | `clock.NewFake` + 显式依赖注入 | 定时器、TTL、重试退避、周期任务 | 循环里每次重新调 `Clock.After(d)` 时，测试必须先确保本轮定时器已注册（`OnArmed` 钩子或等价同步点）再 `Advance`，否则 `Advance` 推完的时间会被下一轮新的 `now+d` 甩在后面 |
| **2. 探针状态机**（`TestHealthStatesWithHttptest`） | `httptest.NewRecorder` + `contrib/builtin/health` + `ignititest.Run` | 验证 readiness/liveness 状态码与逐项 `checks` | `readiness` 反映 `Health` 三态和 `Check` 结果；`liveness` 恒 200，别把业务依赖检查挂到 liveness 上。框架在发 `app.starting` 前已置 `StateRunning`，用 `rec.Wait` 等事件比 `sleep(50ms)` 稳 |
| **3. 断言停机后的结果**（`TestPostShutdownOrderWithExplicitCtx`） | 自己持有 `ctx, cancel` + `done chan error` | 断言 drain / `Down` / `Closer` LIFO 顺序、`Run` 最终聚合错误 | `ignititest.Run` 的 `cancel` 在 `t.Cleanup`（测试函数返回后）才执行，所以在测试函数体内拿不到停机后的状态；这类断言必须自己控制 `cancel()` 并等 `<-done` |
| **4. 预期失败或 panic**（`TestExpectedFailureAndPanicContained`） | 直接调用 `run` + `errors.Is` | 验证 fail-fast、错误聚合、panic recover | **不要套 `ignititest.Run`**——它的契约是"fn 应返回 nil，非 nil 就调 `t.Errorf`"。预期返回错误的测试直接用普通 `go run` / 同步调用断言返回值 |
| **5. 并行测试无全局负担**（`TestParallelSafeWithoutGlobalRestores`） | `t.Parallel()` + `ignititest.Logger(t)` | 批量、多租户、多场景并发测试 | 内核无全局实例、不调 `slog.SetDefault`，不需要 lynx 式的全局变量保存/恢复；`ignititest.Logger(t)` 把日志直接接到对应测试的 `t.Log` 上 |

### `ignititest` 三个 API 一句话记忆

- `ignititest.Run(t, fn)`：起一个受控 goroutine 跑 `fn(ctx)`，测试结束自动 `cancel()` 并在 30s 内等 `fn` 退出，非 nil / panic / 超时就报错。
- `ignititest.Logger(t)`：返回绑定到 `testing.TB` 的 `*slog.Logger`（Debug 级别），配合 `WithLogger` 使用。
- 生命周期断言：先建 `em := igniti.NewEmitter()` 和 `rec := ignititest.RecordLifecycle(em)`，再把 `igniti.WithEmitter(em)` 传给 `Run`；`Wait(t, timeout, n)` 等至少 `n` 条事件，`Kinds()` 返回 Topic 名序列，`ignititest.Of(rec, em.UnitUpInvoking())` 返回带类型载荷。closers 完成后 `em.Sealed()` 关闭，表示不再接收新事件；`Run` 返回前会排空此前已接收事件的 handlers。自定义 Topic 用 `ignititest.Record(rec, topic)` 与 `ignititest.Of(rec, topic)`。

### 信号隔离

测试里组装 `igniti.Run` 时统一传 `igniti.WithSignals()`（**空参** = 关闭内建信号监听），让停机只由测试里的 `cancel` 或 Unit 失败决定；信号处理只放在真实可执行文件的 `main` 里。
