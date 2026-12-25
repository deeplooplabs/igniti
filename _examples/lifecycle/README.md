# lifecycle：自然完成、异常关停、停止原因与 LIFO 关闭

用纯内核 API（不依赖任何 `contrib` 包）讲清 `ignite` 最重要的生命周期契约，每条都有对应的 `main_test.go` 断言。

## 运行

```bash
# 正常模式：migrate 100ms 后自然完成返回 nil，worker 继续每 500ms 心跳，直到 Ctrl+C
go run .

# 异常模式：2s 后 flaky 返回 ErrUpstreamDown，触发全应用异常关停
go run . -fail
```

> 提示：`main` 里 `hooks.Step` 默认走 `logger.Debug`（`lifecycle` 框架节点日志走 `logger.Info`）。想看完整 `trace` 步骤顺序，把 `main` 里 `slog.LevelInfo` 改成 `slog.LevelDebug` 再 `go run .`。

## 四条核心契约（与 lynx 的关键区别）

| 场景 | 触发 | `drain` 是否执行 | `workCtx` 取消原因 `context.Cause(workCtx)` | `Run` 返回值 | `Shutdown` / `WithClosers` |
|---|---|---|---|---|---|
| 某个 Unit 提前完成 | `Run` 返回 `nil` | —（不触发停机，其他 Unit 继续跑） | — | — | 对该 Unit 的 `Shutdown` 仍会调一次（自然完成后由框架触发停机时才到） |
| 信号 / 父 ctx 普通取消 | `SIGINT` / `SIGTERM` / `cancel()` | 执行（函数 + `DrainTimeout` 窗口） | `context.Canceled` | `nil`（干净退出） | 全部执行，每个 Unit 恰好一次 |
| 父 ctx 自定义原因取消 | `WithCancelCause` 的 `cancel(err)` | 执行（仍算优雅触发） | 你传入的 `err` | 聚合包含 `err`（可直接决定退出码） | 全部执行 |
| 某个 Unit 返回非 nil / panic | `Run` 返回错误 / panic | **跳过**（上游已坏，不做友好摘流等待） | 触发错误（带 `"unit <name>: "` 包装，`errors.Is` 可追溯） | 非 nil（`errors.Is(err, 原错误)` 为 true） | **仍然全部执行**，`Closer` 按 LIFO 关 |

## 六条写法要点

1. **返回 `nil` 是自由**：一次性任务（迁移、预热、导出）用 `ignite.UnitFunc` 写完返回 `nil` 即可，不会像 lynx 那样把整个应用停掉。
2. **收尾只写一处**：双方法 `ignite.NewUnit(run, shutdown)` 的收尾放在 `Shutdown`；单函数 `ignite.UnitFunc` 没有 `Shutdown`，收尾写在 `Run` 的 `defer` 里。不要在两边同时关同一个资源。
3. **`Shutdown` 的 ctx 永不取消、只有 deadline**：它是独立的预算 ctx（`ShutdownTimeout`，默认 10s），用来等在途收尾；超时必须如实返回 `sctx.Err()` 或做强制兜底，不能吞掉。
4. **资源关闭用 `WithClosers`，顺序是 LIFO**：依赖别人后创建的资源后关闭。示例中先注册底层 `db`、后注册依赖 `db` 的 `cache`，关闭时自动先关 `cache` 再关 `db`（都在所有 Unit 停止之后）。
5. **读停止原因用 `context.Cause(workCtx)`**：让 worker 能区分“正常维护停机”和“上游挂掉被动退出”，从而决定是否把未完成工作落盘。
6. **`Named` 给 Unit 起名字**：只影响日志和 `Event.Unit`（如 `"worker"`），不包名时是 `"#0"`、`"#1"` 下标。

## 测试

```bash
go test -race ./...
```
