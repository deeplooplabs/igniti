# grpc：`*grpc.Server` 接入 igniti 生命周期（GracefulStop + 预算兜底 Stop）

`contrib/grpc` 把标准 `google.golang.org/grpc` 的 `*grpc.Server` 包装成 `igniti.Unit`（构造函数 `ignitigrpc.New(srv, ln)`，包名 `grpc` 与官方库同名，建议显式起别名 `ignitigrpc`）。它**只接管 Serve / Down 生命周期**，业务 service 定义、拦截器、TLS 等完全用官方原生 API。

## 运行

```bash
go run .
```

默认监听 `127.0.0.1:19095`，并内置一个每 600ms 调一次 `SayHello` 的演示客户端 Unit（`demo-client`）。客户端经 `contrib/grpc/client` 的 `NewUnaryInterceptor` 挂上**显式 opt-in** 的重试/熔断（unary interceptor，breaker 在外层按一次逻辑调用计数；`SayHello` 只读幂等，才用 `RetrySafe` 标记可重放——写操作必须先有幂等键再标记）。按 `Ctrl+C` 观察优雅退出（客户端停发 → 服务端 `GracefulStop`）。

## 关于本示例为什么不需要 protoc

为了让示例**克隆下来直接 `go run .` / `go test`**、不要求本机安装 `protoc` 和 `protoc-gen-go`，`service.go` 手写了约 35 行的 `grpc.ServiceDesc` + 自定义 JSON codec（通过 `grpc.ForceServerCodec` / `grpc.ForceCodec` 显式指定，不修改全局 codec 注册表）。

迁移到你自己的 pb 项目时非常简单：

1. 正常 `protoc` 生成 `pb` 代码，用 `grpc.NewServer()`（去掉 `ForceServerCodec`）和 `pb.RegisterXxxServer(srv, impl)`（pb 生成的注册函数内部就是 `srv.RegisterService(&Xxx_ServiceDesc, ...)`）；
2. 客户端去掉 `ForceCodec`，正常 `pb.NewXxxClient(conn)`；
3. `ignitigrpc.New(srv, ln)` 与 `run` 的生命周期部分**完全不用动**。

## 生命周期契约（来自 `contrib/grpc`）

- **提前 `net.Listen` + Serve 前完成 `RegisterService`**：`ln` 与 `service` 注册都必须在 `ignitigrpc.New` / `igniti.Run` 前准备好；gRPC 在 `Serve` 后再 `RegisterService` 会 panic。
- **`Up`**：阻塞 `srv.Serve(ln)`；被 `Down` 关闭后 `grpc.ErrServerStopped` 归一化为 `nil`。
- **`Down(ctx)`**：
  1. 先调 `srv.GracefulStop()`：停止接受新连接与新 RPC，等待在途 RPC 处理完；
  2. 如果 `ctx` 预算（即 `igniti.WithShutdownTimeout`）耗尽，立即调用 `srv.Stop()` 强制断开剩余连接兜底，并向框架返回包含 `context.DeadlineExceeded` 的错误（计入 `igniti.Run` 返回值，不再静默吞掉超时）。
- `Down` 支持并发/重复调用（幂等等待同一次关闭结果）。

## 测试

`grpc_test.go` 走真实 TCP 环回（`127.0.0.1:0` 临时端口），分两个层面验证超时兜底：

- `TestGRPCServeAndGracefulStop`：真实发起 unary RPC 验证收发与 codec，取消后断言 `igniti.Run` 干净返回 `nil` 且端口关闭；
- `TestGRPCUnitDownBudgetReturnsDeadlineExceeded`：**直接调 `contrib/grpc.Unit.Down`**，构造一个故意忽略 `ctx`、睡 500ms 的慢 handler，预算给 100ms —— 验证 `contrib/grpc` 按自身契约在 ~100ms 返回 `context.DeadlineExceeded`、后台执行 `srv.Stop()` 后 `Run` 干净退出；
- `TestGRPCInIgnitiRunBudgetBoundsShutdown`：**通过 `igniti.Run` 验证框架总预算边界**：`igniti.WithShutdownTimeout` 给停止阶段一个有界上界，超时未完成会以超时数量错误计入 `Run` 返回值（见 `docs/DESIGN.md` 错误表），进程不会被慢 RPC 拖死。

> 顺带一提：本示例的超时测试曾帮核心抓出一个 `Shutdown` 超时迟到写 `shutdownErrs` 的数据竞争，已在 `fix/shutdown-late-write-race` 修复（合入 main）（见 `run_test.go` 中 `TestRun_LateShutdownBoundaryRaceFree` 回归测试）。

```bash
go test -race -v ./...
```
