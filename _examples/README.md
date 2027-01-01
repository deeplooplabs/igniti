# `_examples/`：常见场景可运行示例

每个子目录都是**独立的 Go module**（`module` 路径严格等于目录路径，`go 1.25`，`go.mod` 内不写 `replace`），只声明自己实际用到的依赖。目录名以 `_` 开头，因此从仓库根目录执行 `go build ./...` / `go test ./...` 不会把示例拉进核心模块；而仓库的 `scripts/test.sh` 通过 `**/go.mod` 自动发现这 11 个模块并逐个进入目录执行测试（它们也都列在根 `go.work` 的 `use` 里）。

## 场景一览

| 目录 | 场景 | 外部依赖 | 你将学到 |
|---|---|---|---|
| [`web/`](./web/) | HTTP 微服务 + 健康探针 + 摘流优雅关停 + 运维端口 | 无（直接可跑） | `config.Load`（默认 < 显式 yaml < env）、提前 `net.Listen`、`contrib/web` 中间件链（`RequestID`/`AccessLog`/`Recover`/`MaxBody`/`Timeout`）与 `web.Handle`/`JSON`/`Decode`、`web.NewServer` + `contrib/builtin/http`、`web.MountHealth` 三态探针、`contrib/builtin/log` JSON 日志与关停刷出、独立端口 `contrib/builtin/debug`（`/loglevel` 接 `slog.LevelVar`）、`WithDrain` + `WithDrainTimeout`、`WithClosers` LIFO 且日志刷出在最后 |
| [`lifecycle/`](./lifecycle/) | 自定义 Unit 生命周期、自然完成与异常关停 | 无 | 返回 `nil` 不拖死其他 Unit、`WithCancelCause` 与 `context.Cause(workCtx)`、异常失败跳过 drain 但仍执行 Down/Closer、LIFO 关闭顺序、`orbittest` 事件断言 |
| [`messaging/`](./messaging/) | 消息生产消费、Retry + DLQ、顺序并发 | 无（内存驱动） | `Publishers`（Closer）与 `Subscriptions`（Unit）双轨分工、`SubscribeTyped`、`OrderByKey`、显式 Header 零自动注入、`Retry` + `DLQErrorHandler`（`<logical>.DLT`）全链路、停机预算公式 |
| [`messaging-kafka/`](./messaging-kafka/) | 真实 Kafka 生产消费、位点提交 | Docker（自带 `docker-compose.yaml`） | 显式 `kafka.Broker` 共享 Transport 与 `Ping`、`WithClosers(broker, pubs)` LIFO、topic 预建（驱动绝不主动建 topic）、连续前缀位点与停机 Flush（附真实 broker 集成测试） |
| [`clean-arch/`](./clean-arch/) | 生产形态 Golden Path：DDD/Clean 分层 + 装配层（Bootstrap 进 Wire 依赖图）；HTTP API + PostgreSQL 事务性 outbox + Kafka 消费 | Docker（自带 `docker-compose.yaml`，日常测试不需要） | 四层目录与依赖方向（domain ← application ← interfaces / infrastructure，组合根装配）、适配器只拿 starter 的产物（连接池、集群连接、监听、探针、消费 unit 由 `contrib/start` 与 sql / kafka / web starter 按配置代建）、Wire 依赖图（适配器自带 ProviderSet，`wire.Bind` 在实现一侧绑端口；有副作用的构造函数靠 `deps` 引用）、同一 DB 事务写订单与 outbox、relay 投递 Kafka（at-least-once）、消费端 Retry + DLQ 写在端点的 `consumer` 块、一张收尾表逆序与停机预算公式 |
| [`start/`](./start/) | 装配层：`contrib/start` + 各模块 starter，同一个服务的手工装配与 Wire 进图两种形态；HTTP + 两个具名数据库 + 运维端口 | 无（示例自带的内存 `database/sql` 驱动） | `start.New` 收整份配置、按类型找到各 starter 的配置段，`start.With` 声明要用哪些 starter（校验 / 监听 / Ping 都在 `New` 里同步发生，起不来当场回滚）、`Starter.Get` 取产物、业务组件仍是普通构造函数并用 `Attach` 登记收尾、一张收尾表统一逆序且日志刷出恒最后、`Abort` 装配失败回滚、Bootstrap 进 Wire 图（`wire.Bind` 把整份配置交给 `start.New`、starter 自带 `Provide`、注入器 cleanup 用 `Boot.Cleanup` 登记）、手写一个 starter（`internal/ops`） |
| [`schedule/`](./schedule/) | 定时任务调度 | 无 | `Scheduler` 即 Unit、`Every` 与 `Cron`（5 段标准 cron / `@every`）、`WithExclusive` 防本机重入、`WithTaskTimeout`、`WithLock` 跨实例锁接缝、`clock.Fake` 确定性测试 |
| [`ha/`](./ha/) | 高可用：服务注册摘流 + Leader 选举单活 | 无（内存后端演示接缝） | `registry.Registrar` + `WithDrain(reg.Deregister)` 先注销停心跳再传播、`cluster.Singleton` 任期退出后才换主不双跑、每任期新建 `Scheduler`、多 `orbit.Run` 共进程时统一管信号 |
| [`grpc/`](./grpc/) | gRPC 服务与优雅关停、客户端韧性 | 无 | `contrib/grpc`（`orbitgrpc.New`）、免 protoc 手写 `ServiceDesc` + codec、提前 `Listen` 与 Serve 前注册、`GracefulStop` 与预算耗尽强制 `Stop` 的两层契约、`contrib/grpc/client` 的显式 opt-in 重试/熔断 unary interceptor 与 `RetrySafe` 标记 |
| [`observability/`](./observability/) | OpenTelemetry traces / metrics / logs | OTLP/HTTP collector | 显式 providers 与 propagator、HTTP server spans、slog trace/span 关联、Orbit lifecycle 观测、独立的 gRPC / SQL / messaging 适配器 |
| [`testing/`](./testing/) | 测试范式专题 | 无 | `orbittest.Run` / `Logger` / `Events` 各自适用边界、`clock.Fake` 无 sleep 测试定时器、`httptest` 测探针、预期失败不用 `orbittest.Run`、`t.Parallel()` 无全局负担 |

## 运行方式

在**对应示例目录**下执行（Go 会自动向上找到仓库根的 `go.work` 使用本地源码）：

```bash
cd _examples/web
go run .
go test -race ./...      # 每个示例都带测试；messaging-kafka 的真实 broker 测试默认 skip，见其 README
```

也可以从仓库根目录直接运行单个示例，例如：

```bash
go run ./_examples/ha
```

## 纪律约定

- 所有示例显式传 `orbit.WithLogger(logger)`、显式声明 `orbit.WithSignals(...)`（测试或内嵌场景显式 `WithSignals()` 关闭信号），不依赖全局 `slog.Default()` 写日志、不碰 `slog.SetDefault`、不依赖隐式环境变量或当前目录搜索。唯一例外是走装配层的 [`start/`](./start/) 与 [`clean-arch/`](./clean-arch/)：它们的日志器由 `orbit.logging` 段建好，由 `Bootstrap.Run` 传给内核，等价于显式传 `orbit.WithLogger`；关停预算同理来自 `orbit` 段的四个字段。
- `replace` 只出现在根 `go.work`（带版本号的 `replace <module> v0.1.0 => <dir>`），**绝不写进任何 `go.mod`**。
- 不要把 `go build` 产出的 `.exe` 留在示例目录（根 `.gitignore` 已忽略 `*.exe`）。
