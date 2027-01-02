# 在 Go 服务中使用 orbit

本文面向将 `orbit` 集成到应用中的开发者，介绍生命周期模型、最小 worker、HTTP 与健康检查接线、资源清理、关停预算、事件和测试。要看一份端到端的可运行实现，请从 [`web` 示例](../_examples/web/README.md)开始；精确契约以[核心设计](DESIGN.md)为准。

## 1. 只安装应用实际使用的模块

根模块提供生命周期监督器，不依赖第三方库：

```bash
go get github.com/deeplooplabs/orbit@latest
```

若 HTTP 服务要使用内置 server 适配器和 web 工具，再分别添加对应模块：

```bash
go get github.com/deeplooplabs/orbit/contrib/builtin@latest
go get github.com/deeplooplabs/orbit/contrib/web@latest
```

其他集成都属于可选模块。每个嵌套模块分别发布版本，锁定版本时要使用该模块自己的版本。模块总览见[README 模块表](../README_ZH.md#模块)，API 参考见 [pkg.go.dev](https://pkg.go.dev/github.com/deeplooplabs/orbit)。

```bash
go get github.com/deeplooplabs/orbit/contrib/start@latest        # 装配层：Bootstrap 与 provider 容器
go get github.com/deeplooplabs/orbit/contrib/web/start@latest  # 按 server.http 段装配 HTTP 服务、探针与中间件
go get github.com/deeplooplabs/orbit/contrib/sql/start@latest  # 按 data.database 段装配具名连接池
go get github.com/deeplooplabs/orbit/contrib/messaging/kafka/start@latest  # 按 messaging.kafka 段装配 Kafka 的发布器与订阅器
```

## 2. 为组件选择合适的生命周期角色

| 组件 | 使用方式 | 示例 |
|---|---|---|
| 活跃、长期运行的工作 | `orbit.Unit` | HTTP server、消息订阅、调度器 |
| 可以在 `defer` 中清理的一次性任务或循环 | `orbit.UnitFunc` | 数据迁移、轮询任务、后台 worker |
| 必须等所有 Unit 停止后才能关闭的被动资源 | 实现 `orbit.Closer`，并用 `orbit.WithClosers` 注册 | Publisher、共享 transport、数据库连接池 |
| 生命周期不依赖运行中 Unit 的资源 | 普通 Go `defer` | 临时文件或仅用于装配阶段的句柄 |

`Unit` 提供 `Up(ctx) error` 和 `Down(ctx) error`。`Up` 阻塞运行组件；关停时框架对每个 Unit 条目调用一次 `Down`。`Down` 可能与 `Up` 并发执行，因此组件必须能安全处理这种交错，并且每个资源只在一个位置清理。不要把同一个 Unit 实例重复传入。

当清理逻辑属于 `Up` 且可以在取消时立即执行，使用 `orbit.UnitFunc`。当停止时需要拒绝新工作并在 `Down` context 预算内等待在途工作时，使用 `orbit.NewUnit` 或实现显式的 `Up`/`Down` 方法。用 `orbit.Named` 包装直接传给 `Run` 的顶层 Unit，可让生命周期日志和事件更容易辨认。

## 3. 运行一个最小 worker

下面的程序会一直运行，直到收到默认终止信号。除非显式关闭信号监听，`Run` 默认处理 `SIGINT` 与 `SIGTERM`。

```go
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/deeplooplabs/orbit"
)

func main() {
	worker := orbit.Named("heartbeat", orbit.UnitFunc(func(ctx context.Context) error {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
				slog.InfoContext(ctx, "heartbeat")
			}
		}
	}))

	if err := orbit.Run(context.Background(), []orbit.Unit{worker}); err != nil {
		slog.Error("service stopped with an error", "err", err)
		os.Exit(1)
	}
}
```

单个 Unit 返回 `nil` 表示它自然完成，不会停止其他 Unit；只有全部 Unit 都返回 `nil` 时，应用才会自然完成。`Up` 返回非 nil 错误或发生 panic 会触发异常关停。必须先完成的一次性工作应在应用装配阶段显式执行；只有确实存在运行时启动依赖时，才使用 [`contrib/builtin/ordered`](../contrib/builtin/ordered/)。

## 4. 组装 HTTP 服务

在调用 `orbit.Run` 之前绑定 listener。这样端口冲突会在启动装配阶段同步报错，同时可以立即获知实际地址（包括使用 `:0` 时）。使用 `contrib/builtin/http` 适配器可将已绑定的标准库 HTTP server 作为 `Unit` 运行。

下面是装配片段；`logger`、`db` 和 `deregister` 由应用的组合根创建并传入。`db` 是已打开的 `*sql.DB`，`deregister` 用于从服务发现中注销当前实例。

```go
func run(
	ctx context.Context,
	addr string,
	logger *slog.Logger,
	db *sql.DB,
	deregister func(context.Context) error,
) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	defer func() { _ = ln.Close() }() // Run 接管前提前返回时的兜底

	health := orbit.NewHealth()
	if err := health.Register("database", db.PingContext); err != nil {
		return err
	}

	mux := http.NewServeMux()
	web.MountHealth(mux, health)
	mux.HandleFunc("GET /hello", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("hello from orbit"))
	})

	handler := web.Chain(mux,
		web.RequestID(),
		web.AccessLog(logger),
		web.Recover(logger),
		web.MaxBody(1<<20),
		web.Timeout(10*time.Second),
	)
	server, err := web.NewServer(handler)
	if err != nil {
		return err
	}

	return orbit.Run(ctx,
		[]orbit.Unit{
			orbit.Named("http", orbithttp.New(server, ln)),
		},
		orbit.WithLogger(logger),
		orbit.WithHealth(health),
		orbit.WithDrain(deregister),
		orbit.WithDrainTimeout(5*time.Second),
		orbit.WithClosers(orbit.CloseFunc(func(context.Context) error {
			return db.Close()
		})),
	)
}
```

`web.Chain` 中第一个 middleware 是最外层。不要给流式响应、SSE 或 WebSocket handler 套 `web.Timeout`；该工具会缓冲响应。listener 上的 `defer` 仅用于提前返回兜底；正常运行时由 HTTP Unit 负责关闭 server。

这个片段是一个小服务的装配点。服务变大之后，把业务规则与用例放进不 import `orbit` 和任何驱动的包里，用适配器实现它们声明的端口，由一个组合根统一接线。[`clean-arch` 示例](../_examples/clean-arch/README.md)完整演示了这种分层：依赖图由 `contrib/start` 的 provider 容器接线，日志器、探针、unit 与关停由装配层按配置建好，适配器只声明普通构造函数，装配点只负责登记 provider 与启动。

### 健康检查与探针

用 `Health.Register` 显式注册检查，再通过 `orbit.WithHealth` 把同一个注册表交给 `Run`。`Run` 会将状态从 `Starting` 推进为 `Running`，并在关停期间推进到 `Draining`。`web.MountHealth` 会挂载：

- `GET /healthz/live`：只表示进程存活，不执行依赖检查。
- `GET /healthz/ready`：只有运行中且全部检查通过时才返回成功；启动中、摘流中、检查失败或超时均返回 `503`。

存活探针应与下游依赖状态解耦，避免依赖故障触发重启风暴。如果不使用 `net/http`，可以在相应传输层探针中调用 `Health.State`、`Health.Check` 或 `Health.Report`。

### 让容器代劳装配

上面的片段始终是标准的装配点。当"按配置建日志器和健康注册表、挑内核选项、排 closer 顺序"这套骨架在每个服务里重复出现时，可以交给 `contrib/start` 里可选的装配层。它是显式启用的：应用不要求，就不会构造或启用任何东西。它的核心是一个**运行时 provider 容器**：应用把普通构造函数登记进 `start.Provide`，`New` 先校验整张依赖图，再按依赖顺序逐个调用，把每个参数按类型注入进去。

```go
boot, abort, err := start.New(ctx, cfg, start.Provide( // cfg 是应用的整份配置
    ops.New,                                                 // 业务组件：自己的 provider
    sqlstart.New,                                            // starter：也是普通 provider
    start.Value([]sqlstart.Option{sqlstart.WithLogging()}), // 定制也是 provider
    kv.New,                                                  // 依赖 *sqlstart.Databases
    api.NewHandler,                                          // 产出 http.Handler：服务的根
    webstart.New,                                            // 依赖 http.Handler
))
if err != nil {
    return err // 端口被占或数据库连不上在这一行报错，已建好的资源已回滚
}
defer abort() // 没走到 Run 时，把已建好的东西逆序回滚

boot.Logger().Info("service starting", "http_addr", start.Resolve[*webstart.Server](boot).Addr())
return boot.Run(opts...)
```

- `start.New` 收应用的整份配置与 `start.Provide` 登记的 provider。依赖图在构造任何东西**之前**校验完：重复产出、缺依赖、接口歧义、配置段缺失、环，全部先报出来，错误里带 provider 名与参数位置。然后按依赖顺序调用；彼此没有依赖的按登记顺序。
- 每个参数按类型解析，顺序是：其他 provider 的产出 → 内置对象（`context.Context`、`*start.Bootstrap`、`*slog.Logger`、`*slog.LevelVar`、`*orbit.Health`、`*orbit.Emitter`、`start.Config`）→ 图里恰好唯一实现者的接口 → 按类型找到的配置段。可变参数 `...T` 在图里有产出 `[]T` 的 provider 时注入，否则传空——starter 的选项就是这么带的（`start.Value` 把值包成 provider）。
- 校验、监听、启动期 Ping 都在 `start.New` 里执行，所以端口被占或数据库连不上会在这一行报错——它之前建好的资源也在这里按逆序回滚，错误带 provider 名前缀（`start: sql/start.New: sqlstart: database "main": ping: …`）。
- 业务组件也是 provider，就是普通构造函数：依赖什么声明成参数，容器接线。返回 `(P, func(), error)` 的构造函数把收尾交给容器——与 starter 的资源进同一张表，在内核的关资源阶段按登记逆序执行，排在日志刷出之前。
- 产物按类型取：`start.Resolve[T](boot)`（取不到直接 panic——那是装配代码的笔误），`start.Lookup[T]` 取不到返回 false。登记只在 `New` 之内；`New` 返回之后，登记方法返回 `ErrSealed`。
- `kafkastart` 的订阅挂在依赖 `*Kafka` 的动作函数上（登记进 `Provide`，容器排在 starter 之后调用它），或在 `start.New` 与 `Run` 之间自己调 `Subscribe` / `SubscribeTyped`。每个带 `consumer` 块的端点在 `Run` 之前都要有 handler：缺了的话消费 unit 启动即失败，错误里写出缺的是谁。

对只有一个 Unit 的 worker 或装配方式比较特殊的服务，直接用 `orbit.Run` 更小。契约、收尾顺序与容器规则见[核心设计](DESIGN.md) §16；[`_examples/start`](../_examples/start/README.md) 在容器上跑同一个服务，可以与 [web 示例](../_examples/web/README.md)里不经装配层的手工接线对照着看。
## 5. 用标准客户端调用下游服务

客户端包保持标准库形状：`contrib/web/client` 返回普通的 `*http.Client`，`contrib/grpc/client` 提供给 `grpc.NewClient` 使用的 unary interceptor。两者都不接管连接生命周期——HTTP 的空闲连接或 `*grpc.ClientConn` 由调用方关闭（Unit 独占的客户端可在 `Up` 内 `defer`；长生命周期句柄可经 `orbit.WithClosers` 注册）。

韧性是显式 opt-in，且需要两个开关：配置策略 + 逐调用 `RetrySafe` 标记（由调用方声明这次操作可以安全重放）。

```go
import webclient "github.com/deeplooplabs/orbit/contrib/web/client"

// base client 不被修改；只有返回的克隆装上了包装后的 transport。
httpClient, err := webclient.New(baseClient,
	webclient.WithRetry(webclient.RetryPolicy{MaxAttempts: 3}),
	webclient.WithCircuitBreaker(webclient.CircuitBreakerPolicy{
		FailureThreshold: 5,
		OpenDuration:     30 * time.Second,
	}),
)

// 重试只作用于被标记为 retry-safe 的请求：只读调用，或服务端有幂等键/去重保障的写操作。
req = req.WithContext(webclient.RetrySafe(req.Context()))
```

默认不重试、不熔断。HTTP 重试覆盖网络错误与 502/503/504（可用 `RetryableStatusCodes` 覆盖），请求体只有在 `GetBody` 能重建时才会重放，遵循 `Retry-After`，且整个重试循环不越过请求 context 的 deadline。gRPC 重试只覆盖 unary 调用的 `codes.Unavailable`——流式永不重试，且不要与 gRPC service-config 的重试策略叠加在同一批调用上。非法策略在构造期报错，而不是静默钳制。详见 `contrib/web/client/README.md` 与 `contrib/grpc/client/README.md`；可运行接线见 [grpc 示例](../_examples/grpc/README.md)。

## 6. 协调优雅关停与资源清理

关停分为摘流、停止和关闭三个阶段：

1. 收到信号或父 context 取消后，健康状态进入 `Draining`。已配置的摘流动作会执行（例如注销服务发现）；`WithDrainTimeout` 可额外留出负载均衡器或发现缓存传播变更的时间。摘流动作与传播窗口并行，不会前后相加。
2. 框架取消 work context，并在共享的 `ShutdownTimeout` 预算（默认 `10s`）内并发调用每个 `Down`。
3. Unit 停止或等待预算耗尽后，框架在共享的 `CloseTimeout` 预算（默认 `5s`）内按注册逆序串行关闭 `Closer`。

自然完成时也会执行 `WithDrain`；由错误或 panic 触发的关停会跳过摘流。摘流函数失败或超时只记日志，不改变 `Run` 返回值。负载均衡传播窗口只在优雅关停时等待，默认值为零；摘流函数预算默认 `3s`，可用 `WithDrainFuncTimeout` 修改。

按依赖顺序注册 closer，因为关闭顺序是 LIFO。例如 `orbit.WithClosers(database, publishers)` 会先关闭 publishers，最后关闭 database。若资源不需要在 Unit 关停期间保持可用，或可以安全地在 `Run` 返回后关闭，则普通 `defer` 更简单。

`Up` context 会继承父 context 的 Value，但与父取消和 deadline 隔离；框架在停止阶段取消它。worker 可通过 `context.Cause(ctx)` 获取停止原因。`Down` context 不会被取消，但有阶段 deadline。时间预算限制框架等待多久，无法杀死忽略 context 的 goroutine。

收到干净信号或普通父 context 取消时，`Run` 返回 `nil`。Unit 失败以及 `Down` 或 `Close` 的错误会聚合返回。如果应用自行管理 OS 信号，可传入不带参数的 `orbit.WithSignals()` 关闭框架的信号监听。

## 7. 按需接入可观测性

生命周期事件默认通过配置的 logger 输出。若要订阅生命周期事件或发布带类型的应用事件，先创建 `orbit.Emitter` 并完成订阅，再通过 `orbit.WithEmitter` 交给 `Run`。一个 emitter 属于一次 `Run`，只能被接管一次。

若使用 OpenTelemetry，安装 `contrib/telemetry` 以及应用实际需要的 adapter。显式配置 providers 并将其传给埋点组件；`Run` 返回后再关闭 providers，确保生命周期事件 handlers 已完成后再关闭 provider。详见 [telemetry 指南](../contrib/telemetry/README.md)和[可观测性示例](../_examples/observability/README.md)。

## 8. 测试服务，避免真实信号和时间等待

用 `orbittest.Run` 在测试中运行服务；测试清理阶段会取消父 context 并等待服务退出。在测试中通过 `orbit.WithSignals()` 禁用 OS 信号监听。

```go
package app_test

import (
	"context"
	"testing"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/orbittest"
)

func TestService(t *testing.T) {
	units := []orbit.Unit{
		orbit.UnitFunc(func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		}),
	}
	orbittest.Run(t, func(ctx context.Context) error {
		return orbit.Run(ctx, units, orbit.WithSignals())
	})
}
```

使用 `orbittest.Logger(t)` 将日志写入测试输出；使用 `orbittest.RecordLifecycle(em)` 或 `orbittest.Record` 断言事件顺序和载荷。对于依赖时间的逻辑，注入 `contrib/builtin/clock` 提供的时钟并使用 `clock.NewFake(t)`，避免通过 `time.Sleep` 等待。具体示例见[`testing` 示例](../_examples/testing/README.md)。

## 后续阅读

- 浏览[全部可运行示例](../_examples/README.md)。
- 阅读[核心设计](DESIGN.md)，了解精确的生命周期与取消契约。
- 阅读[配置指南](CONFIG.md)，了解 `contrib/config`。
- 阅读[消息模型](MESSAGING.md)，了解 Publisher、Subscription、重试与 Kafka 模式。
- 查看[clean-arch 示例](../_examples/clean-arch/README.md)，了解按 DDD/Clean 分层、跑在装配层上的 HTTP + PostgreSQL + Kafka 完整服务，依赖图由容器接线。
- 查看[start 示例](../_examples/start/README.md)，了解同一个服务分别用手工装配与容器装配的写法。
- 修改本仓库前阅读[贡献与开发指南](../CONTRIBUTING_ZH.md)。
