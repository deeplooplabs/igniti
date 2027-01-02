# lynx 功能集 → orbit 表达能力复核

> 结论：**核心不需要新增任何概念。** lynx v1.22.0 的全部能力都能由「核心（`Unit` / `Closer` / `Health` / `Event` / `Run` + 10 个选项）+ `contrib/` 子包」表达。D1–D5 已全部决议（见 §6）。
> 盘点方式：读 `go.work`（11 模块）、全仓导出符号清单，以及 `ordered.go` / `clock.go` / `debug/debug.go` / `lynxtest/lynxtest.go` 原文。

## 0. 盘点口径

lynx 共 11 个 go.work 模块：根、`_examples`、`contrib/{cluster, cluster-redis, consul, messaging, messaging-kafka, registry, registry-redis, schedule, telemetry, zap}`；约 30 个包、2.2 万行非测试代码。

## 1. 根包 `lynx`（框架本体）

| lynx 能力（符号） | orbit 表达 | 位置 | 说明 |
|---|---|---|---|
| `Service` / `Lifecycle`（Init/Start/Stop） | `Unit`（Up/Down） | 核心 | 依赖全走构造函数，无 Init 阶段 |
| `AppContext`、`lynx.Get()` / `Set()` | 构造函数参数 / 闭包捕获 | 核心（无对应物） | 服务定位器整体删除 |
| `App` 15 方法、`Register` / `RegisterFactory` | `orbit.Run(ctx, units, opts...)` | 核心 | 无对象状态、无"Run 后注册 panic" |
| `ServiceFactory` / `FactoryOptions`（多实例） | 普通 `for` 循环生成 N 个 unit | 应用代码 | |
| 5 个钩子 `OnPreStart` / `OnPostStart` / `OnPreStop` / `OnPostStop` / `OnDrain` | `orbit.Run` 前同步代码 / unit 内 `defer` / `WithDrain` / `Closer` | 核心 | 钩子从 5 个降到 1 个显式扩展点（drain）+ 2 类收尾 |
| `HookFunc` / `CleanupFunc` + `CleanupTimeout` | `run()` 栈帧 `defer` + `WithClosers` | 核心 | Wire 的 cleanup 不桥接框架 hook：不用装配层时 `defer cleanup()`，要让它进关资源阶段用 `contrib/builtin/wire` 的 `NewCleanup`，用装配层时用 `Bootstrap.Cleanup` 登记 |
| `Drainer` 自动挂 `OnDrain` | `WithDrain(fn)` 显式注册 | 核心 | 无 `ErrDrainHooksRequireDrainTimeout` |
| `Ready` + `resolveProbe` 三级探测 | 提前 `net.Listen` / 显式 barrier / `Health.State()` | 核心 + 应用 | 端口就绪在 Run 前同步解决 |
| `Checker` / `HealthChecker` / `readinessChecker` | `Health.Register` + `Health.Check(ctx)` | 核心 | 显式注册，无类型断言收集 |
| `drainChecker`（复用 Checker 表达摘流） | `Health` 的 `StateDraining` | 核心 | 摘流不再是某个 check 的错误 |
| `OrderedServices`（顺序启动 + 等就绪 + 逆序停） | 构造期同步化 + **`contrib/builtin/ordered`** | 应用 / contrib | 已定做，见 §3.1 |
| `Command` / `CommandFunc` / `CommandOptions` | `main` 里普通函数返回 error | 应用 | 一次性命令不进框架 |
| `NewLoop` / `WaitForShutdown` | 不需要（ctx 取消即停） | — | |
| `EventHandlerService` / `EventHandler[T]` | 闭包 + `Subscription`；要托管就包成 `UnitFunc` | contrib/messaging | 见 §3.3 |
| `Clock`（`Now` / `After`）+ `internal/clock.Fake` | **`contrib/builtin/clock`**（接口 + **公开** Fake） | contrib（`contrib/builtin` 内） | 已定做；lynx 把 Fake 放 `internal` 是缺陷 |
| `ShutdownErrors` | `errors.Join` | 核心 | |
| `Config` / `ConfigSource` / `UnmarshalOptions` / 400 行反射 `unmarshalByStruct` | `config.Load[T](defaults, opts...)` 强类型一次性加载 | contrib/config | |
| `BindFlagsFunc` / `BindConfigFunc` / 默认解析 `os.Args` | `main` 自己解析 flag 后显式覆盖 | 应用 | 内核不碰 `os.Args` |
| `WithConfigWatch` + `ConfigUpdatedEvent` | **`config.Store[T]` 快照 + `OnChange` 显式订阅** | contrib/config | 能力保留，机制换掉，见 [CONFIG.md](./CONFIG.md) |
| `Options`：DrainTimeout / ShutdownTimeout / StopTimeout / CleanupTimeout / BusReadyTimeout … | 三段预算 `DrainTimeout` / `ShutdownTimeout` / `CloseTimeout` | 核心 | 预算不随 unit 数增长 |
| `WithLoggerProvider` / `WithBusProvider` / `WithIsolated` | 不需要（无抢跑装配、无全局副作用） | — | |
| 15 个 `lynx.*` 生命周期 topic | **Emitter 自带强类型生命周期 Topic + 结构化 `slog`** | 核心 | 能力保留，机制换掉，见 DESIGN.md §13 |
| `Metadata`（name / id / version） | 应用自己的常量 / 结构体 | 应用 | |
| `buildinfo`（ldflags 版本注入） | `contrib/builtin/debug` 或 `runtime/debug.ReadBuildInfo()` | contrib | |

## 2. `eventbus`（lynx 最强资产）

不沿用单块 `Bus`/`Transport` 与回调模型，改为分层门面 + 单物理 topic 泵 SPI（自建在 `contrib/messaging`，不依赖私有 `messaging-go`）。

| lynx | orbit | 说明 |
|---|---|---|
| `Topic[T]` / `Event[T]` / `RawEvent` / `Marshaler` | `Topic` 值对象（逻辑/物理配对）+ `Message`（Key/Payload/Headers）+ `Marshaler`（默认 JSON）+ `TypedMessage[T]` 泛型适配 | 强类型经 `SubscribeTyped`/`HandleTyped` 或 `MarshalAndPublish` 提供，不造 `Topic[T]` 包装层 |
| `Bus` / `Transport` / `Delivery` | `Publishers`/`Publisher` 与 `Subscriptions` 分层；驱动侧 `Sender` / `Receiver` 泵 SPI | `Subscriptions` 本身就是 `Unit` |
| `Invoke` / `InvokeOptions`（重试、超时、panic 终态、AutoAck / ContinueOnError） | 核心 Ack 协议（`AckAuto`/`AckManual`）+ `Retry` 中间件（Ack 协议内层）+ `ErrorHandler` / DLQ | panic 内建捕获无需手动 Recover；失败默认不 Ack 停订阅保至少一次；无 `AutoAck`/`ContinueOnError` 组合矩阵 |
| 扇出 / 消费组 / `MaxInFlight` | `Group` 归驱动 `ConsumerConfig`（不同组全量、同组跨实例竞争）；核心 `WithConcurrency` + `WithOrdering`（`OrderAuto`/`OrderByKey`/`OrderByPartition`） | 无跨调用合并 fanout、无 `Members` 模拟并发、无全局流参数冲突 |
| `InitContext`、Bus 构造期提前 Start、`pending` + `rollbackStart` | `Subscribe` 纯本地静态注册（`Up` 前完成，只返回 `error`）；`Subscriptions` 直接作为 Unit 交给 `orbit.Run` | 无 `BusReadyTimeout` 干等、无 `SubscriptionUnit` 包装器 |
| `Topic.Publish(ctx, v)` 三级找 Bus（`WithBus` → ctx → `Default()`） | 业务显式注入 `*messaging.Publisher`（`p.Publish` / `p.MarshalAndPublish`） | 无全局槽、无 ctx 藏资源 |
| `Resolver` / `ResolvedSubscription` / `TopicConfig`（配置路由） | `map[messaging.TopicMapping]Sender` / `map[messaging.TopicMapping]Receiver` 静态注册表（构造后不可变） | 无动态 resolver 半成品 |
| `redelivery.go` / `RedeliveryLimiter`（全局 msgID 连坐计数重投） | `Retry` 中间件（单次调用有限重试）+ `ErrorHandler`（返回 nil 确认推进，返回 err 停订阅靠位点重投） | 删除全局 msgID 连坐表，不卡分区连续前缀 |
| `tracing.go` / `propagation.go` | 显式中间件（`PublishMiddleware` / `SubscribeMiddleware`；`Headers` 可直接当 OTel `TextMapCarrier`） | messaging 不 import OTel |
| `events.go`（`AppEvent` / `ServiceEvent` / `ServerEvent` / `DrainEvent` / `ConfigUpdatedEvent`）+ 15 个 `lynx.*` topic | 框架事件 → 每个 Emitter 所属的强类型生命周期 Topic；配置变更 → `Store.OnChange` | 不再往业务消息通道灌框架事件 |
| `memory.go` | `contrib/messaging/memory` 子包：与 Kafka 消费组/连续前缀确认同构的内存驱动 | 支持 Ack、重投、组位点持久与容量背压，驱动间语义一致 |

## 3. 需要"组合"而非新概念的三处

### 3.1 `OrderedServices`

lynx 语义（`ordered.go` 原文）：把多个 `Service` 包成一个；`Init`/`Start` **按传入顺序**执行，逐个等 `resolveProbe(s)` 就绪（默认 10s 预算），`Stop` **逆序**且逐子服务有界；可嵌套；聚合 `Checker` 与 `Ready`。

orbit 的答案分两层：

- **绝大多数场景不再需要它**：端口就绪 → 提前 `net.Listen`（`ln.Addr()` 同步可知）；依赖就绪 → 构造期同步等待（`db.PingContext`、broker 握手）；启动顺序 → `run()` 里的代码顺序。
- **确实需要"运行期等 A 进入某状态再启动 B"**：**已定做 `contrib/builtin/ordered`** —— `ordered.New(name, units...) *ordered.Group`（返回的 `Group` 本身是 `Unit`），内部用**文档化的可选接口** `interface{ Ready() <-chan struct{} }` 表达就绪信号（不实现则视为"已调用 `Up`"，只保证逆序 `Down`）。这是 contrib 内部的显式约定，不是核心的隐式类型断言。

注意：这是**语义变化而非等价替换** —— 顺序从"框架扫描 + 三级探测"变成"组合子 + 显式就绪接口"，迁移时需逐个 case 检查。串行逆序 `Down` 共享框架的 `sctx` 预算，前一个吃光预算会影响后一个（文档必须写明）。

### 3.2 多任期（`cluster.Singleton`）

包装函数：每任期以新 `termCtx` **新调用一次** `Up`，丢租约时 `Down(termCtx)` 并 join 后再竞选。lynx 的 `doneOnce` / `runDone` 跨任期残留、`taskCtx` 取自 `AppContext` 导致在途任务收不到取消，在新模型里结构上不可能出现。→ `contrib/cluster`，无需核心概念。

### 3.3 事件订阅的生命周期

lynx：`EventHandler[T]` 四方法 + `Init(AppContext)` 回填 + `NewEventHandlerService` 空转 `Start`。
orbit：`err := sm.Subscribe("order.created", handler)` 在 `Up` 前静态注册到 `Subscriptions`；`sm` 本身就是 `Unit`（`Up`/`Down`），直接放进 `orbit.Run` 的 `units`，排空与句柄关闭由框架统一驱动。→ 无需核心概念。

## 4. server / client / contrib 对照

| lynx | orbit | 位置 |
|---|---|---|
| `server/http`：`Server`（Init/Start/Stop、`Addr`/`AdvertiseAddr`/`Ready`、`ListenerFunc`、Stop-before-Start 竞态守卫） | `contrib/builtin/http`（`package http`，`New(srv, ln) *Unit`；提前 Listen，15 行） | `contrib/builtin`（核心扩展 module） |
| `server/http`：middleware / recovery / requestid / requestlog / ratelimit（+ keyed）/ errors（`StatusError` / `ErrorHandler` / `HandleFunc`） | 标准 `func(http.Handler) http.Handler` 组合；`contrib/web` 提供开箱集合（`RequestID` / `AccessLog` / `Recover` / `MaxBody` / `Timeout` + `JSON`/`Decode`/`Problem`/`Handle` + `NewServer` + `MountHealth`）；限流（+ keyed）不内建，按需用成熟中间件/库 | `contrib/web`（独立 module） |
| `server/grpc`：`Server` + interceptor（requestid） | **`contrib/grpc`（已实现）**（`package grpc`，`New(srv, ln)`：`Serve` / `GracefulStop`，预算到期强制 `Stop`） | contrib（独立 module） |
| `client/http`（retry、circuitbreaker）、`client/grpc` | **已实现**：`contrib/web/client`（克隆标准 `*http.Client`，opt-in 重试/熔断 RoundTripper）与 `contrib/grpc/client`（opt-in unary interceptor，返回官方 `grpc.DialOption` 形状的 `NewUnaryInterceptor`）；重试需 `RetrySafe` 双开关，详见各包 README | contrib（`web` / `grpc` module 内子包） |
| `contrib/registry`：`Registry` / `Discovery` / `Watcher` / `Advertiser` / `Registrar` / `Resolver` / `Picker` / `KeyedPicker` / DNS / `grpc_resolver` / `http_transport` / `PullPolicy` | `contrib/registry` 整体保留；**Registrar 的注销 = `WithDrain` 动作**；endpoint 因提前 Listen 立即可知（`waitForEndpoints` 50ms 轮询消失） | contrib |
| `contrib/registry/redis`、`contrib/consul` | 同上，后端实现 | contrib |
| `contrib/cluster`（`Coordinator` / `Lease` / `Leadership` / `TTLAware` / campaign / singleton / once）+ `cluster-redis` | `contrib/cluster`；`Singleton` 组合 Unit；时间源用 `contrib/builtin/clock` | contrib |
| `contrib/schedule`（`Scheduler` / `Task` / `HandlerFunc` / exclusive / fire） | `contrib/schedule`：`Scheduler` 是一个 Unit（`Up` 起 cron、`Down` 停 cron 等在途）；`Exclusive` 仍是 `task(ctx)` 内 TryOnce | contrib |
| `contrib/messaging`（`Bus` / `MemoryTransport` / redelivery / fromconfig）+ `messaging-kafka`（Transport / Consumer / Producer / SASL / TLS / metrics / marshaler，底层依赖私有 `messaging-go`） | **契约自建、不依赖私有 `messaging-go`**：**`contrib/messaging`**（`Publisher`/`Subscriptions` 分层 + 泵 `Sender`/`Receiver` SPI + 核心顺序并发与 Ack/DLQ；子包 `contrib/messaging/memory` 为同构内存驱动），Kafka 驱动为 **`contrib/messaging/kafka`**（`package kafka`，显式 `Broker` + 单物理 topic 句柄，基于公开 `segmentio/kafka-go`） | contrib（独立 module） |
| `contrib/telemetry`（OTLP trace / metric + fromconfig） | **`contrib/telemetry`（已实现）**：显式 provider/middleware，不设全局；HTTP/gRPC/SQL/messaging 的 OTel 适配在各自 `otel` 子模块 | contrib |
| `contrib/zap`（`SyncableLogger`） | **`contrib/log/zap`**（独立 module，已实现）：基于 zap 官方 slog handler（`zapslog`），`JSON` / `Console` 是 `orbitlog.NewHandler` 的 build 参数，刷出走 `Flushable` / `orbitlog.Closer` 而不是 `defer Sync`；同一形状另有 `contrib/log/zerolog`（lynx 无对应物） | contrib |
| `boot`（Wire `Bootstrap` + 5 个钩子切片类型 + `CleanupFunc`） | **`contrib/start`**（装配层，独立 module）：`Bootstrap` 把"建日志 / 健康 / 事件作用域 → 启用 starter → 登记业务组件 → `orbit.Run` → 收尾"收进一个装配点，各模块的 starter 是普通 provider：应用把整份配置交给 `start.New`、把构造函数登记进 `start.Provide`，容器校验依赖图、按依赖顺序逐个调用、按类型注入参数（见 DESIGN §16）。与 lynx 的差别：没有钩子切片类型（扩展点仍只有 drain 动作与 closer 两类显式登记）、不自动收集、不接管生命周期（入口仍是 `orbit.Run`，`Bootstrap` 是一次调用的装配点局部值，不是全局对象）。不用装配层时另有 **`contrib/builtin/wire`**：`NewCleanup`（幂等 cleanup → `Closer` 适配器）+ `wire.Build` provider 模板，cleanup 就是 `run()` 里的 `defer` | `contrib/start`（独立 module）、`contrib/builtin`（核心扩展 module） |
| `logging`（ctx 传 `[]slog.Attr` + `Logger(kwargs...)`） | 构造期显式注入 `*slog.Logger`（核心 `WithLogger`）；**`contrib/builtin/log`**（包名 `log`，建议别名 `orbitlog`）：`WithAttrs`/`AttrsFrom`/`NewAttrsHandler` 把请求级 `[]slog.Attr` 存 ctx 并显式注入记录；`Config`+`NewHandler`（`StdlibJSON`/`StdlibText`）+ `ParseLevel` + `Flushable`/`Closer{F}`（结构化满足 `orbit.Closer`）。**不提供 logger-in-ctx**；不做 Multi/Redact/Buffered/Sample，不调 `slog.SetDefault`，不读 env/`os.Args`/配置文件 | contrib |
| `debug`（pprof + `/healthz` + `/loglevel` + `/version`） | `contrib/builtin/debug`：`debug.New(...)` 返回私有 mux handler，由应用挂到自己的 mux 上；`/loglevel` 用标准库 `slog.LevelVar`（比 lynx 靠 `AppContext.SetLogLevel` 更简单） | `contrib/builtin`（核心扩展 module） |
| `lynxtest`（L2 `Run` + L1 `NewContext` + 测试 client） | **`orbittest`**：`Run(t, fn)` + `Logger(t)` + `Events()` 记录器；L1 fake 不需要（无全局、无 `AppContext`、配置是普通 struct） | 根目录 |
| `internal/serverkit`（共享生命周期 / 健康 / 传播状态机） | 不需要（无后门，外围与内核走同一公开契约） | — |
| `internal/clock`、`internal/propagation` | `contrib/builtin/clock`；传播（propagation）接缝未实现 | `contrib/builtin`（核心扩展 module） |

## 5. 确认削减清单

| 削减项 | 替代路径 |
|---|---|
| 全局槽（`lynx.Get` / `eventbus.Default` / `slog.SetDefault`）与 `WithIsolated` | 无全局，天然隔离 |
| `AppContext` 服务定位 | 构造函数 |
| 键级配置查找（`app.Config().GetString("a.b.c")`）与 400 行反射补丁 | 强类型 `T` / `*Store[T]`，签名可见 |
| 整份配置的键级增量合并 | `Store` 整份快照 + 校验后原子替换 |
| `lynxtest` 的 L1 `NewContext` fake | 直接构造依赖（`memory.Broker` 句柄、`clock.NewFake`、普通测试 handler） |
| `client/http` 的 retry / circuitbreaker | 已实现为 `contrib/web/client` / `contrib/grpc/client`（严格 opt-in：默认不重试不熔断；重试还需逐请求 `RetrySafe` 标记） |
| Wire 的 5 钩子切片命名类型与 `CleanupFunc` 桥接 | `defer cleanup()`，或装配层的 `Bootstrap.Cleanup`；`contrib/builtin/wire` 只做适配，不做聚合 |

**保留但换机制**（不是削减）：配置动态更新 → `config.Store[T]` + `OnChange`；框架生命周期事件 → Emitter 所属强类型 Topic + `slog`；Wire 支持 → `contrib/builtin/wire`。

## 6. 决议记录

| 编号 | 议题 | 决议 |
|---|---|---|
| D1 | `config` / `eventbus` 归属 | 都进 `contrib/`（`contrib/config`、`contrib/messaging`） |
| D2 | 是否提供 `contrib/builtin/ordered` | **做**：`ordered.New(name, units...) *ordered.Group` + 可选 `Ready() <-chan struct{}` |
| D3 | `contrib/builtin/clock` | **做**：接口（`Now` / `After`）+ **公开** `Fake`（归核心扩展 module） |
| D4 | 测试辅助 | **做**：`orbittest`（放根目录，核心的测试配套，非外部集成） |
| D5 | 有意削减清单 | 配置动态更新**保留**（换机制：`Store[T]` 快照 + `OnChange`）；生命周期事件**保留**（换机制：同步 sink）；Wire **保留**（`contrib/builtin/wire`，不接管生命周期）；其余按 §5 确认削减 |

## 7. 结论

核心 API（`Unit` / `Closer` / `Health` / `Event` / `Run` + 10 个选项）**不需要为覆盖 lynx 而增加任何概念**。lynx 的每项能力要么被更简单的形态取代（钩子 → `defer`、三级探针 → 提前 Listen、`OrderedServices` → 构造期同步化 + `contrib/builtin/ordered`），要么在 `contrib/` 里以普通用户可用的公开接口实现（`config` / `messaging` / `health` / `web`（含 `web/client`）/ `http` / `grpc`（含 `grpc/client`）/ `ordered` / `clock` / `wire` / `log` / `registry` / `cluster` / `schedule` / `messaging-kafka` / `debug` / `log-zap` / `log-zerolog` / `sql` / `telemetry` 及各 `otel` 适配模块）。

其中纯标准库的轻量适配（`http` / `health` / `ordered` / `debug` / `log` / `wire` / `clock`）合并进核心扩展 module `contrib/builtin`，其余各自独立 `go.mod`（包括眼下同样零第三方、但预期引入更多依赖的 `web` 与 `sql`；module 边界与命名规则见 `DESIGN.md` §7、§12）。

需要新增的部件全部在 contrib 或测试配套层，**核心保持"监督 + 状态 + 事件"三件事，零第三方依赖、不 import `net/http`**。

## 8. 模块落地状态（截至第二批模块补齐）

| 包 | Module 归属 | 第三方依赖 | 状态 |
|---|---|---|---|
| `orbit`（核心）+ `orbittest` | 核心 module | 无 | 已实现（测试含 `-race`） |
| `contrib/builtin/http` | 核心扩展 module `contrib/builtin` | 无 | 已实现 |
| `contrib/builtin/health` | 核心扩展 module `contrib/builtin` | 无（import 核心） | 已实现（已接入核心 `Report`，输出逐项 `checks` map；卡死检查项按超时返回 503；`ReadinessHandler` 返回 `(http.Handler, error)`，负的检查预算构造期报错） |
| `contrib/builtin/ordered` | 核心扩展 module `contrib/builtin` | 无 | 已实现（子 unit 的 panic recover 成带堆栈的错误；`Down` 幂等） |
| `contrib/builtin/debug` | 核心扩展 module `contrib/builtin` | 无 | 已实现（私有 mux pprof + `/loglevel` 走 `slog.LevelVar` + `/version`） |
| `contrib/builtin/log` | 核心扩展 module `contrib/builtin` | 无（不 import 核心） | 已实现（`Config`/`NewHandler` + `StdlibJSON`/`StdlibText` + `ParseLevel` + `Flushable`/`Closer{F}` + `WithAttrs`/`AttrsFrom`/`NewAttrsHandler`；零隐式环境读取；不做 Multi/Redact/Buffered/Sample；`Flushable` 对 `*os.File` 只在普通文件上 fsync，管道 / 终端 / 设备上视为成功） |
| `contrib/builtin/wire` | 核心扩展 module `contrib/builtin` | 无 | 已实现（`NewCleanup` 幂等 Closer 适配 + provider 模板，无装配器） |
| `contrib/builtin/clock` | 核心扩展 module `contrib/builtin` | 无（不 import 核心） | 已实现（时间接缝 `Clock` + 公开 `Fake`；供 schedule / cluster / registry 引用） |
| `contrib/config` | 独立 module | `yaml.v3` | 已实现 |
| `contrib/messaging` | 独立 module（含子包 `memory`） | 无（零根包 require，结构化满足 `Unit`/`Closer`） | **已按 `messaging-go` 分层蓝本重构并完成 orbit 风格收敛**：`Topic`（`NewTopic` 固定双参）、`Publisher`（`Publish`/`MarshalAndPublish`）/`Publishers`、`Subscriptions`（Unit，`Subscribe` 只返回 `error`）+ 纯背压顺序并发 runner、拉式泵 `Sender`/`Receiver` SPI、单方法 `Acknowledger`（仅 `Ack`）/`Retry`/`ErrorHandler`/DLQ、内建 panic 捕获、`SubscribeTyped`/`HandleTyped`；仅 6 个公开哨兵、零自动 header 开关、未注入 logger 读 `slog.Default()`；`memory` 子包与 Kafka 位点语义同构（见 `docs/MESSAGING.md`） |
| `contrib/messaging/kafka` | 独立 module | `segmentio/kafka-go` v0.4.51 + 本地 `messaging` | **已实现**：显式 `Broker`（无全局连接池，`Close(ctx)`/`Ping(ctx)`）、单物理 topic `Sender`/`Receiver`、连续已确认前缀位点簿记 + 串行同步提交与排空后 `Flush`、topic 就绪有界探测（不隐式建 topic）、可恢复拉取退避重试与致命错误 `errCh` 分类、SASL/TLS/CA 构造期校验、`SendError` 映射；已通过 hermetic `-race` 单测与 Docker 真实 Kafka 3.8.1 集成测试（`scripts/kafka-it.sh`） |
| `contrib/grpc` | 独立 module | `google.golang.org/grpc` | 已实现（v1.80.0，`go 1.25` 兼容；测试含优雅等待在途 RPC 与预算耗尽强断）。子包 `grpc/client`：opt-in unary 重试/熔断 interceptor（`NewUnaryInterceptor` + `RetrySafe`，默认仅 `Unavailable` 重试、流式不重试、breaker 按一次逻辑调用计数），见 `contrib/grpc/client/README.md` |
| `contrib/schedule` | 独立 module | `robfig/cron/v3`（零传递依赖）+ 本地 `builtin` | 已实现 |
| `contrib/registry` | 独立 module | 本地 `builtin`（零第三方） | 接口 + Registrar + 内存实现 + **endpoint 模型与客户端解析栈已实现**：`Endpoint{Protocol, Addr}` / `Instance.Endpoints`（`Addr` 保留为主端点，`Validate` 放宽为「`Addr` 与 `Endpoints` 至少其一非空」）/ `Status`（String + JSON Marshal/Unmarshal，lynx 同形）/ `Filter{Protocol, IncludeUnhealthy}` / `MatchFilter` / `EndpointOf`（Endpoints 无匹配**不回退** `Instance.Addr`，返回 `ErrNoInstance`）；哨兵 `ErrBadName` / `ErrNotRegistered` / `ErrNoInstance` / `ErrResolverClosed`；`Resolver`（每服务名一条缓存 + 后台 watch 会话：断线 1s–30s 退避重连、Watch 不可用按 `WithPollInterval` 轮询兜底、stale-while-revalidate 默认 60s 上限超龄丢弃、`Get`/`GetAll`/`Subscribe`/`Close`）与 `Picker`/`KeyedPicker`（`RandomPicker`/`RoundRobinPicker`/`RendezvousPicker` HRW FNV-1a 64，冻结测试向量钉死分布契约）；选项（`WithPicker`/`WithStaleMaxAge`/`WithPollInterval`/`WithResolverLogger`/`WithResolverClock`）非法值构造期报错；`WatcherBase[T]` 泛型推送骨架供外部后端复用（registry-redis 在用）；conformance 形态契约测试 + `-race`；Consul / DNS 后端未实现（Redis 后端见下行） |
| `contrib/registry/redis` | 独立 module | `redis/go-redis/v9` + 本地 `registry`（测试 `miniredis`） | **已实现**：`Client` 同时实现 `Backend`（Register 同 ID 覆盖更新 / Heartbeat Lua 条件续命，键过期返回 `registry.ErrNotRegistered` / Deregister 幂等）与 `Discovery`（List 全量快照 + Watch 复用 `registry.WatcherBase` 的 Pub/Sub 推送式 Watcher，兜底轮询覆盖键静默过期与断线丢消息）；存储模型 `{prefix}instance/{svc}/{id}`（Instance 整体 JSON，TTL 键，过期即下线）+ `{prefix}service/{svc}` 索引 SET（过期成员读路径惰性 SREM，损坏成员告警后移出）+ `{prefix}events/{svc}` 通知频道；默认前缀 `orbit/registry/`、TTL 30s、兜底 15s（`WithKeyPrefix`/`WithTTL`/`WithWatchFallbackInterval`/`WithLogger`）；「caller-built client 不负责关闭」：`Close` 只停 watch 会话与读写闸，不关闭注入的 `redis.UniversalClient`；hermetic miniredis `-race` 单测 + orbit 契约 conformance 套件 + 真实 Redis 集成探测（缺 Redis 静默 skip） |
| `contrib/cluster` | 独立 module | 本地 `builtin`（零第三方） | `Elector`/`Lease` + `Singleton` + 进程内 `MemoryElector` 已实现；Redis/etcd 租约后端未实现 |
| `contrib/web` | 独立 module | 无（import 核心与本地 `builtin`） | 已实现（中间件链 `RequestID`/`AccessLog`/`Recover`/`MaxBody`/`Timeout`、RFC 9457 `Problem` 错误模型与 `Handle` 映射、`JSON`/`Decode` 严格解码、`NewServer` 安全默认值（负超时构造期报错）、`MountHealth`；不含路由器/绑定校验/鉴权/限流）。子包 `web/client`：克隆标准 `*http.Client` 的 opt-in 重试/熔断（`WithRetry`/`WithCircuitBreaker`，重试需 `RetrySafe` 双开关，默认仅重试网络错误与 502/503/504，body 须经 `GetBody` 可重放），见 `contrib/web/client/README.md` |
| `contrib/log/zap` | 独立 module | `go.uber.org/zap` v1.28.0 + `zap/exp` v0.3.0（官方 `zapslog`）+ 本地 `builtin` | **已实现**：`JSON` / `Console` 是 `orbitlog.NewHandler` 的 build 参数（直接调用也走同一套 Config 归一化）；字段键跟 zap 预设、值的编码跟 slog（与 `StdlibJSON` 逐字段一致的对照测试钉死）；级别门读 `Config.LevelVar`（运行时改即时生效）；关掉 zapslog 默认的 Error 堆栈；非并发安全的 Writer 也能用；`Flushable` 由 `NewHandler` 按 Writer 派生；不做采样 / hooks / 多路输出；`-race` 单测 |
| `contrib/log/zerolog` | 独立 module | `rs/zerolog` v1.35.1（官方 `NewSlogHandler`，v1.35 起）+ 本地 `builtin` | **已实现**：`JSON` / `Console` 同上；输出格式跟 zerolog 惯例（`level` / `time` / `message`，duration 毫秒整数，组展平成点号键，`[]byte` 为字符串）；低于 Debug 的级别记为 `trace`、永不映射到 fatal / panic；级别门读 `Config.LevelVar`；组语义由本包持有（绕开上游 v1.35.1 把 `WithGroup` 之前的 `WithAttrs` 塞进组里的问题）；Console 无 ANSI 颜色；`-race` 单测 |
| `contrib/sql` | 独立 module | 无（零依赖，不 import 核心） | **已实现**：`Config`（driver / DSN / 连接池，零值 = 未设置、负数 `Validate` 报错）+ `Open` 返回标准 `*sql.DB` + `OpenConnector` 暴露底层 connector 供手动装配（如叠 otelsql 外层包装）；驱动层中间件（与 messaging 的 `PublishFunc` / `PublishMiddleware` 同构：六种调用形状各一对 `XFunc` / `XMiddleware`，经 `Hook` 的六个字段挂进 `WithHook`，先传入者最外层；改写 / 拒绝 / 重试 / 包装 `driver.Rows` 与 `driver.Tx` 都是普通函数调用；只拦数据面，池管理面与 Connect / Close 透传）；包装层透明性（底层没有 `NamedValueChecker` 时回 `driver.ErrSkip`、`ColumnConverter` 只在底层有时露出、连接器 `Close` 透传、`DriverConn` 拆开 `Raw` 拿到的包装连接、legacy 回退与标准库逐条对照——有无中间件两组结果必须完全一致）；`Logging` slog 中间件（成功 Debug、慢查询经 `WithSlowThreshold` 记 Warn、失败 Error，args 默认不记）；`-race` 单测 |
| `contrib/telemetry` | 独立 module | OpenTelemetry SDK（`otel/sdk` 系列） | **已实现**：显式 providers / propagator / OTLP exporter 的构造与生命周期（`telemetry.New` → `Telemetry.Close` 排空），不装全局、不读环境变量；`Telemetry.ObserveLifecycle(em)` 把核心生命周期事件接入 trace。`telemetry/slog` 包提供 trace/span 关联的 slog handler 并经 OTel Logs 导出。HTTP / gRPC / SQL / messaging 的埋点适配在各自独立 `otel` 子模块（`contrib/web/otel`、`contrib/grpc/otel`、`contrib/sql/otel`、`contrib/messaging/otel`）。可运行参考：`_examples/observability`、`_examples/clean-arch` |
| `contrib/start` | 独立 module | 无（import 核心与本地 `builtin`，零第三方） | **已实现**：装配层——`New` 收应用的整份配置与 `Provide` 登记的 provider（普通构造函数），先整体校验依赖图（重复产出、缺依赖、歧义、环都在构造任何东西之前报错），再按依赖顺序逐个调用、按类型注入参数；`Bootstrap` 汇集 unit / closer / cleanup / drain / 健康检查后交给 `orbit.Run`，收尾按登记逆序、日志刷出恒为最后；`New` 之内失败自行回滚，之后回滚只有 `Abort` 一个入口；不读环境变量、不调 `slog.SetDefault`，内核零改动。见 DESIGN §16 |
| `contrib/web/start`、`contrib/sql/start` | 独立 module | 本地 `web` / `sql` + `start` | **已实现**：HTTP 的 starter（按 `orbit.server.http` 监听、挂探针、装中间件链，登记名为 `http` 的 unit）与数据库的 starter（按 `orbit.data.database` 批量打开连接池、启动期 Ping、逐库登记 `db.<库名>` 健康检查）；都是登记进 `start.Provide` 的普通 provider；`-race` 单测。见 DESIGN §14、§16 |
| `contrib/messaging/kafka/start` | 独立 module | 本地 `kafka` + `messaging` + `start` | **已实现**：Kafka 的 starter（`package kafkastart`）——配置段 `orbit.messaging.kafka`（逻辑 topic 名 → 端点：`brokers` / `topic` / `producer` / `consumer`），同 `brokers` 的端点共用集群连接；`Build` 先校验全部配置、再打开集群并登记关闭、共用 10s 预算 Ping、建发布器与订阅器、登记 `kafka` 消费 unit 与同名健康检查（`WithoutReadinessCheck()` 可不登记，Kafka 故障不摘流）；并发、顺序、确认模式、排空窗口、重试、死信由 `consumer` 块推出；handler 在 `New` 与 `Run` 之间挂，消费 unit 的 `Up` 核对完整性；关停预算盖不住排空预算时告警；hermetic `-race` 单测（内存集群替身）与 Docker 真实 Kafka 3.8.1 集成测试（`scripts/kafka-it.sh`）。见 MESSAGING §8.7、DESIGN §16 |

**尚未实现**（留待后续按需扩展）：
- `registry` 的 Consul / DNS 后端、`cluster` 的 Redis / etcd 租约后端（Redis registry 后端已落地，见 §8 `contrib/registry/redis` 行；客户端 `resolver`/`picker` 已落地，见 §8 `contrib/registry` 行）
