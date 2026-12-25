# lynx 功能集 → ignite 表达能力复核

> 结论：**核心不需要新增任何概念。** lynx v1.22.0 的全部能力都能由「核心（`Unit` / `Closer` / `Health` / `Event` / `Run` + 10 个选项）+ `contrib/` 子包」表达。D1–D5 已全部决议（见 §6）。
> 盘点方式：读 `go.work`（11 模块）、全仓导出符号清单，以及 `ordered.go` / `clock.go` / `debug/debug.go` / `lynxtest/lynxtest.go` 原文。

## 0. 盘点口径

lynx 共 11 个 go.work 模块：根、`_examples`、`contrib/{cluster, cluster-redis, consul, messaging, messaging-kafka, registry, registry-redis, schedule, telemetry, zap}`；约 30 个包、2.2 万行非测试代码。

## 1. 根包 `lynx`（框架本体）

| lynx 能力（符号） | ignite 表达 | 位置 | 说明 |
|---|---|---|---|
| `Service` / `Lifecycle`（Init/Start/Stop） | `Unit`（Run/Shutdown） | 核心 | 依赖全走构造函数，无 Init 阶段 |
| `AppContext`、`lynx.Get()` / `Set()` | 构造函数参数 / 闭包捕获 | 核心（无对应物） | 服务定位器整体删除 |
| `App` 15 方法、`Register` / `RegisterFactory` | `ignite.Run(ctx, units, opts...)` | 核心 | 无对象状态、无"Run 后注册 panic" |
| `ServiceFactory` / `FactoryOptions`（多实例） | 普通 `for` 循环生成 N 个 unit | 应用代码 | |
| 5 个钩子 `OnPreStart` / `OnPostStart` / `OnPreStop` / `OnPostStop` / `OnDrain` | Run 前同步代码 / unit 内 `defer` / `WithDrain` / `Closer` | 核心 | 钩子从 5 个降到 1 个显式扩展点（drain）+ 2 类收尾 |
| `HookFunc` / `CleanupFunc` + `CleanupTimeout` | `run()` 栈帧 `defer` + `WithClosers` | 核心 | Wire cleanup 由 `contrib/wire` 承接，不桥接框架 hook |
| `Drainer` 自动挂 `OnDrain` | `WithDrain(fn)` 显式注册 | 核心 | 无 `ErrDrainHooksRequireDrainTimeout` |
| `Ready` + `resolveProbe` 三级探测 | 提前 `net.Listen` / 显式 barrier / `Health.State()` | 核心 + 应用 | 端口就绪在 Run 前同步解决 |
| `Checker` / `HealthChecker` / `readinessChecker` | `Health.Add` + `Health.Check(ctx)` | 核心 | 显式注册，无类型断言收集 |
| `drainChecker`（复用 Checker 表达排水） | `Health` 的 `StateDraining` | 核心 | 排水不再是某个 check 的错误 |
| `OrderedServices`（顺序启动 + 等就绪 + 逆序停） | 构造期同步化 + **`contrib/ordered`** | 应用 / contrib | 已定做，见 §3.1 |
| `Command` / `CommandFunc` / `CommandOptions` | `main` 里普通函数返回 error | 应用 | 一次性命令不进框架 |
| `NewLoop` / `WaitForShutdown` | 不需要（ctx 取消即停） | — | |
| `EventHandlerService` / `EventHandler[T]` | 闭包 + `Subscription`；要托管就包成 `UnitFunc` | contrib/messaging | 见 §3.3 |
| `Clock`（`Now` / `After`）+ `internal/clock.Fake` | **`contrib/clock`**（接口 + **公开** Fake） | contrib | 已定做；lynx 把 Fake 放 `internal` 是缺陷 |
| `ShutdownErrors` | `errors.Join` | 核心 | |
| `Config` / `ConfigSource` / `UnmarshalOptions` / 400 行反射 `unmarshalByStruct` | `config.Load(&cfg, ...)` 强类型一次性加载 | contrib/config | |
| `BindFlagsFunc` / `BindConfigFunc` / 默认解析 `os.Args` | `main` 自己解析 flag 后显式覆盖 | 应用 | 内核不碰 `os.Args` |
| `WithConfigWatch` + `ConfigUpdatedEvent` | **`config.Store[T]` 快照 + `OnChange` 显式订阅** | contrib/config | 能力保留，机制换掉，见 [CONFIG.md](./CONFIG.md) |
| `Options`：DrainTimeout / ShutdownTimeout / StopTimeout / CleanupTimeout / BusReadyTimeout … | 三段预算 `DrainTimeout` / `ShutdownTimeout` / `CloseTimeout` | 核心 | 预算不随 unit 数增长 |
| `WithLoggerProvider` / `WithBusProvider` / `WithIsolated` | 不需要（无抢跑装配、无全局副作用） | — | |
| 15 个 `lynx.*` 生命周期 topic | **`WithEvents` 同步 sink + 结构化 `slog`** | 核心 | 能力保留，机制换掉，见 DESIGN.md §13 |
| `Metadata`（name / id / version） | 应用自己的常量 / 结构体 | 应用 | |
| `buildinfo`（ldflags 版本注入） | `contrib/debug` 或 `runtime/debug.ReadBuildInfo()` | contrib | |

## 2. `eventbus`（lynx 最强资产）

整体继承骨架，只剥离隐式外壳。

| lynx | ignite | 说明 |
|---|---|---|
| `Topic[T]` / `Event[T]` / `RawEvent` / `Marshaler` | 原样继承 | 类型锚点与 wire 信封分离 |
| `Bus` / `Transport` / `Delivery` | 原样继承（`Bus` 接口去掉 `payload any` 的 `[]byte`/`*RawEvent` 分支魔法） | |
| `Invoke` / `InvokeOptions`（重试、超时、panic 终态、AutoAck / ContinueOnError） | 原样继承（唯一执行点） | lynx 已修的 H1/H2 成果直接保留 |
| 扇出 / 消费组 / `MaxInFlight` | 原样继承 | |
| `InitContext`、Bus 构造期提前 Start、`pending` + `rollbackStart` | 删除：`Subscribe` 同步建立订阅并原子挂 handler，返回 `Subscription` | 无 `BusReadyTimeout` 干等 |
| `Topic.Publish(ctx, v)` 三级找 Bus（`WithBus` → ctx → `Default()`） | `messaging.Publish(ctx, b, topic, v)` 显式传 Bus | Go 不支持方法级泛型参数 → 用包级泛型函数 |
| `Resolver` / `ResolvedSubscription` / `TopicConfig`（配置路由） | 保留，配置结构重审 | |
| `redelivery.go` / `RedeliveryLimiter` | 保留 | |
| `tracing.go` / `propagation.go` | 改为显式 middleware（`contrib/telemetry`） | messaging 不 import OTel |
| `events.go`（`AppEvent` / `ServiceEvent` / `ServerEvent` / `DrainEvent` / `ConfigUpdatedEvent`）+ 15 个 `lynx.*` topic | 框架事件 → `WithEvents` 同步 sink；配置变更 → `Store.OnChange` | 不再往业务总线灌框架事件 |
| `memory.go` | 保留（内存实现） | |

## 3. 需要"组合"而非新概念的三处

### 3.1 `OrderedServices`

lynx 语义（`ordered.go` 原文）：把多个 `Service` 包成一个；`Init`/`Start` **按传入顺序**执行，逐个等 `resolveProbe(s)` 就绪（默认 10s 预算），`Stop` **逆序**且逐子服务有界；可嵌套；聚合 `Checker` 与 `Ready`。

ignite 的答案分两层：

- **绝大多数场景不再需要它**：端口就绪 → 提前 `net.Listen`（`ln.Addr()` 同步可知）；依赖就绪 → 构造期同步等待（`db.PingContext`、broker 握手）；启动顺序 → `run()` 里的代码顺序。
- **确实需要"运行期等 A 进入某状态再启动 B"**：**已定做 `contrib/ordered`** —— `ordered.Group(name, units...) Unit`，内部用**文档化的可选接口** `interface{ Ready() <-chan struct{} }` 表达就绪信号（不实现则视为"已调用 `Run`"，只保证逆序 `Shutdown`）。这是 contrib 内部的显式约定，不是核心的隐式类型断言。

注意：这是**语义变化而非等价替换** —— 顺序从"框架扫描 + 三级探测"变成"组合子 + 显式就绪接口"，迁移时需逐个 case 检查。串行逆序 `Shutdown` 共享框架的 `sctx` 预算，前一个吃光预算会影响后一个（文档必须写明）。

### 3.2 多任期（`cluster.Singleton`）

包装函数：每任期以新 `termCtx` **新调用一次** `Run`，丢租约时 `Shutdown(termCtx)` 并 join 后再竞选。lynx 的 `doneOnce` / `runDone` 跨任期残留、`taskCtx` 取自 `AppContext` 导致在途任务收不到取消，在新模型里结构上不可能出现。→ `contrib/cluster`，无需核心概念。

### 3.3 事件订阅的生命周期

lynx：`EventHandler[T]` 四方法 + `Init(AppContext)` 回填 + `NewEventHandlerService` 空转 `Start`。
ignite：`sub, err := messaging.Subscribe(ctx, b, topic, handler)`（同步建立）；要托管进 `Run` 就包成 `UnitFunc` 并 `defer sub.Close(...)`。→ 无需核心概念。

## 4. server / client / contrib 对照

| lynx | ignite | 位置 |
|---|---|---|
| `server/http`：`Server`（Init/Start/Stop、`Addr`/`AdvertiseAddr`/`Ready`、`ListenerFunc`、Stop-before-Start 竞态守卫） | `contrib/http`（`package http`，`New(srv, ln) *Unit`；提前 Listen，15 行） | contrib（核心扩展 module） |
| `server/http`：middleware / recovery / requestid / requestlog / ratelimit（+ keyed）/ errors（`StatusError` / `ErrorHandler` / `HandleFunc`） | 标准 `func(http.Handler) http.Handler` 组合；`contrib/http` 提供开箱集合 | contrib（核心扩展 module） |
| `server/grpc`：`Server` + interceptor（requestid） | **`contrib/grpc`（已实现）**（`package grpc`，`New(srv, ln)`：`Serve` / `GracefulStop`，预算到期强制 `Stop`） | contrib（独立 module） |
| `client/http`（retry、circuitbreaker）、`client/grpc` | 与生命周期无关的纯库：直接用 gobreaker/backoff，或 `contrib/client`（可选） | contrib / 不做 |
| `contrib/registry`：`Registry` / `Discovery` / `Watcher` / `Advertiser` / `Registrar` / `Resolver` / `Picker` / `KeyedPicker` / DNS / `grpc_resolver` / `http_transport` / `PullPolicy` | `contrib/registry` 整体保留；**Registrar 的注销 = `WithDrain` 动作**；endpoint 因提前 Listen 立即可知（`waitForEndpoints` 50ms 轮询消失） | contrib |
| `contrib/registry-redis`、`contrib/consul` | 同上，后端实现 | contrib |
| `contrib/cluster`（`Coordinator` / `Lease` / `Leadership` / `TTLAware` / campaign / singleton / once）+ `cluster-redis` | `contrib/cluster`；`Singleton` 组合 Unit；时间源用 `contrib/clock` | contrib |
| `contrib/schedule`（`Scheduler` / `Task` / `HandlerFunc` / exclusive / fire） | `contrib/schedule`：`Scheduler` 是一个 Unit（`Run` 起 cron、`Shutdown` 停 cron 等在途）；`Exclusive` 仍是 `task(ctx)` 内 TryOnce | contrib |
| `contrib/messaging`（`Bus` / `MemoryTransport` / redelivery / fromconfig）+ `messaging-kafka`（Transport / Consumer / Producer / SASL / TLS / metrics / marshaler，底层依赖私有 `messaging-go`） | **机制自建、不依赖 `messaging-go`**：统一重投/扇出/DLQ 内核在 **`contrib/messaging`（原 `contrib/eventbus`）**（内置内存驱动，`Driver` 接口），Kafka 驱动为 **`contrib/kafka`**（`package kafka`，基于公开 `segmentio/kafka-go`） | contrib（独立 module） |
| `contrib/telemetry`（OTLP trace / metric + fromconfig） | `contrib/telemetry`：显式 middleware + 显式 provider，不设全局 | contrib |
| `contrib/zap`（`SyncableLogger`） | 直接用 zap 的 slog handler；`Sync` 用 `defer` | contrib / 不做 |
| `boot`（Wire `Bootstrap` + 5 个钩子切片类型 + `CleanupFunc`） | **`contrib/wire`**：聚合结构 + provider 适配器 + `wire.Build` 模板；**不接管生命周期**（cleanup 就是 `run()` 里的 `defer`） | contrib |
| `logging`（ctx 传 `[]slog.Attr` + `Logger(kwargs...)`） | 注入 `*slog.Logger`；可选小工具把 `*slog.Logger` 存进 ctx | 核心约定 + 可选 |
| `debug`（pprof + `/healthz` + `/loglevel` + `/version`） | `contrib/debug`：普通 mux + `contrib/http`；`/loglevel` 用标准库 `slog.LevelVar`（比 lynx 靠 `AppContext.SetLogLevel` 更简单） | contrib |
| `lynxtest`（L2 `Run` + L1 `NewContext` + 测试 client） | **`ignitetest`**：`Run(t, fn)` + `Logger(t)` + `Events()` 记录器；L1 fake 不需要（无全局、无 `AppContext`、配置是普通 struct） | 根目录 |
| `internal/serverkit`（共享生命周期 / 健康 / 传播状态机） | 不需要（无后门，外围与内核走同一公开契约） | — |
| `internal/clock`、`internal/propagation` | `contrib/clock`、`contrib/telemetry` | contrib |

## 5. 确认削减清单

| 削减项 | 替代路径 |
|---|---|
| 全局槽（`lynx.Get` / `eventbus.Default` / `slog.SetDefault`）与 `WithIsolated` | 无全局，天然隔离 |
| `AppContext` 服务定位 | 构造函数 |
| 键级配置查找（`app.Config().GetString("a.b.c")`）与 400 行反射补丁 | 强类型 `T` / `*Store[T]`，签名可见 |
| 整份配置的键级增量合并 | `Store` 整份快照 + 校验后原子替换 |
| `lynxtest` 的 L1 `NewContext` fake | 直接构造依赖（内存 Bus、`clock.Fake`、TB handler） |
| `client/http` 的 retry / circuitbreaker | 直接用 gobreaker / backoff 或 `contrib/client` |
| Wire 的 5 钩子切片命名类型与 `CleanupFunc` 桥接 | `defer cleanup()`；`contrib/wire` 只做聚合与适配 |

**保留但换机制**（不是削减）：配置动态更新 → `config.Store[T]` + `OnChange`；框架生命周期事件 → `WithEvents` 同步 sink + `slog`；Wire 支持 → `contrib/wire`。

## 6. 决议记录

| 编号 | 议题 | 决议 |
|---|---|---|
| D1 | `config` / `eventbus` 归属 | 都进 `contrib/`（`contrib/config`、`contrib/messaging`） |
| D2 | 是否提供 `contrib/ordered` | **做**：`ordered.Group(name, units...)` + 可选 `Ready() <-chan struct{}` |
| D3 | `contrib/clock` | **做**：接口（`Now` / `After`）+ **公开** `Fake` |
| D4 | 测试辅助 | **做**：`ignitetest`（放根目录，核心的测试配套，非外部集成） |
| D5 | 有意削减清单 | 配置动态更新**保留**（换机制：`Store[T]` 快照 + `OnChange`）；生命周期事件**保留**（换机制：同步 sink）；Wire **保留**（`contrib/wire`，不接管生命周期）；其余按 §5 确认削减 |

## 7. 结论

核心 API（`Unit` / `Closer` / `Health` / `Event` / `Run` + 10 个选项）**不需要为覆盖 lynx 而增加任何概念**。lynx 的每项能力要么被更简单的形态取代（钩子 → `defer`、三级探针 → 提前 Listen、`OrderedServices` → 构造期同步化 + `contrib/ordered`），要么在 `contrib/` 里以普通用户可用的公开接口实现（`config` / `messaging` / `health` / `http` / `grpc` / `ordered` / `clock` / `wire` / `registry` / `cluster` / `schedule` / `kafka` / `telemetry` / `debug`）。

其中纯标准库的轻量适配（`http` / `health` / `clock` / `ordered`）合并进核心扩展 module `contrib`，其余各自独立 `go.mod`（module 边界与命名规则见 `DESIGN.md` §7、§12）。

需要新增的部件全部在 contrib 或测试配套层，**核心保持"监督 + 状态 + 事件"三件事，零第三方依赖、不 import `net/http`**。

## 8. 模块落地状态（截至第二批模块补齐）

| 包 | Module 归属 | 第三方依赖 | 状态 |
|---|---|---|---|
| `ignite`（核心）+ `ignitetest` | 核心 module | 无 | 已实现（测试含 `-race`） |
| `contrib/http` | 核心扩展 module `contrib` | 无 | 已实现 |
| `contrib/health` | 核心扩展 module `contrib` | 无（import 核心） | 已实现（已接入核心 `Report`，输出逐项 `checks` map；卡死检查项按超时返回 503） |
| `contrib/ordered` | 核心扩展 module `contrib` | 无 | 已实现 |
| `contrib/debug` | 核心扩展 module `contrib` | 无 | 已实现（私有 mux pprof + `/loglevel` 走 `slog.LevelVar` + `/version`） |
| `contrib/wire` | 核心扩展 module `contrib` | 无 | 已实现（`NewCleanup` 幂等 Closer 适配 + provider 模板，无装配器） |
| `contrib/clock` | 独立 module（require 空） | 无 | 已实现（拆为独立模块供 schedule/cluster 按需引用） |
| `contrib/config` | 独立 module | `yaml.v3` | 已实现 |
| `contrib/messaging` | 独立 module | 无 | **已重写为自建机制**（脱离 `messaging-go`）：单层统一重投、不连坐扇出、DLQ 钩子、内存驱动、泛型 API（见 `docs/MESSAGING.md`） |
| `contrib/kafka` | 独立 module | `segmentio/kafka-go` v0.4.51 + 本地 `messaging` | **已实现**（不经 `messaging-go`）：SASL/TLS/Producer/Consumer、串行同步提交、topic 就绪保障、致命错误立即返回、Reader 关闭才重建、连续失败上限、topic 就绪预算；已通过 Docker 真实 Kafka 3.8.1 集成测试（`hack/kafka-it.sh`） |
| `contrib/grpc` | 独立 module | `google.golang.org/grpc` | 已实现（v1.80.0，`go 1.25` 兼容；测试含优雅等待在途 RPC 与预算耗尽强断） |
| `contrib/schedule` | 独立 module | `robfig/cron/v3`（零传递依赖）+ 本地 `clock` | 已实现 |
| `contrib/registry` | 独立 module | 无（含内存 Backend/Discovery） | 接口 + Registrar + 内存实现已实现；Consul / Redis / DNS 后端未实现 |
| `contrib/cluster` | 独立 module | 本地 `clock`（零第三方） | `Elector`/`Lease` + `Singleton` + 进程内 `MemoryElector` 已实现；Redis/etcd 租约后端未实现 |

**尚未实现**（留待后续按需扩展）：
- `telemetry`（OTel 显式 middleware 与 provider 生命周期，messaging 侧可通过 `Middleware` 接入）
- `registry` / `cluster` 的外部后端实现（Consul、etcd、Redis）以及客户端 `resolver`/`picker`
- `client`（retry/circuitbreaker 包装）——建议直接用现成库，非必要不包
