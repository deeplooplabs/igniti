# 从 lynx 迁移到 orbit

> 目标读者：已有 lynx 应用、要迁到 orbit 的团队。
> 本文给出：一个完整可运行的迁移示例、lynx → orbit 逐项映射、Wire 集成方式、渐进迁移桥接与它的硬边界、迁移检查清单。

## 1. 装配约定：模块贡献 units，跨切面集中在装配点

**没有 `Plan` / `App` 这样的装配器对象。** 装配就是普通的 Go 代码：

- **模块只贡献 `[]orbit.Unit`** —— 纯运行单元。
- **跨切面的三件事集中在装配点显式列出**：健康检查（`WithHealth` + `h.Register`）、摘流动作（`WithDrain`）、资源关闭（`WithClosers` / `defer`）。

这样做的理由和"不加胖 App"是同一条：**一个调用点就能看清这个进程跑什么、探针是什么、摘流做什么、关哪些资源**。把摘流和健康检查塞进各个模块里（无论通过 `Plan` 还是通过 lynx 的 `App`）都会让这件事变得不可推理。

## 2. 完整示例

lynx 侧的典型形状（`NewRunner` + `setup` + `app.Register` + `OnDrain` + `OnPostStop`）：

```go
// lynx（迁移前）
func main() {
	runner := lynx.NewRunner(setup,
		lynx.WithConfigFile("config.yaml"),
		lynx.WithDrainTimeout(5*time.Second),
	)
	if err := runner.Run(); err != nil {
		os.Exit(1)
	}
}

func setup(app lynx.App) error {
	var cfg AppConfig
	if err := app.Config().Unmarshal(&cfg); err != nil {
		return err
	}
	bus := eventbus.Default()
	srv := http.NewServer(http.WithAddr(cfg.HTTPAddr), http.WithHealthCheckers(app.HealthCheckers))
	reg := registry.NewRegistrar(backend, registry.WithAdvertiser(srv))
	app.Register(srv, reg, schedule.NewScheduler(tasks...))
	app.OnPostStop(func() { cleanup() })
	return nil
}
```

orbit 侧（迁移后）：

```go
package main

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/contrib/config"
	"github.com/deeplooplabs/orbit/contrib/messaging"
	"github.com/deeplooplabs/orbit/contrib/messaging/memory"
	"github.com/deeplooplabs/orbit/contrib/builtin/health"
	orbithttp "github.com/deeplooplabs/orbit/contrib/builtin/http"
	"github.com/deeplooplabs/orbit/contrib/registry"
)

type AppConfig struct {
	HTTPAddr    string        `yaml:"http_addr"    env:"APP_HTTP_ADDR"`
	DatabaseDSN string        `yaml:"database_dsn" env:"APP_DATABASE_DSN"`
	Registry    string        `yaml:"registry"     env:"APP_REGISTRY"`
	DrainWindow time.Duration `yaml:"drain_window" env:"APP_DRAIN_WINDOW"`
}

func main() {
	if err := run(context.Background()); err != nil {
		slog.Error("application exited", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	// 1) 配置：强类型、一次性、不可变
	cfg, err := config.Load(AppConfig{
		HTTPAddr:    ":8080",
		DrainWindow: 5 * time.Second,
	}, config.WithFile(os.Getenv("CONFIG_FILE")))
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	// 2) 被动资源：构造期同步建好，defer 释放（orbit.Run 返回后逆序执行）
	db, err := sql.Open("postgres", cfg.DatabaseDSN)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.PingContext(ctx); err != nil {
		return err
	}

	// 消息驱动：示例用与 Kafka 位点语义同构的内存驱动；生产换成 kafka.NewBroker + Broker.NewSender/NewReceiver
	memBroker, err := memory.NewBroker()
	if err != nil {
		return err
	}
	defer memBroker.Close(context.WithoutCancel(ctx))

	topic := messaging.NewTopicMapping("order.created", "order.created") // 固定双参：逻辑名、物理名（相同就写两遍）
	pm, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
		topic: memBroker.NewSender(topic.Physical()),
	})
	if err != nil {
		return err
	}
	defer pm.Close(context.WithoutCancel(ctx))

	// 3) 先接线：端口冲突当场同步报错，ln.Addr() 立即可知
	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return err
	}

	// 4) 模块只贡献 units（装配期同步失败 → 当场 return err）
	orderUnits, orderClosers, err := orderModule(ctx, db, memBroker, topic, logger)
	if err != nil {
		return err
	}

	regBackend := registry.NewMemory() // 示例用内存后端；生产替换为实现了 registry.Backend 的外部后端
	reg, err := registry.NewRegistrar(regBackend, registry.Instance{ID: "svc-1", Name: "order-svc", Addr: ln.Addr().String()}) // 提前 Listen → 不需要 50ms 轮询
	if err != nil {
		return err
	}

	// 5) 跨切面的东西集中在装配点：探针、路由、运行单元
	h := orbit.NewHealth()
	_ = h.Register("postgres", db.PingContext)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /", handleIndex(cfg))
	mux.Handle("GET /healthz/live", health.LivenessHandler(h))
	ready, err := health.ReadinessHandler(h) // 默认选项下不会失败
	if err != nil {
		return err
	}
	mux.Handle("GET /healthz/ready", ready)

	units := append([]orbit.Unit{
		orbit.Named("http", orbithttp.New(&http.Server{Handler: mux}, ln)),
		orbit.Named("registrar", reg), // Registrar 自身实现 Up/Down
	}, orderUnits...)

	// 6) 通电：一个调用点看清全部配置；返回时 drain 已完成、unit 全退出、closers 已关
	return orbit.Run(ctx, units,
		orbit.WithLogger(logger),
		orbit.WithHealth(h),
		orbit.WithDrainTimeout(cfg.DrainWindow),
		orbit.WithShutdownTimeout(10*time.Second),
		orbit.WithCloseTimeout(5*time.Second),
		orbit.WithDrain(reg.Deregister), // 摘流动作：注销注册中心（lynx 的 Drainer 自动挂载 → 显式一行）
		orbit.WithClosers(orderClosers...), // 资源：所有 unit 停完之后关（消息句柄、Publishers 等）
	)
}

// 消息消费者：Group 在 Receiver 配置固定；Subscriptions 本身就是 orbit.Unit
func orderModule(ctx context.Context, db *sql.DB, b *memory.Broker, topic messaging.TopicMapping, logger *slog.Logger) ([]orbit.Unit, []orbit.Closer, error) {
	recv := b.NewReceiver(topic.Physical(), memory.ConsumerConfig{Group: "order-service"})
	sm, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
		topic: recv,
	}, messaging.WithSubscriberLogger(logger))
	if err != nil {
		return nil, nil, err
	}
	err = messaging.SubscribeTyped(sm, topic.Logical(),
		func(ctx context.Context, tm *messaging.TypedMessage[OrderCreated]) error {
			return saveOrder(ctx, db, tm.Payload)
		},
		messaging.WithConcurrency(4),
		messaging.WithInflightTimeout(8*time.Second),
		// 瞬时错误重试（在 Ack 协议内层）；仍失败默认不 Ack 停订阅，消息留给后端重启重投（保至少一次）。
		messaging.WithMiddleware(messaging.Retry(3, 100*time.Millisecond)),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("subscribe %s: %w", topic.Logical(), err)
	}
	return []orbit.Unit{orbit.Named("order-consumer", sm)}, nil, nil
}
```

关键差异（每条都对应 lynx 的一个具体病灶）：

- `app.Config().GetString(...)` 全部消失 → 强类型字段。
- `eventbus.Default()` 消失 → `*Publisher` / `Subscriptions` / Broker 全部是显式参数或局部变量。
- `srv.Ready()` / `AdvertiseAddr()` / `waitForEndpoints` 50ms 轮询消失 → `ln.Addr()` 在启动前就是已知字符串。
- `OnPostStop(cleanup)` 消失 → `defer`（顺序由编译器保证）。
- `Drainer` 自动挂 `OnDrain` 消失 → `WithDrain(reg.Deregister)` 显式一行。
- `app.HealthCheckers()` 的类型断言收集消失 → `h.Register(name, fn)` 显式注册。

## 3. lynx → orbit 逐项映射

| lynx | orbit |
|---|---|
| `lynx.NewRunner(setup, opts...)` | 普通 `main` + `run(ctx)` |
| `setup(app lynx.App) error` | `run()` 里的普通代码，控制权在你手里 |
| `app.Config().Unmarshal(&cfg)` / `GetString` | `config.Load(defaults, opts...)`（泛型，`T` 按值返回） |
| `c.SetEnvPrefix("LYNX")` / `c.AutomaticEnv()` / `c.BindEnv("addr", "LYNX_ADDR")` | 字段 tag `env:"APP_HTTP_ADDR"`（变量覆盖键，没有文件也能用）；YAML 值里 `${VAR}` / `${VAR:-默认值}` 占位符（值内组合，未设置报错）。不做前缀拼接与 key replacer，见 [CONFIG.md](./CONFIG.md) §2 |
| `app.Register(svc...)` | 收集 `[]orbit.Unit` 传给 `orbit.Run` |
| `app.RegisterFactory` / `ServiceFactory` | 普通 `for` 循环 |
| `app.OnPreStart` / `OnPostStart` | `orbit.Run` 之前的同步代码（迁移、预热） |
| `app.OnDrain(fn)` / `Drainer` 自动挂载 | `orbit.WithDrain(fn)` |
| `app.OnPreStop` | unit 的 `Down` |
| `app.OnPostStop(cleanup)` / Wire `cleanup` | `defer cleanup()` 或 `orbit.WithClosers(c)` |
| `app.HealthCheckers()` / `Checker` 类型断言收集 | `h.Register(name, fn)` + `orbit.WithHealth(h)` |
| `http.NewServer(...)`（`Init` 里取 `ctx.Bus()`/`ctx.Config()`） | `&http.Server{Handler: mux}` + `orbithttp.New(srv, ln)`（`contrib/builtin/http` 包名 `http`，与标准库同文件使用时加别名） |
| `server.Addr()` / `AdvertiseAddr()` / `Ready()` | `ln.Addr()`（`Up` 前已知） |
| `eventbus.Default()` / `Topic.Publish(ctx, v)` | 业务显式注入 `*messaging.Publisher`（`p.MarshalAndPublish` / `p.Publish`），按逻辑名注册到 `Publishers` |
| `EventHandler[T]` + `NewEventHandlerService` | `messaging.SubscribeTyped` / `sm.Subscribe` + `Subscriptions`（本身就是 `Unit`）；Group 写在 `Receiver` 配置 |
| `lynx.Get()` / `slog.SetDefault` / `WithIsolated` | 无（没有全局槽） |
| `app.Run()` + `app.Close()` | `orbit.Run(ctx, units, opts...)` + `cancel()` |
| 15 个 `lynx.*` 生命周期 topic | 创建 `orbit.Emitter`，用 `WithEmitter` 接入 `Run` 并订阅其强类型生命周期 Topic；自定义业务事件用 `NewTopic[T]` |
| `boot.Bootstrap`（5 个钩子切片命名类型） | 装配层 `contrib/start` 的 `Bootstrap` + 各模块 starter：显式声明（`start.With`），没有钩子切片类型（DESIGN §16）；或不用装配层：Wire 在应用侧 + `defer cleanup()`（见 §4） |
| `lynxtest.Run(t, setup, ...)` | `orbittest.Run(t, fn)` |

## 4. Wire 集成：Wire 只造依赖，装配用普通 Go 写

下面是不用装配层的写法（[clean-arch](../_examples/clean-arch/README.md) 示例的形态）；用 `contrib/start` 时 `Bootstrap` 可以进依赖图，形态见本节末尾。

注入器除了 units，还要把装配点要用的句柄（探针的检查对象、closers）交出来——它们必须与 units 出自同一张依赖图，否则装配点只能另建一份，探针查到的就不是服务在用的那个连接：

```go
// wire.go
//go:build wireinject

// deps 是注入器的产物：units，以及装配点要用的句柄。
type deps struct {
	units  []orbit.Unit
	health *orbit.Health
	db     *sql.DB
	reg    *registry.Registrar
	pm     *messaging.Publishers
}

func build(ctx context.Context, cfg AppConfig, logger *slog.Logger) (*deps, func(), error) {
	wire.Build(
		orbit.NewHealth, // 空的检查注册表；检查项在装配点显式 Register
		provideDB, provideBus, provideListener, provideHTTPServer, provideRegistrar, provideSubscription,
		newUnits, // 普通 provider：接收上面造好的依赖，显式列出 units
		wire.Struct(new(deps), "*"), // 装配点要用的句柄；其余依赖只存在于图里
	)
	return nil, nil, nil
}
```

```go
// providers.go —— newUnits 就是普通函数，没有任何 Wire 魔法
func newUnits(
	ln net.Listener, srv *http.Server,
	reg *registry.Registrar, sm *messaging.Subscriptions,
) []orbit.Unit {
	return []orbit.Unit{
		orbit.Named("http", orbithttp.New(srv, ln)),
		orbit.Named("registrar", reg),
		orbit.Named("order-consumer", sm), // Subscriptions 本身实现 Up/Down
	}
}
```

```go
func run(ctx context.Context) error {
	cfg, err := config.Load(AppConfig{HTTPAddr: ":8080"}, config.WithFile(os.Getenv("CONFIG_FILE")))
	if err != nil {
		return err
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))

	d, cleanup, err := build(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer cleanup() // Wire 的 cleanup 顺序天然 LIFO，在 orbit.Run 返回之后执行

	// 跨切面：探针、摘流、资源都在装配点显式列出，不进 Wire 图。
	if err := d.health.Register("postgres", d.db.PingContext); err != nil {
		return err
	}

	return orbit.Run(ctx, d.units,
		orbit.WithLogger(logger),
		orbit.WithSignals(os.Interrupt, syscall.SIGTERM),
		orbit.WithHealth(d.health),
		orbit.WithDrain(d.reg.Deregister),
		orbit.WithClosers(d.pm), // kafka.Broker 与 Publishers 同时使用时写 WithClosers(broker, pm)（LIFO 先关 pm 后关 broker）
	)
}
```

两点工程细节：

- wire 以 `tool` 指令声明在示例的 `go.mod` 里，用 `go tool wire ./...` 重新生成，生成物要提交。不要用 `go generate`：Wire 写进生成物的指令带 `-mod=mod`，在 go.work 下会报错。
- 只有一个 `func()` cleanup、又想让它进关停阶段的资源，用 `contrib/builtin/wire` 的 `NewCleanup` 包成幂等 closer；资源本身就是带 ctx 的 `Closer` 时直接登记它。用装配层时不需要这层包装：`Boot.Cleanup(cleanup)` 直接登记。

完整可运行的版本（DDD/Clean 分层 + Wire 装配 + PostgreSQL outbox + Kafka）见 [`_examples/clean-arch`](../_examples/clean-arch/README.md)。

**用了装配层（`contrib/start`）时是另一种形态**：`Bootstrap` 进依赖图，starter 与业务组件的启用、收尾登记由 provider 之间的依赖关系决定，装配点只剩三行——`initialize` → `d.Boot.Cleanup(cleanup)` → `d.Boot.Run()`。注入器的 cleanup 交给 Bootstrap，不再 `defer`。见 DESIGN §16.5 与 [`_examples/start`](../_examples/start/README.md)（同一个服务的手工 / Wire 两种形态）。Kafka 那一段同理：集群连接、发布器、订阅器由 `contrib/messaging/kafka/starter` 按配置段 `orbit.messaging.kafka` 代建，订阅型适配器的 provider 收 `*kafkastarter.Kafka` 挂 handler，见 [MESSAGING.md](./MESSAGING.md) §8.7。

**为什么不用"命名函数类型"让 Wire 聚合模块贡献**：Wire 不能把多个同类型 provider 聚合（会报重复绑定），lynx 的 `boot.Bootstrap` 正是用 5 个钩子切片命名类型绕过这一点，结果示例里全是 `NewDrains() { return nil }` 这类空壳 provider。orbit 的做法是**让 Wire 只负责依赖图，装配那一步用普通 Go 显式写**——框架不认识 Wire。装配层不改变这个结论，只是把装配那一步里每个服务都相同的骨架收进了 starter：模块贡献的是带 `Provide` 的 starter，一个类型一个 provider，不需要聚合同类型的 provider；业务组件的 unit 与 closer 由组件自己的 provider 经 `Builder` 登记。

## 5. 渐进迁移桥接与它的硬边界

### 5.1 还没改写的 lynx `Service` → orbit `Unit`

```go
// 迁移期临时适配器（放应用仓库，不进 orbit）
func FromLynxService(s lynx.Service) orbit.Unit {
	return orbit.NewUnit(
		func(ctx context.Context) error {
			// lynx 的 Start(ctx) 阻塞；它的 ctx 取消不是停止信号（框架在 Stop 之后才 cancel），
			// 所以真正的停止靠 Down → s.Stop
			err := s.Start(ctx)
			if err != nil && !errors.Is(err, context.Canceled) {
				return err
			}
			return nil
		},
		func(ctx context.Context) error { return s.Stop(ctx) },
	)
}
```

**硬边界：`Init(AppContext)` 是最大障碍。** lynx 组件在 `Init` 里向框架要 Config / Bus / Logger，桥接器只能给它一个 AppContext 实现——这等于把服务定位器重新引回 orbit 进程。所以规则是：

- `Init` 不使用 AppContext（或只读 logger）的 Service → 可直接桥接。
- `Init` 依赖 AppContext 的 Service（HTTP server、debug、registry registrar、scheduler…）→ **必须先改成构造函数注入**，再桥接。
- 桥接期**不要同时跑** `lynx.App.Run()` 和 `orbit.Run`——两套信号处理与关停序列会打架。要么整个进程走 lynx，要么整个进程走 orbit（被桥接的 lynx Service 只是"被托管的 unit"，不再有 lynx App）。

### 5.2 新组件先在老应用里跑（反向桥接）

```go
func ToLynxService(u orbit.Unit) lynx.Service {
	return &lynxServiceAdapter{u: u}
}

type lynxServiceAdapter struct{ u orbit.Unit }

func (a *lynxServiceAdapter) Name() string                    { return "orbit-unit" }
func (a *lynxServiceAdapter) Init(lynx.AppContext) error       { return nil } // 依赖已在构造函数里
func (a *lynxServiceAdapter) Start(ctx context.Context) error  { return a.u.Up(ctx) }
func (a *lynxServiceAdapter) Stop(ctx context.Context) error   { return a.u.Down(ctx) }
```

## 6. 迁移检查清单

1. 删全局：`lynx.Get()` / `eventbus.Default()` / `slog.SetDefault` → 构造函数参数。
2. `app.Config().GetString(...)` → 强类型 `cfg` 字段；需要动态的改 `*config.Store[T]`。
3. 每个 `Service` → `Unit`（`Up` / `Down`）；`Init` 里的依赖搬进构造函数。
4. `OnDrain` / `Drainer` → `orbit.WithDrain(...)`。
5. `OnPostStop(cleanup)` → `defer`。
6. server 的 `Ready()` / `AdvertiseAddr()` / `waitForEndpoints` → 提前 `net.Listen` + `ln.Addr()`。
7. `EventHandler[T]` → `messaging.SubscribeTyped`（或 `sm.Subscribe`），`Subscriptions` 本身作为 `Unit` 交给 `orbit.Run`；Group 移到驱动 `ConsumerConfig.Group`。
8. `lynx.*` 事件订阅 → 预建 `orbit.Emitter`，用 `WithEmitter` 接入 `Run`，订阅强类型生命周期 Topic；自定义事件使用 `orbit.NewTopic[T](em, kind)`。
9. `WithIsolated` / `lynxtest` → 删除，换 `orbittest`。
10. `OrderedServices` → 优先用构造期同步化；确需运行期顺序再换 `contrib/builtin/ordered`。

## 7. 消息包版本升级速查（v0.1 `Bus` 与分支 v0.2 `Router` → 现行分层模型）

现行契约见 [MESSAGING.md](./MESSAGING.md)，重设计理由与拍板记录见 [MESSAGING-REDESIGN.md](./MESSAGING-REDESIGN.md)。本节汇总从旧 API 迁移的对照，**仓库源码、测试与文档已全部切到新 API，不留旧名兼容层**。

| 旧 API（v0.1 `main` 或已废弃的 v0.2 分支） | 现行 API | 迁移要点 |
|---|---|---|
| `import "github.com/deeplooplabs/orbit/contrib/kafka"`（早期目录 `contrib/kafka`） | `import kafka "github.com/deeplooplabs/orbit/contrib/messaging/kafka"` | 目录与 module path 改为 `contrib/messaging/kafka`（与 lynx 及 `contrib/messaging` 对齐）；包名仍为 `kafka`，业务代码标识符不变，只改 import 路径 |
| `messaging.New(driver)` → `*messaging.Bus`；`orbitkafka.New(kafka.Config{Brokers, Producer, Consumer})` → `*kafka.Driver` | `broker, _ := kafka.NewBroker(kafka.Config{Brokers, ...})`；`s, _ := broker.NewSender(kafka.ProducerConfig{Topic, ...})`；`r, _ := broker.NewReceiver(kafka.ConsumerConfig{Topic, Group, ...})` | 连接与单 topic 句柄拆开：`Broker` 只管集群连接与认证（`yaml`/`json` tag 保留，可直接 `config.Load`）；每个 `Sender`/`Receiver` 绑定一个物理 topic |
| `messaging.NewMemory()` → `*MemoryBroker`（根包内） | `memory.NewBroker(memory.WithCapacity(1024))`（返回 `(*Broker, error)`） → `b.NewSender(topic)` / `b.NewReceiver(topic, memory.ConsumerConfig{Group, StartFromLatest})` | 子包 `contrib/messaging/memory`（`package memory`）；默认无消费者发送也成功入日志，支持确认位点与重投 |
| `messaging.Publish(ctx, bus, topic, v)` / `messaging.Subscribe(ctx, bus, ...)` / `Publisher[T]` | `pm.Get(logical)` 取 `*messaging.Publisher`（`p.Publish` / `p.MarshalAndPublish`）；`sm.Subscribe` / `messaging.SubscribeTyped` / `messaging.HandleTyped` | 业务只注入 `*Publisher` 或向 `Subscriptions` 注册；逻辑名到物理名映射写进 `messaging.NewTopicMapping(logical, physical)` |
| `WithGroup("g")`（订阅选项） | `kafka.ConsumerConfig{Group: "g"}` 或 `memory.ConsumerConfig{Group: "g"}` | Group 在构造 `Receiver` 时固定；同一逻辑 topic 只能 `Subscribe` 一次（不再跨调用合并 fanout）；广播用不同 Group 的不同 `Receiver` |
| `WithMembers(n)` / 空 Group 合并 fanout | `messaging.WithConcurrency(n)`（订阅选项） | 并发是纯核心 worker 数，不再创建 n 个后端消费成员 |
| `WithMaxRedeliveries(n)` / `WithRedeliveryBackoff` / `WithOnExhausted` | `messaging.WithMiddleware(messaging.Retry(attempts, delay))` + `messaging.WithErrorHandler(...)` | 核心不再做内建循环重投：瞬时重试用 `Retry` 中间件（Ack 协议内层）；最终失败默认不 Ack 停订阅靠位点重投，或 `ErrorHandler`/`DLQErrorHandler` 处理返回 nil 后 Ack |
| `WithDLQ(...)` / DLQ 钩子 | `messaging.WithErrorHandler(messaging.DLQErrorHandler(pm, ""))`（死信 topic 需预先注册在 `pm`） | 死信投递失败原消息不 Ack、订阅失败退出；内置 `kafka.Sender` 默认同步确认保证死信落盘 |
| `messaging.SubscriptionUnit(sub)` 包装成 Unit | `sm`（`Subscriptions`）直接放进 `units`；`pm` / `broker` 放进 `WithClosers` | `Subscriptions` 原生 `Up`/`Down`；`WithClosers(broker, pm)` LIFO 先关 `pm` 后关 `broker` |
| `WithMarshaler(...)` 每次必填；`TypedMessage` 含 `Payload T` + `PayloadBytes []byte` | 默认 `JSONMarshaler`（`Publishers` / `Subscriptions` 级 `WithPublisherMarshaler`/`WithSubscriberMarshaler` 或 Topic 级 `WithTopicMarshaler` 配置）；`TypedMessage[T]` 内嵌 `*Message` 加 `Payload T` | 原始字节直接读 `tm.Message.Payload`（不再有 `PayloadBytes`）；需要非 JSON 解码用 `HandleTyped(m, h)` 或 `WithSubscriberMarshaler` |
| 默认或手动注入 UUID `id` header / 自动建 topic | **都不自动做**（框架不提供自动写 header 开关，需要时自己 `WithHeader`；`ProducerConfig.AllowAutoTopicCreation` 为普通 `bool` 默认 `false`，消费者绝不主动建 topic） | 需要自定义 header 时显式 `WithHeader`；topic 由运维/迁移流程预建 |

### 7.3 从 v0.3 初版（`58ba3c4`）升级到精简收敛版（`refine/messaging-slim`）

v0.3 分层骨架完全不变（`Unit`/`Closer` 分工、Ack 内 `Retry`、ErrorHandler/DLQ、连续前缀位点、先 drain 后 Close 原样保留），只收敛了向 `messaging-go` 照搬的偶然复杂度（用户拍板 A 组全做、B 组不做）：

| 已移除的初版 API / 行为 | 精简收敛后的替代写法 | 说明 |
|---|---|---|
| `messaging.NewTopic("orders")`（旧构造器：单参省略物理名） | `messaging.NewTopicMapping("orders", "orders")` | 当前构造器固定双参 `(logical, physical string)`，禁止可变参数静默丢参；旧 `Topic.IsZero()` 已删除，当前用 `t == messaging.TopicMapping{}` 判断零值 |
| `p.PublishBatch(ctx, slice)` | `p.Publish(ctx, slice...)` | `Publish` 本身是可变参数；`Publish` 只留 `Publish` / `MarshalAndPublish` / `Topic` 三个方法 |
| `p.Message(payload, opts...)`（只编码不发） | 自己 `json.Marshal` 后 `messaging.NewMessage(data, opts...)`（或先 `MarshalAndPublish` 不需要预编码） | 去掉提前跑一遍 `prepare` 的冗余组装路径 |
| `sm.Subscribe(...)` / `messaging.SubscribeTyped(...)` 返回 `(*Subscriber, error)` | `err := sm.Subscribe(...)` / `err := messaging.SubscribeTyped(...)`（只返回 `error`） | 删除 `Subscriber`、`SubscriberStats`、`Subscribers()`、`Stats()`、`AckMode()`（订阅侧句柄） |
| `sm.Marshaler()`、`pm.Topics()` | 删除（`SubscribeTyped` 内部直接读私有 `m.marshaler`） | 纯内省/给包内函数开 getter 的多余公开面 |
| `WithStandardHeaders`、`WithIDGenerator`、`Marshaler.ContentType()`、`ContentTypeJSON`/`ContentTypeOctetStream`、`HeaderID`/`HeaderTimestamp`/`HeaderContentType` | 删除；需要 header 自己 `WithHeader("id", ...)` | 框架**从不自动写 header**；`Marshaler` 只剩 `Marshal`/`Unmarshal` |
| `WithOverflow`、`OverflowPolicy`、`OverflowBlock`/`OverflowDrop`、`WithOverflowHandler` | 删除；只保留纯背压（`WithBuffer(n)` 槽满即停拉，不丢消息） | 至少一次底座不允许框架替业务丢弃并 Ack 消息 |
| `msg.Nack(ctx)`、`Acknowledger.Nack`、`ErrNacked` | 表达"没处理好"直接 `return err`（走同一 `ErrorHandler` 路径） | `Acknowledger` 收敛为单方法 `Ack(ctx) error`；`AckManual` 下只需显式 `msg.Ack` |
| 29 个公开哨兵（`ErrInvalidTopic`、`ErrNil*`、`ErrPublisherClosed`、`ErrSubscriberRunning`、`ErrSubscriberClosed`、`ErrAlreadyStarted`、`ErrDuplicateTopic`、`ErrDuplicateHandle`、`ErrIsolationHandlerRequired`、`ErrNacked`、`ErrSubscriptionStopped`、`ErrInvalidReceiverStream`、`ErrPartitionOrderingUnsupported`、`ErrInvalid*`、`ErrOverflow*` 等） | 收敛为 **6 个**：`ErrClosed`、`ErrUnknownTopic`、`ErrDuplicateSubscription`、`ErrNoSubscriptions`、`ErrNotAcknowledged`、`ErrDrainTimeout`；其余返回带上下文的普通 error | 关闭类统一判断 `errors.Is(err, messaging.ErrClosed)`；参数校验错误看具体消息中的 topic 与实收参数值，不做 `errors.Is` |
| `WithReceiverCloseTimeout(0)` 静默取默认 10s | `WithReceiverCloseTimeout(0)` 表示零预算（立即到期）；负数报错并清理句柄 | 与 orbit「显式 0 生效、不静默折叠」规则一致 |
| `ConsumerConfig.AllowAutoTopicCreation`（消费端主动 `CreateTopics`） | 删除字段（消费者只探测等待，绝不主动建 topic） | 防止 topic 拼错时消费者用默认分区/副本参数建出空 topic；`ProducerConfig.AllowAutoTopicCreation` 改为普通 `bool`（去掉 `*bool` 解引用） |

### 7.4 从 `4c41c25` 类型改名升级（`Publishers` / `Subscriptions`）

纯符号重命名，**零生命周期、SPI 或行为变化**，所有 `With...` 选项函数名保持不变。源码和文档中的现行 API 已全部使用右列新名。

| 旧名（`4c41c25` 及以前） | 现行名 | 说明 |
|---|---|---|
| `messaging.PublisherManager` | `messaging.Publishers` | 一组按逻辑名注册的 `*Publisher` 集合 + 统一 `Close`（`Closer`） |
| `messaging.NewPublisherManager` | `messaging.NewPublishers` | 签名不变（仍接收 `map[TopicMapping]Sender` 与 `PublishersOption`） |
| `messaging.PublisherManagerOption` | `messaging.PublishersOption` | 各 `WithPublisher...` / `WithTopic...` / `WithPublishMiddleware` 函数名不变 |
| `PublisherManager.Publisher(logical)` | `Publishers.Get(logical)` | 仍返回 `(*Publisher, bool)`，未注册返回 `(nil, false)` |
| `messaging.SubscriberManager` | `messaging.Subscriptions` | 一组订阅关系的注册表 + 核心 runner（`Unit`：`Up`/`Down`） |
| `messaging.NewSubscriberManager` | `messaging.NewSubscriptions` | 签名不变（仍接收 `map[TopicMapping]Receiver` 与 `SubscriptionsOption`） |
| `messaging.SubscriberManagerOption` | `messaging.SubscriptionsOption` | 各 `WithSubscriber...` / `WithSubscribeMiddleware` / `WithError...` 函数名不变；刻意不叫 `SubscriberOption`，避免与单条订阅的 `SubscribeOption` 视觉混淆 |

源文件同步更名：`publisher_manager.go` → `publishers.go`，`subscriber_manager.go` → `subscriptions.go`（均不改变包路径）。

### 7.5 `messaging.Topic` 重命名为 `TopicMapping`

这是源码层面的破坏性符号改名，语义与运行行为不变：

| 旧名 | 新名 |
|---|---|
| `messaging.Topic` | `messaging.TopicMapping` |
| `messaging.NewTopic` | `messaging.NewTopicMapping` |

同步更新 `map` 键类型、函数参数/返回类型及构造调用。根包的事件 API `orbit.Topic[T]` 与 `orbit.NewTopic[T]` 不变；它们仍表示进程内的强类型事件通道。
