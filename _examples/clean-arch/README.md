# clean-arch：DDD/Clean 分层 + 装配层的生产形态 Golden Path

这是一个把 orbit 各 contrib 模块组装成“真实后端生产服务”的参考骨架：HTTP API、PostgreSQL、
事务性 outbox → Kafka、消费端 Retry + DLQ、健康探针、优雅关停。业务只有“下单—确认”一条线，
因为它要演示的不是业务功能，而是三件事：**怎么分层、怎么装配、怎么收尾**。

装配走 `contrib/start`：应用加载配置、声明要用哪些 starter，日志、健康注册表、关停预算与各模块的连接、
unit 由装配层和 starter 按配置代建；业务组件的构造由 Wire 依赖图决定。对照着看：`_examples/start`
讲装配层本身（不需要任何外部服务），`_examples/web` 是不经装配层、从零接线的版本。

## 运行

在本目录下：

```bash
docker compose up -d                 # PostgreSQL 17 + Kafka（KRaft）+ 预建 orders-v1 / orders-dlt-v1
go run .                             # 默认配置，监听 127.0.0.1:18090
CONFIG_FILE=config.yaml go run .     # 或者走配置文件
```

试一遍完整链路（下单 → outbox → Kafka → 消费确认）：

```bash
curl -s -XPOST localhost:18090/orders -d '{"amount":4200}'   # 201，订单状态是 created
curl -s localhost:18090/orders/<id>                          # 约一个轮询间隔后变成 confirmed
curl -s localhost:18090/healthz/ready                        # {"status":"ok","checks":{"db.main":"ok","kafka":"ok"}}
```

按 `Ctrl+C` 关停，顺序见[所有权与关停](#所有权与关停)。Kafka 的默认端口是 **19093**（`messaging-kafka` 示例是 19092），两个示例可以同时运行。

## 分层：依赖只能从外向内

```
      interfaces/                application/                infrastructure/
      （入站适配器）      ──▶      （用例与端口）      ◀──      （出站适配器）
      HTTP、事件消费               订单用例、outbox 投递        PostgreSQL、Kafka
             │                         │                          │
             └──────────▶  domain/order（领域模型，零依赖） ◀─────────┘

      组合根（模块根目录）：唯一同时认识上面四层的地方
```

| 层 | 本例的包 | 放什么 | 能依赖谁 |
|---|---|---|---|
| 领域 | `domain/order` | 聚合、领域事件、仓储端口、领域错误 | 无 |
| 应用 | `application/orderapp`、`application/outbox` | 用例编排；用例需要的出站端口（`outbox.Store`、`outbox.Publisher`、`outbox.Clock`） | 领域层；其余只有标准库 |
| 接口层（入站适配器） | `interfaces/rest`、`interfaces/consumer` | 把 HTTP 请求与消息翻译成用例调用；线上的请求/响应形状 | 应用层、领域层；框架 `contrib/web`、`contrib/messaging` 与 Kafka starter 的产物；Wire，只出现在 ProviderSet 里 |
| 基础设施层（出站适配器） | `infrastructure/postgres`、`infrastructure/kafka`、`infrastructure/ordermem` | 实现端口：SQL、outbox 事件的发布 | 应用层、领域层；sql starter 的产物、`contrib/messaging`；Wire，只出现在 ProviderSet 里 |
| 组合根 | 根目录的 `main.go`、`config.go`、`wire.go`、`app.go` | 配置聚合、Wire 注入器、装配点 | 所有层、`orbit`、`contrib/start` 与各 starter、Wire |

- **依赖只能从外向内**。接口层与基础设施层都依赖应用层和领域层，彼此之间互不依赖：入站适配器只调应用服务，出站适配器只实现端口。换掉 PostgreSQL 或 Kafka 只动 `infrastructure/` 与注入器。
- **领域层与应用层不 import 任何框架**：没有 orbit、Wire、SQL、Kafka。`outbox.Relay` 只是带 `Run(ctx)` 方法的普通对象，由组合根包成 unit 登记给装配层。时间也是端口：应用层只声明自己用到的那个方法，组合根注入 `clock.Real()`，测试注入假时钟。
- **适配器只拿 starter 的产物，不建连接**。连接池、Kafka 集群连接与 HTTP 监听由 starter 按配置打开、登记、关闭；适配器在产物之上做自己的事：`postgres.Open` 取出连接池并迁移，`infrastructure/kafka` 包的 `NewEventPublisher` 把发布器包成 `outbox.Publisher`，`rest.Handler` 产出路由，`consumer.New` 把 handler 挂到订阅器上。
- **适配器里的 Wire 只有声明，没有逻辑**。适配器 import Wire 只是为了写出自己的 ProviderSet（`wire.NewSet`、`wire.Bind`），里面只有构造函数，不含任何装配决策：启用哪些 starter 写在组合根的 `startOptions` 里，跑哪些 unit 由构造函数登记。
- **接口只出现在端口上**。`order.Repository`、`outbox.Store`、`outbox.Publisher` 都声明在使用它的一侧，由 `infrastructure/` 实现。应用服务本身是具体类型 `*orderapp.Service`：它只有一个实现，再包一层接口不会让任何测试更容易。
- **包名各不相同**。领域层叫 `order`、应用层叫 `orderapp`：否则同一个文件里 import 两者就得起别名，Wire 的生成物也会给同名的包加序号后缀。

## 一次请求、一条事件

1. `POST /orders` 进到 `interfaces/rest`，调用 `orderapp.Service.CreateOrder`；`order.New` 校验不变量并记录 `order.Created` 事件。
2. `postgres.OrderRepository.Add` 在**同一个数据库事务**里写入订单行与 outbox 行。请求到此返回 201——不碰 Kafka。
3. `outbox-relay` unit 每个轮询间隔调用 `outbox.Store.Dispatch`：`FOR UPDATE SKIP LOCKED` 取一批未发布事件，持锁逐条经 `outbox.Publisher` 发到 Kafka，全部成功后标记为已发布。
4. `kafka` unit（kafka starter 登记的消费 unit）读到事件，handler 调用 `orderapp.Service.ConfirmOrder`：`Order.Confirm` 推进状态，`Save` 落库。
5. `GET /orders/{id}` 读到 `confirmed`。

## 组合根：Wire 造依赖图，装配层管启动

注入器 `initialize`（`wire.go`）只回答一个问题：每个构造函数的参数从哪来。

```go
func initialize(ctx context.Context, cfg Config) (*deps, func(), error) {
	wire.Build(
		wire.Bind(new(any), new(Config)), // start.New 收应用的整份配置，参数类型是 any
		start.New, startOptions,          // Bootstrap 进依赖图；New 是可变参数，所以要一个 []start.Option 的 provider
		start.Logger,                     // 投影：业务构造函数要的 *slog.Logger 取自 Bootstrap
		wire.FieldsOf(new(Config), "Outbox"), // 业务组件只拿到自己的配置段（outbox relay 是唯一有配置段的业务组件）
		sqlstarter.Provide, kafkastarter.Provide, kafkastarter.Publishers, // 把已声明的 starter 的产物投影出来
		webstarter.Provide,               // 需要业务产物（根 handler）的 starter 经 Provide 启用
		orderapp.NewService, outbox.NewRelay, newOutboxClock, // 应用层：普通构造函数直接进图
		postgres.ProviderSet, kafka.ProviderSet, rest.ProviderSet, consumer.ProviderSet,
		newRelayUnit,                    // 后台任务：构造即登记 unit
		wire.Struct(new(deps), "*"),     // 装配点要用的句柄
	)
	return nil, nil, nil
}
```

- **适配器自带 ProviderSet**。端口到实现的绑定写在实现一侧：组合根只写 `postgres.ProviderSet`，不需要认识 `*postgres.OrderRepository`；换实现只改这一行。
- **应用层不 import Wire**。应用层的构造函数就是普通函数，由组合根直接放进图。
- **适配器不认识任何配置段**。连接相关的配置（`orbit.data.database`、`orbit.messaging.kafka`、`orbit.server.http`）由 starter 自己在整份配置里按类型找到，适配器只拿到 starter 的产物。业务组件里只有 outbox relay 有自己的配置段，由 `wire.FieldsOf` 切给它。
- **starter 分两类进图**。不需要业务产物的（`sql`、`kafka`）声明在 `startOptions` 里，与手工装配的 `start.With` 是同一行代码，书写顺序就是启用顺序；业务 provider 要用它们的产物时，由 starter 自己的 `Provide` 投影出来（不带定制时幂等）。需要业务产物的（`web` 要业务产出的根 handler）经 `webstarter.Provide` 启用。两处不要重叠：定制只在第一次启用时生效。
- **有副作用的构造函数靠 `deps` 引用**。`newRelayUnit` 把 relay 登记成 unit，`consumer.New` 把 handler 挂上——Wire 只构造返回值被用到的 provider，所以它们返回的句柄（`Relay`、`Handlers`）要放进 `deps`：不引用，构造函数就不会被调用。
- **注入器的产物是 `deps`**。装配点要用的句柄放进这个纯数据结构：`Boot`，以及打启动日志用的 `Web`。其余依赖只存在于图里，没有人从这里“解析”依赖。

wire 是 `go.mod` 里声明的 tool，不需要单独安装。改了注入器或任何 provider 之后：

```bash
go tool wire ./...      # 重新生成 wire_gen.go（生成物要提交）
go tool wire diff ./... # 提交前核对生成物与注入器一致
```

不要用 `go generate`：生成物自带的指令带 `-mod=mod`，在仓库的 `go.work` 下会报错。任何一个 provider 出错，生成物都会按构造的逆序调用已经成功的 provider 的 cleanup。

装配点 `run`（`app.go`）只有三步，没有任何一行“建日志器、建 Health、挑内核选项、排 closer 顺序”：

```go
func run(ctx context.Context, cfg Config, opts ...orbit.Option) error {
	d, cleanup, err := initialize(ctx, cfg)
	if err != nil {
		return err // 生成物已按构造的逆序回滚；start.New 的 cleanup 在链的最末，Bootstrap 也一并回滚
	}
	if err := d.Boot.Cleanup(cleanup); err != nil { // 注入器的 cleanup 交给 Bootstrap，不要再 defer 它
		cleanup()
		return err
	}
	d.Boot.Logger().Info("service starting", "http_addr", d.Web.Addr())
	return d.Boot.Run(opts...)
}
```

- **`deps` 的第一个字段是 `Boot`**。Wire 按字段顺序构造依赖，Bootstrap 因此最先建、最后回滚。日志器、健康注册表与四个关停预算来自配置的 `orbit` 段；探针、unit、收尾由各 starter 与 provider 在构造时登记进 Bootstrap，启用的先后是 sql → kafka → web（实际构造顺序见 `wire_gen.go`）。
- **注入器的 cleanup 登记进 Bootstrap，不要 `defer`**。`defer` 要等到 `Run` 返回之后才执行，那时连接池已经关了；登记之后它跑在内核的关资源阶段，排在全部 starter 资源之前。以后哪个业务 provider 返回了 `(T, func(), error)`，它的收尾自动进这条链——要先把统计数据落库再关连接池的那类资源靠的就是这一条。本示例的业务组件没有这类资源，所以链里现在只有 `start.New` 的 cleanup。
- **摘流是登记出来的，不是 `run` 里的分支**。本示例没有接入服务发现，所以没有登记摘流动作；接入时由提供注册中心的 provider 调 `Boot.Drain` 登记一行，`run` 不变。

## 照着扩展

| 要加什么 | 改哪里 |
|---|---|
| 一条业务规则 | `domain/order`：改聚合。需要对外发布就再记录一个事件——事件名就是逻辑 topic 名，outbox 与 relay 不用改 |
| 一个用例 | `application/orderapp`：加一个方法，只编排领域对象与端口 |
| 一个 HTTP 接口 | `interfaces/rest`：加 handler 与用例调用；线上的请求/响应形状留在这里 |
| 一种外部存储或驱动 | 应用层声明端口 → `infrastructure/` 下新建适配器包，自带 ProviderSet 与端口绑定 → 注入器加一行。需要新连接的（Redis 之类）先为它写一个 starter（样子见 `_examples/start` 的“写一个自己的 starter”），适配器只拿它的产物 |
| 一个后台任务 | 写一个像 `newRelayUnit` 这样的 provider：调 `Boot.Unit` 登记它的 unit → 放进 `wire.Build`，并把返回的句柄放进 `deps` |
| 一种事件 | 配置的 `orbit.messaging.kafka` 下加同名端点 → `interfaces/consumer` 写 handler，在 `New` 里订阅 |
| 一个 starter | `Orbit` 里并列加一段配置、`config.yaml` 加几行、`startOptions` 里声明它 |

## 配置

`config.go` 的 `Default()` 是“clone 即跑”的默认值；`config.yaml` 是与它逐项一致的样例（`config_test.go` 保证两者不漂移）。

- 合并顺序：`Default()` < 配置文件（环境变量 `CONFIG_FILE` 指定路径）< 环境变量，由 `config.Load` 一次合并成不可变的值。
- 只有带 `env` tag 的键能被环境变量直接覆盖：`ORBIT_SERVER_HTTP_ADDR`。其余经配置文件覆盖；文件里的值可以写 `${VAR}` 占位符。
- 映射里的条目（库、Kafka 端点）不参与环境变量覆盖；机密在文件里用 `${VAR}` 占位符引用环境变量。
- 未知的键报错：拼错 key 不会静默失效。

`orbit` 段是装配层的：`start.Config` 内嵌其中（日志、健康与四个关停预算直接写在 `orbit` 下），各 starter 的段与它平级；应用自己的段（`outbox`）与 `orbit` 并列。

```yaml
orbit:
  logging: {level: info, format: text}   # 日志器由装配层建好，各 starter 与业务组件共用
  health: {check_timeout: 2s}            # 就绪探针给全部检查项共用的一份预算
  shutdown_timeout: 20s                  # 另有三个关停预算，见 config.yaml
  data:
    database:                            # contrib/sql/starter：键是库名，业务代码按它取库
      main: {driver: pgx, dsn: "...", pool: {...}}
  server:
    http:                                # contrib/web/starter：监听、探针、中间件链
      addr: "127.0.0.1:18090"
      middlewares: [{request_id: true}, {access_log: true}, {recover: true}, {max_body: {limit: 1024}}]
  messaging:
    kafka: {...}                         # contrib/messaging/kafka/starter，见下一节

outbox: {interval: 200ms, batch: 100}    # 应用自己的段
```

- **starter 的配置段按类型查找**。应用把整份配置交给 `start.New`，装配层按字段的类型找到每个 starter 的 `Config` 段，应用不必指出每一段在哪一层；每一段必须恰好一处，缺了在构造任何东西之前就报错。
- **时长字段写 0 = 用内核默认值**。

### Kafka：命名端点

Kafka 部分是“逻辑 topic 名 → 端点”的 map。字段全部沿用 orbit 的 Kafka 驱动自己的配置类型，不另造一层映射：

```yaml
orbit:
  messaging:
    kafka:
      order.created:            # 键是逻辑 topic 名：领域事件名、outbox 行、订阅引用的都是它
        brokers: ["127.0.0.1:19093"]
        client_id: orbit-example-clean-arch
        topic: orders-v1        # 物理 topic 名只在这里出现；由运维预建，程序不会自己建
        producer: {}            # 驱动的 ProducerConfig：零值字段取驱动默认值
        consumer:               # 驱动的消费参数与订阅的处理语义写在同一个块里
          group: order-worker
          concurrency: 4        # 不同订单之间并发
          ordering: key         # 同一订单的事件按 key 保序
          inflight_timeout: 5s  # 关停时等在途消息处理完的排空窗口
          retry: {attempts: 3, delay: 50ms}
          dead_letter: order.created.DLT # 重试耗尽的消息转投到它
      order.created.DLT:        # 死信端点：要有 producer（发死信），这里再加 consumer 巡检
        brokers: ["127.0.0.1:19093"]
        client_id: orbit-example-clean-arch
        topic: orders-dlt-v1
        producer: {}
        consumer:
          group: dlq-inspector
          inflight_timeout: 5s
```

- **连接、发布器、订阅器与消费 unit 由 kafka starter 按这一段建**；handler 代码里没有策略——重试、并发、保序、排空窗口与死信去向都是这个端点的 `consumer` 块里的配置，由 starter 装上。
- `producer` / `consumer` 至少配其一，块内字段由驱动在创建 Sender / Receiver 时校验；连接与认证（`brokers`、`client_id`、`sasl`、`tls`、`dial_timeout`）内联在端点层级。
- `brokers` 相同的端点共享一个集群连接（一个集群一份 Transport），同一集群上各端点的连接配置必须一致。写不同的 `brokers` 即接入多集群，`kafka` 健康检查项会逐个 Ping 所有集群。
- map 里的条目是整体替换的：文件里写了某个端点，就取代默认值里的同名端点，而不是逐字段合并（`config_test.go` 钉住了这个语义）。

## 所有权与关停

所有收尾都登记在 Bootstrap 的同一张收尾表上，按登记的逆序执行，每个资源恰好关一次：

| 资源 | 谁创建 | 正常关停时谁关 | 装配中途失败时谁关 |
|---|---|---|---|
| 日志器 | `start.New`（`orbit.logging`） | 日志刷出恒为最后一个动作 | `start.New` 自己回滚 |
| PostgreSQL 连接池 | sql starter（`orbit.data.database`） | 收尾表：closer `db.main` | `Abort` 逆序回滚 |
| Kafka 集群连接、发布器、Receiver | kafka starter（`orbit.messaging.kafka`） | 消费 unit 的 Down：先等在途处理，再关 Receiver 并提交位点；之后收尾表：发布器 → 集群连接 | `Abort` 逆序回滚 |
| HTTP 监听 | web starter（`orbit.server.http`） | HTTP unit 的 Down（优雅关停）；收尾表里的 closer 只是兜底 | `Abort` 逆序回滚 |
| outbox relay | `outbox.NewRelay`（应用层） | unit 的 Down：ctx 取消即退出 | 无资源 |

```
停止阶段开始：readiness 立刻变 503
→ 摘流：没有登记摘流动作，直接过
→ 各 unit 并发 Down（共享 shutdown_timeout 预算）
    http           优雅关停，等在途请求处理完
    kafka          停止拉取 → 等在途处理（≤ consumer.inflight_timeout）→ 关 Receiver 并提交位点
    outbox-relay   ctx 取消即退出；没发出去的事件留在 outbox 里
→ 收尾表逆序（串行，共享 close_timeout 预算）：Kafka 发布器 → Kafka 集群连接 → db.main 连接池 → HTTP 监听
→ 日志刷出 → Boot.Run 返回
```

- **三条路径用同一张表**。正常关停、装配失败、启动前 ctx 已取消，都是这张表的整体逆序；不存在“`orbit.Run` 关一次、cleanup 链再关一次”。
- **不带病启动**。数据库连不上、端口被占、配置写错，`run` 在装配期就返回错误并点名资源（例如 `start: sql: sqlstarter: database "main": ping: …`），已建好的资源由 `Abort` 逆序关掉。
- **真实失败不被吞掉**。排空窗口到期、位点提交失败、closer 超时都会出现在 `Boot.Run` 的返回值里；只有 `context.Canceled` 被归一化成正常退出。优雅关停的时间上界是 ShutdownTimeout + CloseTimeout，与 unit 数量无关。
- **停机预算**：每个消费端点的收尾要盖得住——`consumer.inflight_timeout`（排空在途处理）加上 `messaging.DefaultReceiverCloseTimeout`（关闭 Receiver 并提交位点，默认 10s），排空窗口里完成的确认才来得及提交。两个端点都取 5s + 10s ≤ 20s；`orbit.shutdown_timeout` 盖不住时 kafka starter 在启动时告警。排空窗口到期时仍在途的处理被取消：消息不确认（重启后由 Kafka 重投）、不进死信，`Run` 返回包装了 `messaging.ErrInflightTimeout` 的错误。

## 投递语义

- **at-least-once**：事件已发到 Kafka、标记已发布的事务却没提交时进程崩溃，这批事件会被再发一次；消费端 `Order.Confirm` 对重复事件幂等。
- **发布失败不丢**：任一条发布失败则整批回滚，relay 下个轮询间隔重试，只记一条 Warn 日志，unit 不停。
- **处理失败重试，耗尽进死信**：订阅的重试与死信 errorHandler 由 kafka starter 按端点的 `consumer` 块装上（`retry`、`dead_letter`），把重试耗尽的消息发到逻辑名 `order.created.DLT`（配置里对应 `orders-dlt-v1`），死信只巡检记录、不自动重投。死信发不出去时原消息不确认——绝不在死信落盘之前悄悄确认它。
- **保序**：聚合 ID 就是消息键，`ordering: key` 让同一订单的事件落到同一个处理槽，不同订单之间并发。
- **探针挂在 readiness 上**：`db.main` 或 `kafka` 的检查项失败时 readiness 变 503。两项都由 starter 登记，是保守默认——装配层目前没有把 starter 的检查项移出 readiness 的开关（`sqlstarter.WithoutPing` 与 `kafkastarter.WithoutPing` 只关启动期 Ping，检查照样登记）。

## 测试

日常的 `go test ./...`（以及仓库的 `mise run test`）**不需要 Docker**，每一层由该层包里的测试覆盖：

- `domain/order`、`application/*`：纯单元测试。relay 用假时钟推进：时间只在测试推进时钟时前进，没有 sleep，也没有轮询等待。同步点和 `schedule`、`testing` 示例里的一样——时钟包装器先把定时器登记进假时钟，再通知测试推进。
- `interfaces/rest`：用 `httptest` 直接测 handler——路由与错误映射。中间件链与探针不在这里：它们由 web starter 按配置装上，由组合根的测试核对。
- `interfaces/consumer`：直接调 handler。另有一次不带 Ping 的小装配，验证挂 handler 时逻辑名没有配置会当场报错。
- `infrastructure/*`：不碰后端的用例照常跑——`postgres` 经只启用 sql starter 的小装配测“取库 + 迁移”的错误路径，`kafka` 测出口对未知逻辑名、没有 producer 的报错。
- 组合根：依赖连不上时 `run` 当场失败并点名资源；只启用 web starter 的一次装配，核对中间件链、探针确实包住了适配器贡献的路由。

需要真实 PostgreSQL / Kafka 的用例是选择加入的，默认跳过：

```bash
docker compose up -d
ORBIT_IT_PRODUCTION=1 go test -race ./...
```

- **仓储与出口对着真实后端各走一遍**：PostgreSQL 的订单与 outbox 仓储、经 kafka starter 发布再从订阅收到同一条事件。
- **订阅的处理语义只能对着真实 Kafka 验证**，因为被测的正是默认配置里的 `consumer` 块：处理失败的消息重试耗尽后进死信 topic 并被巡检记录；排空窗口到期时 `Run` 返回 `messaging.ErrInflightTimeout`，被取消的消息不进死信。
- **端到端用例只验证装配**：readiness 通过（`db.main` 与 `kafka` 两项）→ 下单 → 经 Kafka 确认 → 关停后 `run` 返回 nil、监听已关。

需要后端的用例互不干扰，所以各包可以并行跑，也可以和一个正在运行的服务实例共用同一个栈：PostgreSQL 的用例每个独占一个空数据库；Kafka 的用例每次运行用新的消费组（新组从 earliest 读起，一定读得到测试刚发的消息），并且只认带本次运行编号的消息键——topic 里留着以前运行的消息。只启用一个 starter 的小装配由 `internal/testutil` 提供（`OpenDatabases`、`StartKafka`）。端到端用例走的是默认配置——共享的 `orbit` 库与 `order-worker` 消费组：它只断言自己那张订单最终被确认，不假设是哪个消费者消费的。

## 规模提示（示例的边界）

- **建表**：启动期用幂等的 `CREATE TABLE IF NOT EXISTS`，为了“clone 即跑”不引入迁移框架。真实项目换成显式的迁移工具（golang-migrate、goose 等），在部署流程里先于服务执行：多实例同时首启可能撞上并发 DDL，服务账号也不该拿到 DDL 权限。
- **relay 吞吐**：发布在持锁事务内逐条进行，单实例吞吐约等于每个轮询间隔投出一批。需要更高吞吐时改“先标记再发布”或引入 CDC（Debezium 等）。
- **outbox 表只增不删**：示例不清理已发布的行，真实项目要定期归档。
- **日志**：`orbit.logging` 取文本格式写 stderr，由装配层建好、在关停的最后刷出；要 JSON 改成 `format: json`。
