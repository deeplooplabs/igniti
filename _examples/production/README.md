# production：DDD/Clean 分层 + Wire 装配的生产形态 Golden Path

这是一个把 igniti 各 contrib 模块组装成“真实后端生产服务”的参考骨架：HTTP API、PostgreSQL、
事务性 outbox → Kafka、消费端 Retry + DLQ、健康探针、优雅关停。业务只有“下单—确认”一条线，
因为它要演示的不是业务功能，而是三件事：**怎么分层、怎么装配、怎么收尾**。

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
curl -s localhost:18090/healthz/ready                        # {"status":"ok","checks":{"kafka":"ok","postgres":"ok"}}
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
| 接口层（入站适配器） | `interfaces/rest`、`interfaces/consumer` | 把 HTTP 请求与消息翻译成用例调用；线上的请求/响应形状、重试与死信策略 | 应用层、领域层；框架 `contrib/web`、`contrib/messaging`（`interfaces/rest` 的探针还读 `igniti.Health`）；Wire，只出现在 ProviderSet 里 |
| 基础设施层（出站适配器） | `infrastructure/postgres`、`infrastructure/kafka`、`infrastructure/ordermem` | 实现端口：SQL、Kafka 连接与句柄 | 应用层、领域层；驱动 `contrib/sql`、`contrib/messaging/kafka`；Wire，只出现在 ProviderSet 里 |
| 组合根 | 根目录的 `main.go`、`config.go`、`wire.go`、`app.go` | 配置聚合、Wire 注入器、装配点 | 所有层、`igniti`、Wire |

- **依赖只能从外向内**。接口层与基础设施层都依赖应用层和领域层，彼此之间互不依赖：入站适配器只调应用服务，出站适配器只实现端口。换掉 PostgreSQL 或 Kafka 只动 `infrastructure/` 与注入器。
- **领域层与应用层不 import 任何框架**：没有 igniti、Wire、SQL、Kafka。`outbox.Relay` 只是带 `Run(ctx)` 方法的普通对象，由组合根用 `igniti.UnitFunc` 交给 `igniti.Run`。时间也是端口：应用层只声明自己用到的那个方法，组合根注入 `clock.Real()`，测试注入假时钟。
- **适配器里的 Wire 只有声明，没有逻辑**。适配器 import Wire 只是为了写出自己的 ProviderSet（`wire.NewSet`、`wire.Bind`），里面只有构造函数，不含任何装配决策。
- **接口只出现在端口上**。`order.Repository`、`outbox.Store`、`outbox.Publisher` 都声明在使用它的一侧，由 `infrastructure/` 实现。应用服务本身是具体类型 `*orderapp.Service`：它只有一个实现，再包一层接口不会让任何测试更容易。
- **包名各不相同**。领域层叫 `order`、应用层叫 `orderapp`：否则同一个文件里 import 两者就得起别名，Wire 的生成物也会给同名的包加序号后缀。

## 一次请求、一条事件

1. `POST /orders` 进到 `interfaces/rest`，调用 `orderapp.Service.CreateOrder`；`order.New` 校验不变量并记录 `order.Created` 事件。
2. `postgres.OrderRepository.Add` 在**同一个数据库事务**里写入订单行与 outbox 行。请求到此返回 201——不碰 Kafka。
3. `outbox-relay` unit 每个轮询间隔调用 `outbox.Store.Dispatch`：`FOR UPDATE SKIP LOCKED` 取一批未发布事件，持锁逐条经 `outbox.Publisher` 发到 Kafka，全部成功后标记为已发布。
4. `order-consumer` unit（一个 `messaging.Subscriptions`）读到事件，调用 `orderapp.Service.ConfirmOrder`：`Order.Confirm` 推进状态，`Save` 落库。
5. `GET /orders/{id}` 读到 `confirmed`。

## 组合根：Wire 只造依赖，装配用普通 Go 写

注入器 `build`（`wire.go`）只回答一个问题：每个构造函数的参数从哪来。

```go
func build(ctx context.Context, cfg Config, logger *slog.Logger) (*deps, func(), error) {
	wire.Build(
		igniti.NewHealth, // 空的检查注册表；检查项在装配点显式 Register
		newOutboxClock,   // 应用层定义时间端口，组合根提供真实时钟
		// 每个适配器只拿到自己的配置段，不认识整份 Config。
		wire.FieldsOf(new(Config), "HTTP", "Postgres", "Kafka", "Outbox", "Consumer"),
		// 应用层：普通构造函数直接进图，应用层不 import Wire。
		orderapp.NewService, outbox.NewRelay,
		// 适配器各带 ProviderSet；端口到实现的绑定（wire.Bind）写在实现一侧。
		postgres.ProviderSet, kafka.ProviderSet,
		rest.ProviderSet, consumer.ProviderSet,
		newUnits,                    // 各适配器贡献的 unit 在这里显式列出
		wire.Struct(new(deps), "*"), // 装配点要用的句柄
	)
	return nil, nil, nil
}
```

- **适配器自带 ProviderSet**。端口到实现的绑定写在实现一侧：组合根只写 `postgres.ProviderSet`，不需要认识 `*postgres.OrderRepository`；换实现只改这一行。
- **应用层不 import Wire**。应用层的构造函数就是普通函数，由组合根直接放进图。
- **配置按段切分**。每个适配器只定义、只认识自己的配置段，`wire.FieldsOf` 把整份 `Config` 的字段分发给它们；适配器不 import 组合根。
- **unit 用普通 provider 显式列出**。Wire 不能聚合多个同类型的 provider，igniti 也不用命名函数类型去绕——`newUnits` 就是一个手写的切片。
- **注入器的产物是 `deps`**。装配点要用的句柄放进这个纯数据结构：探针用的连接池与集群连接、关停用的 closer、启动日志用的监听地址。其余依赖只存在于图里，没有人从这里“解析”依赖。

wire 是 `go.mod` 里声明的 tool，不需要单独安装。改了注入器或任何 provider 之后：

```bash
go tool wire ./...      # 重新生成 wire_gen.go（生成物要提交）
go tool wire diff ./... # 提交前核对生成物与注入器一致
```

不要用 `go generate`：生成物自带的指令带 `-mod=mod`，在仓库的 `go.work` 下会报错。任何一个 provider 出错，生成物都会按构造的逆序调用已经成功的 provider 的 cleanup。

装配点 `run`（`app.go`）是跨切面决策唯一的地方——探针、关停、units 都在这里显式列出，不进 Wire 图。摘流同理：本示例没有接入服务发现，所以没有 `igniti.WithDrain`；接入时在这里加一行。

```go
func run(ctx context.Context, cfg Config, logger *slog.Logger, opts ...igniti.Option) error {
	d, cleanup, err := build(ctx, cfg, logger)
	if err != nil {
		return err
	}
	defer cleanup() // Wire 的 cleanup 链天然 LIFO，与构造顺序严格相反

	if err := errors.Join(
		d.health.Register("postgres", d.db.Ping),
		d.health.Register("kafka", d.brokers.Ping),
	); err != nil {
		return err
	}
	logger.Info("service starting", "http_addr", d.ln.Addr().String())

	options := []igniti.Option{
		igniti.WithLogger(logger),
		igniti.WithSignals(os.Interrupt, syscall.SIGTERM), // 显式声明监听的信号
		igniti.WithHealth(d.health),                       // Run 负责推进健康状态；readiness 依赖它
		igniti.WithClosers(shutdownClosers(d.brokers, d.publishers)...),
	}
	if cfg.ShutdownTimeout > 0 {
		options = append(options, igniti.WithShutdownTimeout(cfg.ShutdownTimeout))
	}
	// opts 放最后：测试或上层可以覆盖上面的选项（例如传 igniti.WithSignals() 关闭信号监听）。
	options = append(options, opts...)
	return igniti.Run(ctx, d.units, options...)
}
```

`shutdownClosers` 只有一行：返回 `[集群连接, Publishers]`。igniti.Run 按登记的逆序关闭 closer，所以实际是先关 Publishers、再关集群连接——Sender 的关闭错误由它的所有者上报，集群连接只兜底。顺序登记反了不会报错：集群连接会先把 Sender 关掉、拿走它们的关闭错误，Publishers 再关时只返回 nil，一次关停失败就这样被吞掉。所以这个顺序不只写在注释里，还由 `TestShutdownClosesPublishersBeforeBrokers` 用真实的 `igniti.Run` 盯着。

`contrib/builtin/wire` 的 `wire.NewCleanup` 是给“只有一个 `func()` cleanup、又想让它进关停阶段”的资源准备的幂等适配器。本示例里要进关停阶段的资源（Publishers、Brokers）本身就是带 ctx 预算的 closer：直接登记拿得到预算，关停错误也进 `igniti.Run` 的返回值，所以用不上它。

## 照着扩展

| 要加什么 | 改哪里 |
|---|---|
| 一条业务规则 | `domain/order`：改聚合。需要对外发布就再记录一个事件——事件名就是逻辑 topic 名，outbox 与 relay 不用改 |
| 一个用例 | `application/orderapp`：加一个方法，只编排领域对象与端口 |
| 一个 HTTP 接口 | `interfaces/rest`：加 handler 与用例调用；线上的请求/响应形状留在这里 |
| 一种外部存储或驱动 | 应用层声明端口 → `infrastructure/` 下新建适配器包，自带 ProviderSet 与端口绑定 → 注入器加一行 |
| 一个后台任务 | 适配器导出 provider，在 `newUnits` 里列出它的 unit |
| 一种事件 | 配置的 `kafka` 下加同名端点；消费端用 `messaging.SubscribeTyped` 订阅 |

## 配置

`config.go` 的 `Default()` 是“clone 即跑”的默认值；`config.yaml` 是与它逐项一致的样例（`config_test.go` 保证两者不漂移）。

- 合并顺序：`Default()` < 配置文件（环境变量 `CONFIG_FILE` 指定路径）< 环境变量，由 `config.Load` 一次合并成不可变的值。
- 只有带 `env` tag 的键能被环境变量直接覆盖：`HTTP_ADDR`、`SHUTDOWN_TIMEOUT`。其余经配置文件覆盖；文件里的值可以写 `${VAR}` 占位符。
- 未知的键报错：拼错 key 不会静默失效。

### Kafka：命名端点

Kafka 部分是“逻辑 topic 名 → 端点”的 map。字段全部沿用 igniti 的 Kafka 驱动自己的配置类型，不另造一层映射：

```yaml
kafka:
  order.created:            # 键是逻辑 topic 名：领域事件名、outbox 行、订阅引用的都是它
    brokers: ["127.0.0.1:19093"]
    client_id: igniti-example-production
    topic: orders-v1        # 物理 topic 名只在这里出现；由运维预建，程序不会自己建
    producer: {}            # 驱动的 ProducerConfig：零值字段取驱动默认值
    consumer:
      group: order-worker   # 驱动的 ConsumerConfig
  order.created.DLT:        # 死信端点：要有 producer（发死信），这里再加 consumer 巡检
    brokers: ["127.0.0.1:19093"]
    client_id: igniti-example-production
    topic: orders-dlt-v1
    producer: {}
    consumer:
      group: dlq-inspector
```

- `producer` / `consumer` 至少配其一，块内字段由驱动在创建 Sender / Receiver 时校验；连接与认证（`brokers`、`client_id`、`sasl`、`tls`、`dial_timeout`）内联在端点层级。
- `brokers` 相同的端点共享一个集群连接（一个集群一份 Transport），同一集群上各端点的连接配置必须一致。写不同的 `brokers` 即接入多集群，`kafka` 健康检查项会逐个 Ping 所有集群。
- map 里的条目是整体替换的：文件里写了某个端点，就取代默认值里的同名端点，而不是逐字段合并（`config_test.go` 钉住了这个语义）。

## 所有权与关停

| 资源 | 谁创建 | 正常关停时谁关 | 装配中途失败时谁关 |
|---|---|---|---|
| 监听 | `rest.Listen` | HTTP unit 的 Down | Wire cleanup 链（最先创建，最后关闭） |
| PostgreSQL 连接池 | `postgres.Open` | `igniti.Run` 返回后的 Wire cleanup 链 | Wire cleanup 链 |
| Receiver | `infrastructure/kafka` 创建，所有权交给 `consumer.New` | `Subscriptions` 的 Down：先等在途处理，再关闭 Receiver 并提交位点 | 交接前由集群连接兜底关闭；交接后由 `consumer.New` 失败时自己关闭 |
| Publishers（Sender 集合） | `infrastructure/kafka` | closer 阶段 | Wire cleanup 链 |
| Kafka 集群连接 | `infrastructure/kafka` | closer 阶段 | Wire cleanup 链 |

```
停止阶段开始：readiness 立刻变 503
→ 各 unit 并发 Down（共享 shutdown_timeout 预算）
    http-api        优雅关停，等在途请求处理完
    outbox-relay    ctx 取消即退出；没发出去的事件留在 outbox 里
    order-consumer  停止拉取 → 等在途处理（≤ inflight_timeout）→ 关 Receiver 并提交位点
→ closers 逆序（串行，共享 igniti.WithCloseTimeout 预算，默认 5s）：Publishers → 集群连接
→ igniti.Run 返回 → Wire 的 cleanup 链逆序执行：关连接池、关监听
```

- **Wire 的 cleanup 只为装配失败负责**。正常关停时 Publishers、集群连接、Subscriptions 会被关两次：先由 `igniti.Run` 带预算地关，`Run` 返回后 cleanup 链再调一次。它们的 Close 都是幂等的，第二次是 no-op。
- **真实失败不被吞掉**。排空窗口到期、位点提交失败、closer 超时都会出现在 `igniti.Run` 的返回值里；只有 `context.Canceled` 被归一化成正常退出。优雅关停的时间上界是 ShutdownTimeout + CloseTimeout，与 unit 数量无关。
- **停机预算**：`shutdown_timeout` 要盖得住消费端的收尾——`consumer.inflight_timeout`（排空在途处理）加上 `messaging.DefaultReceiverCloseTimeout`（关闭 Receiver 并提交位点，默认 10s），排空窗口里完成的确认才来得及提交。示例取 5s + 10s ≤ 20s。排空窗口到期时仍在途的处理被取消：消息不确认（重启后由 Kafka 重投）、不进死信，unit 的 `Up` 返回 `messaging.ErrInflightTimeout`。

## 投递语义

- **at-least-once**：事件已发到 Kafka、标记已发布的事务却没提交时进程崩溃，这批事件会被再发一次；消费端 `Order.Confirm` 对重复事件幂等。
- **发布失败不丢**：任一条发布失败则整批回滚，relay 下个轮询间隔重试，只记一条 Warn 日志，unit 不停。
- **处理失败重试，耗尽进死信**：`messaging.Retry` + `messaging.DLQErrorHandler` 把重试耗尽的消息发到逻辑名 `order.created.DLT`（配置里对应 `orders-dlt-v1`），死信只巡检记录、不自动重投。死信发不出去时原消息不确认——绝不在死信落盘之前悄悄确认它。
- **保序**：聚合 ID 就是消息键，`OrderByKey` 让同一订单的事件落到同一个处理槽，不同订单之间并发。
- **探针挂在 readiness 上**：数据库或 Kafka 连不上时 readiness 变 503。这是保守默认——希望 Kafka 故障期间继续接单（订单照样落库，事件滞留 outbox），就把 `kafka` 检查移出 readiness。

## 测试

日常的 `go test ./...`（以及仓库的 `mise run test`）**不需要 Docker**，每一层由该层包里的测试覆盖：

- `domain/order`、`application/*`：纯单元测试。relay 用假时钟推进：时间只在测试推进时钟时前进，没有 sleep，也没有轮询等待。同步点和 `schedule`、`testing` 示例里的一样——时钟包装器先把定时器登记进假时钟，再通知测试推进。
- `interfaces/*`：用 `httptest` 与进程内的内存消息驱动测适配器本身，仓储端口换成 `infrastructure/ordermem` 或测试里的桩——例如把处理卡在仓储里，验证排空窗口；或者让三个处理互相等待，验证它们确实在并发运行。
- `infrastructure/*`：配置校验、装配失败这些不碰后端的用例照常跑。
- 组合根：关停顺序用真实的 `igniti.Run` 配两个记录顺序的 closer 来核对；端到端测试只验证装配——readiness 通过 → 下单 → 经 Kafka 确认 → 关停后 `run` 返回 nil。

需要真实 PostgreSQL / Kafka 的用例是选择加入的，默认跳过：

```bash
docker compose up -d
IGNITI_IT_PRODUCTION=1 go test -race ./...
```

需要后端的适配器用例互不干扰：PostgreSQL 的用例每个独占一个空数据库（`internal/testutil` 负责创建与清理），Kafka 的用例共用预建的 topic、只认自己发出的 key。所以各包可以并行跑，也可以和一个正在运行的服务实例共用同一个栈。端到端用例走的是默认配置——共享的 `igniti` 库与 `order-worker` 消费组：它只断言自己那张订单最终被确认，不假设是哪个消费者消费的。

## 规模提示（示例的边界）

- **建表**：启动期用幂等的 `CREATE TABLE IF NOT EXISTS`，为了“clone 即跑”不引入迁移框架。真实项目换成显式的迁移工具（golang-migrate、goose 等），在部署流程里先于服务执行：多实例同时首启可能撞上并发 DDL，服务账号也不该拿到 DDL 权限。
- **relay 吞吐**：发布在持锁事务内逐条进行，单实例吞吐约等于每个轮询间隔投出一批。需要更高吞吐时改“先标记再发布”或引入 CDC（Debezium 等）。
- **outbox 表只增不删**：示例不清理已发布的行，真实项目要定期归档。
- **日志**：`main` 用文本 handler 直接写 stderr；需要 JSON 或关停时刷出的保证，换成 `contrib/builtin/log`（见 `web` 示例）。
