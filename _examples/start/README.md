# start：装配层（contrib/start）+ 各模块 starter，手工装配与 Wire 进图两种形态

演示怎么用 `contrib/start` 把一个服务启动时要写的那套样板收成几行：加载配置、声明要用哪些 starter，
日志、健康注册表、关停预算按配置建好，各模块的连接由装配层按配置段构造，业务组件用普通构造函数拼装。
clone 下来就能跑——数据库是示例自带的内存驱动，不需要任何外部服务，而连接池、健康检查、优雅关停走的都是真实流程。

同一个服务提供两种装配形态，配置、业务组件、接口是同一份代码，只有装配点不同：

| 目录 | 形态 | 装配点 |
|---|---|---|
| 根目录 | 手工装配 | [`main.go`](./main.go) 的 `run`：`start.New`（声明 starter）→ 业务构造函数 → `Run` |
| [`wire/`](./wire/) | Google Wire，Bootstrap 进依赖图 | [`wire/main.go`](./wire/main.go) 的 `run` + [`wire/wire.go`](./wire/wire.go) 的注入器 |

```
main.go                 手工装配点
wire/                   Wire 装配点（main.go 装配、wire.go 注入器、wire_gen.go 生成物）
internal/appconfig/     配置：start.Config 内嵌在 orbit 段里，各 starter 的段并列声明
internal/kvdriver/      示例专用的内存 database/sql 驱动
internal/kv/            业务组件：KV 存储，从 sql starter 的产物里按名字取库
internal/api/           业务 HTTP 接口
internal/ops/           运维端口：手写的一个 starter
```

## 运行

在本目录（或仓库任意子目录，自动识别根目录 `go.work`）执行：

```bash
go run .                # 手工装配形态
go run ./wire           # Wire 形态，行为相同

# 优先级：代码默认值 < 配置文件 < 环境变量
CONFIG_FILE=config.yaml go run .
# Windows PowerShell:
# $env:CONFIG_FILE="config.yaml"; go run .

# 环境变量覆盖（env tag 写在结构体字段上，没有配置文件也能用）
ORBIT_SERVER_HTTP_ADDR=127.0.0.1:8081 EX_START_GREETING="hi there" go run .
```

## 端口与端点

| 端口 | 端点 | 说明 |
|---|---|---|
| 业务 `18085` | `GET /hello` | 返回 `{"message": "<greeting>"}`，响应头带 `X-Request-Id` |
| 业务 `18085` | `GET /kv/{key}` | 返回 `{"key","value","source"}`；主库没有的键由归档库兜底，`source` 说明来自哪个库；两处都没有返回 404 Problem |
| 业务 `18085` | `PUT /kv/{key}` | 请求体 `{"value": "..."}`，严格解码（空体、非法 JSON、未知字段、空值都是 400），成功返回 204 |
| 业务 `18085` | `GET /healthz/live`、`GET /healthz/ready` | 由 `contrib/web/starter` 挂载；就绪探针逐项报告每个库：`{"status":"ok","checks":{"db.archive":"ok","db.main":"ok"}}` |
| 运维 `19096` | `GET /version`、`PUT/GET /loglevel`、`/debug/pprof/*` | 只绑回环；`/loglevel` 改的是应用日志的级别 |

```bash
curl -i http://127.0.0.1:18085/hello                      # 观察响应头 X-Request-Id
curl http://127.0.0.1:18085/healthz/ready
curl http://127.0.0.1:18085/kv/lang -X PUT -H 'Content-Type: application/json' -d '{"value":"gopher"}'
curl http://127.0.0.1:18085/kv/lang                      # {"key":"lang","value":"gopher","source":"main"}
curl -i http://127.0.0.1:18085/kv/nope                   # 404 application/problem+json

curl http://127.0.0.1:19096/version
curl "http://127.0.0.1:19096/loglevel?level=debug" -X PUT   # 之后每个请求多出两行 "sql: prepare" / "sql: query" 的 Debug 日志
```

然后按 `Ctrl+C`（或 `kill -TERM <pid>`）观察关停顺序，见下文“收尾顺序”。

## 配置：结构体就是配置文件的形状

应用把 `start.Config` 内嵌进自己的 `orbit` 段，各 starter 的段在同一个结构体里并列声明
（[`internal/appconfig/config.go`](./internal/appconfig/config.go)）；加载仍是 `contrib/config`，
严格解码、环境变量覆盖都不变。本目录的 `config.yaml` 与 `appconfig.Default()` 逐字段相同，有测试盯着两边一起改。

```yaml
orbit:
  logging: {level: info, format: text}   # 装配层：日志、健康、四个关停预算直接写在 orbit 下
  health: {check_timeout: 1s}
  drain_timeout: 0s
  ...
  data:
    database:                            # contrib/sql/starter：键是库名，业务代码按它取库
      main: {driver: example-kv, dsn: start-example-main, pool: {max_open_conns: 4, max_idle_conns: 2}}
      archive: {driver: example-kv, dsn: start-example-archive, pool: {max_open_conns: 2}}
  server:
    http:                                # contrib/web/starter
      addr: 127.0.0.1:18085
      middlewares: [{request_id: true}, {access_log: true}, {recover: true}, {max_body: {limit: 65536}}]
  ops: {addr: 127.0.0.1:19096}           # internal/ops：示例里手写的一个 starter

api: {greeting: hello, orbit}             # 应用自己的段
```

- **starter 的配置段按类型查找**：字段类型就是那个 starter 的 `Config`，应用把整份配置交给 `start.New`，
  不必再指一次它在哪一层；每一段必须恰好一处，缺了在构造任何东西之前就报错。
- **时长字段写 0 = 用内核默认值**（结构体字段区分不了“没写”与“写了 0”）；要显式的零预算，用 `Run` 的内核选项覆盖。
- **`middlewares` 不写用默认链，显式写 `[]` 一个都不装。**
- **映射不参与环境变量覆盖**：`contrib/config` 只按 env tag 覆盖 struct 字段，进不了 map——库名和每个库的字段都一样。DSN 这类机密在 YAML 里用 `${VAR}` 占位符引用环境变量。
- 往服务里加一个 starter，就是在 `Orbit` 里并列加一段（类型是它的 `Config`）、在 `config.yaml` 里加几行、在 `start.With` 里声明它。

## 手工装配：三步

[`main.go`](./main.go) 的 `run`，没有任何一步需要写“建日志器、建 Health、挑内核选项、排 closer 顺序”，
也没有一行去 New 一个 starter：

```go
boot, abort, err := start.New(ctx, cfg, start.With(     // 整份配置 + 声明要用哪些 starter
	ops.Starter,
	sqlstarter.Starter.With(sqlstarter.WithLogging()),   // 要定制就用 starter 自己的 With 带上选项
	webstarter.Starter,
))
if err != nil {
	return err                                            // 端口冲突、数据库连不上都在这一行报错
}
defer abort()                                            // 没走到 Run 时逆序回滚；Run 之后只负责最后一次刷日志

store, closeStore, err := kv.New(sqlstarter.Starter.Get(boot), boot.Logger()) // 业务组件：普通构造函数
if err := boot.Attach(closeStore, err); err != nil {                       // 收尾登记在 starter 之后 → 逆序时先执行
	return err
}
api.Mount(webstarter.Starter.Get(boot).Mux(), cfg.API, store, boot.Logger()) // 路由注册在 starter 的路由器上

return boot.Run(opts...)
```

- **应用不构造 starter。** 装配层在配置里按类型找到每个 starter 的 `Config` 段，调它的构造函数、把声明时带的选项
  作用上去、再调它的 `Build`。`Build` 在 `start.New` 的调用栈里同步执行，所以端口冲突、数据库连不上、配置写错
  在 `New` 这一行就报错，已建好的资源由 `New` 逆序回滚，不带病启动。
- **声明的顺序就是启用顺序**，它决定了回滚顺序与收尾顺序（见下）。
- **starter 的产物用 `Get` 取**（`sqlstarter.Starter.Get(boot)`、`webstarter.Starter.Get(boot)`）；
  业务组件之间的依赖用普通构造函数参数传递，Bootstrap 不是 DI 容器。

## Wire 装配：Bootstrap 进依赖图

[`wire/`](./wire/) 与手工形态相比少掉的是“接线”本身：没有一行 New 一个业务组件、取一次 starter 的产物、登记一个收尾——
业务组件的构造、产物的传递、收尾的登记都由 provider 之间的依赖关系决定，加组件就是加 provider。

```go
func initialize(ctx context.Context, cfg appconfig.Config) (*deps, func(), error) {
	wire.Build(
		wire.Bind(new(any), new(appconfig.Config)), // start.New 收应用的整份配置，参数类型是 any
		start.New, startOptions, // Bootstrap 在图里；New 是可变参数，所以要一个 []start.Option 的 provider
		start.Logger,            // 投影：业务构造函数要的 *slog.Logger 取自 Bootstrap
		wire.FieldsOf(new(appconfig.Config), "API"), // 业务组件只拿到自己的配置段
		...
		ops.Provide, sqlstarter.Provide, // 把已声明的 starter 的产物投影出来
		webstarter.Provide,              // 需要业务产物（根 handler）的 starter 经 Provide 启用
		kv.New, api.NewHandler,          // 业务组件：普通构造函数直接进图
		wire.Struct(new(deps), "*"),
	)
	return nil, nil, nil
}

// startOptions：不需要业务产物的 starter 声明在这里，与手工装配的 start.With 是同一行代码。
func startOptions() []start.Option {
	return []start.Option{start.With(ops.Starter, sqlstarter.Starter.With(sqlstarter.WithLogging()))}
}

d, cleanup, err := initialize(ctx, cfg)
if err != nil {
	return err // 生成物已按构造的逆序回滚；start.New 的 cleanup 在链的最末，Bootstrap 也一并回滚
}
d.Boot.Cleanup(cleanup) // 注入器的 cleanup 交给 Bootstrap，不要再 defer 它
return d.Boot.Run(opts...)
```

几条约定：

- **`deps` 的第一个字段写 `Boot *start.Bootstrap`**：Wire 按字段顺序构造依赖，Bootstrap 因此最先建、最后回滚。
- **不需要业务产物的 starter 声明在 `startOptions` 里**（与手工装配同一个 `start.With`），在 `start.New` 里启用；
  业务 provider 要用它的产物时，由 starter 自己的 `Provide`（`ops.Provide`、`sqlstarter.Provide`）投影出来，不带定制时幂等。
- **需要业务产物的 starter 经 `Provide` 启用**（`webstarter.Provide` 要业务产出的根 handler）。
  用了 `Provide` 启用的 starter 不要再声明进 `start.With`：定制只在第一次启用时生效，两处都写会报错。
- **业务 provider 返回 `(T, func(), error)` 时，func 就是它的收尾**，Wire 把它并进注入器的 cleanup 链。
- **注入器的 cleanup 用 `Boot.Cleanup` 登记进 Bootstrap**，不要像手工装配那样 `defer cleanup()`：
  登记之后它跑在内核的关资源阶段、排在全部 starter 资源之前；`defer` 则要等到 `Run` 返回之后，那时连接池已经关了。
- **装配失败由生成物负责回滚**：`initialize` 返回 error 时不要再调 `cleanup()`（此时它是 nil）。
- starter 的启用先后：声明在 `start.With` 里的按书写顺序，经 `Provide` 启用的由依赖关系决定，本例是 ops → sql → web（见 `wire_gen.go`）。

改动 `wire/wire.go` 或任何 provider 之后重新生成（wire 是 go.mod 里声明的 tool，不需要单独安装）：

```bash
go tool wire ./...           # 不要用 go generate：生成物自带的指令带 -mod=mod，在仓库的 go.work 下会报错
go tool wire diff ./...      # 提交前确认生成物与注入器一致；wire_gen.go 要提交
```

## 收尾顺序

所有收尾都按登记的逆序执行，手工与 Wire 两种形态得到同一个顺序：

1. 收到信号：摘流（没有登记摘流动作，直接过）→ 并发停 unit（两个 HTTP 服务：停止接新连接、等在途请求）。
2. 关资源阶段，按登记的逆序：`Store.Close`（使用统计落库）→ 业务监听 → `db.main`、`db.archive`（连接池）→ ops 监听。
   两个监听在 unit 停止时标准库已经关过，登记的 closer 再关只是兜底（拿到 `net.ErrClosed`，视为成功）。
3. 日志刷出恒为最后一个动作。

`Store.Close` 要写主库，所以它必须跑在连接池关闭之前——这正是把业务收尾“登记在 starter 之后”的原因。
测试用这一点核对顺序：关停后检查主库里的使用统计行，写不进去就是顺序错了。

装配失败时是同一张表的整体回滚（`Abort`）：业务端口被占时，`start.New` 当场失败，在它之前建好的连接池与 ops 监听
被它逆序关掉，不带病启动。

## 写一个自己的 starter

orbit 没有为运维端口提供 starter，[`internal/ops/ops.go`](./internal/ops/ops.go) 手写了一个，连注释不到一百行，
这就是给任何模块补一个 starter 的全部样子——官方 starter 与第三方 starter 是同一个入口，装配层不需要为此改一行：

```go
// 包里声明一个 Starter：名字、构造函数、Build 方法。配置段的类型由构造函数的参数类型定下来。
var Starter = start.NewStarter("ops", newServer, (*Server).Build)

func (s *Server) Build(ctx context.Context, b start.Builder) error {
	ln, err := net.Listen("tcp", addr) // 建资源；失败直接返回 error
	if err != nil {
		return fmt.Errorf("ops: listen %s: %w", addr, err)
	}
	if err := b.Closer(&listenerCloser{ln: ln}); err != nil { // 资源一建好就登记：之后的步骤再失败，回滚时会关它
		_ = ln.Close()
		return err
	}
	return b.Unit("ops", orbithttp.New(srv, ln)) // 登记 unit，交给 Run 并发启动
}

func Provide(b *start.Bootstrap) (*Server, error) { // Wire 的 provider：启用 starter
	return Starter.Enable(b)
}
```

契约的要点：

- 构造函数只存配置、不做 I/O；`Build` 做校验、建资源、登记，在启用的调用栈里同步执行、尊重 ctx 的取消。
- 共用的东西向 `Builder` 要：日志器、健康注册表、日志级别的动态来源。`/loglevel` 接的就是 `b.LevelVar()`，
  它就是应用日志的级别，应用不必再传一个进来。
- 建好的资源当场用 `Builder.Closer` 登记，不自己回滚（回滚只有 `Abort` 一个入口）。
- 用法与官方 starter 一致：手工装配是 `start.With(ops.Starter)`，Wire 是 `ops.Provide`。

## 测试

```bash
go test -race ./...
```

两种装配形态跑同一组端到端场景（在 [`internal/exampletest`](./internal/exampletest/exampletest.go)）：
走一遍全部接口后优雅关停并核对收尾顺序；业务端口被占时当场失败并回滚；配置漏了一个库时在装配期报错。

`_examples/web` 是手工从零接线（不经装配层）的版本，可以对照着看装配层省掉了哪些样板。
`_examples/clean-arch` 是同一套装配层用在带外部依赖的服务上的样子：PostgreSQL、Kafka 与 Wire 进图，
sql / kafka / web 三个 starter 进同一张依赖图，订阅型适配器在 starter 的产物上挂 handler。
