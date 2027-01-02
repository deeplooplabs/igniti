# start：装配层（contrib/start）+ 各模块 starter

演示怎么用 `contrib/start` 把一个服务启动时要写的那套样板收成几行：加载配置、登记一组 provider，
日志、健康注册表、关停预算按配置建好，各模块的连接由装配层按配置段构造，业务组件用普通构造函数拼装，
调用顺序由依赖关系决定。clone 下来就能跑——数据库是示例自带的内存驱动，不需要任何外部服务，
而连接池、健康检查、优雅关停走的都是真实流程。

```
main.go                 装配点：start.New（登记 provider）→ Run
internal/appconfig/     配置：start.Config 内嵌在 orbit 段里，各 starter 的段并列声明
internal/kvdriver/      示例专用的内存 database/sql 驱动
internal/kv/            业务组件：KV 存储，从 sql starter 的产物里按名字取库
internal/api/           业务 HTTP 接口：根 handler 是依赖图里的一个产物
internal/ops/           运维端口：手写的一个 starter
```

## 运行

在本目录（或仓库任意子目录，自动识别根目录 `go.work`）执行：

```bash
go run .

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
| 业务 `18085` | `GET /healthz/live`、`GET /healthz/ready` | 由 `contrib/web/start` 挂载；就绪探针逐项报告每个库：`{"status":"ok","checks":{"db.archive":"ok","db.main":"ok"}}` |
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

应用把 `start.Config` 内嵌进自己的 `orbit` 段。各 starter 的段在同一个结构体里并列声明
（[`internal/appconfig/config.go`](./internal/appconfig/config.go)）；加载仍是 `contrib/config`，
严格解码、环境变量覆盖都不变。本目录的 `config.yaml` 与 `appconfig.Default()` 逐字段相同，有测试盯着两边一起改。

```yaml
orbit:
  logging: {level: info, format: text}   # 装配层：日志、健康、四个关停预算直接写在 orbit 下
  health: {check_timeout: 1s}
  drain_timeout: 0s
  ...
  data:
    database:                            # contrib/sql/start：键是库名，业务代码按它取库
      main: {driver: example-kv, dsn: start-example-main, pool: {max_open_conns: 4, max_idle_conns: 2}}
      archive: {driver: example-kv, dsn: start-example-archive, pool: {max_open_conns: 2}}
  server:
    http:                                # contrib/web/start
      addr: 127.0.0.1:18085
      middlewares: [{request_id: true}, {access_log: true}, {recover: true}, {max_body: {limit: 65536}}]
  ops: {addr: 127.0.0.1:19096}           # internal/ops：示例里手写的一个 starter

api: {greeting: hello, orbit}             # 应用自己的段
```

- **配置段按类型查找**：字段类型就是那个 starter 的 `Config`，应用把整份配置交给 `start.New`，
  不必再指一次它在哪一层；每一段必须恰好一处，缺了在构造任何东西之前就报错。
- **时长字段写 0 = 用内核默认值**（结构体字段区分不了“没写”与“写了 0”）；要显式的零预算，用 `Run` 的内核选项覆盖。
- **`middlewares` 不写用默认链，显式写 `[]` 一个都不装。**
- **映射不参与环境变量覆盖**：`contrib/config` 只按 env tag 覆盖 struct 字段，进不了 map——库名和每个库的字段都一样。DSN 这类机密在 YAML 里用 `${VAR}` 占位符引用环境变量。
- 往服务里加一个 starter，就是在 `Orbit` 里并列加一段（类型是它的 `Config`）、在 `config.yaml` 里加几行、在 `start.Provide` 里登记它的构造函数。

## 装配：登记 provider

[`main.go`](./main.go) 的 `run`，两步：登记 provider → Run。
没有任何一步需要写“建日志器、建 Health、挑内核选项、排 closer 顺序”，也没有一行去 New 一个组件：

```go
boot, abort, err := start.New(ctx, cfg, start.Provide( // 整份配置 + 登记要用哪些 provider
	ops.New,                                                 // 运维端口：示例手写的 starter
	sqlstart.New,                                            // 数据库连接池
	start.Value([]sqlstart.Option{sqlstart.WithLogging()}), // 要定制就用一个 []Option 的 provider 带上选项
	kv.New,                                                  // 业务组件：KV 存储
	api.NewHandler,                                          // 业务路由的根 handler
	webstart.New,                                            // 业务端口：http.Handler 参数接住根 handler
))
if err != nil {
	return err                                            // 端口冲突、数据库连不上都在这一行报错
}
defer abort()                                            // 没走到 Run 时逆序回滚；Run 之后只负责最后一次刷日志

boot.Logger().Info("service starting",                  // 产物用 start.Resolve 取
	"http_addr", start.Resolve[*webstart.Server](boot).Addr(),
	"ops_addr", start.Resolve[*ops.Server](boot).Addr())

return boot.Run(opts...)
```

- **应用不构造组件。** 装配层在配置里按类型找到每个 provider 的配置段，注入参数、逐个调用。
  `Build` 在 `start.New` 的调用栈里同步执行，所以端口冲突、数据库连不上、配置写错在 `New` 这一行
  就报错，已建好的资源由 `New` 逆序回滚，不带病启动。
- **调用顺序由依赖关系决定**：`webstart.New` 的根 handler 来自 `api.NewHandler`，`api.NewHandler`
  要 `kv.New` 的产物，`kv.New` 要 `sqlstart.New` 的产物；彼此没有依赖的按登记顺序。
  这个顺序也决定回滚顺序与收尾顺序（见下）。
- **provider 交出的 `func()` 是它的收尾**，装配层登记进收尾表：`kv.New` 在 `sqlstart.New` 之后构造，
  它的收尾因此先于连接池执行——`Store.Close` 要写库，这个顺序是它成立的前提。
- **starter 的产物用 `start.Resolve` 取**（`start.Resolve[*webstart.Server](boot)`）；
  业务组件之间的依赖用构造函数参数传递，加组件就是加 provider。

## 收尾顺序

所有收尾都按登记的逆序执行：

1. 收到信号：摘流（没有登记摘流动作，直接过）→ 并发停 unit（两个 HTTP 服务：停止接新连接、等在途请求）。
2. 关资源阶段，按登记的逆序：`Store.Close`（使用统计落库）→ 业务监听 → `db.main`、`db.archive`（连接池）→ ops 监听。
   两个监听在 unit 停止时标准库已经关过，登记的 closer 再关只是兜底（拿到 `net.ErrClosed`，视为成功）。
3. 日志刷出恒为最后一个动作。

`Store.Close` 要写主库，所以它必须跑在连接池关闭之前——依赖关系让 `kv.New` 在 `sqlstart.New` 之后
构造、它的收尾先执行，这正是这个顺序成立的原因。测试用这一点核对顺序：关停后检查主库里的使用统计行，
写不进去就是顺序错了。

装配失败时是同一张表的整体回滚（`abort`）：业务端口被占时，`start.New` 当场失败，在它之前建好的
连接池与 ops 监听被它逆序关掉，不带病启动。

## 写一个自己的 starter

orbit 没有为运维端口提供 starter，[`internal/ops/ops.go`](./internal/ops/ops.go) 手写了一个，连注释不到一百行，
这就是给任何模块补一个 starter 的全部样子——官方 starter 与第三方 starter 是同一个入口，
装配层不需要为此改一行：

```go
// New 是构造函数：只存配置、不做 I/O；Build 做校验、建资源、登记。配置段的类型由参数类型定下来。
func New(cfg Config, b *start.Bootstrap) (*Server, error) {
	s := newServer(cfg)
	if err := s.Build(b.Context(), b); err != nil {
		return nil, err
	}
	return s, nil
}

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
```

契约的要点：

- 构造函数只存配置、不做 I/O；`Build` 做校验、建资源、登记，在 `New` 的调用栈里同步执行、尊重 ctx 的取消。
- 共用的东西向 `Builder` 要：日志器、健康注册表、日志级别的动态来源。`/loglevel` 接的就是 `b.LevelVar()`，
  它就是应用日志的级别，应用不必再传一个进来。
- 建好的资源当场用 `Builder.Closer` 登记，不自己回滚（回滚只有 `Abort` 一个入口）。
- 登记进 `start.Provide` 与官方 starter 用法一致：需要定制就再登记一个 `[]Option` 的 provider（`start.Value`）。

## 测试

```bash
go test -race ./...
```

端到端场景在 [`internal/exampletest`](./internal/exampletest/exampletest.go)：
走一遍全部接口后优雅关停并核对收尾顺序；业务端口被占时当场失败并回滚；配置漏了一个库时在装配期报错。

`_examples/web` 是手工从零接线（不经装配层）的版本。可以对照着看装配层省掉了哪些样板。
`_examples/clean-arch` 是同一套装配层用在带外部依赖的服务上的样子：PostgreSQL、Kafka，
sql / kafka / web 三个 starter 与订阅型适配器进同一张依赖图。