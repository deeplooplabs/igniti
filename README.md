# igniti

精简、现代、无黑魔法的 Go 应用开发框架 —— `lynx` 的继任者。

**先构造，后运行**：会跑的东西是 `Unit`，被关的东西是 `Closer`，探针状态是 `Health`，发生的事是 `Event`；`igniti.Run` 只做监督、状态与关停编排，不碰业务。

> 状态：核心、常用 `contrib` 与 `_examples/` 下 8 个场景示例均已实现，统一通过 `bash scripts/test.sh -race` 验证；尚未覆盖的规划项见 [docs/COVERAGE.md](docs/COVERAGE.md)。

## 设计原则

1. **局部可推理优先于少写代码。** 健康检查、摘流动作、资源关闭、事件 sink 全部显式注册，没有"怕你忘所以替你做"的自动报名；没有 `App` / `Plan` 对象，装配就是普通 Go 代码。
2. **命名即承诺。** 类型名不许诺没实现的能力：`Run` 返回 `nil` 只表示自然完成，不承诺"已就绪"（端口就绪靠提前 `net.Listen`，业务就绪由 `Health` 表达）。
3. **构造期依赖走参数/闭包，调用期数据走 `context.Context`。** 不把 `Publisher` / DB / Config / Logger 塞进 ctx；框架不提供 logger-in-ctx。
4. **框架是库，不是容器。** 入口是普通函数调用 `igniti.Run(ctx, units, opts...)`，控制权始终在 `main` / `run()` 手里；没有全局实例。
5. **零隐式环境读取。** 核心不读 `os.Args`、不搜当前目录配置文件、不调用 `slog.SetDefault`、不设全局 OTel provider；配置由 `contrib/config` 显式加载或由你自己解析。

## 核心模型

| 概念 | API | 契约 |
|---|---|---|
| `Unit` | `Run(ctx) error` / `Shutdown(ctx) error` | `Run` 阻塞运行（ctx 由框架取消）；每个 unit 的 `Shutdown` 恰好调用一次，其 ctx 永不取消、只带 deadline，且可与 `Run` 并发安全交错。`UnitFunc` / `NewUnit` / `Named` 提供便捷构造 |
| `Closer` | `Close(ctx) error` | 被动资源：全部 unit 停止后按注册逆序（LIFO）关闭，共享 `CloseTimeout` 预算 |
| `Health` | `NewHealth`、`Add(name, check)`、`State`、`Check(ctx)`、`Report(ctx)` | 显式注册检查项；状态单向 `Starting → Running → Draining`；`Check` 并发执行全部检查并返回带名字前缀的聚合错误 |
| `Event` | 9 种 `EventKind`、`Event{Kind, Unit, Err, Time}`、`WithEvents(sinks...)` | 同步串行调用 sink（框架不会并发触碰同一 sink），`EventAppExited` 发出后封口；即使不注册 sink，框架仍按生命周期节点打结构化 `slog`（固定 attr：`igniti.event` / `unit` / `err`） |
| `Run` | `Run(ctx, units, opts...) error` | 唯一入口。关停顺序：摘流（drain）→ 取消 workCtx 并并发 `Shutdown` → 有界等待 `Run` 退出 → LIFO `Close`；返回聚合错误 |

**常用选项**（默认值只在未传时生效；超时类选项 `d >= 0` 均生效，显式 `0` 表示零预算/零等待，负数忽略）：

| 选项 | 说明（默认值） |
|---|---|
| `WithLogger` / `WithHealth` | 注入 `*slog.Logger`（默认 `slog.Default()`）/ `*Health` |
| `WithDrain(fns...)` | 摘流动作：优雅关停与自然完成路径都会执行，异常失败时跳过 |
| `WithDrainTimeout` / `WithDrainFuncTimeout` | 负载均衡传播等待窗口（默认 `0`）/ drain 函数执行预算（默认 `3s`），两者并行不叠加 |
| `WithShutdownTimeout` / `WithCloseTimeout` | 停止阶段预算（默认 `10s`）/ 关资源阶段预算（默认 `5s`） |
| `WithClosers(cs...)` | 注册被动资源，LIFO 关闭 |
| `WithEvents(sinks...)` | 注册生命周期事件 sink（不得阻塞） |
| `WithSignals(sigs...)` | 监听信号，默认 `SIGINT` / `SIGTERM`；显式传空参 `WithSignals()` 关闭内建信号处理 |

完整状态机、事件顺序、错误归一化与内核准入标准见 [docs/DESIGN.md](docs/DESIGN.md)。

## 快速开始

一个可直接运行的最小 HTTP 服务：日志接线、提前监听、健康探针、中间件链、摘流窗口与关停时刷出日志。上面这段的完整版本见 [`_examples/web`](_examples/web/)：在同样的 web 与 log 接线之外，多了 `contrib/config` 显式加载配置、`POST /echo` 的严格解码和独立运维端口。

```go
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"syscall"
	"time"

	"github.com/deeplooplabs/igniti"
	ignitihttp "github.com/deeplooplabs/igniti/contrib/builtin/http"
	ignitilog "github.com/deeplooplabs/igniti/contrib/builtin/log"
	"github.com/deeplooplabs/igniti/contrib/web"
)

const listenAddr = "127.0.0.1:8080"

func main() {
	if err := run(context.Background()); err != nil {
		slog.Error("application exited", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	logger, flush, err := newLogger()
	if err != nil {
		return err
	}

	// 提前绑定端口：冲突在 Run 之前同步暴露，ln.Addr() 立即可知。
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", listenAddr, err)
	}

	// 显式注册健康检查；状态由 igniti.Run 自动流转（Starting → Running → Draining）。
	h := igniti.NewHealth()
	if err := h.Add("self", func(context.Context) error { return nil }); err != nil {
		return err
	}

	mux := http.NewServeMux()
	web.MountHealth(mux, h) // 挂 GET /healthz/live 与 GET /healthz/ready
	mux.HandleFunc("GET /hello/{name}", func(w http.ResponseWriter, r *http.Request) {
		logger.InfoContext(r.Context(), "request", "name", r.PathValue("name"))
		_ = web.JSON(w, http.StatusOK, map[string]string{"hello": r.PathValue("name")})
	})
	handler := web.Chain(mux, // 第一个中间件最外层、最先执行
		web.RequestID(),
		web.AccessLog(logger),
		web.Recover(logger),
		web.MaxBody(1<<20),
		web.Timeout(10*time.Second),
	)
	srv, err := web.NewServer(handler)
	if err != nil {
		return err
	}

	return igniti.Run(ctx,
		[]igniti.Unit{igniti.Named("http", ignitihttp.New(srv, ln))},
		igniti.WithLogger(logger),
		igniti.WithHealth(h),
		igniti.WithDrainTimeout(5*time.Second),
		igniti.WithClosers(ignitilog.Closer{F: flush}), // 全部 unit 停止后刷出日志
		igniti.WithSignals(os.Interrupt, syscall.SIGTERM),
	)
}

func newLogger() (*slog.Logger, ignitilog.Flushable, error) {
	h, flush, err := ignitilog.NewHandler(ignitilog.StdlibJSON, ignitilog.Config{
		Level:  "info",
		Writer: os.Stderr,
	})
	if err != nil {
		return nil, nil, err
	}
	return slog.New(ignitilog.NewAttrsHandler(h)), flush, nil
}
```

日志后端可互换：把 build 从 `ignitilog.StdlibJSON` 换成 [`contrib/log-zap`](contrib/log-zap/) 的 `ignitizap.JSON` 或 [`contrib/log-zerolog`](contrib/log-zerolog/) 的 `ignitizerolog.JSON`，其余接线（`LevelVar`、`Flushable`、`Closer{F: flush}`）不变。

## 模块一览

仓库按依赖边界拆成多个 module，**module path 严格等于目录路径**，合并或拆分不改变 import 路径。`go.work` 只用于本地联调（`use` + 带版本号的 `replace`），任何 `go.mod` 里都不写 `replace`。

### 核心与 `contrib/builtin` 扩展 module

| 路径 | 依赖 | 内容 |
|---|---|---|
| `igniti`（根目录） | 仅标准库（不 import `net/http`、`encoding/json`） | 核心模型、`Run` 与选项；`ignititest/` 测试配套（`Run` / `Logger` / `Events` 记录器） |
| `contrib/builtin` | 仅核心（零第三方） | 核心扩展 module，包含以下薄适配/小工具包 |
| `contrib/builtin/http` | 标准库（不 import 核心） | `http.New(srv, ln) *Unit`：`*http.Server` → `Unit` 适配（包名 `http`，`Shutdown` 预算兜底 `Close`） |
| `contrib/builtin/health` | 核心 | `LivenessHandler` / `ReadinessHandler`：JSON 探针，含逐项 `checks` map，检查预算默认 `2s`；`ReadinessHandler` 返回 `(http.Handler, error)` |
| `contrib/builtin/log` | 标准库（不 import 核心） | `Config` + `NewHandler`、`StdlibJSON`/`StdlibText`、`ParseLevel`、`Flushable`、`Closer{F}`（结构化满足 `igniti.Closer`）、`WithAttrs`/`AttrsFrom`/`NewAttrsHandler`（请求级 attrs）。显式配置、零隐式环境读取、不调 `slog.SetDefault`、无 logger-in-ctx；不做 Multi/Redact/Buffered/Sample。`Flushable` 按 Writer 能力适配，`*os.File` 只对普通文件 fsync（管道 / 终端上无物可刷，视为成功） |
| `contrib/builtin/ordered` | 标准库 | `ordered.New(name, units...)`：顺序启动（前一个 `Ready()` 后再启动下一个）、逆序 `Shutdown` |
| `contrib/builtin/debug` | 标准库 | `debug.New(opts...)`：私有 mux 上的 pprof、`GET/PUT /loglevel`（直接操作 `slog.LevelVar`）、`GET /version` |
| `contrib/builtin/wire` | 标准库 | `wire.NewCleanup(fn)`：幂等 cleanup → `Closer` 适配，不接管生命周期 |
| `contrib/builtin/clock` | 标准库（不 import 核心） | 时间接缝 `Clock` 接口、`Real()` 与公开 `Fake`（`NewFake(t)` / `Advance` / `Set`）：生产注入 `Real()`，测试注入 Fake 确定性推进时间，不 sleep |

### 独立 module

| 路径 | 第三方依赖 | 内容 |
|---|---|---|
| `contrib/config` | `yaml.v3` | 静态 `Load[T]`（默认值 < YAML 文件 < 环境变量：`env:"APP_X"` tag 覆盖键 + YAML 值内 `${VAR}` / `${VAR:-默认值}` 占位符）与动态 `Store[T]` 原子快照 + `OnChange`、`WatchUnit` / `NewFileSource` / `YAMLDecoder` |
| `contrib/messaging`（含 `memory` 子包） | 无（不 require 核心） | `Topic`（逻辑/物理固定双参）、`Publishers`/`Publisher`、`Subscriptions`（本身即 `Unit`）、`Sender`/`Receiver` 泵 SPI、Ack 协议 + `Retry`/`ErrorHandler`/`DLQ`、`SubscribeTyped`/`HandleTyped`、取消后等在途的 `WithInflightTimeout`；`memory` 为与 Kafka 同构的内存驱动 |
| `contrib/messaging-kafka` | `segmentio/kafka-go` + 本地 `messaging` | 包名 `kafka`：显式 `Broker`（共享 Transport，`Close(ctx)` / `Ping(ctx)`）、`Broker.NewSender` / `NewReceiver`、连续前缀位点同步提交与关停前 Flush；消费者不主动建 topic |
| `contrib/grpc` | `google.golang.org/grpc` | 包名 `grpc`：`New(srv, ln) *Unit`，`Serve` / `GracefulStop`，预算耗尽强制 `Stop` |
| `contrib/schedule` | `robfig/cron/v3` + 本地 `builtin` | `Scheduler` 本身即 `Unit`：`Cron` / `Every`、`WithExclusive`、`WithTaskTimeout`、`WithLock`、取消后等在途的 `WithInflightTimeout`；任务 ctx 随 `Run` 取消 |
| `contrib/registry` | 本地 `builtin` | `Registrar` 本身即 `Unit` + `Deregister(ctx)` 摘流动作，`Backend`/`Discovery`/`Watcher` 接口与 `NewMemory` 内存实现 |
| `contrib/cluster` | 本地 `builtin` | `Singleton` 本身即 `Unit`：每任期全新调用 `term(termCtx)`，丢租约先取消并 join 任期再竞选；`Elector`/`Lease` 接口与 `NewMemoryElector` |
| `contrib/web` | 本地 `builtin` + 核心 | web 开发的主要扩展，独立成 module 以便后续按需引入依赖：标准 `func(http.Handler) http.Handler` 中间件链（`RequestID` / `AccessLog` / `Recover` / `MaxBody` / `Timeout`）、`JSON`/`Decode`/RFC 9457 `Problem`/`Handle`/`ErrorMapper`、安全默认值的 `NewServer`（负超时在构造期报错）、`MountHealth` |
| `contrib/registry-redis` | `redis/go-redis/v9` + 本地 `registry` | 包名 `registryredis`：`New(rdb, opts...) *Client` 同时实现 `registry.Backend` 与 `registry.Discovery`（Register 同 ID 覆盖更新、Heartbeat Lua 条件续命、Deregister 幂等；Watch 走 Pub/Sub + 兜底轮询）；`Close` 不关闭注入的 Redis 客户端 |
| `contrib/log-zap` | `go.uber.org/zap`（含官方 slog handler `zap/exp`）+ 本地 `builtin` | 包名 `zap`：`JSON(cfg)` / `Console(cfg)` 是 `ignitilog.NewHandler` 的 build 参数，与 `StdlibJSON` / `StdlibText` 可互换——字段键跟 zap 预设，值的编码跟 slog（换后端不改变量的单位）；级别由 `Config.LevelVar` 驱动，关掉 zapslog 默认的 Error 堆栈；`Flushable` 仍由 `NewHandler` 按 Writer 派生 |
| `contrib/log-zerolog` | `rs/zerolog` + 本地 `builtin` | 包名 `zerolog`：`JSON(cfg)` / `Console(cfg)` 同上，基于 zerolog 官方 slog handler；输出格式跟 zerolog 惯例（`level` / `time` / `message`、duration 毫秒整数、组展平成点号键）；级别门与组语义由本包补齐 |

仅 `config`、`messaging-kafka`、`grpc`、`schedule`、`registry-redis`、`log-zap`、`log-zerolog` 引入第三方依赖，其余 module 零第三方。核心的依赖图是平的：子包不需要 import 核心（靠结构化类型满足 `Unit` / `Closer`），核心也不 import 任何子包。

全库约定：未注入 logger 一律读 `slog.Default()`；时长与数值选项的非法值在构造期报错，所以 `web.NewServer`、`schedule.New`、`registry.NewRegistrar`、`cluster.NewSingleton`、`config.NewFileSource`、`memory.NewBroker` 都返回 `(T, error)`。规则、成文例外与术语表见 [docs/DESIGN.md](docs/DESIGN.md) §15。

## 示例（[`_examples/`](_examples/)）

8 个常见场景的可运行示例，**每个目录独立一个 module**（只声明自身用到的依赖），全部纳入根 `go.work` 与 `scripts/test.sh`：

| 示例 | 场景 |
|---|---|
| [`web`](_examples/web/) | HTTP 微服务：`contrib/web` 中间件链与 `contrib/builtin/log` 日志接线、配置加载、探针、独立运维端口（`/loglevel`/pprof）、摘流传播窗口、优雅关停、LIFO 关资源 |
| [`lifecycle`](_examples/lifecycle/) | 自定义 `Unit` 生命周期：自然完成不拖死别人、fail-fast 跳过 drain、`context.Cause`、异常仍执行 Shutdown/Closer |
| [`messaging`](_examples/messaging/) | 内存消息驱动开箱即跑：`Publishers`/`Subscriptions` 分工、`Retry` + DLQ、按 Key 顺序并发、零自动 header |
| [`messaging-kafka`](_examples/messaging-kafka/) | 真实 Kafka（`docker compose` 一键起 broker 并预建 topic）、显式 `Broker`、`WithClosers(broker, pubs)`、位点 Flush |
| [`schedule`](_examples/schedule/) | 定时调度：`Every`/`Cron`、`WithExclusive`、`WithTaskTimeout`、`WithLock` 接缝、`clock.Fake` 确定性测试 |
| [`ha`](_examples/ha/) | 高可用：注册 + `WithDrain(Deregister)` 摘流 + `Singleton` 选主单活切换不双跑 |
| [`grpc`](_examples/grpc/) | gRPC：免 protoc 手写 `ServiceDesc`、`GracefulStop` 与预算耗尽强制 `Stop` |
| [`testing`](_examples/testing/) | 测试范式：`ignititest` 边界、`clock.Fake` 无 sleep 测试定时器、`httptest` 测探针、`t.Parallel` |

在每个示例目录下 `go run .` 即可运行（`messaging-kafka` 需先 `docker compose up -d`，其余零外部依赖）；各示例测试可独立 `go test -race ./...`。

## 测试

多 module 仓库下 `./...` 不会跨 module（根目录 `./...` 还会忽略 `_` 前缀的 `_examples`），直接 `go test ./...` 会静默跳过 `contrib/` 与 `_examples/` 下的独立模块。统一使用 `scripts/test.sh`：它用 bash `globstar` 自动发现所有 `go.mod`、校验每个模块都在 `go.work` 的 `use` 列表中，并逐个进入模块目录执行测试；对不依赖本地未发布模块的 module 还会做 `GOWORK=off go build` 编译校验。单个模块失败不会中断脚本：跑完全部模块后汇总，有失败则以非零退出。

```bash
bash scripts/test.sh           # 逐 module 跑测试（默认追加 -timeout=120s）
bash scripts/test.sh -race     # 加竞态检测
bash scripts/doc-check.sh      # 核对文档里反引号引用的自有标识符在代码中存在
bash scripts/kafka-it.sh -race # Kafka 真实 broker 集成测试（Docker 自动起容器并清理）
```

## 明确不做

- 不做 `App` / `Plan` / 容器式装配器，框架不接管 `main`；不自动注册任何组件或按接口断言改变行为。
- 不设全局槽：不调用 `slog.SetDefault`、不设全局 OTel provider、无全局配置/服务定位器。
- 不提供 logger-in-ctx，不在 `context.Context` 里存放应用级依赖（只放 request-scoped 数据）。
- 核心不 import `net` / `net/http` / `encoding/json`；`contrib` 不造路由器、不做参数绑定/鉴权/限流，也不内建重投循环、Multi/Redact/Buffered/Sample 等日志全家桶。

完整边界与替代路径见 [docs/DESIGN.md](docs/DESIGN.md) §1/§9 与 [docs/COVERAGE.md](docs/COVERAGE.md) §5；全库通用的 logger 默认、时长选项、构造函数、错误文本约定与术语表见 [docs/DESIGN.md](docs/DESIGN.md) §15。

## 文档

| 文档 | 内容 |
|---|---|
| [docs/DESIGN.md](docs/DESIGN.md) | 核心模型与全部决议：`Unit` / `Closer` / `Health` / `Event` / `Run`、关停状态机、生命周期事件、内核准入标准与目录边界、contrib 包形态速览、全库约定与术语表（§15） |
| [docs/CONFIG.md](docs/CONFIG.md) | 配置契约：静态 `Load[T]` + 动态 `Store[T]` 快照 + `OnChange` |
| [docs/MESSAGING.md](docs/MESSAGING.md) | 消息与投递模型（自建，不依赖私有 `messaging-go`）：分层契约、单物理 topic 泵 SPI、Ack/Retry/DLQ、连续前缀位点提交、Kafka 与内存驱动契约 |
| [docs/MESSAGING-REDESIGN.md](docs/MESSAGING-REDESIGN.md) | 消息模型重设计定稿与拍板记录 |
| [docs/COVERAGE.md](docs/COVERAGE.md) | `lynx` 功能集覆盖复核、决议记录与各模块落地状态 |
| [docs/MIGRATION.md](docs/MIGRATION.md) | 从 `lynx` 迁移：完整示例、逐项映射、Wire 集成与渐进桥接 |
