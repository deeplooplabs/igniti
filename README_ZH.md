# igniti

**显式、有界、可推理的 Go 服务生命周期监督。**

[![Go Reference](https://pkg.go.dev/badge/github.com/deeplooplabs/igniti.svg)](https://pkg.go.dev/github.com/deeplooplabs/igniti)
[![Go Version](https://img.shields.io/badge/Go-1.25%2B-00ADD8?logo=go)](https://go.dev/dl/)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

[English](README.md) | **简体中文**

`igniti` 是一个小巧、只依赖标准库的 Go 库，用于并发运行组件并安全地关停它们。用普通 Go 代码装配依赖，把 `[]igniti.Unit` 交给 `igniti.Run`，即可获得有序摘流、有界关停、LIFO 资源关闭、健康状态和生命周期事件——不需要容器，没有全局状态，也没有隐藏接线。

## 目录

- [项目概览](#overview)
- [核心特性](#features)
- [生命周期](#lifecycle)
- [安装](#installation)
- [快速开始](#quick-start)
- [核心概念与选项](#core-concepts)
- [模块与包一览](#modules)
- [示例](#examples)
- [开发与测试](#development)
- [设计原则与非目标](#design)
- [文档](#documentation)
- [参与贡献](#contributing)
- [许可证](#license)

<a id="overview"></a>
## 项目概览

核心理念是**先构造、后运行**：会跑的东西是 `Unit`，被动关闭的资源是 `Closer`，探针状态是 `Health`，生命周期中发生的事是 `Event`。`igniti.Run` 只负责监督、健康状态流转与关停编排；它不执行业务逻辑、不组装对象图，也不接管 `main`。

监督循环有意与 [`oklog/run`](https://github.com/oklog/run) 同源：并发运行、响应终止信号、关停其余组件。在此基础上，`igniti` 增加了 `context` 取消原因（cause）、有界的 drain/stop/close 阶段、三态 `Health` 注册表、LIFO `Closer` 与 `errors.Join` 错误聚合——同时刻意不继承 `oklog/run` 的两个行为：无界等待，以及第一个 actor 返回 `nil` 就停掉全部组件。它也不采用 DI 容器的 `App` 对象或服务定位器模型（Google Wire 仍可用于构造依赖，见 `contrib/builtin/wire`）。

> **项目状态：** 核心、内建扩展、独立 `contrib` 模块以及 8 个可运行示例均已实现，并由 `scripts/test.sh` 统一测试验证。当前处于 pre-v1 阶段（`v0.x`），各模块独立打版本号。`igniti` 是 `lynx` 的继任者；存量用户可参阅[迁移指南](docs/MIGRATION.md)查看逐项映射与渐进迁移方式。

<a id="features"></a>
## 核心特性

- **纯 Go 组合。** 没有 `App`、`Plan`、构建器图或服务定位器。装配就是 `main` 或 `run()` 里的普通 Go 代码，依赖通过参数传入或由闭包捕获。
- **结构化接口，平坦依赖图。** 任何具有 `Up(ctx) error` 和 `Down(ctx) error` 方法的类型都是 `Unit`；任何具有 `Close(ctx) error` 方法的类型都是 `Closer`。适配器无需 import 根包，核心也不 import 任何适配器。
- **有界、可预期的关停。** 关停拆分为摘流（drain）、停止（stop）与关资源（close）三个阶段，各有独立预算。卡死的组件无法永久阻塞进程退出，失败、关停错误与关闭错误会被聚合并完整返回，而不是只留第一个。
- **安全的取消语义。** `workCtx` 继承父 `ctx` 的 Value，但不继承父取消与 deadline，因此在途请求能安然度过摘流窗口。`context.Cause(workCtx)` 让 worker 知道停机原因，包括具体失败错误。
- **显式健康与可观测性。** `Health` 维护单向单调的 `Starting → Running → Draining` 状态，并在调用方 deadline 内并发执行检查项。9 种生命周期事件会发送给非阻塞 sink，同时默认通过 `log/slog` 输出结构化日志。
- **按依赖边界切分模块。** 根模块零第三方依赖，且不 import `net`、`net/http` 或 `encoding/json`。纯标准库工具集中在 `contrib/builtin`；带外部依赖的集成各自独立成模块，import 什么才拉取什么。

<a id="lifecycle"></a>
## 生命周期

### 状态与阶段流转

```text
main / run()：构造依赖 -> 提前 net.Listen -> 初始化 logger / config -> 注册检查项、drain 函数、closer
                                      |
                                      v
                         igniti.Run(ctx, units, opts...)
                         健康状态：StateStarting -> StateRunning
                         按切片顺序发出 app.starting 与 unit.up_invoking 事件
                         并发启动每个 unit 的 Up(workCtx)
                                      |
            +-------------------------+-------------------------+
            |                         |                         |
      优雅触发（graceful）        自然完成                  异常失败
 SIGINT/SIGTERM 或父 ctx 取消   所有 Up 返回 nil         任一 Up 返回错误 / panic
            |                         |                         |
            v                         v                         v
   摘流（Drain）：
     - 健康状态 -> StateDraining（readiness 立即返回 503）
     - workCtx 保持存活，在途请求与业务处理继续
     - WithDrain 函数：优雅关停与自然完成时并发执行（异常失败跳过）
     - DrainTimeout 传播窗口：仅优雅路径等待，与 drain 函数并行（阶段上界 max(W, F)）
                                      |
                                      v
   停止（Stop）：以 cause 取消 workCtx；按切片顺序发出 unit.down_invoking 事件
                 并发调用每个 unit 的 Down(stopCtx)
                 共享停止预算 = ShutdownTimeout（默认 10s）
                                      |
                                      v
   关资源（Close）：按注册逆序（LIFO）串行调用 WithClosers 的 Close
                    共享关闭预算 = CloseTimeout（默认 5s）
                                      |
                                      v
   已停止（Stopped）：最后发布 app.stopped，封口 emitter 并排空回调 -> 返回 errors.Join(...) 或 nil
```

### 关停触发源

| 触发源 | `WithDrain` 函数 | `DrainTimeout` LB 窗口 | `context.Cause(workCtx)` | `igniti.Run` 返回值（收尾无错误时） |
|---|---|---|---|---|
| OS 信号（默认 `SIGINT` / `SIGTERM`）或父 `ctx` 普通 `cancel()` | 并发执行 | 等待（至多 `DrainTimeout`） | `context.Canceled` | `nil` |
| 父 `ctx` 以 `WithCancelCause` 自定义原因取消或 deadline 到期 | 并发执行 | 等待（至多 `DrainTimeout`） | 自定义 cause / `context.DeadlineExceeded` | 通过 `errors.Join` 包含该原因 |
| 所有 `Unit` 的 `Up` 均返回 `nil`（自然完成） | 并发执行 | 不等待 | `context.Canceled`（完成后兜底清理） | `nil` |
| 任一 `Unit` 的 `Up` 返回非 nil 错误或 panic | 跳过 | 跳过 | 触发错误（带 unit 标签包装；panic 附带堆栈） | 非 nil；非 panic 的包装错误支持 `errors.Is` 追溯 |

编写组件时可以依赖以下保证：

- **单个 `nil` 返回不会停掉整个应用。** 如果迁移、预热或生产者组件提前跑完并返回 `nil`，其他组件继续运行。只有**全部** `Up` 都返回 `nil`（或收到信号、父取消、失败）才会触发关停。在该组件自然完成后，应用真正进入关停时它的 `Down` 仍会被调用一次。
- **每个切片元素的 `Down` 恰好调用一次。** 框架不会重复调用，因此 `Down` 不必为框架而做成幂等，但必须能与 `Up` 并发安全地交错执行，或发生在 `Up` 已经返回之后。不要在 `units` 里重复传入同一个实例。收尾逻辑只写一处——双方法组件放在 `Down`，单函数 `UnitFunc`（其 `Down` 为 no-op）放在 `Up` 内部的 `defer` 里。
- **上下文传 Value，不塞应用级单例。** `workCtx`、`stopCtx` 与关闭阶段的 context 都通过 `context.WithoutCancel` 继承父 `ctx` 的 Value，因此 trace 或请求级元数据得以保留，而 deadline 由各阶段预算独立控制。
- **预算约束的是等待时间，不是 goroutine 生命周期。** `Down` 与 `Closer` 拿到的 context 与父取消隔离，只受本阶段 deadline 约束。阶段预算耗尽后，`igniti.Run` 会停止等待并继续推进；如果某个组件无视 context 卡死，它的 goroutine 仍可能在后台残留运行。
- **关停耗时有上界。** 记 `W` 为 `DrainTimeout`、`F` 为 `DrainFuncTimeout`（仅在注册了至少一个非 nil drain 函数时计入），自关停触发算起的上界为：

```text
优雅关停：  max(W, F) + ShutdownTimeout + CloseTimeout
自然完成：  F + ShutdownTimeout + CloseTimeout
异常失败：  ShutdownTimeout + CloseTimeout

默认值：W = 0，F = 3s，ShutdownTimeout = 10s，CloseTimeout = 5s。
W 与 F 并行执行（绝不相加）。上述上界不随 unit 数量增长。
```

drain 函数执行失败或超时只会通过配置的 logger 记日志，不影响 `Run` 的返回值。关闭预算耗尽和各个 `Close` 的错误则会写入返回结果。

<a id="installation"></a>
## 安装

`igniti` 要求 **Go 1.25 或更高版本**。

如果要构建下方快速开始中的 HTTP 服务，拉取核心模块以及 `contrib/builtin`、`contrib/web` 模块即可：

```bash
go get github.com/deeplooplabs/igniti@latest
go get github.com/deeplooplabs/igniti/contrib/builtin@latest
go get github.com/deeplooplabs/igniti/contrib/web@latest
```

其余集成按需拉取，不用的依赖不会进入你的构建：

```bash
go get github.com/deeplooplabs/igniti/contrib/config@latest
go get github.com/deeplooplabs/igniti/contrib/messaging@latest
go get github.com/deeplooplabs/igniti/contrib/messaging-kafka@latest
go get github.com/deeplooplabs/igniti/contrib/grpc@latest
go get github.com/deeplooplabs/igniti/contrib/sql@latest
```

**多模块版本规则——锁定版本前请务必阅读：**

- **每个模块独立打 tag。** 本仓库是多模块工作区：每个含 `go.mod` 的目录都是一个独立的 Go module。tag 遵循 Go 的子模块约定——例如根模块 `v0.4.0` 与子模块 `contrib/config/v0.4.0` 是两个不同的 tag。给子模块指定非最新版本时，不要直接套根模块的 tag；使用 `@latest`、该子模块自身的版本号，或用 `go list -m -versions <module-path>` 查询可用版本。
- **包按模块分组归属。** `ignititest` 属于根模块。所有 `contrib/builtin/...` 下的包都属于同一个模块 `github.com/deeplooplabs/igniti/contrib/builtin`。`contrib/messaging/memory` 属于模块 `github.com/deeplooplabs/igniti/contrib/messaging`。其余列在[模块表](#modules)中的 `contrib/<name>` 目录均为独立模块。
- **`go.mod` 不写 `replace`。** module path 严格等于目录路径。仓库中所有 `go.mod` 都不包含 `replace` 指令。根目录的 `go.work`（带版本号的 `replace`）只服务于本地多模块联调，对下游执行 `go get` 的用户完全无影响。

<a id="quick-start"></a>
## 快速开始

下面是一个可直接运行的完整程序：JSON 日志、提前绑定端口（端口冲突在 `igniti.Run` 之前同步报错）、健康探针、标准中间件链、5 秒优雅摘流窗口，以及关闭阶段的日志刷出。

在已按[安装](#installation)拉取三个模块的目录中保存为 `main.go`，然后运行：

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

	// 提前绑定端口：端口冲突当场同步报错，且立即知道 ln.Addr()。
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", listenAddr, err)
	}
	// Down 会通过 http.Server.Shutdown 关闭监听器；这里的 defer 只兜底 Run 完成装配前的提前返回。
	defer func() { _ = ln.Close() }()

	// 显式注册健康检查；igniti.Run 负责推进状态（Starting -> Running -> Draining）。
	h := igniti.NewHealth()
	if err := h.Add("self", func(context.Context) error { return nil }); err != nil {
		return err
	}

	mux := http.NewServeMux()
	web.MountHealth(mux, h) // 挂载 GET /healthz/live 与 GET /healthz/ready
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
		igniti.WithDrainTimeout(5*time.Second),         // 优雅关停的 LB 传播窗口
		igniti.WithClosers(ignitilog.Closer{F: flush}), // 停止阶段结束后刷出日志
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

运行并探测接口：

```bash
go run .

# 在另一个终端执行：
curl http://127.0.0.1:8080/hello/Ada
curl http://127.0.0.1:8080/healthz/ready
curl http://127.0.0.1:8080/healthz/live

# 按 Ctrl+C 或发送 SIGTERM 停止。在 5s 摘流窗口内，readiness 返回 503，
# 而 /hello 与 liveness 继续处理在途流量；随后干净完成关停。
```

运行期间，`/healthz/ready` 返回 `{"status":"ok","checks":{"self":"ok"}}`。一旦进入摘流，它立即返回 HTTP `503` 与 `{"status":"draining"}`；而只要进程还活着并能处理 HTTP，`/healthz/live` 就始终返回 `200`。

**更换日志后端：** 来自 [`contrib/log-zap`](contrib/log-zap/) 的 `ignitizap.JSON` 或 [`contrib/log-zerolog`](contrib/log-zerolog/) 的 `ignitizerolog.JSON` 可以直接替换 `ignitilog.StdlibJSON`，作为第一个参数传给 `ignitilog.NewHandler`（也可以用各自的 `Console` 变体）。`Config.LevelVar` 与 `Flushable` 的处理方式保持不变。

更完整的微服务形态见 [`_examples/web`](_examples/web/)：额外演示了 `config.Load`（默认值 < YAML < 环境变量）、`POST /echo` 的严格 JSON 解码与 RFC 9457 `Problem` 错误响应，以及在私有 mux 上挂载 `/loglevel`、`/version` 和 `pprof` 的独立运维端口。

<a id="core-concepts"></a>
## 核心概念与选项

### 核心契约

| 概念 | 公开 API | 契约 |
|---|---|---|
| `Unit` | `Up(ctx) error`、`Down(ctx) error`；便捷构造 `UnitFunc`、`NewUnit`、`Named` | `Up` 阻塞运行，其 `ctx` 在停止阶段由框架取消。`Up` 返回 `nil` 表示自然完成（不影响其他 unit）；返回非 nil 错误或 panic 触发全应用关停。传给 `igniti.Run` 的每个元素的 `Down` 都会被恰好调用一次，拿到与父取消隔离、只受阶段预算约束的 context。对直接传给 `igniti.Run` 的最外层 unit 使用 `Named` 包装，可设置日志与事件中的归属名。 |
| `Closer` | `Close(ctx) error`；适配函数 `CloseFunc` | 被动资源，在停止阶段结束后按注册逆序（LIFO）串行关闭，共享 `CloseTimeout` 预算。普通资源直接用 `defer`；只有当资源必须在 unit 运行与排空期间保持可用时（例如 `Publishers`、共享 Transport、DB 连接池），才注册为 `Closer`。若关闭预算耗尽，剩余 closer 会被跳过并作为错误写入返回值。 |
| `Health` | `NewHealth`、`Add(name, check)`、`State`、`Check(ctx)`、`Report(ctx)` | 单调状态机：`StateStarting → StateRunning → StateDraining`（通过 `WithHealth` 注入后，由 `igniti.Run` 在开始与摘流时推进）。`Add` 拒绝空名字、`nil` 检查函数和重名项。`Check` 与 `Report` 并发执行全部检查、recover panic，并严格响应调用方 context 的取消或超时。HTTP 呈现层位于 `contrib/builtin/health` 或 `web.MountHealth`。 |
| `Emitter` / `Topic[T]` | `NewEmitter`、`NewTopic[T](em, kind)`、`Topic.Subscribe(func(context.Context, T))`、`Topic.Publish(ctx, ev)`、`WithEmitter(em)` | 每个 emitter 自带 9 条强类型生命周期 Topic，也可承载任意自定义 Topic。Topic 创建时绑定 emitter；回调收到发布时传入的原始 ctx。所有事件共用 FIFO 串行投递器：空闲时 Publish 执行完回调再返回，回调执行中再次 Publish 则入队并立即返回。`AppStoppedEvent` 封口，`Run` 返回前等待队列排空。即使无人订阅生命周期 Topic，仍输出带 `igniti.event`、`unit`、`err` 属性的结构化 `slog` 日志。 |
| `igniti.Run` | `Run(ctx, units, opts...) error` | 唯一入口。并发运行所有 unit 并监督，直到摘流、停止、关资源与结果聚合全部完成。用 `errors.Join` 聚合失败、关停错误、关闭错误与超时；信号或普通取消导致的干净退出返回 `nil`。`units` 为空返回 `ErrNoUnits`，`ctx` 或任一 unit 为 `nil` 返回错误；若 `ctx` 在启动前已取消，立即返回 `ctx.Err()`，不启动任何 unit。 |

### `igniti.Run` 选项

只有未传对应选项时才使用默认值。下面四个核心时长选项在 `d >= 0` 时均生效——显式传 `0` 表示零预算或零等待，负数忽略。

| 选项 | 行为（默认值） |
|---|---|
| `WithLogger(l)` | 框架生命周期日志使用的 logger（`slog.Default()`）。绝不调用 `slog.SetDefault`。 |
| `WithHealth(h)` | 把 `*Health` 状态流转接入 `igniti.Run`（默认 `nil`：不触碰任何健康状态）。 |
| `WithDrain(fns...)` | 摘流动作（如注销服务注册），在优雅关停与自然完成路径上并发执行（默认无）。 |
| `WithDrainTimeout(d)` | 仅在优雅关停路径等待的负载均衡 / 服务发现传播窗口（默认 `0`）。与 drain 函数并行。 |
| `WithDrainFuncTimeout(d)` | `WithDrain` 函数的执行预算（默认 `3s`）。 |
| `WithShutdownTimeout(d)` | 取消 `workCtx`、并发调用 `Down` 与等待 `Up` 退出三件事共享的预算（默认 `10s`）。 |
| `WithCloseTimeout(d)` | 串行 LIFO 调用 `Close` 共享的预算（默认 `5s`）。 |
| `WithClosers(cs...)` | 注册在停止阶段后关闭的被动资源（默认无；`nil` 元素会被跳过）。 |
| `WithEmitter(em)` | 把预先创建的 emitter 与其绑定 Topic 接入本次 `Run`（默认 nil 时新建；同一 emitter 只能被 `Run` 接手一次）。 |
| `WithSignals(sigs...)` | 监听的 OS 信号（默认 `os.Interrupt`、`syscall.SIGTERM`）。显式传空参 `WithSignals()` 可关闭内建信号处理（适合测试、嵌入式场景或同进程运行多个 `Run`）。 |

<a id="modules"></a>
## 模块与包一览

`igniti` 按依赖边界而非"打成一个包"来切分 module。只有 7 个独立模块引入非 `igniti` 的第三方依赖（`config`、`messaging-kafka`、`grpc`、`schedule`、`registry-redis`、`log-zap`、`log-zerolog`）；核心、`contrib/builtin`、`web`、`messaging`、`registry`、`cluster`、`sql` 只使用标准库和其他 `igniti` 模块。

下表中的**包路径与模块路径均相对于 `github.com/deeplooplabs/igniti`**（例如 `contrib/web` 完整导入路径为 `github.com/deeplooplabs/igniti/contrib/web`，`.` 表示 `github.com/deeplooplabs/igniti`）。

### 核心与 `contrib/builtin` 包

下面 7 个 `contrib/builtin/*` 包统一由同一个模块 `contrib/builtin` 提供，均无第三方依赖。

| 包路径 | 所属模块 | 包名（建议别名） | 提供的功能 |
|---|---|---|---|
| `.` | `.` | `igniti` | 核心契约（`Unit`、`Closer`、`Health`、强类型生命周期事件、`Emitter`、`Topic[T]`、`State`）、`igniti.Run`、选项、`UnitFunc`、`NewUnit`、`Named`、`CloseFunc`、`ErrNoUnits`。 |
| `ignititest` | `.` | `ignititest` | 核心测试配套（定位类似生命周期领域的 `httptest`）：`ignititest.Run`（测试结束取消 ctx 并等待 `fn` 退出）、`ignititest.Logger`（输出到 `testing.TB`）、`RecordLifecycle(em)` 与泛型 `Record`/`Of` Topic 辅助函数。 |
| `contrib/builtin/http` | `contrib/builtin` | `http`（`ignitihttp`） | `ignitihttp.New(srv, ln)` 把标准库 `*http.Server` 与已提前绑定的 `net.Listener` 适配为 `Unit`。`Down` 调用标准库优雅关停，预算耗尽时强制 `Close`。不 import 核心包。 |
| `contrib/builtin/health` | `contrib/builtin` | `health` | `*Health` 的 HTTP JSON 探针：`LivenessHandler`（恒 `200`，绝不调用业务检查）与 `ReadinessHandler`（仅 `StateRunning` 且检查全通过时返回 `200`，其余返回 `503`，带逐项 `checks` 明细，检查预算默认 `2s`）。 |
| `contrib/builtin/log` | `contrib/builtin` | `log`（`ignitilog`） | 显式 `slog` 接线：`Config`、`ignitilog.NewHandler`、`ignitilog.StdlibJSON` / `ignitilog.StdlibText`、`ignitilog.ParseLevel`、`Flushable`、`ignitilog.Closer{F}`，以及请求级属性工具（`WithAttrs`、`AttrsFrom`、`NewAttrsHandler`）。对 `*os.File` 只在普通文件上执行 `fsync`，因此管道和终端（如容器里的 stderr）不会把干净关停误判为失败。 |
| `contrib/builtin/clock` | `contrib/builtin` | `clock` | 时间接缝：`Clock` 接口、生产用 `clock.Real()` 与公开的 `clock.NewFake(t)`（`Advance`、`Set`），让测试无需 `time.Sleep` 即可确定性推进时间。 |
| `contrib/builtin/debug` | `contrib/builtin` | `debug` | `debug.New` 在自带的**私有** mux 上返回一个 `http.Handler`，提供 `pprof`、`GET`/`PUT`/`POST /loglevel`（直接操作注入的 `*slog.LevelVar`）与 `GET /version`。建议挂在独立运维端口，且不要对外暴露 `http.DefaultServeMux`（`net/http/pprof` 会在 `init` 中往它上面注册路由）。 |
| `contrib/builtin/ordered` | `contrib/builtin` | `ordered` | `ordered.New(name, units...)` 把多个 unit 组合成一个 unit：顺序启动（前一个实现可选接口 `Ready() <-chan struct{}` 并关闭 channel 后再启动下一个），逆序 `Down`。大多数服务优先用提前 `net.Listen` 和构造函数内同步检查依赖。 |
| `contrib/builtin/wire` | `contrib/builtin` | `wire` | `wire.NewCleanup(fn)` 把 `func()` 适配为幂等（`sync.Once`）的 `Closer`，因此同一清理函数即使同时被 `defer` 和注册进 `WithClosers` 也只执行一次。Wire 只负责造依赖，生命周期仍由普通 Go 代码管理。 |

### 独立模块

| 模块（`go get`） | 包名 / 建议别名 | 第三方依赖 | 核心能力 |
|---|---|---|---|
| `contrib/config` | `config` | `gopkg.in/yaml.v3` | 静态 `config.Load[T]` 按 `默认值 < YAML/JSON 文件 < 环境变量` 合并（完整名 `env:"APP_X"` tag 覆盖 + YAML `${VAR}` / `${VAR:-default}` 占位符；未知文件键报错；`WithoutEnv` 同时关闭两个环境变量入口）。动态 `Store[T]` 原子快照与 `OnChange`，以及 `FileSource` 和作为重载 `Unit` 的 `WatchUnit`。绝不搜索当前目录或解析 `os.Args`。 |
| `contrib/web` | `web` | 无 | 保持标准库形态的 HTTP 工具：`Chain` 与中间件（`RequestID`、`AccessLog`、`Recover`、`MaxBody`、`Timeout`）、严格 `Decode`、`JSON`、RFC 9457 `Problem`、支持 `ErrorMapper` 的 `Handle`、带安全默认值的 `NewServer`（`ReadHeaderTimeout` 10s、`IdleTimeout` 120s）与 `MountHealth`。零第三方依赖，可与任何 `net/http` 路由器或中间件混用。 |
| `contrib/grpc` | `grpc`（`ignitigrpc`） | `google.golang.org/grpc` | `ignitigrpc.New(srv, ln)` 把 `*grpc.Server` 与已绑定的 listener 适配为 `Unit`：`Serve`、`GracefulStop`，以及关停预算耗尽时的强制 `Stop`。不 import 核心包。 |
| `contrib/messaging`（含子包 `contrib/messaging/memory`） | `messaging` / `memory` | 无 | 驱动无关的消息模型，零第三方、不依赖核心包。固定逻辑/物理双名的 `Topic`、`Publishers`（`Closer`）与 `Subscriptions`（`Unit`）、单流 `Sender`/`Receiver` 泵 SPI、Ack 协议、`Retry`、`ErrorHandler`、`DLQErrorHandler`、强类型收发（`SubscribeTyped`、`HandleTyped`）、按 Key / 分区顺序并发与 `WithInflightTimeout`。`memory` 提供与 Kafka 组位点语义同构的内存 broker，便于测试与本地运行。 |
| `contrib/messaging-kafka` | `kafka` | `segmentio/kafka-go` | 基于显式 `NewBroker(Config)` 的 Kafka 驱动，由 `Broker` 持有共享 `Transport`（提供 `Ping`、`Close`、`NewSender`、`NewReceiver`）。按连续已确认前缀同步提交位点，并在关闭前 Flush。消费者绝不主动创建 topic（通过 `Metadata` 探测就绪）；生产者自动建 topic 默认关闭。支持 TLS 与 SASL。 |
| `contrib/schedule` | `schedule` | `robfig/cron/v3` | `Scheduler` 本身就是 `Unit`。支持 `Cron` 或 `Every` 注册任务、`WithExclusive`（进程内跳过重叠执行）、`WithImmediate`、`WithTaskTimeout` 与 `WithLock`（显式跨实例锁接缝）。任务 context 派生自 `Up` 并在关停时取消。时间源使用 `clock.Clock`，便于确定性测试。 |
| `contrib/registry` | `registry` | 无（依赖 `contrib/builtin`） | `NewRegistrar` 返回 `Unit`，其幂等的 `Deregister(ctx)` 可直接作为 `WithDrain` 摘流动作（`Registrar` 协调 `Deregister` 与 `Down` 只执行一次）。还包含客户端 `Resolver`（watch 缓存、stale-while-revalidate 最大陈旧时长、轮询兜底、`Subscribe`）与负载均衡 `Picker`（`RandomPicker`、`RoundRobinPicker`、`RendezvousPicker`）。`NewMemory` 提供内存后端。 |
| `contrib/registry-redis` | `registryredis` | `redis/go-redis/v9`（测试另用 `miniredis`） | `New(rdb, opts...)` 返回同时实现 `registry.Backend` 与 `registry.Discovery` 的 Redis `Client`：upsert 注册、心跳用 Lua 条件续期 TTL、幂等注销、Pub/Sub 变更通知 + 兜底轮询（覆盖键静默过期盲区）。`Close` 只停它管理的 watcher，绝不关闭调用方注入的 Redis 客户端。 |
| `contrib/cluster` | `cluster` | 无（依赖 `contrib/builtin`） | `NewSingleton(name, elector, term)` 是用于选主单活场景的 `Unit`。每次抢到租约都以全新函数调用执行 `term(termCtx)`，局部状态随调用栈新建；丢租约时先取消 `termCtx` **并等待本次 `term` 退出**，之后才再次竞选，从结构上杜绝跨任期重叠双跑。内置 `Elector`/`Lease` 接口与带 TTL、fencing 的 `NewMemoryElector`。 |
| `contrib/log-zap` | `zap`（`ignitizap`） | `go.uber.org/zap`（官方 slog handler `zap/exp`） | `ignitizap.JSON` 和 `ignitizap.Console` 的签名与 `ignitilog.NewHandler` 的 build 参数一致，可直接替换 `StdlibJSON` / `StdlibText`。字段键沿用 Zap 预设，值的编码保持 `slog` 语义（duration 为纳秒整数、时间 RFC3339Nano）；级别由 `LevelVar` 把关，关闭默认的 Error 堆栈输出，并对非并发安全的 Writer 加锁。 |
| `contrib/log-zerolog` | `zerolog`（`ignitizerolog`） | `rs/zerolog` | `ignitizerolog.JSON` 和 `ignitizerolog.Console` 通过 Zerolog 官方 slog handler 接入 `ignitilog.NewHandler`。输出格式遵循 Zerolog 惯例（`level`/`time`/`message` 键、duration 毫秒整数、组展平为点号键），由适配层保证 `LevelVar` 门槛与正确的 `slog` 组语义；永不映射到会退出进程的 fatal/panic 级别。 |
| `contrib/sql` | `sql`（`ignitisql`） | 无 | database/sql 的常见接线：`ignitisql.Config`（driver + DSN + 连接池；零值表示未设置、负数由 `Validate` 报错），`ignitisql.Open(cfg, opts...)` 返回标准 `*sql.DB` 且不建立连接，`ignitisql.OpenConnector(cfg, opts...)` 暴露底层 connector 供手动装配（如叠 otelsql 这类外层包装）；另加驱动层中间件，形态与 web / messaging 一致——`WithHook` 把每次数据面调用（查询 / 执行 / 预编译 / 事务）送进 `func(next) next` 链（`QueryMiddleware` / `ExecMiddleware` / `PrepareMiddleware` / `BeginTxMiddleware` / `CommitMiddleware` / `RollbackMiddleware`，先传入者最外层），改写参数、拒绝、重试、包装 `driver.Rows` 都是普通函数调用；池管理面（`Ping`、`IsValid`、`ResetSession`）原样透传（就绪探针不刷屏），驱动的可选接口（`NamedValueChecker`、`ColumnConverter` 等）照常生效；`(*sql.Conn).Raw` 拿到的包装连接可经 `DriverConn` 拆开，对 `*pgx.Conn` 这类驱动特有类型的断言不受影响。内置 `Logging` 中间件：成功记 Debug、慢调用经 `WithSlowThreshold` 记 Warn、失败记 Error，参数默认不记（可能含敏感数据）；只实现了 legacy 接口的老驱动按与标准库一致的回退语义完全支持，`WrapConnector` 供自带 connector 的调用方接入 |

全库通用约定：

- **默认 logger 只读不写。** 未注入 logger（或传 `nil`）时，各组件在构造期读取 `slog.Default()`。任何包都不会调用 `slog.SetDefault`；如需静默，注入一个写入 `io.Discard` 的 logger。
- **构造期快速失败校验。** 接受带校验选项的构造函数返回 `(T, error)`，在装配期拒绝非法时长或数值（例如 `web.NewServer`、`schedule.New`、`config.NewFileSource`、`memory.NewBroker`、`registry.NewRegistrar`、`cluster.NewSingleton`）。核心四个时长选项（`0` 生效、负数忽略）、`web.Timeout`（`d <= 0` 透传）、`web.MaxBody`（`n < 0` 不限制）以及 `http.New` / `grpc.New` / `ordered.New`（在 `Up` 时校验）是成文例外。
- **显式 import 别名。** 以技术栈命名的包（`http`、`grpc`、`log`、`zap`、`zerolog`、`sql`）刻意保留技术栈原名，不加 `x` 或 `unit` 后缀；与标准库或上游库同名时按上表建议在调用方起别名。

<a id="examples"></a>
## 示例

[`_examples/`](_examples/) 下有 8 个可独立运行、独立测试的示例，每个目录都是只声明自身所用依赖的独立 module。

请先克隆仓库并在仓库内运行示例，这样根目录的 `go.work` 会把所有模块解析到本地源码：

```bash
git clone https://github.com/deeplooplabs/igniti.git
cd igniti

# 在仓库根目录运行（使用 go.work）：
go run ./_examples/web
go run ./_examples/messaging
go run ./_examples/lifecycle -fail

# 或在某个示例目录内运行：
cd _examples/schedule
go run .
```

| 示例 | 场景 | 外部依赖 | 演示内容 |
|---|---|---|---|
| [`web`](_examples/web/) | HTTP 微服务 | 无 | `config.Load` 优先级与 YAML 占位符、提前 `net.Listen`、`contrib/web` 中间件与 `Problem` 响应、探针、独立运维端口（`debug` 的 `/loglevel` 与 `pprof`）、摘流传播窗口、日志刷出排在最后的 LIFO closers。 |
| [`lifecycle`](_examples/lifecycle/) | 自定义 `Unit` 生命周期 | 无 | 提前返回 `nil` 不拖停同伴、`-fail` 异常快速失败并跳过 drain、`context.Cause(workCtx)`、失败路径仍执行 `Down` 与 `Closer`、用 `ignititest` 断言事件。 |
| [`messaging`](_examples/messaging/) | 生产消费、重试与死信 | 无（内存驱动） | `Publishers` 作为 `Closer` 与 `Subscriptions` 作为 `Unit` 的分工、`messaging.Retry` + `messaging.DLQErrorHandler` 投递到 `<logical>.DLT`、`messaging.OrderByKey` 并发、零自动 header、协同停机预算。 |
| [`messaging-kafka`](_examples/messaging-kafka/) | 真实 Kafka 消息收发 | Docker（`docker compose up -d` 并预建 topic） | 显式 Kafka `Broker`、共享 transport 与 `Ping`、`WithClosers(broker, pubs)` 的 LIFO 顺序、预建 topic（消费者不自动建 topic）、关闭前 Flush 位点。 |
| [`schedule`](_examples/schedule/) | 定时任务调度 | 无 | `Every` 与 `Cron` 调度、`WithExclusive`、`WithTaskTimeout`、`WithLock` 接缝，以及用 `clock.Fake` 无 sleep 确定性测试。 |
| [`ha`](_examples/ha/) | 高可用与选主 | 无（内存后端） | 服务注册 + `WithDrain` 摘流注销、`Singleton` 不重叠任期的故障切换、每任期新建调度器、同进程多个 `igniti.Run` 用 `WithSignals()` 协调信号。 |
| [`grpc`](_examples/grpc/) | gRPC 服务生命周期 | 无 | `ignitigrpc.New`、手写 `ServiceDesc` 演示（无需 `protoc` 代码生成步骤）、`Serve` 前完成监听绑定与服务注册、`GracefulStop` 与预算耗尽强制 `Stop`。 |
| [`testing`](_examples/testing/) | 测试范式 | 无 | `ignititest` 的适用边界、无 sleep 的 `clock.Fake` 定时器测试、`httptest` 测探针、无全局状态下的 `t.Parallel` 安全并行。 |

每个示例目录内都可以用 `go test -race ./...` 运行测试（依赖真实 broker 的 Kafka 集成测试默认跳过，需显式启用，见[开发与测试](#development)）。

<a id="development"></a>
## 开发与测试

由于这是多模块仓库，在根目录直接执行 `go test ./...` 会**静默跳过** `contrib/` 下所有含独立 `go.mod` 的模块；同时因为 `_examples` 目录以 `_` 开头，Go 工具链也会忽略它。

请使用 `scripts/test.sh`：它通过 Bash `globstar` 自动发现所有 `go.mod`，校验每个模块目录都在 `go.work` 的 `use` 列表中，逐个进入模块目录跑测试（单个模块失败不中断，最后统一汇总并以非零退出），并对不依赖本地未发布模块的模块额外执行 `GOWORK=off go build` 校验。下面命令使用 Bash（Windows 下可用 Git Bash 或 WSL）。

```bash
bash scripts/test.sh                           # 测试全部模块（默认 -timeout=120s）并做独立编译校验
bash scripts/test.sh -race                     # 同上，并开启竞态检测
bash scripts/doc-check.sh "$PWD/README_ZH.md"  # 检查默认文档 + README_ZH.md 中的代码标识符

# 针对 Docker 托管的 Apache Kafka 3.8.1（KRaft）容器跑真实集成测试：
# 自动启动容器、等待就绪、运行 -run Integration 测试，并在退出时清理容器。
bash scripts/kafka-it.sh -race
```

运行 `kafka-it.sh` 时，可用环境变量 `KAFKA_IT_PORT` 修改宿主机映射端口（默认 `19092`），或设 `KAFKA_IT_KEEP=1` 在测试后保留 broker 容器。

<a id="design"></a>
## 设计原则与非目标

### 设计原则

1. **局部可推理优先于少写代码。** 健康检查、摘流动作、closer 和事件 sink 都通过显式函数调用注册。没有靠接口断言自动发现、悄悄替你挂上的"黑魔法"。
2. **命名即承诺。** 类型和事件只陈述框架确实知道的事实：`unit.up_invoking` 表示框架即将调用该 unit 的 `Up`；`unit.up_invoked` 只表示 `Up` 已返回（结果看 `Err`），不代表端口已监听或依赖已就绪。端口就绪靠提前 `net.Listen`，业务就绪由 `Health` 表达。
3. **构造期依赖走参数或闭包，调用期数据走 `context.Context`。** `Publisher`、DB 连接池、配置结构体和 logger 都不该塞进 `ctx`。
4. **框架是库，不是容器。** 入口是普通函数调用（`igniti.Run(ctx, units, opts...)`）。控制权始终留在 `main` / `run()` 手里，没有全局实例。
5. **核心与接线包零隐式环境读取。** 核心不读 `os.Args`、不搜当前目录配置文件、不调用 `slog.SetDefault`、不设置全局 OpenTelemetry provider。配置由 `contrib/config` 显式加载，或由你自己的代码解析。

### 非目标（明确不做）

- **不做 DI 容器、服务定位器或 `App`/`Plan` 装配器。** 用普通 Go 代码装配。需要代码生成构造依赖时，用 Google Wire 配合普通 `defer` 或 `contrib/builtin/wire` 即可。
- **不设全局槽位。** 不做全局配置注册表、不修改全局 logger、不改全局 OTel provider，也不提供框架单例获取函数。
- **不提供 logger-in-ctx 或依赖入 ctx。** `context.Context` 只放请求级数据（trace ID、deadline、显式日志属性）。
- **不做自动监督重启或 actor/mailbox 模型。** 组件失败默认关停整个应用，交给外部进程监督者（Kubernetes、systemd 等）或你的显式策略决定下一步。
- **不做 Web 全家桶或日志全家桶。** `contrib/web` 建立在 `net/http` 之上，不造路由器、不做反射绑定、鉴权或限流。`contrib/builtin/log` 只负责 `slog` handler 接线与刷出，把多路输出、脱敏、缓冲、采样留给调用方自行组合 handler。消息重试用显式的 `Retry` + `ErrorHandler` / DLQ 表达，不内建隐藏的死循环重投。

<a id="documentation"></a>
## 文档

API 文档已发布在 `pkg.go.dev`，入口为[核心包](https://pkg.go.dev/github.com/deeplooplabs/igniti)；各独立模块的包也可以通过完整导入路径访问（例如 [`contrib/config`](https://pkg.go.dev/github.com/deeplooplabs/igniti/contrib/config)）。

`docs/` 下的深入设计文档与示例说明目前均为中文。

| 文档 | 内容 |
|---|---|
| [docs/DESIGN.md](docs/DESIGN.md) | 权威核心模型与设计决议：`Unit`（`Up`/`Down`）/ `Closer` / `Health` / `Event` / `igniti.Run` 契约、关停状态机、错误归一化、生命周期事件、模块边界与全库通用约定（§15）。 |
| [docs/CONFIG.md](docs/CONFIG.md) | 配置契约：静态 `config.Load`、环境变量规则与占位符、动态 `config.Store` 快照与 `OnChange`。 |
| [docs/MESSAGING.md](docs/MESSAGING.md) | 消息模型：逻辑 topic 与物理 topic、发布订阅分层、Ack/Retry/DLQ 链路、连续前缀位点提交、Kafka 驱动与内存驱动契约。 |
| [docs/MIGRATION.md](docs/MIGRATION.md) | 从 `lynx` 迁移：完整示例、逐项 API 映射、Google Wire 集成与渐进桥接模式。 |
| [docs/COVERAGE.md](docs/COVERAGE.md) | 对照 `lynx` 的功能覆盖复核与已确认的削减范围。 |
| [docs/MESSAGING-REDESIGN.md](docs/MESSAGING-REDESIGN.md) | 消息模型重设计与命名收敛的历史决策记录。 |
| [_examples/README.md](_examples/README.md) | 全部 8 个可运行示例的总览与运行说明。 |

<a id="contributing"></a>
## 参与贡献

欢迎在 [GitHub Issues](https://github.com/deeplooplabs/igniti/issues) 提交问题或发起 Pull Request。为保持架构一致性与下游构建可复现，请遵守以下仓库规则：

1. **尊重模块边界。** module path 必须严格等于目录路径，任何 `go.mod` 都不得包含 `replace` 指令。新增模块时，把它加入根 `go.work` 的 `use` 列表（本地未发布版本所需的版本化 `replace` 也只写在 `go.work` 里），确保 `scripts/test.sh` 能覆盖到它。
2. **保持依赖精简与显式。** 根模块保持仅标准库，且不 import `net`、`net/http`、`encoding/json`。引入外部依赖的集成放进独立的 `contrib` 模块；靠结构化 `Unit` / `Closer` 兼容即可满足时，不 import 核心包。
3. **优先显式接线，拒绝小聪明。** 不新增全局可变状态、`slog.SetDefault` 调用、靠接口断言的自动注册或隐式环境变量/命令行参数读取。遵循 `docs/DESIGN.md` §15 的构造函数、超时、错误前缀与 panic recover 约定。
4. **收尾逻辑只写一处。** 实现 `Unit` 的组件必须容忍 `Down` 与 `Up` 并发交错，且不得在 `Up` 的取消分支和 `Down` 中重复关闭同一资源。
5. **提交前跑完整验证。** 执行 `bash scripts/test.sh -race`（Kafka 相关改动另跑 `bash scripts/kafka-it.sh -race`）；修改 Markdown 文档时执行 `bash scripts/doc-check.sh "$PWD/README_ZH.md"`。改动用户可见功能或接入步骤时，请同步更新 `README.md` 与 `README_ZH.md`。

<a id="license"></a>
## 许可证

Copyright © 2026 The igniti Authors。

本项目基于 Apache License, Version 2.0 开源。在遵守许可证条款的前提下，你可以自由使用、修改和分发本项目代码。完整许可证原文见仓库中的 [LICENSE](LICENSE) 文件，或访问 <https://www.apache.org/licenses/LICENSE-2.0>。

除适用法律要求或书面同意外，按许可证分发的软件按“原样”（AS IS）提供，不附带任何明示或默示的保证或条件；具体权利与限制以 `LICENSE` 中的许可证英文原文为准。
