# ignite 核心模型设计（v0.3）

> 状态：全部待拍板项已决议（见 §10）。术语冻结：`Unit` / `Closer` / `Health` / `Event`。
> 配套文档：[`CONFIG.md`](./CONFIG.md)（静态 + 动态配置契约）、[`COVERAGE.md`](./COVERAGE.md)（lynx 功能集覆盖复核）。lynx 病灶分析见 `.workbuddy/memory/2026-12-25.md`。

## 0. 一句话

**先构造、后运行；会跑的东西是 `Unit`，被关的东西是 `Closer`，探针状态是 `Health`，发生的事是 `Event`；框架只做监督，不碰业务。**

## 1. 五条硬规矩

1. **局部可推理优先于少写代码。** 没有任何"怕你忘所以替你做"的自动报名：注册健康检查、注册摘流动作、注册资源关闭、注册事件监听，全部是显式函数调用。
2. **命名即承诺。** 类型名不许诺没实现的能力（所以是 `Unit`，不是 `Actor` / `Service` / `Task`；事件叫 `UnitStart` 而不是 `started`，因为框架不知道 unit 是否就绪）。
3. **构造期依赖走参数/闭包，调用期数据走 `context.Context`。** `ctx` 里只放 request-scoped 数据（trace、request_id、deadline、身份），绝不放 Bus / DB / Config 这类应用级单例。
4. **框架是库，不是容器。** 入口是普通函数调用，控制权始终在 `main` / `run()` 手里；没有 `App` 对象，没有全局实例。
5. **零隐式环境读取。** 内核不读 `os.Args`、不搜当前目录配置文件、不调 `slog.SetDefault`、不设全局 OTel provider。

## 2. 公开 API 全貌

```go
package ignite

// —— 运行单元 ——
type Unit interface {
	Run(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

func UnitFunc(run func(ctx context.Context) error) Unit   // 只有运行，Shutdown 为 no-op
func NewUnit(run, shutdown func(ctx context.Context) error) Unit
func Named(name string, u Unit) Unit                      // 仅用于日志/事件归属

// —— 被动资源 ——
type Closer interface{ Close(ctx context.Context) error }
func CloseFunc(fn func(ctx context.Context) error) Closer

// —— 健康状态与检查注册表（HTTP 呈现层在 contrib/health）——
type State int

const (
	StateStarting State = iota // NewHealth 之后、Run 开始之前
	StateRunning              // Run 已开始
	StateDraining             // 摘流开始，单向不可回退
)

type Health struct{ /* unexported */ }

func NewHealth() *Health
func (h *Health) Add(name string, check func(ctx context.Context) error) // 显式注册，无接口断言
func (h *Health) State() State
func (h *Health) Check(ctx context.Context) error // 并发执行全部 check；超时由调用方 ctx 决定

// —— 生命周期事件（见 §13）——
type EventKind int

const (
	EventAppRunning  EventKind = iota // Run 已开始，unit 即将并发启动
	EventAppDraining                  // 摘流开始（readiness 已失败，workCtx 未取消）
	EventAppStopping                  // drain 结束，workCtx 已取消，Shutdown 开始
	EventAppClosing                   // 所有 unit 已停，开始 LIFO 关资源
	EventAppExited                    // Run 即将返回（Err 为聚合结果）
	EventUnitStart                    // 框架开始调用该 unit 的 Run
	EventUnitExit                     // 该 unit 的 Run 已返回（Err：nil / 失败 / panic）
	EventUnitShutdown                 // 框架调用该 unit 的 Shutdown
	EventUnitStopped                  // 该 unit 的 Shutdown 已返回
)

type Event struct {
	Kind EventKind
	Unit string    // Named 包装的名字；未包装则为空
	Err  error     // 退出/失败原因，可能为 nil
	Time time.Time
}

// —— 唯一入口 ——
func Run(ctx context.Context, units []Unit, opts ...Option) error

var ErrNoUnits = errors.New("ignite: no units")

// —— 选项 ——
func WithLogger(l *slog.Logger) Option
func WithHealth(h *Health) Option
func WithDrain(fns ...func(context.Context) error) Option
func WithDrainTimeout(d time.Duration) Option
func WithShutdownTimeout(d time.Duration) Option
func WithCloseTimeout(d time.Duration) Option
func WithClosers(cs ...Closer) Option
func WithEvents(sinks ...func(Event)) Option // 同步回调，非阻塞约定，见 §13.2
func WithSignals(sigs ...os.Signal) Option   // 不传 = 关闭内建信号处理
```

符号统计：类型 7、构造函数 6、方法 3、选项 9、错误 1，外加 12 个常量（3 个 `State` + 9 个 `EventKind`）。核心 import 只剩 `context` `errors` `fmt` `log/slog` `os` `os/signal` `runtime/debug` `sync` `time` —— **不 import `net` / `net/http` / `encoding/json`**。

## 3. 核心契约

### 3.1 `Unit`：两个动作，一个都不能撒谎

| | `Run(ctx)` | `Shutdown(ctx)` |
|---|---|---|
| 语义 | 阻塞运行 | 优雅关闭：停止接收新工作，等在途完成 |
| ctx 取消 | **会被框架取消**，取消 = 别再接新活 | **永不取消**，只有 deadline |
| ctx 携带 | 父 ctx 的 Value（`WithoutCancel` 派生） | 同左 |
| deadline | 无 | 该阶段预算 |
| 返回 nil | 自然完成，不影响其他 unit | 收尾成功 |
| 返回 error | 失败 → 触发全应用关停 | 计入聚合错误 |
| 调用次数 | 恰好一次 | 恰好一次（无论 `Run` 如何结束） |

六条规则：

1. `Run` 阻塞，但可以在任何时刻返回；单个 unit 返回 `nil` 不影响其他 unit。
2. 无论 `Run` 如何结束（自然完成 / 失败 / panic / 被取消），框架都会对每个 unit **恰好调用一次** `Shutdown`。
3. `Shutdown` 可能与 `Run` 并发，也可能发生在 `Run` 已返回之后 —— 必须**幂等**，且可在 `Run` 返回后安全调用。
4. `Shutdown` 必须尊重 ctx 的 deadline；预算耗尽时应主动强制收尾（如 `srv.Close()`）并返回错误。
5. 不允许 panic 逃逸（框架会 recover 兜底，但那是安全网，不是契约），不允许 `os.Exit`。
6. 不允许修改全局状态，不允许读 `os.Args`。

**停止原因可读**：框架用 `context.WithCancelCause` 取消 `workCtx` —— 异常路径把触发 error / panic 作为 cause 传入，优雅路径 cause 为 `context.Canceled`。unit 用 `context.Cause(ctx)` 即可知道"为什么停"，`Shutdown` 签名保持干净。

### 3.2 最容易搞错的一点：`workCtx` 取消 ≠ 在途工作必须中止

框架在停止阶段**先**取消 `workCtx`（"别再接新活"），**再**并发调用 `Shutdown(sctx)`（"给你预算把在途的收完"）。因此：

- 在途工作若必须不受取消影响地跑完，组件要在 `Run` 内自己派生 `context.WithoutCancel(ctx)` 持有它，并在 `Shutdown` 里等它。
- 需要"取消即中止"的组件直接用 `workCtx` 即可。
- `Shutdown` 拿到的 `sctx` 已经是"未取消 + 带 deadline"的形态，可直接传给 `http.Server.Shutdown`、gRPC 收尾、消费者 drain。

### 3.3 `Closer`：被关的东西

- 只在**所有 unit 都停止之后**关闭，顺序是注册**逆序**（LIFO），与构造顺序天然相反。
- 每个 `Close(ctx)` 拿到该阶段预算；预算耗尽时框架放弃等待并记录错误（保证 `Run` 按时返回）。
- 简单资源（DB pool、文件）用 `defer` 就够；只有"必须在所有 unit 之后关闭"的资源（Bus、Transport）才需要注册成 `Closer`。

### 3.4 顺序语义

- **unit 之间无序**（并发启动、并发 Shutdown）。需要顺序就分层表达：`unit → closer`。
- 例：HTTP server 与 consumer 是 unit（并发停）；Bus 是 closer（在它们之后关）；DB 用 `defer`（最后关）。
- 少数"必须等 A 进入运行态再启动 B"的场景用 `contrib/ordered` 组合子（见 §14），不进核心。

## 4. `Run` 的状态机

### 4.1 触发源

| 触发源 | 路径 |
|---|---|
| OS 信号（默认 SIGINT / SIGTERM） | 优雅 |
| 调用方取消传入的 `ctx` | 优雅 |
| 任一 `Run` 返回非 nil error | 异常 |
| 任一 `Run` panic（recover 成 error） | 异常 |
| 所有 `Run` 都返回 nil | 自然完成 |

### 4.2 阶段

| 阶段 | 优雅 | 异常 | 自然完成 | 预算 | 事件 |
|---|---|---|---|---|---|
| 0 启动 | 并发启动全部 unit | 同左 | 同左 | — | `AppRunning` / `UnitStart` |
| 1 摘流 | `health.setDraining()`；`workCtx` **不动** | 同左 | 同左 | — | `AppDraining` |
| 2 drain | 并发跑 `WithDrain` 函数；`DrainTimeout > 0` 时等满窗口 | 跳过等待（函数仍跑） | 同异常 | `DrainTimeout`（默认 0；为 0 时函数预算 5s） | — |
| 3 停止 | `cancelWork(cause)` + 并发 `Shutdown(sctx)` + 有界等所有 `Run` 返回 | 同左 | 同左 | `ShutdownTimeout`（默认 10s） | `AppStopping` / `UnitShutdown` / `UnitExit` / `UnitStopped` |
| 4 关资源 | LIFO `Close(closeCtx)` | 同左 | 同左 | `CloseTimeout`（默认 5s） | `AppClosing` |
| 5 返回 | `errors.Join` | `errors.Join` | `errors.Join` | — | `AppExited` |

**drain 的两个旋钮是分开的**：`WithDrain` 函数 = "把注销动作做完"；`WithDrainTimeout` = "给 LB 留多久传播时间"。前者失败或超时只记录、绝不阻塞关停；后者为 0 时不等待（本地 Ctrl+C 秒退），**不再有 lynx 那种"注册了钩子但没设窗口就报 `ErrDrainHooksRequireDrainTimeout`"的陷阱**。

### 4.3 伪代码

```go
func Run(ctx context.Context, units []Unit, opts ...Option) error {
	o := newOptions(opts...)
	if len(units) == 0 {
		return ErrNoUnits
	}

	// 外部触发源：OS 信号 + 调用方 ctx（WithSignals() 为空时不装信号监听）
	sigCtx := ctx
	if len(o.signals) > 0 {
		var stopSignals context.CancelFunc
		sigCtx, stopSignals = signal.NotifyContext(ctx, o.signals...)
		defer stopSignals()
	}

	// workCtx 携带父 ctx 的 Value，但不继承取消：取消权只在框架手里
	workCtx, cancelWork := context.WithCancelCause(context.WithoutCancel(sigCtx))
	defer cancelWork(nil)

	emit := newEmitter(o.eventSinks, o.logger) // 同步调用 + recover，见 §13.2

	if o.health != nil {
		o.health.setRunning()
	}
	emit(Event{Kind: EventAppRunning})

	type outcome struct {
		idx int
		err error
	}
	results := make(chan outcome, len(units))
	for i, u := range units {
		go func(i int, u Unit) {
			defer func() {
				if r := recover(); r != nil {
					err := fmt.Errorf("unit %s panicked: %v\n%s", nameOf(u), r, debug.Stack())
					emit(Event{Kind: EventUnitExit, Unit: nameOf(u), Err: err})
					results <- outcome{i, err}
				}
			}()
			emit(Event{Kind: EventUnitStart, Unit: nameOf(u)})
			err := u.Run(workCtx)
			emit(Event{Kind: EventUnitExit, Unit: nameOf(u), Err: err})
			results <- outcome{i, err}
		}(i, u)
	}

	// —— 等待第一个触发事件 ——
	pending := len(units)
	runErrs := make([]error, len(units))
	var (
		trigger    triggerKind
		triggerErr error
	)
wait:
	for {
		select {
		case <-sigCtx.Done():
			trigger = triggerGraceful
			break wait
		case r := <-results:
			pending--
			runErrs[r.idx] = r.err
			if r.err != nil { // 等待阶段 workCtx 从未被取消，任何非 nil 都是真失败
				trigger, triggerErr = triggerFailed, r.err
				break wait
			}
			if pending == 0 {
				trigger = triggerCompleted
				break wait
			}
		}
	}

	// —— 阶段 1：摘流（workCtx 不动，在途请求照常处理）——
	if o.health != nil {
		o.health.setDraining()
	}
	emit(Event{Kind: EventAppDraining})

	// —— 阶段 2：drain ——
	if len(o.drainFns) > 0 || o.drainTimeout > 0 {
		budget := o.drainTimeout
		if budget <= 0 {
			budget = defaultDrainBudget // 5s：只约束 drain 函数，不产生等待
		}
		drainCtx, cancelDrain := context.WithTimeout(context.WithoutCancel(sigCtx), budget)
		var wg sync.WaitGroup
		drainErrs := make([]error, len(o.drainFns))
		for i, fn := range o.drainFns {
			wg.Add(1)
			go func(i int, fn func(context.Context) error) {
				defer wg.Done()
				drainErrs[i] = fn(drainCtx)
			}(i, fn)
		}
		if trigger == triggerGraceful && o.drainTimeout > 0 {
			<-drainCtx.Done() // 等满窗口：给 LB 传播时间
		}
		waitBounded(&wg, drainCtx) // 函数没跑完也不阻塞关停
		cancelDrain()
	}

	// —— 阶段 3：停止（一个预算，三件事）——
	stopCtx, cancelStop := context.WithTimeout(context.WithoutCancel(sigCtx), o.shutdownTimeout)
	defer cancelStop()

	emit(Event{Kind: EventAppStopping})
	cancelWork(triggerErr) // 唯一的停止信号；cause 让 unit 能读到"为什么停"

	shutdownErrs := make([]error, len(units))
	var shutdownWG sync.WaitGroup
	for i, u := range units {
		shutdownWG.Add(1)
		go func(i int, u Unit) {
			defer shutdownWG.Done()
			defer func() {
				if r := recover(); r != nil {
					shutdownErrs[i] = fmt.Errorf("unit %s shutdown panicked: %v", nameOf(u), r)
				}
			}()
			emit(Event{Kind: EventUnitShutdown, Unit: nameOf(u)})
			err := u.Shutdown(stopCtx)
			shutdownErrs[i] = err
			emit(Event{Kind: EventUnitStopped, Unit: nameOf(u), Err: err})
		}(i, u)
	}

collect:
	for pending > 0 {
		select {
		case r := <-results:
			pending--
			runErrs[r.idx] = r.err
		case <-stopCtx.Done():
			break collect // 预算耗尽：记录未退出数量，不等
		}
	}
	waitBounded(&shutdownWG, stopCtx)

	// —— 阶段 4：关资源（LIFO，独立预算）——
	emit(Event{Kind: EventAppClosing})
	closeCtx, cancelClose := context.WithTimeout(context.WithoutCancel(sigCtx), o.closeTimeout)
	defer cancelClose()
	var closeErrs []error
	for i := len(o.closers) - 1; i >= 0; i-- {
		closeErrs = append(closeErrs, closeBounded(o.closers[i], closeCtx))
	}

	// —— 阶段 5：归一化 + 聚合 ——
	err := errors.Join(normalize(trigger, triggerErr, runErrs, shutdownErrs, closeErrs, sigCtx)...)
	emit(Event{Kind: EventAppExited, Err: err})
	return err
}
```

辅助语义：

- `waitBounded(wg, ctx)`：等 `wg` 或 `ctx.Done()`，先到先返回。
- `closeBounded(c, ctx)`：在 goroutine 里调 `Close`，超时记录错误并继续（保证 `Run` 按时返回）。
- **返回时间上界** = `DrainTimeout + ShutdownTimeout + CloseTimeout`（默认 `0 + 10s + 5s`），且**与 unit 数量无关**（每个阶段内部并发）—— 这正是与 lynx `Σ StopTimeout` 随服务数线性膨胀的关键区别。

## 5. 错误与归一化

| 情况 | 处理 |
|---|---|
| `Run` 返回 nil（等待阶段） | 正常，继续等 |
| `Run` 返回非 nil（等待阶段） | 真失败 → 异常路径 |
| `Run` 返回非 nil（停止阶段）且 `errors.Is(err, context.Canceled)` | 归一化为 nil（框架取消 `workCtx` 导致） |
| `Run` 返回其他错误（停止阶段） | 计入聚合 |
| `Run` panic | recover → 带堆栈的 error → 异常路径（`UnitExit` 事件带该 error） |
| `Shutdown` 返回任何 error（含 `DeadlineExceeded`） | 计入聚合（预算耗尽是必须被看见的关停失败） |
| `Closer.Close` 返回 error 或超时 | 计入聚合 |
| 预算耗尽仍有 unit 未退出 | 计入聚合并记日志，`Run` 仍按时返回 |
| 优雅触发且无错误 | 返回 `nil` |
| 优雅触发且调用方用 `WithCancelCause` 给了非 `context.Canceled` 的 cause | cause 计入聚合（让"主动带原因关停"能反映到退出码） |
| 所有 unit 自然完成且无错误 | 返回 `nil`（但仍会跑完 `Shutdown` 与 `Close`） |
| `units` 为空 | `ErrNoUnits`（不空等） |

错误包装由源头负责（`fmt.Errorf("kafka consumer: %w", err)`）；框架不要求 `Name()`，只在 `Named` 包装过时用于日志与事件。

## 6. `Health`：核心只管状态与检查，呈现层在 contrib

```
StateStarting ──Run 开始──▶ StateRunning ──摘流──▶ StateDraining（单向，不可回退）
```

核心提供三件事，零策略：

- `Add(name, check)`：显式注册，无接口断言自动收集。
- `State()`：当前状态。摘流后永不回退。
- `Check(ctx)`：并发执行全部 check，返回 `errors.Join`。**超时由调用方 ctx 决定**，核心不内置超时策略。

呈现层在 `contrib/health`：

| 端点 | 200 条件 | 说明 |
|---|---|---|
| `health.LivenessHandler(h)` | 恒 200 | 只反映进程存活，**绝不调用业务 check** |
| `health.ReadinessHandler(h)` | `State() == StateRunning` 且 `Check(ctx) == nil` | `starting` / `draining` / 任一 check 失败或超时 → 503 |

默认响应体 `{"status":"ok|starting|draining|unhealthy","error":"postgres: connection refused"}`（失败项已在 `error` 里带名字前缀），默认 check 超时 2s，均可覆盖。不用 `contrib/health` 也完全可以：自己读 `h.State()` + `h.Check(ctx)` 就能接 gRPC health、Prometheus、Consul。

> 待办：核心的 `Check` 只返回 `errors.Join`，所以目前无法逐项列出"哪些通过、哪些失败"。要支持 `{"checks":{"postgres":"ok"}}` 这种响应体，需要在核心加一个返回结构化结果的方法（`Report`）。在加之前，实现保持简单。

`Health` 与 `Run` 通过 `WithHealth` 绑定；不传则 `Run` 不接触任何健康状态，应用也完全可以不要健康端点。

## 7. 参考适配器：`contrib/http`

**包名就是 `http`，不加后缀**。与标准库 `net/http` 同名带来的唯一代价是：同一文件同时 import 两者时，调用方需给其中一个起别名（文档示例统一写 `ignitehttp "github.com/deeplooplabs/ignite/contrib/http"`；包内实现用 `nethttp` 引用标准库）。

类型命名与构造函数约定（`contrib/grpc` 未来同样遵守）：
- 适配器类型叫 **`Unit`** 而不叫 `Server` —— 避免 `http.Server` / `grpc.Server` 被误认成标准库或官方包的类型；
- 构造函数统一 **`New(srv, ln) *Unit`**（包名已表达技术栈，不需要 `NewServer`/`NewUnit` 之类重复词）。

```go
package http // github.com/deeplooplabs/ignite/contrib/http

import (
	"context"
	"errors"
	"fmt"
	"net"
	nethttp "net/http"
)

type Unit struct {
	srv *nethttp.Server
	ln  net.Listener
}

// New 返回一个满足 ignite.Unit 的 HTTP 服务单元（不 import ignite，结构化类型）。
func New(srv *nethttp.Server, ln net.Listener) *Unit { return &Unit{srv: srv, ln: ln} }

func (u *Unit) Run(ctx context.Context) error {
	if err := u.srv.Serve(u.ln); err != nil && !errors.Is(err, nethttp.ErrServerClosed) {
		return fmt.Errorf("http serve: %w", err)
	}
	return nil
}

func (u *Unit) Shutdown(ctx context.Context) error {
	if err := u.srv.Shutdown(ctx); err != nil {
		_ = u.srv.Close() // 预算耗尽，强制断开
		return fmt.Errorf("http shutdown: %w", err)
	}
	return nil
}
```

没有 `select`、没有 goroutine、没有 `WithoutCancel`：因为 `Run` 与 `Shutdown` 是两个独立动作，标准库自己保证并发安全。`ln` 在 `Run` 之前就 `net.Listen` 好，端口冲突当场同步报错，`ln.Addr()` 立即可知（注册中心不再需要 50ms 轮询 `Endpoints()`）。

自己实现时三个易错点：① `http.ErrServerClosed` 归一化（漏了 → 正常关停也变成非零退出码）；② 预算耗尽补 `srv.Close()`（漏了 → 剩余连接泄漏）；③ 必须传提前 Listen 好的 `ln`。

## 8. 组件作者 checklist

1. **不需要 import ignite**：有 `Run(ctx) error` + `Shutdown(ctx) error` 两个方法即可。
2. `Run`：阻塞；ctx 取消 = 停止接收新工作；不 panic、不 `os.Exit`、不改全局、不读 `os.Args`；想知道"为什么停"用 `context.Cause(ctx)`。
3. 在途工作若必须完成 → `context.WithoutCancel(ctx)` 自己持有，在 `Shutdown` 里等。
4. `Shutdown`：幂等；可与 `Run` 并发；`Run` 返回后仍可调用；恰好一次；尊重 ctx 预算，耗尽要强制收尾并报错。
5. 被动资源：实现 `Close(ctx) error`，交给 `WithClosers`（顺序 = 构造顺序）或直接 `defer`。
6. 顺序：unit 之间并发无序，要顺序就分层（unit → closer），或用 `contrib/ordered`。
7. 多任期（Leader Election）：包装成函数，每任期**新调用一次** `Run`，不复用一次性对象。
8. 日志：构造函数注入 `*slog.Logger`，不要 `slog.SetDefault`。

## 9. 明确不做（Non-goals）

- 不做 DI 容器 / 服务定位器 / 自动装配 / 接口断言自动报名。
- 不做全局默认实例（无 `ignite.Get()`、无 `Default()`）；`ctx` 不携带应用级资源。
- 不读 `os.Args`、不搜当前目录配置文件。
- **核心不感知配置**：静态加载与动态更新都在 `contrib/config`（见 [CONFIG.md](./CONFIG.md)）。
- 不向业务总线发框架生命周期事件（事件走同步 sink，见 §13）。
- 不做 actor / mailbox / supervision 自动重启。
- 不改 `slog.Default()`、不设全局 OTel provider。
- 核心不 import `net` / `net/http` / `encoding/json`，根包零第三方依赖。

## 10. 决议记录（全部已定）

| 编号 | 议题 | 决议 |
|---|---|---|
| — | 运行单元命名 | `Unit`（拒绝 `Actor` / `Service` / `Task` / `Runner`） |
| — | 入口签名 | `Run(ctx, units []Unit, opts ...Option)` —— 函数式选项能区分"未设置"与"显式 0"，避免 lynx `Timeout=0` 折叠成默认值的歧义 |
| — | 预算模型 | 三段独立：`DrainTimeout`(0) / `ShutdownTimeout`(10s) / `CloseTimeout`(5s)，返回上界与 unit 数量无关 |
| — | `Health` | 状态 + check 注册表留核心，`Liveness`/`Readiness` handler 移出 |
| — | `HTTP` 适配器 | 移出核心 → `contrib/http`，`package http`，`New(srv, ln) *Unit`（见 §7 命名约定） |
| — | `gRPC` 适配器 | `contrib/grpc`，`package grpc`，`New(srv, ln) *Unit`；独立 module（有 `google.golang.org/grpc` 依赖） |
| — | contrib 包命名 | 包名直接用技术栈名（`http`/`grpc`），不加 `x`/`unit` 后缀；与标准库或官方库同名时由调用方 import 别名解决 |
| — | module 边界 | 按依赖边界切，不按目录一刀切：纯标准库薄适配（`http`/`health`/`clock`/`ordered`）合并进核心扩展 module `contrib`；有第三方依赖（`config` 的 yaml）或需独立演进的（`eventbus`）各自独立 `go.mod`（见 §12） |
| — | `Named` | 保持"纯包装器"，仅用于日志与事件归属，不改变契约 |
| — | 停止原因 | `context.WithCancelCause`，unit 用 `context.Cause(ctx)` 读 |
| — | 信号 | `WithSignals()` 不传 = 关闭内建信号处理 |
| D1 | `config` / `eventbus` 归属 | 都进 `contrib/`（`contrib/config`、`contrib/eventbus`） |
| D2 | 顺序启动 | 做 `contrib/ordered` |
| D3 | 时间接缝 | 做 `contrib/clock`（接口 + **公开** Fake） |
| D4 | 测试辅助 | 做 `ignitetest`（放仓库根目录：它是核心的测试配套，不是外部集成） |
| D5 | 有意削减 | 配置动态更新**保留**，改为 `contrib/config` 的 `Store[T]` 快照模型（见 CONFIG.md）；生命周期事件**保留**，改为同步 sink（见 §13）；Wire 支持**保留**为 `contrib/wire`；其余（全局槽、`AppContext`、`lynxtest` L1 fake、键级配置查找）确认削减 |
| — | `Plan` 装配器 | **不引入**。它不解锁任何新能力（`[]Unit` + `[]Option` 全能表达），却是第二条入口路径，且把配置从"一个调用点可见"退化为"分散在各处的 `p.Add`/`p.Drain`/`p.Check`"——与第一条硬规矩冲突，也与反对胖 App 的论证自相矛盾。**约定**：模块只贡献 `[]ignite.Unit`；跨切面的三件事（健康检查、摘流动作、closers）集中在装配点显式列出。迁移示例见 [MIGRATION.md](./MIGRATION.md) |

## 11. 与 oklog/run 的关系

`oklog/run` 的全部监督逻辑是 10 行：并发跑 → 等第一个返回 → 对全部 actor 调 `interrupt(err)` → 等全部退出 → 返回第一个 error。**ignite 的监督循环与它同构，这是刻意的**（内核能被一句话说清、且有长期验证的先例）。README 可以直接写：`ignite.Run` ≈ oklog/run + context + 有界关停 + 摘流 + 资源层 + 健康状态 + 事件。

但两条语义必须刻意**不继承**：

| 维度 | oklog/run | ignite |
|---|---|---|
| 停止信号 | `interrupt(error)` | `Shutdown(ctx)`：永不取消，只有 deadline |
| 有界性 | **无**（不守 interrupt 就永久阻塞） | `Drain + Shutdown + Close` 内必返回 |
| ctx | 无 | `Run(ctx)` 带 Value + 取消 + cause |
| 触发语义 | **第一个返回（哪怕 nil）就中断全部** | 只有非 nil / panic 才触发；nil 不影响其他 unit（errgroup 语义，可表达批处理） |
| 摘流 / 资源层 / 健康 / 事件 | 无 | drain 窗口 + `Closer` LIFO + `Health` 三态 + 同步事件 sink |
| 错误 | 只返回第一个 | `errors.Join` 全部 + `Canceled` 归一化 + panic 带堆栈 |

因此**借形状、不依赖实现**：它不满足三条硬要求（无 ctx、无界、nil 即中断）。

## 12. 内核准入标准与目录边界

**准入标准**：任何概念要进内核，必须能回答 —— **它防止了哪个具体的生产故障？没有它，用户要写多少行、容易错在哪？**

按此标准反查现有内核，每一项都对得上具体故障：ctx 取消语义（防"两套停止信号"）、`Shutdown` 的独立预算 ctx（防关停卡死 / 在途被腰斩）、drain 窗口（防 SIGTERM 后 502）、`Closer` LIFO（防 `sql: database is closed`）、有界等待（防一个坏组件拖死关停）、`Health` 三态（防 readiness 抖动 / liveness 被业务依赖拖挂）、panic recover（防一个 panic 跳过其他 goroutine 的 `defer`）、错误聚合（防只看到第一个错误）、事件 sink（防"框架状态变化无法被观测/断言"，且时序正确、不丢）。

**目录与依赖边界**（每个 `go.mod` 行标注了模块归属；module path 一律等于目录路径）：

```
ignite/                module github.com/deeplooplabs/ignite（核心 + ignitetest；require 为空）
├─ *.go                核心：Unit / Closer / Health / Event / Run / options
├─ ignitetest/         核心的测试配套（同属核心 module）
├─ go.work             本地多模块联调工作区（use + 按版本的 replace；不进任何 go.mod）
├─ hack/test.sh        逐 module 跑测试的脚本（./... 不跨 module，单跑根目录会漏测）
└─ contrib/
   ├─ go.mod           module github.com/deeplooplabs/ignite/contrib（核心扩展 module）
   │                   require：仅核心 ignite（零第三方）
   ├─ http/            *http.Server → Unit 适配器（package http）   ┐
   ├─ health/          Readiness / Liveness handler（import 核心）   ├ 同属核心扩展 module
   ├─ ordered/         顺序启动组合子（不 import 核心）              │
   ├─ debug/           pprof + /loglevel（slog.LevelVar）+ /version   │
   ├─ wire/            Cleanup 幂等关闭适配器（不 import 核心）       ┘
   ├─ clock/           独立 module（go.mod）：时间接缝 + 公开 Fake（require 空）
   │                   └─ 独立原因：被 schedule / cluster require，拆出后它们不必 require 整个扩展 module
   ├─ config/          独立 module（go.mod）：require yaml.v3
   ├─ eventbus/        独立 module（go.mod）：require 空（不 import 核心）
   ├─ grpc/            独立 module（go.mod）：require google.golang.org/grpc v1.80.0（package grpc）
   ├─ schedule/        独立 module（go.mod）：require robfig/cron/v3 + 本地 clock 模块
   ├─ cluster/         独立 module（go.mod）：require 本地 clock 模块（零第三方）
   ├─ registry/        独立 module（go.mod）：require 空（含内存 Backend/Discovery）
   └─ <未来按需新建>    有重型第三方依赖 / 需要真实外部服务的适配器各自独立 module：
                       messaging-kafka/（kafka 客户端）、telemetry/（OTel SDK）、registry-<backend>/、cluster-<backend>/
```

**module 切分规则（4 条硬规矩）**：

1. **按依赖边界切，不按目录一刀切**。判据只有一条：**这个包的 `go.mod` 会不会引入第三方 `require`、或它是否有独立演进节奏**。
   - 纯标准库、与核心契约一一对应的薄适配/小工具（`http`/`health`/`ordered`/`debug`/`wire`）→ 合并进 `contrib` 扩展 module（它只 `require` 核心、零第三方）：用户一次拿到全部薄适配，发版只需打一组 tag。
   - **被多个独立 module 共用的纯标准库基础件（如 `clock`）单独拆成零依赖 module**：否则 `schedule` / `cluster` 为了引一个 `Clock` 接口就得 `require` 整个扩展 module（连带核心版本），徒增耦合。
   - 有第三方依赖（`config` 引 `yaml.v3`；`grpc` 引 `grpc`；kafka 引 kafka 客户端）或需要独立演进的大模块（`eventbus`）→ 各自独立 `go.mod`，按需 `go get`。
2. **module path == 目录路径**，所以**合并或拆出 module 永远不会改变用户 import 路径**。例如 `contrib/http` 属于 module `.../ignite/contrib`，import path 就是 `.../ignite/contrib/http`；`contrib/config` 自带 `go.mod` 后 import path 还是 `.../ignite/contrib/config`。
3. **`go.mod` 里绝不写 `replace`**（Go 只应用主 module 的 `replace`，依赖里的 `replace` 被下游忽略 → lynx 式"仓库内能编译、下游失败"）。本地联调统一靠根 `go.work`：所有模块放进 `use`，跨模块本地源码引用靠 **`replace <module> <version> => <本地目录>`**（必须带版本号）。
   - 实测教训：只写 `use` 不够 —— `use` 声明主模块，但 MVS 在模块图里仍会按 `require` 的版本号去远端拉 `go.mod`（未发布版本直接失败）；而不带版本号的 `replace` 在 `go.work` 里也不合法（Go 会拒绝"对 workspace 模块的所有版本替换"）。
4. **`go` 指令只写主.次版本**（`go 1.25`），不写 patch 版本（避免 lynx 全部 `go 1.26.5` 那种"强制所有用户升级工具链"的效果）。

**tag 与发布规则**：

- **子目录 module 的 tag 必须带目录前缀**：核心 `ignite` 打 `vX.Y.Z`；`contrib` 扩展打 `contrib/vX.Y.Z`；`contrib/config` 打 `contrib/config/vX.Y.Z`；`contrib/eventbus` 打 `contrib/eventbus/vX.Y.Z`。裸 `vX.Y.Z` 只对核心 module 有效，打了子模块也认不到。
- **发布顺序由 `require` 决定**：核心先打 tag → 依赖核心的 `contrib` 扩展再打 tag（否则扩展 module 在 `GOWORK=off` 下编不过）。`config`（只依赖 yaml）和 `eventbus`（零依赖）不依赖核心 tag，可随时独立发版。
- **`require` 是最低版本，不是锁定**：子模块 `require ignite v0.1.0` 不会阻止用户用 `ignite v0.2.0`（MVS 取最大版本）。只有核心出现破坏性 API 变更时才需要同步升级子模块的 `require` 并发版 —— 这与 lynx 那种"所有子模块 `require` 死锁在同一版本"不同：lynx 是因为根包接口被每个子包 import（`Service`/`AppContext`），而 ignite 多数适配器靠**结构化类型**连核心都不 import（`http`/`clock`/`ordered` 的源码与测试都不 import 核心）。

**测试纪律（多 module 最容易踩的坑）**：

`./...` **不会跨 module 边界**。在仓库根跑 `go test ./...` 只会测核心 module，`contrib/config`、`contrib/eventbus` 会被**静默跳过**。所以：
- 本地与 CI 统一用 **`bash hack/test.sh`**（用 bash 内建 `globstar` **自动发现**所有 `go.mod` 逐 module 跑测试，校验每个模块目录都在 `go.work` 的 `use` 中，并对不依赖本地未发布模块的 module 额外做 `GOWORK=off go build` 模拟下游独立拉取）。
- 新增独立 `go.mod` 时**只需把它加进 `go.work` 的 `use`**；若它 `require` 了本地尚未打 tag 的兄弟模块，在 `go.work` 里加对应的按版本 `replace`（`hack/test.sh` 会自动检查遗漏并跳过对它的 `GOWORK=off` 校验）。

**为什么这么做（lynx 实测对照，非空谈）**：

- lynx 有 11 个 `go.mod`，子模块 `require` 全部锁在根 `v1.22.0`，且 10 个模块 `go.mod` 里写了 `replace => ../../`（下游忽略 → 本地源码与下游依赖版本可能不一致）；`contrib/schedule` 只因 import 根包，`go.mod` 就带进了 **33 个 indirect 依赖**（viper/otel/grpc 全套）。
- lynx 的子模块 tag 各自为政且不齐：`contrib/schedule` 有 42 个 tag 到 `v1.22.0`，`contrib/messaging` **只有 `v1.22.0` 一个 tag**，`contrib/log/zap` 停在 `v0.4.0` 自成一系 → 按根版本号 pin 子模块不可行。
- 结论：lynx 的"多模块"既没有换来依赖隔离（核心太重），又付上了版本/tag 碎片化成本。ignite 用"**轻的无依赖包合并 + 重的按依赖边界独立 + 零 replace + 统一测试脚本**"同时拿到两头。
- 另外：`yaml.v3` 自身 `go.mod` 没有 `go` 指令（非裁剪模块），会把它测试用的 `gopkg.in/check.v1` 也带进模块图（体现在 `contrib/config/go.sum` 里）——这正是把 `config` 独立成 module 的理由：不让不用配置模块的人承担这点噪音。

## 13. 生命周期事件

### 13.1 为什么需要，以及 lynx 错在哪

用途：监控、审计、测试断言、运维看板、跨组件联动。lynx 用 15 个 `lynx.*` topic 实现，有两个硬伤：`service.started` 发在 `Start` **之前**（出现 `Starting → Started → Failed` 的错序），`service.stopped` 发在 Bus **停掉之后**（必然丢失）；而且内核与业务总线被硬绑在一起，路由层还得特判"`lynx.*` 强制走内存"。

### 13.2 设计：同步 sink，不是总线

```go
func WithEvents(sinks ...func(Event)) Option
```

契约四条：

1. **同步调用**，在框架自己的时序点上（见 §4.2 的事件列）→ 不丢、不乱序、无需队列与丢弃策略。
2. **sink 不得阻塞**；需要慢操作（发网络请求）自己起 goroutine。框架不排队、不重试、不设超时。
3. 框架 `recover` sink 的 panic 并记日志，不影响关停。
4. **不保证投递到任何总线**。需要跨进程或业务联动就在 sink 里显式 `eventbus.Publish`（3 行），总线存活与否由你负责 —— 不存在"事件发到已停的总线"这种静默丢失。

### 13.3 刻意不叫 `started`

lynx 的 `service.started` 承诺了"已就绪"，但它发在 `Start` 之前。ignite 也不知道 unit 是否就绪：端口在 `Run` 之前就 `Listen` 了，应用层就绪由 `Health` check 表达。所以事件只陈述**框架动作**：`UnitStart` = "我开始调用 `Run` 了"，`UnitExit` = "`Run` 返回了"。**框架不许诺就绪。**

### 13.4 默认免费的那一层：结构化日志

即使不注册任何 sink，框架也会在每个生命周期节点打 `slog` 记录（固定 attr：`ignite.event` / `unit` / `err`）。80% 的监控与审计需求用这一层就够了，零 API 成本、零丢失风险。`WithEvents` 只服务"要在代码里响应或断言"的场景。

### 13.5 为什么在核心而不是 contrib

unit 级事件（`UnitStart` / `UnitExit` / `UnitShutdown` / `UnitStopped`）只有内核知道时序。放 contrib 只能靠包装 `Run` 去猜时序，那正是黑魔法。

## 14. contrib 关键包形态速览

| 包 | 核心 API | 说明 |
|---|---|---|
| `contrib/ordered` | `ordered.New(name string, units ...Unit) *ordered.Group` | 顺序启动（前一个 `Ready()` 关闭后才启动下一个；未实现可选接口 `Ready() <-chan struct{}` 则视为"已调用 `Run`"），**逆序** `Shutdown`，共享框架给的 `sctx` 预算。文档写明：这是唯一一处"顺序"语义，且串行 Shutdown 下前一个吃光预算会影响后一个 |
| `contrib/clock` | `clock.Clock{ Now() time.Time; After(d) <-chan time.Time }`、`clock.Real`、`clock.Fake`（`Advance`） | 与 lynx 同形状（消费方是 cluster 租约续约、registry stale 判定、schedule）；Fake 必须**公开**（lynx 放在 `internal/clock` 是缺陷） |
| `contrib/wire`（核心扩展 module 内） | `wire.NewCleanup(fn func()) *wire.Cleanup`（`Close(ctx) error`） | **已修正旧草案**：撤销原先的 `wireapp.App{...}` / `wireapp.Run` 聚合对象设计（与"不加 App/Plan 装配器"决议一致）。只提供 `sync.Once` 保护的 `func()` cleanup → Closer 适配器（避免同时 `defer` 和 `WithClosers` 时重复调用）+ `wire.Build` provider 模板文档。**不提供 lynx 式 `Bootstrap`、不把 cleanup 挂到框架 hook** |
| `contrib/config` | `Load[T]`、`Store[T]`、`Source`、`FileSource`、`WatchUnit` | 见 [CONFIG.md](./CONFIG.md) |
| `contrib/eventbus` | `Publish(ctx, b, topic, v)`、`Subscribe(ctx, b, topic, h) → Subscription`、`Bus` / `Transport` / `Topic[T]` / `Event[T]` / `RawEvent` / `Invoke` | 继承 lynx 内核，剥离三级隐式 Bus 解析、`lynx.*` 内建 topic、`EventHandler` 四方法 + `Init` 壳。**骨架阶段的取舍**：扇出是并发的（一个 handler 失败不影响其他），因此没有 lynx 的 `ContinueOnError`；`WithMaxInFlight` / `WithAutoAck` / `WithRetry` / `WithHandlerTimeout` 已实现；内存 transport 没有 ack 语义（失败不重投，重试只在 `Invoke` 内）；`transport.Subscribe` 在持有 bus 锁时调用以避免并发重复建订阅。尚未实现：配置路由（`Resolver` / `TopicConfig`）、重投限流、OTel middleware |
| `contrib/health` | `LivenessHandler(h)`、`ReadinessHandler(h)` | 默认 JSON + 2s check 超时，可覆盖 |
| `contrib/http`（扩展 module 内） | `ignitehttp.New(srv, ln) *http.Unit`（包名 `http`） | 见 §7 |
| `contrib/grpc`（独立 module） | `ignitegrpc.New(srv, ln) *grpc.Unit`（包名 `grpc`） | `Run` 调 `Serve`（归一化 `ErrServerStopped`）；`Shutdown` 先 `GracefulStop`，预算耗尽强制 `Stop` 并返回 `DeadlineExceeded`；首次 `Shutdown` 的 ctx 决定优雅预算，重复/并发幂等 |
| `contrib/schedule`（独立 module） | `schedule.New(opts...)`、`s.Cron(spec, fn, taskOpts...)`、`s.Every(d, fn, ...)`、`Remove(id)` | `Scheduler` 本身是 Unit（一次 Run）；无 `Init`；任务 ctx 派生自 Run 的 ctx（Shutdown 先停触发 → 取消任务 ctx → 在预算内等在途）；`WithExclusive` 本实例跳过重叠、`WithLock(Locker, key)` 显式跨实例互斥；cron 解析用 `robfig/cron/v3`（零传递依赖），时间源用 `clock.Clock`（Fake 可确定性测试） |
| `contrib/registry`（独立 module） | `NewRegistrar(backend, inst, opts...)`（`Run`/`Shutdown` + `Deregister(ctx)`）、`Backend`/`Discovery`/`Watcher`、`NewMemory()` | Registrar 本身是 Unit；注销幂等且 `WithDrain(reg.Deregister)` 与 `Shutdown` 共享同一次执行，注销开始后立刻停发心跳；`inst.Addr` 装配时给定（提前 Listen，无轮询）；`Backend` 显式要求 Register/Deregister 幂等 |
| `contrib/cluster`（独立 module） | `NewSingleton(name, elector, term TermFunc, opts...)`、`Elector`/`Lease` 接口、`NewMemoryElector(...)`（含 TTL 与 fencing） | Singleton 是 Unit。每次当选**全新调用** `term(termCtx)`（局部状态天然全新，杜绝跨任期 `doneOnce`/`taskCtx` 残留）；丢租约先取消 termCtx **并 join 任期退出**再竞选，结构上消除脑裂双跑；term 自然返回 nil → 释放租约并返回 nil；panic recover 成错误；Shutdown 有预算上界 |
| `contrib/health` | `LivenessHandler(h)`、`ReadinessHandler(h)` | 默认 JSON + 2s check 超时，可覆盖 |
| `contrib/debug`（扩展 module 内） | `debug.New(opts...) http.Handler`（`WithVersion` / `WithLevelVar` / `WithPprof`） | pprof（显式挂在私有 mux，不用 DefaultServeMux）、`GET/PUT /loglevel`（直接操作 `slog.LevelVar`，严格 JSON 字段校验）、`GET /version` |
| `ignitetest` | `Run(t, fn func(ctx) error)`、`Logger(t) *slog.Logger`、`Events() *Recorder` | `Run`：起 goroutine + `t.Cleanup` 取消 + 等返回 + 断言 nil；`Logger`：接到 `testing.TB`；`Recorder`：收集 `Event` 供顺序断言 |

`ignitetest` 放根目录而不是 `contrib/`：它不是与外部系统的集成，而是核心的测试配套（定位类似标准库的 `httptest`）。
