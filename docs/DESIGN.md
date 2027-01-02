# orbit 核心模型设计（v0.4）

> 状态：核心精修版（契约与实现对齐，见 §10 与 §13）。术语冻结：`Unit` / `Closer` / `Health` / `Emitter` / `Topic[T]`；全库通用的选项、构造函数与词汇约定见 §15；装配层（`contrib/start`）见 §16。
> 配套文档：[`CONFIG.md`](./CONFIG.md)（静态 + 动态配置契约）、[`COVERAGE.md`](./COVERAGE.md)（lynx 功能集覆盖复核）。

## 0. 一句话

**先构造、后运行；会跑的东西是 `Unit`，被关的东西是 `Closer`，探针状态是 `Health`，发生的事经绑定到 `Emitter` 的强类型 `Topic[T]` 投递；框架只做监督，不碰业务。**

## 1. 五条硬规矩

1. **局部可推理优先于少写代码。** 没有任何"怕你忘所以替你做"的自动报名：注册健康检查、注册摘流动作、注册资源关闭、注册事件监听，全部是显式函数调用。装配层（§16）把其中一些调用收进了 starter 的 `Build`，收走的只是重复，不是显式性：provider 必须显式登记进 `start.Provide`（没有 import 即生效、`init` 自注册；接口参数只绑定到图里唯一的实现者，多于一个报错、不猜），`Build` 里登记了什么一眼可读。
2. **命名即承诺。** 类型名不许诺没实现的能力（所以是 `Unit`，不是 `Actor` / `Service` / `Task`；事件名按调用边界命名：`-invoking` 表示发起前，`-invoked` 表示返回后；`unit.up_invoked` 只表示 `Up` 调用已返回，结果看 `Err`，不代表就绪）。
3. **构造期依赖走参数/闭包，调用期数据走 `context.Context`。** `ctx` 里只放 request-scoped 数据（trace、request_id、deadline、身份），绝不放 Publishers / DB / Config 这类应用级单例。
4. **框架是库，不是容器。** 入口是普通函数调用，控制权始终在 `main` / `run()` 手里；内核没有 `App` 对象，没有全局实例。`contrib/start` 的 `Bootstrap`（§16）是一次 `orbit.Run` 的装配点局部值：依赖图由装配点在 `start.Provide` 里显式登记，`New` 里一次校验、一次调用完，不读环境、`Run` 返回即封口。
5. **零隐式环境读取。** 内核不读 `os.Args`、不搜当前目录配置文件、不调 `slog.SetDefault`、不设全局 OTel provider。

## 2. 公开 API 全貌

```go
package orbit

// —— 运行单元 ——
type Unit interface {
	Up(ctx context.Context) error
	Down(ctx context.Context) error
}

func UnitFunc(up func(ctx context.Context) error) Unit   // 只有运行，Down 为 no-op
func NewUnit(up, down func(ctx context.Context) error) Unit
func Named(name string, u Unit) Unit                      // 仅用于日志/事件归属

// —— 被动资源 ——
type Closer interface{ Close(ctx context.Context) error }
func CloseFunc(fn func(ctx context.Context) error) Closer

// —— 健康状态与检查注册表（HTTP 呈现层在 contrib/builtin/health）——
type State int32

const (
	StateStarting State = iota // NewHealth 之后、Run 开始之前
	StateRunning              // Run 已开始
	StateDraining             // 摘流开始，单向不可回退
)

type Health struct{ /* unexported */ }

func NewHealth() *Health
func (h *Health) Register(name string, check func(ctx context.Context) error) error // 显式注册；空名/nil/重名返回 error
func (h *Health) State() State
func (h *Health) Check(ctx context.Context) error // 并发执行全部 check，返回带名字前缀的 errors.Join；响应调用方 ctx 超时/取消
func (h *Health) Report(ctx context.Context) map[string]error // 逐项结果（key 为检查名，通过项值为 nil）；与 Check 相同的 ctx 契约

// —— 生命周期事件：每种都是独立值类型（见 §13）——
type AppStartingEvent struct{ Time time.Time }
type AppDrainingEvent struct{ Time time.Time }
type AppStoppingEvent struct{ Time time.Time }
type AppClosingEvent struct{ Time time.Time }
type UnitUpInvokingEvent struct { Time time.Time; Unit string }
type UnitUpInvokedEvent struct { Time time.Time; Unit string; Err error }
type UnitDownInvokingEvent struct { Time time.Time; Unit string }
type UnitDownInvokedEvent struct { Time time.Time; Unit string; Err error }

// —— Emitter 与强类型 Topic[T] ——
type Emitter struct{ /* unexported */ }
type Topic[T any] struct{ /* bound to one Emitter */ }

func NewEmitter() *Emitter
func WithAsyncDelivery() TopicOption
func NewTopic[T any](em *Emitter, kind string, opts ...TopicOption) (*Topic[T], error)
func (t *Topic[T]) Kind() string
func (t *Topic[T]) Subscribe(h func(context.Context, T))
func (t *Topic[T]) Publish(ctx context.Context, ev T)

func (em *Emitter) AppStarting() *Topic[AppStartingEvent]
func (em *Emitter) UnitUpInvoking() *Topic[UnitUpInvokingEvent]
func (em *Emitter) UnitUpInvoked() *Topic[UnitUpInvokedEvent]
func (em *Emitter) AppDraining() *Topic[AppDrainingEvent]
func (em *Emitter) AppStopping() *Topic[AppStoppingEvent]
func (em *Emitter) UnitDownInvoking() *Topic[UnitDownInvokingEvent]
func (em *Emitter) UnitDownInvoked() *Topic[UnitDownInvokedEvent]
func (em *Emitter) AppClosing() *Topic[AppClosingEvent]
func (em *Emitter) Sealed() <-chan struct{} // closes after closers, before Topic deliveries drain

// —— 唯一入口 ——
func Run(ctx context.Context, units []Unit, opts ...Option) error

var ErrNoUnits = errors.New("orbit: no units")

// —— 选项 ——
func WithLogger(l *slog.Logger) Option
func WithHealth(h *Health) Option
func WithDrain(fns ...func(context.Context) error) Option      // drain 动作：优雅/自然完成时执行，异常失败跳过
func WithDrainTimeout(d time.Duration) Option                  // LB 传播等待窗口，默认 0（仅优雅路径等待）
func WithDrainFuncTimeout(d time.Duration) Option              // drain 函数执行预算，默认 3s（与窗口并行）
func WithShutdownTimeout(d time.Duration) Option               // 停止阶段预算，默认 10s（显式 0 生效，负数忽略）
func WithCloseTimeout(d time.Duration) Option                  // 关资源阶段预算，默认 5s（显式 0 生效，负数忽略）
func WithClosers(cs ...Closer) Option
func WithEmitter(em *Emitter) Option          // 接入预先创建、已绑定 Topic 的 emitter
func WithSignals(sigs ...os.Signal) Option   // 默认 SIGINT/SIGTERM；显式传空参 WithSignals() 关闭内建信号处理
```

事件 API 采用九种独立值类型与 `Emitter`/`Topic[T]`，不再暴露统一的 `Event`/`EventKind` 枚举。所有 timeout Option 统一约定：**默认值只在未传 Option 时生效；`d >= 0` 均生效（显式 `0` 就是零预算/零等待，不折叠成默认值）；负数忽略**。contrib 的构造函数对非法值直接报错，全库规则与成文例外见 §15。核心 import 只剩 `context` `errors` `fmt` `log/slog` `os` `os/signal` `runtime/debug` `sync` `sync/atomic` `syscall` `time` —— **不 import `net` / `net/http` / `encoding/json`**。

Topic 调度契约：每个 Topic 持有独立 FIFO 队列，不同 Topic 的回调互不串行。单个事件的多个 handler 并发执行；同一 Topic 的事件仍按 FIFO 逐个处理，并等待当前事件全部 handler 完成后再处理下一个。默认同步投递：Topic 空闲时 `Publish` 等本事件完成；Topic 已在投递时只入队并立即返回。传入 `WithAsyncDelivery()` 后，`Publish` 始终交给该 Topic 的 worker 并立即返回。handler 的启动/完成顺序不保证，业务需自行保护共享状态；`Run` 收尾会封口并等待所有 Topic 排空，因此异步 handler 不会越过 `Run` 返回继续运行。

## 3. 核心契约

### 3.1 `Unit`：两个动作，一个都不能撒谎

| | `Up(ctx)` | `Down(ctx)` |
|---|---|---|
| 语义 | 阻塞运行 | 优雅关停：停止接收新工作，等在途完成 |
| ctx 取消 | **会被框架取消**，取消 = 别再接新活 | **永不取消**，只有 deadline |
| ctx 携带 | 父 ctx 的 Value（`WithoutCancel` 派生） | 同左 |
| deadline | 无（父 ctx 的 deadline 不传入，取消权归框架） | 停止阶段预算 |
| 返回 nil | 自然完成，不影响其他 unit | 收尾成功 |
| 返回 error | 失败 → 触发全应用关停 | 计入聚合错误 |
| 调用次数 | 每个传入元素恰好一次 | 每个传入元素恰好一次（无论 `Up` 如何结束） |

六条规则：

1. `Up` 阻塞，但可以在任何时刻返回；单个 unit 返回 `nil` 不影响其他 unit。
2. 无论 `Up` 如何结束（自然完成 / 失败 / panic / 被取消），框架都会对 `units` 中的**每个元素恰好调用一次** `Down`。因此**不要在 `units` 里重复传入同一个 unit 实例**（否则它会被并发 Up 两次、Down 两次）。
3. `Down` **不要求幂等**（框架不会重复调用它），但**必须与 `Up` 并发安全地交错**：它可能与 `Up` 并发执行，也可能在 `Up` 已返回之后才开始，还可能发生在 `Up` 已因失败/panic 退出之后。
4. **收尾逻辑只写一处**：双方法型组件把优雅收尾放在 `Down`（`Up` 收到 ctx 取消后配合退出，不要在 `Up` 的取消分支和 `Down` 里重复关闭同一资源）；只有运行逻辑的函数任务用 `UnitFunc`，在 `Up` 内部靠 `ctx.Done()` + `defer` 收尾（其 `Down` 为 no-op，无重叠）。
5. `Down` 的 ctx **永不取消、只有 deadline**；预算耗尽时应主动强制收尾（如 `srv.Close()`）并返回错误。
6. 不允许 panic 逃逸（框架会 recover 成带堆栈的错误兜底，但那是安全网，不是契约），不允许 `os.Exit`、修改全局状态或读 `os.Args`。

**停止原因可读（`context.Cause(workCtx)`）**：框架用 `context.WithCancelCause` 派生 `workCtx` 并在停止阶段取消它 ——
- 异常失败（`triggerFailed`）：cause 为触发错误（含 `"unit <label>: "` 包装，`errors.Is` 可追溯原始错误；panic 为带堆栈的错误文本）。
- 优雅触发（信号 / 父 ctx 取消）：cause 为 `context.Cause(sigCtx)` —— 普通 `cancel()` 或信号是 `context.Canceled`；若调用方用 `context.WithCancelCause` 传了自定义原因（如 `cancel(errRollingRestart)`），**unit 内同样能读到这个原因**（同时它也会计入 `Run` 返回值）。
- 全部自然完成：`cancelWork(context.Canceled)` 做兜底清理（此时 unit 已退出，无人在读）。

### 3.2 `workCtx` 取消与 `Down` 并发推进

进入停止阶段时，框架先 `cancelWork(cause)`，随即并发调用各 unit 的 `Down(sctx)`，同时在 `ShutdownTimeout` 内等待所有 `Up` 返回。这意味着：

- `Down(sctx)` 是"给你预算把在途的收完"：拿到的 `sctx` 是"未取消 + 带 deadline"形态，可直接传给 `http.Server.Shutdown`、gRPC `GracefulStop`、消费者 drain。组件不要无视 `sctx` 预算无限等待。
- `workCtx` 取消（`ctx.Done()`）是"停止运行 / 别再接新活"信号：
  - 对 `http.Server` 这类由 `Down` 驱动的组件，`Up` 只阻塞在 `Serve(ln)` 上，不听 `workCtx`，完全由 `Down` 关闭 —— 最干净。
  - 对在途工作**必须**不受 `workCtx` 取消影响地执行完的后台 goroutine，组件可在 `Up` 内用 `context.WithoutCancel(ctx)` 派生局部任务 ctx，并在 `Down(sctx)` 里按预算等待这些后台工作收尾。
  - 对纯函数任务（`UnitFunc`），直接在 `Up` 内监听 `ctx.Done()` 退出并用 `defer` 做快速清理即可（没有 `Down` 与它重叠）。

### 3.3 `Closer`：被关的东西

- 在所有 unit 的 `Up` 都退出（或超出 `ShutdownTimeout` 被放弃等待）之后关闭，顺序是**注册逆序（LIFO）**，与构造顺序天然相反。
- 各 `Closer` **串行**执行（LIFO 本就是为了保证因果顺序），但**共享同一个 `closeCtx`**（截止时间为 `CloseTimeout`），不是每个 closer 各给一份完整预算。
- `Close(ctx)` 在独立 goroutine 里调用以防卡死：超时后框架放弃等待并记录错误（`closer <下标>: did not finish within budget: ...`），继续尝试后续 closer。
- **一旦 `closeCtx` 预算已耗尽，剩余未执行的 closer 不再调用 `Close`**，直接计入一条 `closer <下标>: skipped because close budget exhausted` 错误（避免向已过期的 ctx 塞任务或叠加后台 goroutine）。
- 简单资源（DB pool、文件）用 `run()` 里的 `defer` 就够（`orbit.Run` 返回后执行，无 ctx 限制）；只有"必须在所有 unit 之后、且在 `Run` 返回之前带预算关闭"的资源（Publishers、Transport）才需要注册成 `Closer`。

### 3.4 顺序语义

- **unit 之间无序**（并发启动、并发 Down）。需要顺序就分层表达：`unit → closer`。
- 例：HTTP server 与 consumer 是 unit（并发停）；Publishers 是 closer（在它们之后关）；DB 用 `defer`（最后关）。
- 少数"必须等 A 进入运行态再启动 B"的场景用 `contrib/builtin/ordered` 组合子（见 §14），不进核心。

## 4. `Run` 的状态机

### 4.1 触发源

| 触发源 | 路径 |
|---|---|
| 调用 `Run` 时传入的 `ctx` **已经处于取消状态** | **立即返回 `ctx.Err()`**：不启动任何 unit、不发事件、不改 `Health` 状态 |
| OS 信号（默认 SIGINT / SIGTERM） | 优雅（`triggerGraceful`） |
| 调用方取消传入的 `ctx`（在 `Run` 开始后） | 优雅（`triggerGraceful`） |
| 任一 `Up` 在 `workCtx` 未取消时返回非 nil error | 异常（`triggerFailed`，错误原样作为触发原因） |
| 任一 `Up` panic（recover 成带堆栈 error） | 异常（`triggerFailed`） |
| 所有 `Up` 都返回 nil | 自然完成（`triggerCompleted`） |

### 4.2 阶段

| 阶段 | 优雅（信号 / 父 ctx 取消） | 异常失败（unit 非 nil / panic） | 自然完成（全 unit 返回 nil） | 预算与上界 / 事件 |
|---|---|---|---|---|
| 0 启动 | 并发启动全部 unit | 同左 | 同左 | 无超时；`app.starting` → 按序发全部 `unit.up_invoking` |
| 1 摘流 | `health.setDraining()`（readiness 503）；`workCtx` **不动** | 同左 | 同左 | —；`app.draining` |
| 2 drain | 并发跑 `WithDrain` 函数 **且** 等 `DrainTimeout` 传播窗口（并行，不串行相加） | **整个跳过**（不跑 drain 函数、不等窗口） | 跑 `WithDrain` 函数，但**不等传播窗口** | drain 函数预算 `DrainFuncTimeout`（默认 3s）。阶段上界：优雅 `max(DrainTimeout, DrainFuncTimeout)`（无 drain 函数时为 `DrainTimeout`）；自然完成 `DrainFuncTimeout`（无 drain 函数为 0）；异常 `0` |
| 3 停止 | `cancelWork(cause)` + 并发 `Down(sctx)` + 有界等所有 `Up` 返回 | 同左 | 同左 | `ShutdownTimeout`（默认 10s）；`app.stopping` → 按序发全部 `unit.down_invoking` → 并发转入 `unit.up_invoked`（此前未返回的 `Up`）与 `unit.down_invoked`（`Down` 返回） |
| 4 关资源 | 串行 LIFO `Close(closeCtx)` | 同左 | 同左 | 共享 `CloseTimeout`（默认 5s），过期后剩余 closer 记跳过错误；`app.closing` |
| 5 返回 | `errors.Join` | `errors.Join` | `errors.Join` | closer 完成后 Emitter 封口，再排空已接收的 Topic 投递；最终聚合结果由 `Run` 返回 |

**drain 的三个角色分开，各管一件事、零隐式联动报错**：
- `WithDrain(fns...)` 函数 = "把注销动作做完"（失败、超时或 panic **只写 `slog` 日志、绝不计入 `Run` 返回值**）。
- `WithDrainTimeout(d)`（默认 0）= "给 LB 留多久传播时间"，只在优雅关停（进程在线被摘流）时有意义，所以自然完成和异常失败都不等它；本地开发默认 0 → Ctrl+C 不空等窗口。
- `WithDrainFuncTimeout(d)`（默认 3s）= drain 函数自身的执行预算，独立于窗口 —— 窗口短（如 2s）不会把注销动作半路砍断，注销函数卡死也不会把关停拖过预算。
- 为什么 `DrainTimeout=0` 有 drain 函数时仍然执行它们？因为"注册了注销动作却因窗口为 0 而静默不跑"就是 lynx `ErrDrainHooksRequireDrainTimeout` 的同类黑魔法。框架永远执行显式注册的 drain 函数（除异常失败外），只是用独立预算约束它，并用 `max(...)` 保证阶段上界严格成立。

### 4.3 伪代码（与 `run.go` 结构对应）

```go
func Run(ctx context.Context, units []Unit, opts ...Option) error {
	if ctx == nil { return errors.New("orbit: nil context") }
	if len(units) == 0 { return ErrNoUnits }
	for i, u := range units { if u == nil { return fmt.Errorf("orbit: units[%d] is nil", i) } }
	if err := ctx.Err(); err != nil { return err } // 启动前已取消：快速失败，零副作用

	o := newOptions(opts...)
	em := o.emitter
	if em == nil { em = NewEmitter() }
	if err := em.adopt(o.logger); err != nil { return err }
	// 生命周期回调继承父 ctx 的 Value，但不继承 caller cancel/deadline；Run 结束后再取消。
	eventCtx, cancelEvents := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelEvents()
	sigCtx := ctx
	if len(o.signals) > 0 {
		var stop context.CancelFunc
		sigCtx, stop = signal.NotifyContext(ctx, o.signals...)
		defer stop()
	}
	workCtx, cancelWork := context.WithCancelCause(context.WithoutCancel(sigCtx))
	defer cancelWork(nil)
	labels := precomputeLabels(units) // Named 名字或 "#i"

	if o.health != nil { o.health.setRunning() } // CAS 单调推进，不会回退
	em.appStarting(eventCtx) // app.starting

	// 阶段 0：先发完全部 unit.up_invoking，再起 goroutine
	results := make(chan outcome, len(units)) // 带缓冲：卡死 unit 迟到退出也不会卡发送
	for i := range units { em.unitUpInvoking(eventCtx, labels[i]) }
	for i, u := range units {
		go func(i int, u Unit) {
			err := safeUp(u, workCtx, labels[i]) // recover panic（含堆栈），包装 "unit <label>: %w"
			canceled := workCtx.Err() != nil      // 采样：Up 返回时 workCtx 是否已被框架取消
			em.unitUpInvoked(eventCtx, labels[i], err)
			results <- outcome{i, err, canceled}
		}(i, u)
	}

	// 等第一个触发事件（sigCtx.Done → 优雅；非 nil 结果 → 异常；全 nil → 自然完成）
	// 维护 pending（尚未返回结果的 unit 数）、runErrs[]、runCanceled[]

	// 阶段 1：摘流
	if o.health != nil { o.health.setDraining() }
	em.appDraining(eventCtx) // app.draining

	// 阶段 2：drain（异常失败直接 return）
	// - 收集非 nil drain 函数；仅在优雅路径创建 DrainTimeout 窗口 timer
	// - 并发执行 drain 函数（fnCtx 预算 DrainFuncTimeout，错误只记日志），wg → fnsDone channel
	// - select 同时等窗口与 fnsDone，stageTimer（预算 = max(窗口, 有函数时 DrainFuncTimeout)）兜底：
	//   两者都完成立即继续，或到达硬上界时放弃未完成的 drain 函数并记 Warn 日志继续
	runDrain(o, sigCtx, trigger)

	// 阶段 3：停止
	stopCtx, cancelStop := context.WithTimeout(context.WithoutCancel(sigCtx), o.shutdownTimeout)
	defer cancelStop()
	em.appStopping(eventCtx) // app.stopping
	cancelWork(selectCause(trigger, triggerErr, sigCtx)) // 失败传 triggerErr；优雅传 context.Cause(sigCtx)
	for i := range units { em.unitDownInvoking(eventCtx, labels[i]) } // 先按序发完，再起 Down goroutine
	shutdownDone := make(chan shutdownOutcome, len(units))               // 有缓冲投递 {idx, err}，迟到发送也绝不阻塞
	// 并发启动各 Down：safeDown(u, stopCtx, label) → publish unit.down_invoked → shutdownDone <- {idx, err}
	// shutdownErrs 只由主 goroutine 在下方收集循环（含到期非阻塞排空）里写入，与 runErrs 机制一致 ——
	// 超时后被放弃等待的迟到 Down 绝不写共享切片（否则与 buildResult 读取 shutdownErrs 产生数据竞争）。

	// 统一收集循环：直到 pending == 0 且 shutdownFinished == len(units)，或 stopCtx.Done()。
	// 命中 stopCtx.Done() 时，先用非阻塞 for-select(default) 把 results 和 shutdownDone 里
	// 已经到达的通知全部排空，再退出循环 —— 消除 select 在预算到期瞬间的随机误报超时。
	// pending 与 shutdownRunning 均来自真实收到的通知计数，不依赖 atomic 计数器。

	// 阶段 4：关资源（LIFO，串行共享 closeCtx）
	em.appClosing(eventCtx) // app.closing
	closeCtx, cancelClose := context.WithTimeout(context.WithoutCancel(sigCtx), o.closeTimeout)
	defer cancelClose()
	// 逆序遍历非 nil closers：若 closeCtx.Err() != nil → 记 skipped 错误不再调用；
	// 否则 closeBounded（goroutine 内 recover 带堆栈调 Close，select errCh 或 closeCtx.Done()）

	// 阶段 5：聚合返回；封口 emitter，并等待已接收的 Topic 投递排空。
	err := buildResult(...) // errors.Join(...)
	em.closeAndSettle()
	return err
}
```

辅助语义：

- **为什么先在主 goroutine 发完 `unit.up_invoking` / `unit.down_invoking` 再起 goroutine**：保证 `unit.up_invoking` 严格按 `units` 顺序且全部位于 `app.draining` 之前；`unit.down_invoking` 严格按 `units` 顺序、位于 `app.stopping` 之后且先于任何实际的 `Down` 调用。
- **超时放弃的 goroutine 可能仍在后台运行**：任何 Go 框架都无法强杀一个无视 ctx 的 goroutine。orbit 的取舍是：保证 `Run` 在预算内返回（上界见下），用带缓冲 channel 保证迟到的结果写入不阻塞，用 emitter 封口保证迟到事件不再调用用户 sink 或写日志。因此组件作者**仍必须让 `Up` 和 `Down` 尊重预算**。
- **返回时间上界**（自阶段 1 摘流起算，设 `W = DrainTimeout`，`F = 有非 nil drain 函数时的 DrainFuncTimeout 否则 0`）：优雅路径 `max(W, F) + ShutdownTimeout + CloseTimeout`；自然完成 `F + ShutdownTimeout + CloseTimeout`；异常失败 `ShutdownTimeout + CloseTimeout`。默认参数下（有注销函数、优雅退出）典型上界为 `max(0, 3s) + 10s + 5s = 18s`，且**与 unit 数量无关** —— 这正是与 lynx `Σ StopTimeout` 随服务数线性膨胀的关键区别。

## 5. 错误与归一化

| 情况 | 处理 |
|---|---|
| `Up` 返回 nil（等待阶段） | 正常，继续等 |
| `Up` 返回非 nil（等待阶段） | 真失败 → 异常路径 |
| `Up` 返回非 nil，且返回时 `workCtx` **已被框架取消**，且 `errors.Is(err, context.Canceled)` | 归一化为正常退出（不计入错误；支持 `fmt.Errorf("worker: %w", ctx.Err())` 包装形式） |
| `Up` 返回非 nil，且返回时 `workCtx` **尚未被框架取消**（例如 drain 窗口内自己因内部原因返回包装过的 `context.Canceled`） | **计入聚合**（属于业务自身的真实失败，不因为错误链含 `Canceled` 而被误吞） |
| `Up` panic | recover → 带堆栈的 error → 异常路径（`unit.up_invoked` 的 `UnitUpInvokedEvent` 带该 error） |
| 停止预算内完成的 `Down` 返回 error（含 `DeadlineExceeded`）或 panic（带堆栈） | 计入聚合（预算耗尽是必须被看见的关停失败）；超时放弃等待后才返回的迟到结果忽略（由下文的超时数量错误体现） |
| `WithDrain` 函数失败、超时或 panic（带堆栈） | **只写 `slog` 日志，不计入 `Run` 返回值、不阻塞关停** |
| `Closer.Close` 返回 error、超时或 panic（带堆栈） | 计入聚合 |
| `closeCtx` 预算已耗尽后剩余的 closers | 不再调用 `Close`，逐个计入 `skipped because close budget exhausted` 错误 |
| 预算耗尽仍有 unit 未退出或 `Down` 未完成 | 计入聚合（错误信息含准确数量，已排空的结果不算未退出），`Run` 仍按时返回 |
| 优雅触发且无错误 | 返回 `nil` |
| 优雅触发且调用方用 `WithCancelCause` 给了非 `context.Canceled` 的 cause | cause 计入聚合（让"主动带原因关停"能反映到退出码） |
| 所有 unit 自然完成且无错误 | 返回 `nil`（但仍会跑完 `Down` 与 `Close`） |
| `units` 为空 | `ErrNoUnits`（不空等） |

错误包装由源头负责（`fmt.Errorf("kafka consumer: %w", err)`）；框架不要求 `Name()`，只在 `Named` 包装过时用于日志与事件。

## 6. `Health`：核心只管状态与检查，呈现层在 contrib

```
StateStarting ──Run 开始──▶ StateRunning ──摘流──▶ StateDraining（单向，不可回退）
```

核心提供四件事，零策略：

- `Register(name, check) error`：显式注册，无接口断言自动收集。`name` 为空、`check` 为 nil、或与已有检查项**重名**时返回 `error`（不静默忽略、不重复注册；失败调用不污染注册表）。返回 `error` 不妨碍旧式 `h.Register("x", fn)` 语句写法（Go 允许忽略返回值）。
- `State()`：当前状态（`StateStarting` → `StateRunning` → `StateDraining`）。通过内部 CAS 单调递增推进（`advance(to)` 只在 `to > cur` 时生效），**任何并发交错或重复 `Run` 复用同一个 `Health` 都不会让状态从 `Draining` 回退到 `Running`**。
- `Check(ctx) error`：并发执行全部 check（每个 check 独立 goroutine，`panic` 被 recover 为含堆栈的错误），按**注册顺序**把非 nil 错误包成 `"<name>: <err>"` 做 `errors.Join`（聚合顺序确定，不受 goroutine 完成先后影响）。
- `Report(ctx) map[string]error`：与 `Check` 同一套并发执行逻辑，返回非 nil 的 `map[检查名]结果`（通过的项值为 `nil`；因为 `Register` 禁止重名，map key 不会互相覆盖）。供需要结构化逐项输出的调用方使用（如 `contrib/builtin/health` 的 `checks` 字段）。

**`Check` / `Report` 的共同 ctx 契约（防卡死兜底）**：核心不内置超时策略，但**严格响应调用方 `ctx` 的取消与超时**。所有检查 goroutine 把结果写入**容量为 `len(checks)` 的带缓冲 channel**；主流程在「全部收齐」与「`ctx.Done()`」之间 select，且命中 `ctx.Done()` 时会先非阻塞排空已到达的结果，再把**仍未返回的检查项**标记为 `"<name>: <ctx.Err()>"` 后立即返回。
- 因此即使某个业务 check 函数**完全无视 `ctx` 死循环/死锁**，`Check`/`Report`/`contrib/builtin/health.ReadinessHandler` 也照样按预算返回，不会因为 `wg.Wait()` 裸等而永久挂起。
- 边界说明：那个死锁的检查 goroutine 本身无法被 Go 强制杀死，但它写 channel 不会阻塞（有缓冲），不会在 `Check` 返回后造成额外的发送阻塞或堆积。

呈现层在 `contrib/builtin/health`：

| 端点 | 200 条件 | 说明 |
|---|---|---|
| `health.LivenessHandler(h)` | 恒 200 | 只反映进程存活，**绝不调用业务 check** |
| `health.ReadinessHandler(h, opts...)`（返回 `(http.Handler, error)`，负的检查预算在构造期报错） | `State() == StateRunning` 且 `Report(ctx)` 全部通过 | `starting` / `draining` / 任一 check 失败或超时 → 503；超时预算由 `WithCheckTimeout`（默认 2s）给出 |

`contrib/builtin/health` 响应体（`status` 取 `ok|starting|draining|unhealthy`）：
- 通过：`{"status":"ok","checks":{"postgres":"ok"}}`（无检查项时 `checks` 字段省略）
- 失败：`{"status":"unhealthy","checks":{"postgres":"connection refused","redis":"ok"}}`（未在超时前完成的项值为 `... context deadline exceeded`）
- 未运行/摘流：`{"status":"starting"}` / `{"status":"draining"}`（不跑业务 check）

`status` 是**探针结论**而不是 `State.String()`：运行态且检查全部通过写 `ok`，其余三个取值与状态名同名。

不用 `contrib/builtin/health` 也完全可以：自己读 `h.State()` + `h.Check(ctx)` / `h.Report(ctx)` 就能接 gRPC health、Prometheus、Consul。

`Health` 与 `Run` 通过 `WithHealth` 绑定；不传则 `Run` 不接触任何健康状态，应用也完全可以不要健康端点。

## 7. 参考适配器：`contrib/builtin/http`

**包名就是 `http`，不加后缀**。与标准库 `net/http` 同名带来的唯一代价是：同一文件同时 import 两者时，调用方需给其中一个起别名（文档示例统一写 `orbithttp "github.com/deeplooplabs/orbit/contrib/builtin/http"`；包内实现用 `nethttp` 引用标准库）。

类型命名与构造函数约定（`contrib/grpc` 未来同样遵守）：
- 适配器类型叫 **`Unit`** 而不叫 `Server` —— 避免 `http.Server` / `grpc.Server` 被误认成标准库或官方包的类型；
- 构造函数统一 **`New(srv, ln) *Unit`**（包名已表达技术栈，不需要 `NewServer`/`NewUnit` 之类重复词）。`http.New` / `grpc.New` 不返回 error：nil 的 `srv` / `ln` 在 `Up` 时报错，`Down` 对 nil 的 `srv` 返回 nil（关停阶段不因装配错误失败）。这是 §15 约定 3 的成文例外。

```go
package http // github.com/deeplooplabs/orbit/contrib/builtin/http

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

// New 返回一个满足 orbit.Unit 的 HTTP 服务单元（不 import orbit，结构化类型）。
func New(srv *nethttp.Server, ln net.Listener) *Unit { return &Unit{srv: srv, ln: ln} }

func (u *Unit) Up(ctx context.Context) error {
	if err := u.srv.Serve(u.ln); err != nil && !errors.Is(err, nethttp.ErrServerClosed) {
		return fmt.Errorf("http: serve: %w", err)
	}
	return nil
}

func (u *Unit) Down(ctx context.Context) error {
	if err := u.srv.Shutdown(ctx); err != nil {
		_ = u.srv.Close() // 预算耗尽，强制断开
		return fmt.Errorf("http: shutdown: %w", err)
	}
	return nil
}
```

没有 `select`、没有 goroutine、没有 `WithoutCancel`：因为 `Up` 与 `Down` 是两个独立动作，标准库自己保证并发安全。`ln` 在 `Up` 之前就 `net.Listen` 好，端口冲突当场同步报错，`ln.Addr()` 立即可知（注册中心不再需要 50ms 轮询 `Endpoints()`）。

自己实现时三个易错点：① `http.ErrServerClosed` 归一化（漏了 → 正常关停也变成非零退出码）；② 预算耗尽补 `srv.Close()`（漏了 → 剩余连接泄漏）；③ 必须传提前 Listen 好的 `ln`。上面的参考实现是刻意精简的最小正确形状；`contrib/builtin/http` 与 `contrib/grpc` 的产品实现另做了 nil 防御，见上。

## 8. 组件作者 checklist

1. **不需要 import orbit**：有 `Up(ctx) error` + `Down(ctx) error` 两个方法即可。
2. `Up`：阻塞；ctx 取消 = 停止接收新工作；不 panic、不 `os.Exit`、不改全局、不读 `os.Args`；想知道"为什么停"用 `context.Cause(ctx)`。
3. 在途工作若必须完成 → `context.WithoutCancel(ctx)` 自己持有，在 `Down` 里等。
4. `Down`：处理与 `Up` 并发交错；框架保证每个传入元素恰好调用一次（不要求幂等，同一实例勿重复传入 `units`）；尊重 ctx 预算，耗尽要强制收尾并报错。收尾逻辑只放在 `Down` 或 `Up` 取消分支的一处，不重复释放。
5. 被动资源：实现 `Close(ctx) error`，交给 `WithClosers`（按注册逆序关闭，即与构造顺序相反）、登记给装配层的 `Bootstrap.Closer`（§16），或直接在 `run()` 里 `defer`。
6. 顺序：unit 之间并发无序，要顺序就分层（unit → closer），或用 `contrib/builtin/ordered`。
7. 多任期（Leader Election）：包装成函数，每任期**新调用一次** `Up`，不复用一次性对象。
8. 日志：构造函数注入 `*slog.Logger`，不要 `slog.SetDefault`。
9. 做成 starter（按配置段建资源并登记）：照 §16 的契约——只存配置的构造函数，产物上的 `Build(ctx, Builder)`，包成普通 provider `New(cfg, b, opts...) (P, error)` 登记进 `start.Provide`。构造函数只存配置、不做 I/O；建好的资源当场登记，不自己回滚。

## 9. 明确不做（Non-goals）

- 内核不做 DI 容器 / 服务定位器 / 接口断言自动报名，没有 import 即生效的自动装配。接线是 `contrib/start`（§16）在 contrib 层提供的运行时 provider 容器：provider 显式登记进 `start.Provide`，依赖图在 `New` 里一次校验完（缺依赖、歧义、环都在调用任何东西之前报错），接口参数只绑定到唯一的实现者；没有运行期再登记、没有按名字解析、没有服务定位器全局态。
- 不做全局默认实例（无 `orbit.Get()`、无 `Default()`）；`ctx` 不携带应用级资源。
- 不读 `os.Args`、不搜当前目录配置文件。
- **核心不感知配置**：静态加载与动态更新都在 `contrib/config`（见 [CONFIG.md](./CONFIG.md)）。
- 不向业务消息总线发框架生命周期事件（事件由 Emitter 上的强类型 Topic 投递，见 §13）。
- 不做 actor / mailbox / supervision 自动重启。
- 不改 `slog.Default()`、不设全局 OTel provider。
- 核心不 import `net` / `net/http` / `encoding/json`，根包零第三方依赖。
- 不在 `Run` 返回后发布事件或调用事件回调；Emitter 在返回前封口并排空，`Sealed()` 只通知不再接收新事件。

## 10. 决议记录（全部已定）

| 编号 | 议题 | 决议 |
|---|---|---|
| — | 运行单元命名 | `Unit`（拒绝 `Actor` / `Service` / `Task` / `Runner`） |
| — | 入口签名 | `Run(ctx, units []Unit, opts ...Option)` —— 函数式选项能区分"未设置"与"显式 0"，避免 lynx `Timeout=0` 折叠成默认值的歧义 |
| — | `Unit` 方法命名 | `Up` / `Down`（短且对称；`Up` 阻塞运行，`Down` 优雅关停；避免与包级 `orbit.Run` 及 `Closer.Close` 撞名） |
| — | 预算模型 | 停止 `ShutdownTimeout`(10s) 与关资源 `CloseTimeout`(5s) 独立；drain 拆为 `DrainTimeout`（传播窗口，默认 0，仅优雅路径等待）+ `DrainFuncTimeout`（drain 函数预算，默认 3s），两者并行，阶段上界为 `max(...)`；核心的四个 timeout Option 显式 `0` 生效、负数忽略（contrib 的约定见 §15.2） |
| — | `Health` | 状态 + check 注册表留核心（`Register` 返回 error 防重名/空值、`Check` + `Report` 均严格响应 ctx 超时、状态 CAS 单调不回退），`Liveness`/`Readiness` handler 移出到 `contrib/builtin/health`（输出逐项 `checks`） |
| — | `Unit.Down` 幂等 | **不要求幂等**：框架对每个传入元素恰好调用一次 `Down`（同一实例不要在 `units` 里重复传）；组件需处理与 `Up` 并发交错，收尾逻辑只写一处 |
| — | 启动前 `ctx` 已取消 | `Run` 立即返回 `ctx.Err()`，不启动任何 unit、不改健康状态、不发事件 |
| — | `HTTP` 适配器 | 移出核心 → `contrib/builtin/http`，`package http`，`New(srv, ln) *Unit`（见 §7 命名约定） |
| — | `gRPC` 适配器 | `contrib/grpc`，`package grpc`，`New(srv, ln) *Unit`；独立 module（有 `google.golang.org/grpc` 依赖） |
| — | contrib 包命名 | 包名直接用技术栈名（`http`/`grpc`），不加 `x`/`unit` 后缀；与标准库或官方库同名时由调用方 import 别名解决 |
| — | module 边界 | 按依赖边界切，不按目录一刀切：纯标准库薄适配/小工具（`http`/`health`/`ordered`/`debug`/`log`/`wire`/`clock`）合并进核心扩展 module `contrib/builtin`；有第三方依赖（`config` 的 yaml、`grpc`、`schedule` 的 cron、日志后端 `log-zap` / `log-zerolog` 的 zap / zerolog）或需独立演进的（`messaging`/`registry`/`cluster`，以及眼下零第三方、但预期引入更多依赖的 `web`）各自独立 `go.mod`（见 §12） |
| — | 日志后端接线 | zap / zerolog 各自独立 module（`contrib/log/zap`、`contrib/log/zerolog`），不进 `contrib/builtin`。只提供签名匹配 `orbitlog.NewHandler` 之 build 参数的 `JSON` / `Console`，基于官方 slog handler；`Config` 归一化与 `Flushable` 仍由 `log` 包负责，三个后端可互换（见 §14） |
| — | `Named` | 保持"纯包装器"，仅用于日志与事件归属，不改变契约 |
| — | 停止原因 | `context.WithCancelCause`，unit 用 `context.Cause(ctx)` 读 |
| — | 信号 | `WithSignals()` 不传 = 关闭内建信号处理 |
| D1 | `config` / `messaging` 归属 | 都进 `contrib/`（`contrib/config`、`contrib/messaging`） |
| D2 | 顺序启动 | 做 `contrib/builtin/ordered` |
| D3 | 时间接缝 | 做 `contrib/builtin/clock`（接口 + **公开** Fake） |
| D4 | 测试辅助 | 做 `orbittest`（放仓库根目录：它是核心的测试配套，不是外部集成） |
| D5 | 有意削减 | 配置动态更新**保留**，改为 `contrib/config` 的 `Store[T]` 快照模型（见 CONFIG.md）；生命周期事件**保留**，改为同步 sink（见 §13）；Wire 支持**保留**为 `contrib/builtin/wire`；其余（全局槽、`AppContext`、`lynxtest` L1 fake、键级配置查找）确认削减 |
| — | `Plan` 装配器 | **不引入**。它不解锁任何新能力（`[]Unit` + `[]Option` 全能表达），却是第二条入口路径，且把配置从"一个调用点可见"退化为"分散在各处的 `p.Add`/`p.Drain`/`p.Check`"——与第一条硬规矩冲突，也与反对胖 App 的论证自相矛盾。**约定**：模块只贡献 `[]orbit.Unit`；跨切面的三件事（健康检查、摘流动作、closers）集中在装配点显式列出。迁移示例见 [MIGRATION.md](./MIGRATION.md)。**与 `contrib/start`（§16）的界线**：被否决的是内核里的第二条入口，以及"各模块往一个共享对象里散落登记"的用法。`Bootstrap` 在 contrib 层，入口仍只有 `orbit.Run` 一个（`Bootstrap.Run` 只是收齐登记后调用它）；模块贡献的是 provider，用不用由装配点的 `start.Provide(...)` 参数列表决定，登记只发生在可见的地方——provider 的调用栈（`Build` 在其中）与装配点本身 |
| — | 时长与数值选项 | `XxxTimeout` 的 0 生效（零预算或自然含义）；`XxxInterval` / `XxxTTL` 的 0 仅在写明"0 = 关闭"时合法；其余 0 与一切负数在构造期报错。规则与成文例外见 §15.2 |
| — | logger 默认 | 未注入（未传或 nil）一律读 `slog.Default()`，任何包都不写它（§15.1） |
| — | drain 词汇 | `drain` 只指核心的摘流（取消 `workCtx` 之前的窗口）；取消后等在途的预算叫 inflight（`WithInflightTimeout`），中文叫排空（§15.5） |
| — | 构造函数返回值 | 接受会校验的选项的构造函数返回 `(T, error)`；`http.New` / `grpc.New` / `ordered.New` 除外（§15.3）。starter 的构造函数只存配置、不返回 error（校验与 I/O 在 `Build`，由容器在 `start.New` 之内调用时报错）；provider 可以交出 `func()` 作收尾；`start.New` 返回 `(*Bootstrap, func(), error)`（§15.3） |
| — | `sql` 扩展点形态 | 驱动层扩展点用**中间件**（`XMiddleware` 即 `func(next XFunc) XFunc`，与 messaging 的 `PublishMiddleware` / web 的 `Middleware` 同构），不用 Before/After 观察钩子：数据面六种调用形状（query / exec / prepare / begin / commit / rollback）各一对 `XFunc` / `XMiddleware`，`XFunc` 的签名就是标准库调驱动用的接口方法；经 `Hook` 的六个字段挂进 `WithHook`，先传入者最外层。拒绝、重试、改写入参、包装结果因此都是普通函数调用——不需要相位、否决时逆序补 `After`、把异构调用塞进一个 `Call` 结构体再按 op 分派这些约定。`Hook` 是结构体不是接口：零值可用、只填要拦的形状（nil 字段不占位）、字段名编译期检查 |
| — | `sql` 包装层透明 | 包装层对 `database/sql` 实现了带 ctx 的接口，驱动的可选接口与标准库自己的回退规则就都落到包装层手里，漏一个就是「加了中间件行为就变」：`NamedValueChecker` 无条件透传（底层没有时回 `driver.ErrSkip`，与标准库看不到该接口等价——pgx 靠它放行数组参数）；`ColumnConverter` 只在底层有时才露出（否则标准库拿 nil 转换器解引用）；只有 legacy 接口的驱动由包装层回退，规则与 `database/sql/ctxutil.go` 逐条一致（带名字的参数报错、ctx 已结束不调驱动、不支持的事务选项拒绝）；池管理面（`Ping` / `IsValid` / `ResetSession`）与连接器 `Close` 透传、不进中间件；装了中间件后 `(*sql.Conn).Raw` 交给回调的是包装连接（类型未导出），提供 `DriverConn` 拆开——Raw 是标准库给调用方直达驱动连接的口子，包装层不该把它堵上。由「同一串调用，有无中间件的错误与驱动记录必须完全一致」的对照测试钉住 |
| — | 装配层 | 做 **`contrib/start`**（独立 module，require 本地核心 + `contrib/builtin`，零第三方）：`Bootstrap` + `Builder` 契约 + 运行时 provider 容器（`Provide` / `Resolve` / `Lookup` / `Value`），内核零改动（§16）。它只定组织模式与接口，不放具体 starter：各模块的 starter 放在自己的 `start/` 子目录、各自独立 module（`contrib/web/start`、`contrib/sql/start`、`contrib/messaging/kafka/start`），不让只用 `contrib/web` 的用户把装配层带进模块图 |
| — | starter 的构造与启用 | starter 的构造函数只存配置、不做 I/O、不返回 error；校验、监听、Ping 都在 `Build` 里，`Build` 由导出的 `New` provider 包住，容器在 `start.New` 之内按依赖顺序同步调用——启动失败发生在 `New` 这一行，不拖到 `Run`。`New` 之内失败由 `New` 自己逆序回滚完再返回错误：回滚只有 `Abort` 一个入口（`start.New` 返回的 cleanup 就是它）；业务自己的收尾经 provider 交出的 `func()` 登记，排在它用到的资源之后 |
| — | starter 由谁构造 | 应用登记 provider，容器代调。`start.New` 收应用的**整份**配置，按类型给 `start.Config` 与 provider 的配置参数各找一段（必须恰好一处），依赖关系算出调用顺序、参数注入进去逐个调用；业务代码用 `start.Resolve` 取产物。第一版要求应用自己 `New` 每个 starter 再 `Use`（每个 starter 两三行样板），第二版改成声明式（`With(...)` 列表，装配层代建）；第三版把 starter 与业务组件统一成普通构造函数——定制是 `[]Option` 的 provider（`start.Value`），根 handler 是产出 `http.Handler` 的业务构造函数，业务组件的依赖声明成参数就接上，装配层不再有"starter"这个专门概念。显式性没有损失：登记了什么、依赖什么，仍然全部写在装配点的一个 `start.Provide(...)` 调用里。配置段不给"找不到就当零值"的默认：它会把"配置传错了根"的笔误吞到 `Build` 里 |
| — | 收尾表 | `Closer` 与 `Cleanup` 登记的内容进**同一张表**，正常关停、装配失败回滚、启动前取消三条路径都按登记逆序执行（内核的关资源阶段执行整张表，`Run` 返回后只补关内核没轮到的条目）；日志刷出恒为最后一个动作。**不提供"`Run` 返回之后"的回调**：那样的回调会排在 closer 之后执行，破坏"先建的后关" |
| — | Bootstrap 与 Wire | **不再配合**：容器就是 Wire 在运行时的替身。`start.Provide` 登记的构造函数就是依赖图；provider 的 `(P, func(), error)` 与 Wire 的 cleanup 约定同形，由容器自动登记进收尾表（装配失败由 `New` 自己逆序执行）。`Bootstrap` 不进 Wire 图——没有注入器、没有 `deps` 结构体，接线只发生在 `start.New` 一处。第二版曾让 Bootstrap 进 Wire 图（`deps` 第一个字段写 `Boot *start.Bootstrap`，它最先构造、最后回滚；各 starter 经 `Provide(b, …)` 把产物投影进图）——投影与启用两套入口、wire 生成物与装配点两处接线，第三版删掉了它。不用装配层时 `contrib/builtin/wire` 不变：Wire 造依赖、cleanup 在 `run()` 里 `defer` |

## 11. 与 oklog/run 的关系

`oklog/run` 的全部监督逻辑是 10 行：并发跑 → 等第一个返回 → 对全部 actor 调 `interrupt(err)` → 等全部退出 → 返回第一个 error。**orbit 的监督循环与它同构，这是刻意的**（内核能被一句话说清、且有长期验证的先例）。README 可以直接写：`orbit.Run` ≈ oklog/run + context + 有界关停 + 摘流 + 资源层 + 健康状态 + 事件。

但两条语义必须刻意**不继承**：

| 维度 | oklog/run | orbit |
|---|---|---|
| 停止信号 | `interrupt(error)` | `Down(ctx)`：永不取消，只有 deadline |
| 有界性 | **无**（不守 interrupt 就永久阻塞） | `Drain + Down + Close` 内必返回 |
| ctx | 无 | `Up(ctx)` 带 Value + 取消 + cause |
| 触发语义 | **第一个返回（哪怕 nil）就中断全部** | 只有非 nil / panic 才触发；nil 不影响其他 unit（errgroup 语义，可表达批处理） |
| 摘流 / 资源层 / 健康 / 事件 | 无 | drain 窗口 + `Closer` LIFO + `Health` 三态 + 同步事件 sink |
| 错误 | 只返回第一个 | `errors.Join` 全部 + `Canceled` 归一化 + panic 带堆栈 |

因此**借形状、不依赖实现**：它不满足三条硬要求（无 ctx、无界、nil 即中断）。

## 12. 内核准入标准与目录边界

**准入标准**：任何概念要进内核，必须能回答 —— **它防止了哪个具体的生产故障？没有它，用户要写多少行、容易错在哪？**

按此标准反查现有内核，每一项都对得上具体故障：ctx 取消语义（防"两套停止信号"）、`Down` 的独立预算 ctx（防关停卡死 / 在途被腰斩）、drain 窗口（防 SIGTERM 后 502）、`Closer` LIFO（防 `sql: database is closed`）、有界等待（防一个坏组件拖死关停）、`Health` 三态（防 readiness 抖动 / liveness 被业务依赖拖挂）、panic recover（防一个 panic 跳过其他 goroutine 的 `defer`）、错误聚合（防只看到第一个错误）、Emitter 上的生命周期 Topic（防"框架状态变化无法被观测/断言"，且时序正确、不丢）。

**目录与依赖边界**（每个 `go.mod` 行标注了模块归属；module path 一律等于目录路径）：

```
orbit/                module github.com/deeplooplabs/orbit（核心 + orbittest；require 为空）
├─ *.go                核心：Unit / Closer / Health / Emitter / Topic / Run / options
├─ orbittest/         核心的测试配套（同属核心 module）
├─ go.work             本地多模块联调工作区（use + 按版本的 replace；不进任何 go.mod）
├─ scripts/            test.sh：逐 module 跑测试（globstar 自动发现所有 go.mod，校验 go.work use 覆盖）；
│                      kafka-it.sh：真实 Kafka 集成测试；doc-check.sh：文档标识符核对
├─ _examples/          常见场景示例：web/ lifecycle/ messaging/ messaging-kafka/ schedule/ ha/ grpc/
│                      observability/ clean-arch/ start/ testing/（11 个；每个子目录各自独立 go.mod，
│                      module path == 目录路径，只 require 自己用到的模块；
│                      _ 前缀使根 module ./... 天然忽略它们，scripts/test.sh 自动发现并逐模块测试）
└─ contrib/
   ├─ builtin/       module github.com/deeplooplabs/orbit/contrib/builtin（核心扩展 module）
   │  │                require：仅核心 orbit（零第三方）
   │  ├─ http/         *http.Server → Unit 适配器（package http）   ┐
   │  ├─ health/       Readiness / Liveness handler（import 核心）   ├ 同属核心扩展 module
   │  ├─ ordered/      顺序启动组合子（不 import 核心）              │
   │  ├─ debug/        pprof + /loglevel（slog.LevelVar）+ /version   │
   │  ├─ log/          slog 接线：Config/NewHandler + Flushable/Closer + 请求级 attrs（零第三方、不 import 核心；zap / zerolog 后端在独立 module log/zap、log/zerolog）
   │  ├─ wire/         Cleanup 幂等关闭适配器（不 import 核心）       │
   │  └─ clock/        时间接缝 Clock + 公开 Fake（不 import 核心）   ┘
   ├─ config/          独立 module（go.mod）：require yaml.v3
   ├─ messaging/        独立 module（go.mod）：require 空（不 import 核心），Sender/Receiver 泵 SPI + Publishers/Subscriptions + 子包 memory
   │  ├─ otel/          独立 module（go.mod）：require 本地 messaging + OTel（publish/subscribe 埋点中间件，显式 providers，不装全局）
   │  ├─ kafka/         独立 module（go.mod）：require 本地 messaging + segmentio/kafka-go（package kafka，显式 Broker + 连续前缀同步提交），不依赖私有 messaging-go
   │  │  └─ start/      独立 module（go.mod）：require 本地 kafka + messaging + start（package kafkastart；
   │  │                  按 orbit.messaging.kafka 建集群连接、发布器与订阅器，登记消费 unit 与健康检查；§16）
   │  └─ topicbridge/   独立 module（go.mod）：require 本地核心 + messaging，`orbit.Topic` 与 messaging 的双向薄桥接（只做编解码与转发，不是可靠消息桥）
   ├─ grpc/            独立 module（go.mod）：require google.golang.org/grpc v1.80.0（package grpc，Server Unit：Down 先 GracefulStop、预算耗尽 Stop）
   │  ├─ otel/          独立 module（go.mod）：require 本地 grpc + OTel（NewServerOption / NewDialOption，payload 不入 span）
   │  └─ client/        同 module 子包（无新 go.mod）：opt-in unary 重试/熔断 interceptor（NewUnaryInterceptor + RetrySafe 双开关；
   │                   默认仅重试 Unavailable、流式不重试、breaker 按一次逻辑调用计数；返回官方 interceptor 形状，不包 ClientConn）
   ├─ log/zap/         独立 module（go.mod）：require 本地 builtin + go.uber.org/zap v1.28.0 + zap/exp v0.3.0
   │                   （package zap）官方 zapslog handler + Config 接线；zap/exp 把 zap 的测试依赖带进模块图，不进编译
   ├─ log/zerolog/     独立 module（go.mod）：require 本地 builtin + rs/zerolog v1.35.1
   │                   （package zerolog）官方 SlogHandler + Config 接线
   │                   └─ 独立原因：第三方日志库不该进入 contrib/builtin 用户的模块图；两者都不 import 核心
   ├─ schedule/        独立 module（go.mod）：require robfig/cron/v3 + 本地 builtin 模块
   ├─ cluster/         独立 module（go.mod）：require 本地 builtin 模块（零第三方）
   ├─ registry/        独立 module（go.mod）：require 本地 builtin 模块（零第三方；内存 Backend/Discovery + endpoint 模型 + Resolver/Picker）
   │  └─ redis/        独立 module（go.mod）：require 本地 registry + redis/go-redis/v9（package registryredis）
   │                   └─ 独立原因：重第三方客户端依赖 + 需要真实 Redis 的外部后端，不应进 registry 用户的模块图
   ├─ web/             独立 module（go.mod）：HTTP 日常件，中间件链 + JSON/Decode/Problem/Handle + NewServer + MountHealth
   │                   require 本地 builtin + 核心（零第三方）
   │  ├─ otel/          独立 module（go.mod）：require 本地 web + OTel（server middleware / client transport 埋点，
   │                   query 脱敏且仅在网络层前恢复原值）
   │  ├─ start/         独立 module（go.mod）：require 本地 web + start + builtin + 核心（package webstart；
   │                   按 orbit.server.http 配置监听、挂健康探针、装中间件链，登记名为 http 的 unit；§16）
   │  └─ client/        同 module 子包（无新 go.mod）：克隆标准 *http.Client 的 opt-in 重试/熔断
   │                   （WithRetry / WithCircuitBreaker；重试需 RetrySafe 双开关，body 须经 GetBody 可重放，
   │                   默认仅重试网络错误与 502/503/504；不改调用方 client、不碰全局 transport）
   │                   └─ 独立原因（web 整体）：web 开发的主要扩展，后续会引入更多依赖；单独成 module，这些依赖不进 contrib/builtin
   ├─ sql/            独立 module（go.mod）：require 空（不 import 核心），database/sql 的日常接线：
   │                   Config（driver + DSN + 连接池，零值 = 未设置）+ Open 返回标准 *sql.DB（不建立连接）
   │                   + OpenConnector 暴露底层 connector（手动装配：叠 otelsql 这类外层包装）
   │                   + 驱动层中间件（与 messaging 同构：六种调用形状各一对 XFunc / XMiddleware，经 Hook 的
   │                     六个字段挂进 WithHook，先传入者最外层；只拦数据面，池管理面透传，驱动可选接口透明）
   │                   + Logging 中间件（slog 慢查询 / 失败日志）
   │  ├─ otel/          独立 module（go.mod）：require 本地 sql + OTel（SQL 埋点 hook，不记 SQL 文本与参数）
   │  │                  └─ 独立原因：database/sql 的日常扩展方向；埋点类钩子引第三方依赖，独立后不进 sql / contrib/builtin 用户的模块图
   │  └─ start/         独立 module（go.mod）：require 本地 sql + start + 核心（package sqlstart；
   │                   按 orbit.data.database 批量打开连接池、启动期 Ping、登记 db.<库名> 健康检查；§16）
   ├─ start/           独立 module（go.mod）：装配层——Bootstrap + Builder 契约 + 运行时 provider 容器（§16）
   │                   require 本地核心 + builtin（零第三方）；只定组织模式与接口，具体 starter 在各模块的 start/ 子目录
   ├─ telemetry/       独立 module（go.mod）：require OTel SDK，显式装配 providers/propagator/OTLP exporter
   │                   （telemetry.New → Telemetry.Close 排空；ObserveLifecycle 接入核心生命周期事件；不装全局、不读环境变量）
   │  └─ slog/          同 module 子包（无新 go.mod）：trace/span 关联的 slog handler，并经 OTel Logs 导出
   └─ <未来按需新建>    有重型第三方依赖 / 需要真实外部服务的适配器各自独立 module：
                       registry-<backend>/、cluster-<backend>/ 等
```

**module 切分规则（4 条硬规矩）**：

1. **按依赖边界切，不按目录一刀切**。判据只有一条：**这个包的 `go.mod` 会不会引入第三方 `require`、或它是否有独立演进节奏**。
   - 纯标准库、与核心契约一一对应的薄适配/小工具（`http`/`health`/`ordered`/`debug`/`log`/`wire`/`clock`）→ 合并进 `contrib/builtin` 扩展 module（它只 `require` 核心、零第三方）：用户一次拿到全部薄适配，发版只需打一组 tag。
   - **「被多个独立 module 共用」不是拆 module 的理由**：共用越广的基础件越该放进公共底座；只要它零第三方，就留在 `contrib/builtin`，不单独拆（`clock` 曾因"被共用"单独成 module，已并回——那个口子会让每个共用的小 helper 都长成一个 module）。
   - 有第三方依赖（`config` 引 `yaml.v3`；`grpc` 引 `grpc`；kafka 引 kafka 客户端；`log-zap` / `log-zerolog` 引 zap / zerolog）或需要独立演进的大模块（`messaging`）→ 各自独立 `go.mod`，按需 `go get`。
   - **预期会引入更多依赖的扩展方向提前独立，哪怕它眼下零第三方（`web`）**：`web` 是 web 开发的主要扩展，后续的依赖落在这里，不进入全部 `contrib/builtin` 用户的模块图。
   - **starter 一律独立 module**，放在它所属模块的 `start/` 子目录（`contrib/web/start`、`contrib/sql/start`、`contrib/messaging/kafka/start`），`require` 本模块与 `contrib/start`：装配层是可选项，不该让只要 `contrib/web` 的用户把它带进模块图；`contrib/start` 自己零第三方，只 `require` 核心 + `contrib/builtin`（§16）。
2. **module path == 目录路径**，所以**合并或拆出 module 永远不会改变用户 import 路径**。例如 `contrib/builtin/http` 属于 module `.../orbit/contrib/builtin`，import path 就是 `.../orbit/contrib/builtin/http`；`contrib/config` 自带 `go.mod` 后 import path 还是 `.../orbit/contrib/config`。
3. **`go.mod` 里绝不写 `replace`**（Go 只应用主 module 的 `replace`，依赖里的 `replace` 被下游忽略 → lynx 式"仓库内能编译、下游失败"）。本地联调统一靠根 `go.work`：所有模块放进 `use`，跨模块本地源码引用靠 **`replace <module> <version> => <本地目录>`**（必须带版本号）。
   - 实测教训：只写 `use` 不够 —— `use` 声明主模块，但 MVS 在模块图里仍会按 `require` 的版本号去远端拉 `go.mod`（未发布版本直接失败）；而不带版本号的 `replace` 在 `go.work` 里也不合法（Go 会拒绝"对 workspace 模块的所有版本替换"）。
4. **`go` 指令只写主.次版本**（`go 1.25`），不写 patch 版本（避免 lynx 全部 `go 1.26.5` 那种"强制所有用户升级工具链"的效果）。

**tag 与发布规则**：

- **子目录 module 的 tag 必须带目录前缀**：核心 `orbit` 打 `vX.Y.Z`；`contrib/builtin` 扩展打 `contrib/builtin/vX.Y.Z`；`contrib/config` 打 `contrib/config/vX.Y.Z`；`contrib/messaging` 打 `contrib/messaging/vX.Y.Z`。裸 `vX.Y.Z` 只对核心 module 有效，打了子模块也认不到。
- **发布顺序由 `require` 决定**：核心先打 tag → 依赖核心的 `contrib/builtin` 扩展再打 tag（否则扩展 module 在 `GOWORK=off` 下编不过）→ 同时 require 两者的 `contrib/web` 排在它们之后；`schedule` / `cluster` / `registry` / `log-zap` / `log-zerolog` 只 require `contrib/builtin`，也排在 `contrib/builtin` 之后。装配层 `contrib/start` require 核心 + `contrib/builtin`，排在 `contrib/builtin` 之后；各 starter module（`contrib/sql/start`、`contrib/web/start`、`contrib/messaging/kafka/start`）require `contrib/start` 与各自的模块，排在它们之后。`config`（只依赖 yaml）、`messaging` 与 `sql`（零依赖）不依赖核心 tag，可随时独立发版。`scripts/tag-modules.sh` 按这个顺序列了全部模块，新增 module 时同步加进去。
- **`require` 是最低版本，不是锁定**：子模块 `require orbit v0.1.0` 不会阻止用户用 `orbit v0.2.0`（MVS 取最大版本）。只有核心出现破坏性 API 变更时才需要同步升级子模块的 `require` 并发版 —— 这与 lynx 那种"所有子模块 `require` 死锁在同一版本"不同：lynx 是因为根包接口被每个子包 import（`Service`/`AppContext`），而 orbit 多数适配器靠**结构化类型**连核心都不 import（`http`/`clock`/`ordered`/`log` 的源码与测试都不 import 核心）。

**测试纪律（多 module 最容易踩的坑）**：

`./...` **不会跨 module 边界**。在仓库根跑 `go test ./...` 只会测核心 module，`contrib/config`、`contrib/messaging` 会被**静默跳过**。所以：
- 本地统一用 **`bash scripts/test.sh`**（用 bash 内建 `globstar` **自动发现**所有 `go.mod` 逐 module 跑测试，校验每个模块目录都在 `go.work` 的 `use` 中，并对不依赖本地未发布模块的 module 额外做 `GOWORK=off go build` 模拟下游独立拉取）。脚本默认追加 **`-timeout=120s`** 防止测试死锁无限挂起（显式传入 `-timeout` 时以传入值为准）。单个 module 失败不中断：跑完全部模块后汇总并以非零退出，避免第一个失败掩盖其余模块的状态。文档用 **`bash scripts/doc-check.sh`** 核对：反引号里引用的自有标识符（如 `config.Load`）必须在代码中存在。
- 新增独立 `go.mod` 时**只需把它加进 `go.work` 的 `use`**（以及 `scripts/tag-modules.sh` 的模块列表）；若它 `require` 了本地尚未打 tag 的兄弟模块，在 `go.work` 里加对应的按版本 `replace`（`scripts/test.sh` 会自动检查遗漏并跳过对它的 `GOWORK=off` 校验）。兄弟模块打上 tag 之前 `go mod tidy` 解析不了它 `require` 的本地版本，这段时间 go.mod 手工维护，打完 tag 补一次 tidy。

**为什么这么做（lynx 实测对照，非空谈）**：

- lynx 有 11 个 `go.mod`，子模块 `require` 全部锁在根 `v1.22.0`，且 10 个模块 `go.mod` 里写了 `replace => ../../`（下游忽略 → 本地源码与下游依赖版本可能不一致）；`contrib/schedule` 只因 import 根包，`go.mod` 就带进了 **33 个 indirect 依赖**（viper/otel/grpc 全套）。
- lynx 的子模块 tag 各自为政且不齐：`contrib/schedule` 有 42 个 tag 到 `v1.22.0`，`contrib/messaging` **只有 `v1.22.0` 一个 tag**，`contrib/log/zap` 停在 `v0.4.0` 自成一系 → 按根版本号 pin 子模块不可行。
- 结论：lynx 的"多模块"既没有换来依赖隔离（核心太重），又付上了版本/tag 碎片化成本。orbit 用"**轻的无依赖包合并 + 重的按依赖边界独立 + 零 replace + 统一测试脚本**"同时拿到两头。
- 另外：`yaml.v3` 自身 `go.mod` 没有 `go` 指令（非裁剪模块），会把它测试用的 `gopkg.in/check.v1` 也带进模块图（体现在 `contrib/config/go.sum` 里）——这正是把 `config` 独立成 module 的理由：不让不用配置模块的人承担这点噪音。

## 13. 生命周期事件

### 13.1 为什么需要，以及 lynx 错在哪

用途：监控、审计、测试断言、运维看板、跨组件联动。lynx 用 15 个 `lynx.*` topic 实现，有两个硬伤：`service.started` 发在 `Start` **之前**（出现 `Starting → Started → Failed` 的错序），`service.stopped` 发在 Bus **停掉之后**（必然丢失）；而且内核与业务总线被硬绑在一起，路由层还得特判"`lynx.*` 强制走内存"。

### 13.2 设计：Emitter 上的开放强类型 Topic

框架不再暴露带 `EventKind` 的总括 `Event` 或 sink 注册 Option。一个 `Emitter` 是一个作用域：它拥有九条只允许框架发布的生命周期 Topic，并能承载任意自定义 `Topic[T]`。Topic 创建时绑定 Emitter；`NewTopic[T]` 必须是包级函数，因为 Go 不支持带类型参数的方法。

```go
type TaskExecutedEvent struct{ TaskID string }

em := orbit.NewEmitter()
taskExecuted, err := orbit.NewTopic[TaskExecutedEvent](em, "schedule.task.executed")
if err != nil {
    return err
}
taskExecuted.Subscribe(func(ctx context.Context, ev TaskExecutedEvent) {
    logger.InfoContext(ctx, "task executed", "task_id", ev.TaskID)
})
taskExecuted.Publish(ctx, TaskExecutedEvent{TaskID: "task-42"})

err = orbit.Run(ctx, units, orbit.WithEmitter(em))
```

`em.AppStarting()`、`em.UnitUpInvoked()` 等访问器返回对应的 `*Topic[AppStartingEvent]`、`*Topic[UnitUpInvokedEvent]`；载荷是独立值类型，各自直接暴露自己的字段，不需要类型断言或 `Kind` 分支。自定义 Topic 应由 module/app 实例创建并复用，不要把已绑定 Emitter 的 Topic 放进包级全局。Topic 名是日志标签，不要求唯一也不做格式校验；同名 Topic 的身份仍由指针区分。`NewTopic(nil, kind)` 返回错误。外部可订阅框架 Topic，但调用其 `Publish` 会 panic。

**投递契约**：

1. 每个 Topic 拥有独立 FIFO 队列与投递状态；发布时取得该 Topic 的订阅者快照。某 Topic 的阻塞 handler 不会占住其他 Topic 的 worker；handler 若主动同步调用另一 Topic 的 `Publish`，仍会按该次调用语义等待。Emitter 锁只用于短暂协调发布准入与订阅。
2. 同一事件的多个 handlers 并行执行；同一 Topic 按 FIFO 逐个处理事件，并等待当前事件的全部 handlers 完成后再处理下一个事件。
3. 默认同步投递：Topic 空闲时 `Publish` 等本事件 handlers（以及回调链式入队的事件）完成；Topic 已在投递时，新的事件入队后立即返回。慢 handler 只阻塞同一 Topic。
4. `WithAsyncDelivery()` 让该 Topic 的 `Publish` 入队并立即返回，由 Topic 自己的 worker 按 FIFO 处理。
5. `Subscribe` 的签名是 `func(context.Context, T)`；回调收到发布调用传入的**同一个 ctx**。ctx 只传递给回调，不控制是否投递；即使已经取消，事件仍送达；nil ctx 会 panic。
6. 生命周期回调收到一个 Run-scoped ctx：它继承调用方的 Value，但不继承 caller cancellation 或 deadline，因此 caller cancel 后 drain/close 回调仍可执行 I/O。
7. handler panic 会被 recover 并记到 logger，不阻断其他回调或关停。生命周期事件照常写结构化 `slog`（`orbit.event`、可选 `unit`、可选 `err`）；自定义 Topic 不自动产生生命周期日志，也不会隐式投递到消息后端。需要跨进程联动时，在回调里显式调用仍存活的 `*messaging.Publisher`，或显式使用 `contrib/messaging/topicbridge` 的 `topicbridge.Forward` / `topicbridge.Handler`（薄桥接契约见 `MESSAGING.md` §13）。
8. 所有 closers 完成后，`Run` 封口 Emitter 并关闭 `Emitter.Sealed()`，随后等待已准入的发布和所有 Topic handlers 排空，再取消 Run-scoped ctx 并返回。封口只表示不再接收新事件；它不表示其他 handlers 已完成，也不携带最终 `Run` error。在 `Run` 同步等待的 handler 中不得等待此信号，否则会阻止 Run 进入封口阶段。封口后的发布会丢弃；超时后才返回的 unit 不能在 `Run` 返回后触碰用户回调或 logger。

**生命周期顺序保证（确定性部分）**：
- 启动与摘流：`app.starting` → 按 `units` 顺序的全部 `unit.up_invoking`（主 goroutine 同步发完才启动 goroutine）→ 各 unit 的 `unit.up_invoked`（自然完成路径下全部位于 `app.draining` 前；异常路径下触发者位于 `app.draining` 前，其余并发进行）→ `app.draining`。
- 停止：`app.stopping` → 按 `units` 顺序的全部 `unit.down_invoking`（主 goroutine 同步发完才起 Down goroutine）→ 并发推进的 `unit.up_invoked`（此前未返回的 `Up`）与 `unit.down_invoked`（`Down` 返回，顺序取决于完成先后）→ `app.closing`。超时放弃等待的 `Up` / `Down` goroutine 仍可能在封口前发布迟到事件；封口后新发布会被丢弃，已准入投递会在 `Run` 返回前排空。
- **刻意不承诺 `unit.up_invoked` 与 `unit.down_invoked` 的先后**：停止阶段 `Up` 和 `Down` 并发执行，例如 `http.Server` 的 `Serve`（`Up`）在监听关闭后立即返回，而 `Down` 还在等在途请求；若组件在 `Up` 的取消分支里收尾较慢，则相反。这两条轨道分别由 `UnitUpInvokingEvent`→`UnitUpInvokedEvent`（运行轨道）和 `UnitDownInvokingEvent`→`UnitDownInvokedEvent`（关停轨道）表达。

### 13.3 `-invoking` 发起前 / `-invoked` 返回后：`unit.up_invoked` 只陈述调用已返回

Unit 事件按框架实际观察到的调用边界命名，并直接带上方法名（`Up` / `Down`）：`-invoking` 在调用发起前发出，`-invoked` 在调用返回后发出（`Err` 为返回值）。

- `UnitUpInvokingEvent` / `unit.up_invoking`：框架即将调用该 unit 的 `Up`（`Up` 尚未执行）。
- `UnitUpInvokedEvent` / `unit.up_invoked`：`Up` 已返回，`Err` 为其返回值。**`invoked` 只陈述调用已结束，不代表 unit 已就绪或启动成功**：端口在 `Up` 之前就 `Listen` 了，应用层就绪由 `Health` check 表达；失败就是带上非 nil 的 `Err`。
- `UnitDownInvokingEvent` / `unit.down_invoking`：框架即将调用该 unit 的 `Down`（`Down` 尚未执行）。
- `UnitDownInvokedEvent` / `unit.down_invoked`：`Down` 已返回，`Err` 为其返回值。

`app.stopping` 与 `app.closing` 只报告进入对应阶段；`app.closing` 发生在注册的 closers 执行之前。最终聚合错误只通过 `Run` 的返回值提供。`Emitter.Sealed()` 是非回调式的封口信号，不表示 `Run` 已返回，也不表示其他 Topic handlers 已排空。**框架只报告观察到的调用边界与阶段事实，不许诺就绪或成功。**

### 13.4 默认免费的那一层：结构化日志

即使不订阅任何生命周期 Topic，框架也会在每个生命周期节点打 `slog` 记录（固定 attr：`orbit.event` / 可选 `unit` / 可选 `err`）。80% 的监控与审计需求用这一层就够了，零订阅代码、零丢失风险。需要在代码里响应或断言时，订阅该 Emitter 上对应的强类型 Topic。

### 13.5 为什么在核心而不是 contrib

unit 级事件（`UnitUpInvokingEvent` / `UnitUpInvokedEvent` / `UnitDownInvokingEvent` / `UnitDownInvokedEvent`）只有内核知道时序。放 contrib 只能靠包装 `Up` 去猜时序，那正是黑魔法。

## 14. contrib 关键包形态速览

| 包 | 核心 API | 说明 |
|---|---|---|
| `contrib/builtin/ordered` | `ordered.New(name string, units ...Unit) *ordered.Group` | 顺序启动（前一个 `Ready()` 关闭后才启动下一个；未实现可选接口 `Ready() <-chan struct{}` 则视为"已调用 `Up`"），**逆序** `Down`，共享框架给的 `sctx` 预算。子 unit 的 `Up` 在子 goroutine 里执行，panic 被 recover 成带堆栈的错误（与核心 `safeUp` 同语义）；`Down` 幂等：首次调用执行，之后的调用直接返回 nil。文档写明：这是唯一一处"顺序"语义，且串行 Down 下前一个吃光预算会影响后一个 |
| `contrib/builtin/clock`（核心扩展 module 内） | `clock.Clock{ Now() time.Time; After(d) <-chan time.Time }`、`clock.Real()`、`clock.NewFake(t)`（`Advance` / `Set`） | 与 lynx 同形状（消费方是 cluster 租约续约与 schedule 定时触发）；Fake 必须**公开**（lynx 放在 `internal/clock` 是缺陷） |
| `contrib/builtin/wire`（核心扩展 module 内） | `wire.NewCleanup(fn func()) *wire.Cleanup`（`Close(ctx) error`） | **已修正旧草案**：撤销原先的 `wireapp.App{...}` / `wireapp.Run` 聚合对象设计（与"不加 App/Plan 装配器"决议一致）。只提供 `sync.Once` 保护的 `func()` cleanup → Closer 适配器（避免同时 `defer` 和 `WithClosers` 时重复调用）+ `wire.Build` provider 模板文档。**不把 cleanup 挂到框架 hook**：不用装配层时，cleanup 就是 `run()` 里的 `defer`。装配层 `contrib/start`（§16）的 `Bootstrap` 在另一个 module，形状与 lynx 的 `boot.Bootstrap` 不同——provider 显式登记、不自动收集；装配层不再与 Wire 配合（§16.5：容器在运行时接线，provider 交出的 `func()` 由容器自动登记进收尾表），所以用不上这里的幂等适配 |
| `contrib/config` | `Load[T]`、`Store[T]`、`Source`、`NewFileSource(...) (*FileSource, error)`、`WithLogger`、`WatchUnit` | 见 [CONFIG.md](./CONFIG.md) |
| `contrib/messaging`（独立 module，含子包 `memory`） | `Topic`（`NewTopic(logical, physical)` 固定双参）、`Publishers`（`Close(ctx)`）/`Publisher`（`Publish`/`MarshalAndPublish`）、`Subscriptions`（`Up`/`Down`，`Subscribe` 只返回 `error`）、`Sender`/`Receiver` 泵 SPI、`SubscribeTyped`/`HandleTyped`、`Retry`/`DLQErrorHandler` | **分层契约自建（不 import 也不依赖私有 `messaging-go`）**：详见 [MESSAGING.md](./MESSAGING.md)。`Group` 在 `Receiver` 配置固定（无 `WithGroup`/跨调用合并 fanout），一个逻辑 topic 一条订阅；驱动只产出无缓冲单流并绑单方法 `Acknowledger`；核心 runner 负责 `WithConcurrency`/`OrderAuto/Key/Partition` 派发（纯背压，无 `OverflowDrop`）、先排空后关 `Receiver`、`WithInflightTimeout`（取消后等在途的预算）、`AckAuto/AckManual`（仅 `Ack` 无 `Nack`）+ `Retry` 中间件 + `ErrorHandler`（默认失败不 Ack 停订阅保至少一次）；公开哨兵仅 6 个（其余返回带上下文普通 error）；零第三方、零根包 require（结构化满足 `Unit`/`Closer`），不提供自动写 header 开关、未注入 logger 时读 `slog.Default()`、从不修改它；`memory` 子包实现与 Kafka 同构的组位点/连续确认/重投语义 |
| `contrib/messaging/kafka`（独立 module） | `kafka.NewBroker(Config, ...)`（`Broker.Close(ctx)`/`Ping(ctx)`）、`Broker.NewSender(ProducerConfig)`、`Broker.NewReceiver(ConsumerConfig)` | 基于公开 `segmentio/kafka-go v0.4.51`（`package kafka`，导入路径 `github.com/deeplooplabs/orbit/contrib/messaging/kafka`，建议显式 `import kafka "..."`）。显式 `Broker` 持有共享 `Transport`（无包级全局池），单物理 topic 句柄；`Group` 构造必填非空；连续已确认前缀位点簿记（内部类型 `offsetTracker`） + 串行同步 `CommitMessages`（`CommitInterval=0`），失败重试与关闭 `Flush` 晚于排空；泵内可恢复错误退避重试不退出、认证/协议致命错误走 `errCh`；topic 探测用 `Metadata`（避开 `ReadPartitions` 硬编码自动建 topic）+ 有界就绪预算（消费者绝不主动 `CreateTopics`，`ConsumerConfig` 无自动建 topic 字段；生产端 `AllowAutoTopicCreation` 为普通 `bool` 默认 false）；自起的 goroutine 都有 panic 兜底（§15.4）；已通过 Docker 真实 Kafka 3.8.1 集成测试（`scripts/kafka-it.sh`） |
| `contrib/builtin/health` | `LivenessHandler(h)`、`ReadinessHandler(h, opts...) (http.Handler, error)` | 默认 JSON（含逐项 `checks` map，`WithCheckTimeout` 默认 2s，卡死检查项也会按预算返回 503） |
| `contrib/web`（独立 module） | `Chain(h, mws...)`、`Middleware`、`RequestID()`/`RequestIDFromContext(ctx)`、`AccessLog(logger)`、`Recover(logger)`、`MaxBody(n)`、`Timeout(d)`、`JSON(w, status, v)`、`Decode(r, dst)`、`Problem`/`Errorf`/`DefaultErrorMapper`/`ErrorMapper`、`Handler`/`Handle(fn, opts...)`（`WithErrorMapper`/`WithHandlerLogger`）、`NewServer(handler, opts...) (*http.Server, error)`（`WithReadHeaderTimeout`/`WithReadTimeout`/`WithWriteTimeout`/`WithIdleTimeout`）、`MountHealth(mux, h)` | 标准库 `net/http` 形状（`Middleware` 即 `func(http.Handler) http.Handler`，零第三方，可与 chi/otelhttp 等混用）；`Chain` 首个参数最外层、nil 中间件跳过；`Problem` 为 RFC 9457 `application/problem+json` 且实现 `error`；`Decode` 严格（未知字段/多值/空体拒绝，不查 Content-Type、不设上限——上限用 `MaxBody`，超限→413）；`DefaultErrorMapper`：`*Problem` 原样、`*http.MaxBytesError`→413、`context.DeadlineExceeded`→504、其余→500 且不泄漏 detail（`Handle` 记 5xx 原始 error 日志，已写响应则不再改写）；`Timeout` 同标准库 `TimeoutHandler` 缓冲整响应、超时写 503 Problem、`d<=0` 透传，不支持 Flusher/Hijacker（流式/WebSocket 路由别套）；超时分支返回后才到达的 handler panic 记 Error 日志；`Recover` 已写响应时记日志后重 panic `http.ErrAbortHandler`；`NewServer` 默认 `ReadHeaderTimeout=10s`/`IdleTimeout=120s`、nil handler→404；`MountHealth` 挂 `GET /healthz/live` 与 `GET /healthz/ready`；不造路由器、不做绑定校验/鉴权/限流、不读全局；`MaxBody(n)` 的 `n < 0` 透传是 §15.2 的成文例外 |
| `contrib/builtin/http`（扩展 module 内） | `orbithttp.New(srv, ln) *http.Unit`（包名 `http`） | 见 §7 |
| `contrib/grpc`（独立 module） | `orbitgrpc.New(srv, ln) *grpc.Unit`（包名 `grpc`） | `Up` 调 `Serve`（归一化 `ErrServerStopped`）；`Down` 先 `GracefulStop`，预算耗尽强制 `Stop` 并返回 `DeadlineExceeded`；首次 `Down` 的 ctx 决定优雅预算，重复/并发幂等 |
| `contrib/schedule`（独立 module） | `schedule.New(opts...) (*Scheduler, error)`、`s.Cron(spec, fn, taskOpts...)`、`s.Every(d, fn, ...)`、`Remove(id)` | `Scheduler` 本身是 Unit（一次 Up）；无 `Init`；任务 ctx 派生自 Up 的 ctx（Down 先停触发 → 取消任务 ctx → 在预算内等在途）；`WithExclusive` 本实例跳过重叠、`WithImmediate` 首次立即执行、`WithInflightTimeout` 取消后等在途的预算、`WithLock(Locker, key)` 显式跨实例互斥；cron 解析用 `robfig/cron/v3`（零传递依赖），时间源用 `clock.Clock`（Fake 可确定性测试） |
| `contrib/registry`（独立 module） | `NewRegistrar(backend, inst, opts...) (*Registrar, error)`（`Up`/`Down` + `Deregister(ctx)`）、`Backend`/`Discovery`/`Watcher`、`NewMemory()`；endpoint 模型与客户端解析栈：`Endpoint{Protocol, Addr}`、`Instance.Endpoints`/`Status`、`Validate`（放宽为「`Addr` 与 `Endpoints` 至少其一非空」）、`Filter{Protocol, IncludeUnhealthy}`、`MatchFilter(f, inst)`、`EndpointOf(inst, protocol)`、哨兵 `ErrBadName`/`ErrNotRegistered`/`ErrNoInstance`/`ErrResolverClosed`；`NewResolver(d, opts...) (*Resolver, error)`（`Get`/`GetAll`/`Subscribe`/`Close`；`WithPicker`/`WithStaleMaxAge`/`WithPollInterval`/`WithResolverLogger`/`WithResolverClock`）、`WatcherBase[T]` 泛型推送骨架、`Picker`/`KeyedPicker`（`RandomPicker`/`RoundRobinPicker`/`RendezvousPicker`） | Registrar 本身是 Unit；注销幂等且 `WithDrain(reg.Deregister)` 与 `Down` 共享同一次执行，注销开始后立刻停发心跳；`inst.Addr` 装配时给定（提前 Listen，无轮询）；`Backend` 显式要求 Register/Deregister 幂等。`Addr` 是实例**主端点**，`Endpoints` 是按协议的附加端点（两者无隐式回退：`EndpointOf` 无匹配返回 `ErrNoInstance`）。Resolver 每服务名一条缓存 + 一个后台 watch goroutine（`Discovery` 无 Filter 参数：缓存恒为全量快照，调用方 `Filter` 在读路径经 `MatchFilter` 应用，不同 Filter 共享缓存）；Watch 断开按 1s–30s 指数退避重连、建立失败回退 `WithPollInterval`（默认 15s）轮询；stale-while-revalidate：断连期供应最后快照，超过 `WithStaleMaxAge`（默认 60s）丢弃并 `ErrNoInstance`，订阅者不通知（last-known）。`Status` 为零值（Unknown）的实例会被默认 Filter 过滤——注册方显式设置 `StatusPassing` 或用 `IncludeUnhealthy`。Rendezvous 映射冻结：score = FNV-1a 64(key + "\\x00" + ID)，并列取 ID 字典序较小者（冻结测试向量钉死，跨服务/跨语言分布契约禁止改动）。时间源经 `contrib/builtin/clock`（Fake 确定性断言 stale 边界） |
| `contrib/registry/redis`（独立 module） | `registryredis.New(rdb redis.UniversalClient, opts...) *Client`（选项 `WithKeyPrefix` / `WithTTL` / `WithWatchFallbackInterval` / `WithLogger`） | `Client` 同时实现 `Backend` 与 `Discovery`。Register 是同 ID 覆盖更新的 upsert（实例键 `SET EX` + 索引 `SADD` + 通知 `PUBLISH` 同一 pipeline）；Heartbeat 用 Lua 条件 `PEXPIRE` 续命，实例键已过期返回 `registry.ErrNotRegistered`（Consul TTL check 失败同语义）；Deregister 对不存在的键/成员天然 no-op（幂等）。存储模型（默认前缀 `orbit/registry/`）：`instance/{svc}/{id}` 存 Instance 整体 JSON（模型加字段随整体编解码自然透传，TTL 键过期即下线）、`service/{svc}` 为实例 ID 索引 SET（过期成员读路径惰性 `SREM`、损坏成员 Warn 后移出）、`events/{svc}` 为通知频道。Watch：复用 `registry.WatcherBase` 推送骨架——订阅事件频道，事件消息或兜底轮询（默认 15s，覆盖键静默过期与 Pub/Sub 断线丢消息两个盲区）触发重拉全量快照 `Push`（缓冲 1 最新替换，快速变更合并不排队陈旧推送），首次 `Next` 立即查询（先排空积压）；Watcher 生命周期归 `Close`，不随 `Watch` 调用方的 ctx 取消。**「caller-built client 不负责关闭」**：`Close` 只停全部 watch 会话并拒绝后续读写（`registry.ErrClosed`），绝不关闭注入的 `redis.UniversalClient`——连接生命周期归调用方，三层显式 teardown（resolver→disc→client）依赖该契约 |
| `contrib/cluster`（独立 module） | `NewSingleton(name, elector, term TermFunc, opts...) (*Singleton, error)`、`Elector`/`Lease` 接口、`NewMemoryElector(...) (*MemoryElector, error)`（含 TTL 与 fencing） | Singleton 是 Unit。每次当选**全新调用** `term(termCtx)`（局部状态天然全新，杜绝跨任期 `doneOnce`/`taskCtx` 残留）；丢租约先取消 termCtx **并 join 任期退出**再竞选，结构上消除脑裂双跑；term 自然返回 nil → 释放租约并返回 nil；panic recover 成错误；Down 有预算上界 |
| `contrib/builtin/debug`（扩展 module 内） | `debug.New(opts...) *debug.Handler`（`WithVersion` / `WithLevelVar` / `WithPprof`） | pprof（显式挂在私有 mux，不用 DefaultServeMux）、`GET/PUT /loglevel`（另有等价的 `POST /loglevel` 别名，兼容只支持 POST 的运维脚本；直接操作 `slog.LevelVar`，严格 JSON 字段校验）、`GET /version` |
| `contrib/builtin/log`（扩展 module 内） | `Config{Level, LevelVar, Writer, AddSource}`、`ParseLevel`、`NewHandler(build, cfg)`、`StdlibJSON`/`StdlibText`、`Flushable`、`Closer{F}`、`WithAttrs`/`AttrsFrom`/`NewAttrsHandler` | 显式配置（零隐式环境读取：不读 env / `os.Args` / 配置文件，不调 `slog.SetDefault`）；`Writer` 为 nil 默认 `os.Stderr`；`Level` 空默认 `info`（提供 `LevelVar` 时保留其当前级别，非空 `Level` 写入该 `LevelVar`）；`NewHandler` 归一化 Config 后调用 `build`，按「handler → Writer 的 `Flush`/`Sync` → no-op」返回恒非 nil 的 `Flushable`（`*os.File` 只对普通文件 fsync：管道 / 终端 / 设备上 fsync 必然失败且无物可刷，视为成功——容器里的 `os.Stderr` 就是管道，否则 `Closer` 会把干净关停变成非零退出）；`Closer{F}` 不 import 核心、结构化满足 `orbit.Closer`（`Close(ctx)` 刷出，F 为 nil 为 no-op）；`WithAttrs`/`AttrsFrom` 只传请求级 `[]slog.Attr`（同 key 后写覆盖、批内去重，`AttrsFrom` 返回副本），`NewAttrsHandler` 显式包装 handler 注入（不自动包装、无 OTel trace 注入）；不提供 logger-in-ctx；不做 Multi/Redact/Buffered/Sample；包名 `log`，建议别名 `orbitlog` |
| `contrib/log/zap`（独立 module） | `orbitzap.JSON(cfg orbitlog.Config) (slog.Handler, error)`、`orbitzap.Console(cfg)`（包名 `zap`，建议别名 `orbitzap`） | 签名即 `orbitlog.NewHandler` 的 build 参数，与 `StdlibJSON` / `StdlibText` 可互换。基于 zap 官方 `zapslog`：字段键跟 zap 预设（JSON：`level` / `ts` / `msg` / `caller`；Console：`L` / `T` / `M` / `C`），值的编码跟 slog（时间 RFC3339Nano、duration 纳秒整数——与 `StdlibJSON` 逐字段一致，换后端不改变量的单位）；级别门直接读 `Config.LevelVar`（运行时改即时生效，低于门槛不记；zap 没有 trace，门槛放到 Debug 以下时更低的自定义级别以 debug 写出）；`AddSource` 输出 `caller`（`包目录/文件:行`）；关掉 zapslog 默认的 Error 堆栈；Writer 不要求并发安全（handler 内加锁）；不做采样 / hooks / 多路输出——需要时自建 `zapcore.Core` 直接用 `zapslog.NewHandler` |
| `contrib/log/zerolog`（独立 module） | `orbitzerolog.JSON(cfg orbitlog.Config) (slog.Handler, error)`、`orbitzerolog.Console(cfg)`（包名 `zerolog`，建议别名 `orbitzerolog`） | 签名同上，基于 zerolog 官方 `zerolog.NewSlogHandler`（v1.35 起）。输出格式跟 zerolog 的包级变量（字段 `level` / `time` / `message`，时间按 `zerolog.TimeFieldFormat` 默认 RFC3339 秒级），与 `StdlibJSON` 的差异都是 zerolog 自己的约定：duration 毫秒整数、`[]byte` 为 JSON 字符串、组展平成点号键（`http.method`）；低于 Debug 的级别记为 `trace`，Error 及以上一律 `error`（永不映射到会 `os.Exit` 的 fatal / panic）；级别门直接读 `Config.LevelVar`；`AddSource` 用 zerolog 的 `CallerMarshalFunc` 输出 `caller`；组语义由本包持有——上游 v1.35.1 会把 `WithGroup` 之前的 `WithAttrs` 也塞进组里，违反 slog 契约；Console 无 ANSI 颜色、时间 RFC3339；zerolog 的全局级别（`zerolog.SetGlobalLevel`）照常生效 |
| `contrib/sql`（独立 module） | `Config`（`Driver` / `DSN` / 连接池四字段，零值 = 未设置、负数 `Validate` 报错）、`Open(cfg, opts...)`、`OpenConnector(cfg, opts...)`、`WithHook(hooks ...Hook)`（可重复、先传入者最外层）、`WrapConnector(base, hooks...)`、`DriverConn(c)`（拆开 `Raw` 拿到的包装连接）、`Hook`（六个中间件字段 `Prepare` / `Query` / `Exec` / `BeginTx` / `Commit` / `Rollback`，零值 = 不拦）、六对 `XFunc` / `XMiddleware`（`QueryFunc` / `QueryMiddleware` … `RollbackFunc` / `RollbackMiddleware`）、`Logging(opts...) (Hook, error)`（`WithLogger` / `WithSlowThreshold` / `WithArgs`） | 包名 `sql`，建议别名 `orbitsql`，零第三方、不 import 核心。`Open` 无中间件时等价于标准库 `sql.Open` + 连接池设置（只对 >0 的字段调 setter）；有中间件时走 `OpenConnector`（探测性打开取驱动、自建 connector 再 `OpenDB` 接包装层，DSN 会被驱动解析两次），DSN 非法在构造期报错；`OpenConnector` 也是手动装配入口（自己 OpenDB，或叠一层外层包装如 otelsql.OpenDB）。驱动层中间件与 messaging 的 `PublishFunc` / `PublishMiddleware` 同构：`XMiddleware` 即 `func(next XFunc) XFunc`，`XFunc` 的签名就是标准库调驱动用的接口方法（提交 / 回滚不带 ctx——`driver.Tx` 就没有）；只拦数据面六种形状（query / exec / prepare / begin / commit / rollback），改写入参、拒绝（不调 `next`）、重试、包装 `driver.Rows` / `driver.Tx` 都是普通函数调用，没有相位与否决约定；经预编译语句执行时 query 是应用原文、只读（要改写在 Prepare 里做）；池管理面（`Ping` / `IsValid` / `ResetSession`）与 `Connect` / `Close` 透传不打扰中间件（就绪探针不刷屏）。包装层必须透明——驱动的可选接口（`NamedValueChecker`、`ColumnConverter`、`Pinger` 等、连接器 `Close`）加了中间件照样生效，`(*sql.Conn).Raw` 拿到的包装连接可经 `DriverConn` 拆开（对 `*pgx.Conn` 这类驱动特有类型的断言不断）；只有 legacy 接口的老驱动由包装层回退，回退规则与标准库逐条一致（带名字的参数报错、ctx 已结束不调驱动、不支持的事务选项拒绝），由「有无中间件两组结果逐项对照」的测试钉住。`Logging`：成功记 Debug、超 `WithSlowThreshold`（默认关闭；0 = 关闭判定、负数构造期报错）记 Warn 附 threshold、失败记 Error 附 err；args 默认不记（敏感数据）；耗时量的是 `next`，与其他中间件一起用时先传入（最外层） |
| `contrib/start`（独立 module） | `Config`（`Logging` / `Health` + `DrainTimeout` / `DrainFuncTimeout` / `ShutdownTimeout` / `CloseTimeout`）、`LoggingConfig`、`HealthConfig`、`FormatText` / `FormatJSON`、`New(ctx, cfg, opts...) (*Bootstrap, func(), error)`、`Provide`、`WithWriter` / `WithLevelVar` / `WithLogFormat`、`Resolve` / `Lookup`、`Value`、`Builder`、`ErrSealed`；`Bootstrap` 实现 `Builder`，另有 `Config` / `Context` / `Logger` / `LevelVar` / `Health` / `Emitter` / `Run` / `Abort` | 装配层（§16）。应用把 `Config` 内嵌进自己的 orbit 配置段（`yaml:",inline"`），各 starter 的 `Config` 在同一个结构体里并列声明，仍由 `contrib/config` 加载。`New` 收应用的整份配置与 `Provide` 登记的 provider（starter 与业务组件的普通构造函数），先整体校验依赖图（形状、重复产出、缺依赖、接口歧义、配置段歧义、环都在调用任何东西之前报错），再按依赖顺序逐个调用：参数按类型注入（其他 provider 的产出 → 内置对象 → 接口的唯一实现 → 配置段），产物按类型取用（`Resolve` / `Lookup`）。provider 失败（含 panic，转成带堆栈的错误）时 `New` 不返回 `Bootstrap`：已建好的资源在这里逆序回滚完，错误形如 `start: <provider>: <原因>`。日志走 `orbitlog.NewHandler`（格式名 `text` / `json`，`WithLogFormat` 可注册 zap / zerolog）；时长字段零值 = 内核默认值，负数让 `New` 报错；`ctx` 为 nil 或已取消时不建任何东西；`New` 返回即封口（登记方法返回 `ErrSealed`）。不读环境变量、不读 `os.Args`、不读配置文件、不调 `slog.SetDefault` |
| `contrib/web/start`（独立 module） | `Config`（`Addr` / `Middlewares` / `ReadHeaderTimeout` / `ReadTimeout` / `WriteTimeout` / `IdleTimeout`）、`Middleware`（`RequestID` / `AccessLog` / `Recover` / `MaxBody` / `Timeout`，恰好填一个）、`MaxBodyConfig`、`TimeoutConfig`、`DefaultAddr`、`New(cfg Config, b *start.Bootstrap, handler http.Handler) (*Server, error)`、`Server.Build` / `Addr` / `Mux` / `Handle` | HTTP 服务的 starter（§16）：一个普通 provider，根 handler 是 `http.Handler` 参数——业务构造函数产出什么 mux，它就挂什么。配置段按类型查找，习惯上放在 `orbit.server.http`。`Build`：校验 → `net.Listen`（`Addr` 留空取 `127.0.0.1:8080`）→ 登记关闭 → 挂 `GET /healthz/live`、`GET /healthz/ready`（readiness 的检查预算取 `orbit.health.check_timeout`）→ 登记名为 `http` 的 unit。`Middlewares` 不写用默认链 request_id → access_log → recover，显式写 `[]` 一个都不装；四个超时零值取 `contrib/web` 的默认值，负数在 `Build` 报错。手工路由的应用不用根 handler：包一个自己的 provider 传 nil（与 `New` 不能同时登记，产出同为 `*Server`），路由挂在 `Mux()` / `Handle` 上。日志器取装配层的 |
| `contrib/sql/start`（独立 module） | `Config`（`map[string]Database`，键是库名）、`Database{Driver; DSN; Pool}`、`Pool`（四个连接池字段）、`New(cfg Config, b *start.Bootstrap, opts ...Option) (*Databases, error)`、`Option`、`WithHook(hooks ...orbitsql.Hook)`、`WithLogging(opts ...orbitsql.LoggingOption)`、`WithoutPing()`、`Databases.Build` / `Get` / `Names` | 数据库的 starter（§16）：一个普通 provider。配置段按类型查找，习惯上放在 `orbit.data.database`，一段都不写表示没有数据库。`Build` 按库名排序：先校验全部配置（任何一个写错都不打开连接），再逐个 `orbitsql.Open` 并登记关闭（`db.<库名>`），全部打开后共用一份 10s 预算 Ping 一遍，最后每个库登记一个 `db.<库名>` 的健康检查；`WithLogging` 给每个连接池接上 `orbitsql.Logging` 的调用日志（日志器取装配层的，排在中间件链的最外层；慢查询与参数用 `orbitsql` 自己的选项再调）；`WithoutPing` 关闭启动期 Ping（连通性交给就绪探针）。驱动由应用 import 注册。映射不参与环境变量覆盖（env tag 进不了 map，库名与每个库的字段都一样），DSN 这类值在 YAML 里用 `${VAR}` 引用 |
| `contrib/messaging/kafka/start`（独立 module） | `Config`（`map[string]Endpoint`，键是逻辑 topic 名）、`Endpoint`（内联驱动的连接配置 + `Topic` / `Producer` / `Consumer`）、`Subscription`（内联驱动的消费参数 + `Concurrency` / `Ordering` / `AckMode` / `InflightTimeout` / `Buffer` / `Retry` / `DeadLetter`）、`RetryConfig`、`New(cfg Config, b *start.Bootstrap, opts ...Option) (*Kafka, error)`、`Option`、`WithLogging()`、`WithoutPing()`、`WithoutReadinessCheck()`、`WithPublisherMarshaler` / `WithSubscriberMarshaler`、`WithPublishMiddleware` / `WithSubscribeMiddleware`、`WithErrorHandler(fn)`、`WithErrorIsolation(handler)`、`WithReceiverCloseTimeout(d)`、`Kafka.Publisher` / `Publishers` / `Names` / `Subscribe`、`SubscribeTyped` | Kafka 的 starter（§16）：一个普通 provider。配置段按类型查找，习惯上放在 `orbit.messaging.kafka`，一段都不写表示不用 Kafka。`brokers` 相同（不计顺序与重复）的端点共用一个集群连接，其余连接配置必须一致。`Build` 按逻辑名排序：先校验全部配置（任何一个端点写错都不打开连接），再逐个打开集群并登记关闭，全部集群共用一份 10s 预算 Ping 一遍，然后建发布器（登记关闭，排在集群之后）与订阅器。有订阅端点时登记名为 `kafka` 的消费 unit，只要配了端点就登记一个同名的健康检查（盖住全部集群；`WithoutReadinessCheck()` 不登记——入口不走 Kafka 的服务在 Kafka 故障期间照常接单）。订阅的 handler 挂在依赖 `*Kafka` 的动作函数里（容器排在 `New` 之后调用），或 `New` 返回之后自己 `Subscribe`；消费 unit 在 `Up` 里核对每个订阅端点都有 handler。`consumer.dead_letter` 让处理失败的消息转投另一个带 producer 的端点（经 `DLQErrorHandler`），与 `WithErrorHandler` 互斥。收尾顺序：消费 unit 排空并提交位点 → 业务 closer → 发布器 → 集群连接。映射不参与环境变量覆盖（机密用 `${VAR}` 引用）；不导出哨兵，错误前缀 `kafkastart: ` 并带上逻辑名 |
| `orbittest` | `Run(t, fn func(ctx) error)`、`Logger(t) *slog.Logger`、`Events()`、`RecordLifecycle(em)`、`Record(rec, topic)`、`Of(rec, topic)` | `Run`：起 goroutine 跑 `fn` + `t.Cleanup` 取消 + 最多等 30s + 非 nil 返回或 panic（recover 带堆栈）均 `t.Errorf`；`Logger`：接到 `testing.TB`；`Recorder`：并发安全收集 typed Topic 值（`All`/`Kinds`/`Wait`/`Reset`），`Of[T]` 按 Topic 身份返回强类型事件；包内已含自测 |

`orbittest` 放根目录而不是 `contrib/`：它不是与外部系统的集成，而是核心的测试配套（定位类似标准库的 `httptest`）。

## 15. 约定与术语

§1 的五条硬规矩管"做什么"，本节管全库通用的细则：核心与每个 contrib 包对同一个问题只给一个答案。新增选项、构造函数或错误时照此执行。各包的 `options_test.go` 盯住 §15.1 / §15.2 的边界，`scripts/doc-check.sh` 盯住文档里引用的标识符。

### 15.1 logger

**未注入（没传，或传了 nil）一律读 `slog.Default()`；任何包都不写它。** 想关掉框架内部日志，显式注入一个 discard logger。核心的"默认免费的结构化日志"（§13.4）与 contrib 各包的内部日志遵循同一条规则：在 `main` 里设好默认 logger，全框架的行为就一致。

### 15.2 时长与数值选项

| 选项 | `0` | 负数 |
|---|---|---|
| `XxxTimeout` | 生效，含义由注释写明：零预算（`schedule.WithInflightTimeout`、`registry.WithHeartbeatTimeout`）或不设超时（`schedule.WithTaskTimeout`） | 非法 |
| `XxxInterval` / `XxxTTL` | 只有注释写明"0 = 关闭"时才合法（`registry.WithHeartbeatInterval`），其余非法 | 非法 |
| 其他数值（容量、并发数） | 非法，除非注释写明 0 的含义 | 非法 |

- **非法值在构造期报错**（构造函数、`Add`、`Subscribe` 这类装配调用），不忽略、不折叠成默认值、不钳制。
- **每个时长选项的注释写明 `0` 的含义与非法值的处理**，例如：`0 = 零预算（生效）；负数非法，New 时返回错误。`
- 结构体配置字段（`kafka.Config` 一族）不在此列：字段零值即"未设置"，取该字段的文档默认行为。结构体区分不了"没写"与"写了 0"，这也是框架主体用函数式选项的原因（§10）。装配层的配置段同理：`start.Config` 的四个预算、`webstart.Config` 的四个超时零值都取内核或 `contrib/web` 的默认值；负数在 `start.New` 或 starter 的 `Build` 报错。

**成文例外**

| 例外 | 行为 |
|---|---|
| 核心的四个时长选项（`WithDrainTimeout` / `WithDrainFuncTimeout` / `WithShutdownTimeout` / `WithCloseTimeout`） | `d >= 0` 生效，负数忽略（§2、§10） |
| `web.Timeout(d)` | `d <= 0` 表示不设超时（透传） |
| `web.MaxBody(n)` | `n < 0` 表示不限制请求体大小（透传）。中间件构造函数不返回 error，与 `web.Timeout` 同样处理 |
| `messaging.Retry(maxAttempts, delay)` | `maxAttempts < 1` 钳制为 1；`delay <= 0` 视为不等待 |

### 15.3 构造函数

- **接受会校验的选项的构造函数返回 `(T, error)`**，非法值在构造期报错（§15.2）：`schedule.New`、`web.NewServer`、`health.ReadinessHandler`、`config.NewFileSource`、`registry.NewRegistrar`、`registry.NewResolver`、`cluster.NewSingleton`、`memory.NewBroker`。
- **命名**：包内只有一个主角用裸 `New`，否则用 `NewXxx`；构造的是功能而不是自有类型时用角色名（`web.Recover`、`messaging.Retry`、`log.StdlibJSON`）。先于本约定存在且读得通的名字不改：`wire.NewCleanup`、`clock.Real()`、`orbittest.Events()`。`New` 造对象，`Open` 只用于打开连接或资源（标准库的 `sql.Open`、本仓库的 `orbitsql.Open`；连接 kafka 的 `kafka.NewBroker` 造的是对象，所以叫 `New`）：只存配置、把 I/O 留到后面的构造函数叫 `New`（starter 的构造函数也是这样：只存配置、不导出，由导出的 `New` provider 调用）。
- **选项类型按被配置对象命名**：包内只有一族用 `Option`，多族用 `XxxOption`（`TaskOption`、`ServerOption`、`SubscribeOption`）。

**成文例外**：`http.New` / `grpc.New` / `ordered.New` 不返回 error，非法入参在 `Up` 时报错（§7）。

装配层（§16）的两条补充：

- **`start.New` 返回 `(*Bootstrap, func(), error)`**：第三个值是 cleanup——没走到 `Run` 即回滚、`Run` 已返回只再刷一次日志、`Run` 进行中是 no-op，手工装配 `defer` 它。
- **starter 的构造函数不返回 error**（`webstart`、`sqlstart`、`kafkastart`，应用自己写的 starter 也一样）：它只存配置、不做 I/O，非法配置在 `Build` 里报错，由容器在 `start.New` 之内调用时报错。校验只是从构造期挪到装配期，同样早于 `Run`。自身会报错的选项（如 `orbitsql.Logging`）在 `Build` 里构造，错误同样归到 starter 名下（`start: sql/start.New: …`）。

### 15.4 错误与 panic

- **格式 `<包名>: <说明>`**，包装下层错误时写 `<包名>: <动作>: %w`：`config: empty file path`、`cluster: acquire "orders": …`、`http: shutdown: …`。
- **前缀用包名，不是导入路径的末段**：`contrib/messaging/kafka` 下的包写 `kafka: …`，`contrib/messaging/memory` 写 `memory: …`。
- 核心的运行期错误以对象标签开头（`unit <label>: …`、`closer <下标>: …`），装配与汇总类错误用 `orbit: …`。
- **包内自起的 goroutine 出了 panic，既不让它打崩进程，也不静默吞掉。** 归某次调用所有的，recover 成带堆栈的错误交还调用方（核心 `safeUp`、`ordered` 的子 unit、`cluster` 的任期、kafka 驱动的泵——经 `errCh` 上报）；不归某次调用所有的常驻循环，记带堆栈的 Error 日志并结束该循环（`schedule` 的触发循环、kafka 驱动的提交循环）。

### 15.5 术语表

| 术语 | 含义 | 不再使用 |
|---|---|---|
| 优雅关停 | §4.1 的优雅触发路径（信号或父 ctx 取消），区别于异常失败与自然完成 | 优雅停机、优雅关闭 |
| 摘流 | §4.2 阶段 1：把进程从负载均衡摘掉 | — |
| drain | §4.2 阶段 2：取消 `workCtx` **之前**的窗口，跑 `WithDrain` 动作、等 LB 传播（`WithDrainTimeout`）。这个词只属于核心 | 排水 |
| 排空 / inflight | 取消**之后**等在途工作收尾；预算叫 `InflightTimeout`（`schedule` / `messaging`），或由 `Down` 收到的 ctx 给出 | drain（指 contrib 的在途预算时） |
| `Down` | `Unit` 的收尾方法，带 deadline 的 ctx，框架恰好调用一次 | `Shutdown` 作方法名（`WithShutdownTimeout` 等框架预算词汇仍保留 shutdown；事件为 `unit.down_invoking` / `unit.down_invoked`） |
| `Close` | 资源的收尾方法（`Closer`、`Publishers`、`Sender`、`Receiver`、`Broker`） | — |
| 位点 | 消息在分区日志里的位置 | 位移 |
| 驱动 | 实现 `Sender` / `Receiver` SPI 的包（`messaging-kafka`、`messaging/memory`） | 引擎 |
| 装配层 / `Bootstrap` | §16：`contrib/start`，一次 `orbit.Run` 的装配点。`New` 收整份配置与 `Provide` 登记的 provider，校验依赖图、按依赖顺序调用，登记方法挂上业务组件，`Run` 交给内核 | App、`Plan` |
| starter | §16：读自己那一段配置、建资源、登记 unit / closer / 健康检查的一步，包成普通 provider（`New(cfg, b, opts...) (P, error)`）登记进 `start.Provide` 才生效 | 插件（指 starter 时） |
| 启用 | 容器在 `New` 里按依赖顺序同步调用 provider（构造、定制与 `Build` 都在这一条调用栈里）；登记进 `Provide` 的全部会被调用 | 注册 starter、加载 starter、`Use` |
| 回滚 / `Abort` | `Run` 之前逆序执行收尾表（装配失败、启动前取消）；幂等 | 关闭（指装配期的回滚时） |
| 收尾表 | `Closer` 与 `Cleanup` 登记的内容，三条收尾路径都按登记逆序执行（§16.4） | — |

## 16. 装配层：`contrib/start`

**问题。** 每个服务都要把同一套骨架再写一遍：按配置建日志器与 `Health`、挑内核选项（logger / health / emitter / 四个预算）、提前 `net.Listen`、挂探针、给连接池登记关闭与健康检查、排 closer 的顺序、关停后刷日志。骨架之外还有依赖搬运：业务组件要连接池、发布器、彼此的构造产物——手工装配时这些顺序与传递全要自己排，组件一多，装配代码就是一整页与类型系统无关的接线。

**做法。** 骨架收进 `Bootstrap`；接线收进**运行时 provider 容器**：应用把 starter 与业务组件的**普通构造函数**登记进 `start.Provide`，`New` 先把整张依赖图校验完，再按依赖顺序逐个调用、把参数注入进去。组织方式与 Spring Boot starter 同构（登记即启用、按类型接线），但没有 import 即生效、`init` 自注册那套。**这一层以求开发者体验为先**：应用只做两件事——加载配置、登记 provider；排顺序、找配置段、传依赖、失败回滚都由装配层代劳。orbit 内核仍然尽可能显式（§1），两者互不影响。内核零改动：`Bootstrap.Run` 只是把登记的内容收齐后调用 `orbit.Run`。

```go
boot, abort, err := start.New(ctx, cfg, start.Provide( // cfg 是应用的整份配置
    ops.New,                                                 // 业务组件：自己的 provider
    sqlstart.New,                                            // starter：也是普通 provider
    start.Value([]sqlstart.Option{sqlstart.WithLogging()}), // 定制：[]Option 也是一个 provider
    kv.New,                                                  // 依赖 *sqlstart.Databases：容器排在它之后调用
    api.NewHandler,                                          // 产出 http.Handler：业务的根
    webstart.New,                                            // 依赖 http.Handler：根 handler 由此接上
))
if err != nil {
    return err // 图有错、端口冲突、数据库连不上：启动失败在这一行，已建好的资源已回滚
}
defer abort() // 没走到 Run 时逆序回滚；Run 之后只负责最后一次刷日志
return boot.Run()
```

### 16.1 配置：结构体就是配置文件的形状

应用把 `start.Config` 内嵌进自己的 orbit 段。各 starter 的段在同一个结构体里并列声明；加载仍是 `contrib/config`，严格解码、环境变量覆盖都不变：

```go
type Orbit struct {
    start.Config               `yaml:",inline"` // logging / health / 四个关停预算
    Server     ServerConfig    `yaml:"server"`    // server.http     → contrib/web/start
    Data       DataConfig      `yaml:"data"`      // data.database   → contrib/sql/start
    Messaging  MessagingConfig `yaml:"messaging"` // messaging.kafka → contrib/messaging/kafka/start
}
```

```yaml
orbit:
  logging: {level: debug, format: json}
  health: {check_timeout: 2s}
  drain_timeout: 5s
  server:
    http: {addr: ":8080", middlewares: [{request_id: true}, {access_log: true}, {recover: true}]}
  data:
    database:
      main:                      # 映射的键不参与环境变量覆盖；机密用 ${VAR} 占位符引用
        driver: mysql
        dsn: ${MAIN_DSN}
        pool: {max_open_conns: 20}
  messaging:
    kafka:                       # 键是逻辑 topic 名；同 brokers 的端点共用一个集群连接
      orders: {brokers: [kafka:9092], topic: prod-orders, producer: {}}
      order_events: {brokers: [kafka:9092], topic: prod-order-events, consumer: {group: billing, concurrency: 4}}
```

**配置段按类型查找。** 应用把整份配置（结构体，或指向结构体的指针）交给 `New`，容器在里面为 `start.Config` 与 provider 参数里那些没有 provider 产出、也不是内置对象的类型各找一段：类型相同的字段（值，或非 nil 的指针），递归进导出字段与内嵌的未导出结构体，不进未导出的具名字段、map 与切片。配置段放在哪一层因此由应用决定，装配代码里不必再指一次路径。

- 每一段**必须恰好一处**。找不到、找到多处、只出现在 map 或切片里，都在调用任何 provider 之前报错，并说明是哪个 provider 的哪个参数、该怎么加（`start: sql/start.New: parameter 1 (sqlstart.Config): no provider for it and no section of that type in the config: register a provider that returns it, or add a field of that type to the config passed to start.New`）。不提供"找不到就当零值"的默认：它会把"配置传错了根"这类笔误吞掉，拖到 `Build` 里才以一个莫名其妙的错误冒出来。
- 查找有深度上限（32 层），自引用的结构体不会让它死循环。

往服务里加一个 starter，就是在 `Orbit` 里并列加一段、在 `start.Provide` 里登记它的 `New`。两点要知道：映射不参与环境变量覆盖（`contrib/config` 的 env tag 进不了 map，库名、topic 名与每个条目的字段都一样），机密用 `${VAR}` 占位符引用；时长字段零值取内核默认值，负数在 `start.New` 或 starter 的 `Build` 报错（§15.2）。配置段不必是 struct：以名字为键的映射（`sqlstart.Config`、`kafkastart.Config`）同样按类型找，装配层不进 map 里面找。

### 16.2 provider 容器

**登记的形状。** `start.Provide` 收普通构造函数与动作函数：

- `func(依赖...) P`、`func(依赖...) (P, error)`：构造一个东西，失败即装配失败。
- `func(依赖...) (P, func())`、`func(依赖...) (P, func(), error)`：多交出一个收尾函数，容器把它自动登记进收尾表（§16.4）。
- `func(依赖...)`、`func(依赖...) error`：动作函数，只执行、不产出——挂订阅、登记后台任务用得上。

**登记即启用**：全部 provider 都会被调用，没有"登记了却不生效"的形态。

**参数注入。** 每个参数按顺序找来源：

1. 产出该类型的 provider；同类型只能有一个。
2. 内置对象：`context.Context`（`New` 收到的 ctx）、`*start.Bootstrap`（容器自己）、`*slog.Logger`、`*slog.LevelVar`、`*orbit.Health`、`*orbit.Emitter`、`start.Config`。
3. 参数是接口、且图里恰好一个 provider 的产出可赋值给它；多于一个时报错并列出是谁——不猜。
4. 配置里按类型找到的那一段（结构体、映射、切片、数组、指针类型；标量与接口不从配置取——一个 `string` 参数拿到配置里哪个同类型字段，纯属碰运气）。

都没有就报错，说明是哪个 provider 的第几个参数、是什么类型。可变参数 `...T` 在图里有产出 `[]T` 的 provider 时注入，否则传空——starter 的选项走这里：`start.Value([]sqlstart.Option{sqlstart.WithLogging()})` 把一个值包成 `func() T`。

**先校验、后调用。** 整张图在调用任何 provider 之前校验完：形状不对、同一个类型两个 provider、产出撞上内置对象、缺依赖、接口歧义、配置段缺失或歧义、环，全部先报出来。**调用顺序由依赖关系决定**：被依赖的先调用；彼此没有依赖的按登记顺序——`start.Provide(...)` 里写的顺序因此大体就是调用顺序，但拓扑排的是依赖，不是书写。

**产物按类型取用。** `start.Resolve[T](boot)` 取类型为 T 的产物，漏登记是装配代码的笔误，直接 panic 并说明原因；`start.Lookup[T]` 取不到时返回 false。T 必须与 provider 声明的返回类型一致：provider 声明返回 `http.Handler` 时，按它的具体类型取不到。

**生命周期。** 装配（`New` 之内）→ 已装配（`New` 返回）→ 运行（`Run` 之内）→ 已收尾（`Run` 返回）。装配有两个提前出口：某个 provider 失败与 `Abort`。离开装配态之后 `Unit` / `Closer` / `Cleanup` / `Drain` / `Check` 都返回包裹 `ErrSealed` 的错误——要登记的东西交给一个 provider 去登记。

| 成员 | 行为 |
|---|---|
| `New(ctx, cfg, opts...) (*Bootstrap, func(), error)` | `cfg` 是应用的整份配置。按配置建日志器（`orbitlog.NewHandler`，格式名 `text` / `json`，`WithLogFormat` 可注册 zap / zerolog）、`Health` 与 `Emitter`，然后校验依赖图、按依赖顺序调用全部 provider。某个 provider 起不来（返回 error 或 panic——panic 转成带堆栈的错误），`New` 不返回 `Bootstrap`：已建好的资源在这里就逆序回滚完，返回的错误形如 `start: <provider>: <原因>`（provider 名取函数限定名的末两段：`sql/start.New`、`internal/ops.New`），回滚自己出的错也合并在里面。第三个返回值是 cleanup：没走到 `Run` 即 `Abort`；`Run` 已返回只把日志再刷一次（`Run` 返回之后写的退出日志也要落盘）；`Run` 进行中是 no-op。`ctx` 贯穿整个生命周期；为 nil 或调用时已取消，直接返回错误，不建任何东西。`WithLevelVar` 指定日志级别的动态来源；未指定时 `New` 自建一个，provider 参数里要 `*slog.LevelVar` 取到的就是它（应用日志与 `/loglevel` 端点因此天然共用同一个） |
| `Provide(providers ...any) Option` | 登记构造函数与动作函数；写多次时先后拼接。nil、不是函数的都报错 |
| `Value[T](v) func() T` | 把一个值包成 provider：`start.Provide(start.Value(v))` 等价于登记 `func() T { return v }` |
| `Builder`（`*Bootstrap` 实现） | starter 在 `Build` 里拿到的入口：`Config` / `Logger` / `LevelVar` / `Health` / `Emitter` 取值，`Unit` / `Closer` / `Cleanup` / `Drain` / `Check` 登记，语义同内核的 `orbit.WithClosers`、`orbit.WithDrain` 与 `Health.Register`。只在装配期间有效 |
| `Run(opts...)` | 把登记翻译成内核选项（`WithLogger`、`WithHealth`、`WithEmitter`、`WithClosers`、`WithDrain` 与配置里的四个预算）后调用 `orbit.Run`，阻塞到它返回，然后收尾。`opts` 排在这些选项之后，可以覆盖（测试里用 `orbit.WithSignals()` 关掉信号监听）。返回值是内核结果与收尾结果的合并；一个 unit 都没登记时返回带一句提示的 `ErrNoUnits` |
| `Abort() error` | 回滚还没交给 `Run` 的 Bootstrap：逆序执行收尾表、刷出日志、封口。幂等；`Run` 已经开始之后是 no-op |

**它不是通用 DI 容器**：图在 `New` 里一次校验、一次调用完，不支持运行期再登记 provider、不按名字解析、没有服务定位器式的全局态；业务组件之间的依赖用普通构造函数参数传递，容器只负责接上。

### 16.3 starter：普通 provider

一个 starter 是三样东西——一个配置段类型、一个只存配置的构造函数、产物上的一个 `Build` 方法——包成一个普通 provider：

```go
func New(cfg Config, b *start.Bootstrap, opts ...Option) (*Client, error) {
    c := newClient(cfg)             // 只存配置，不做 I/O
    for _, opt := range opts {
        opt(c)                      // 应用经 []Option provider 带来的定制
    }
    if err := c.Build(b.Context(), b); err != nil {
        return nil, err             // 校验、监听、Ping 都在这里；失败由 start.New 报出并回滚
    }
    return c, nil
}
```

- 构造函数只存配置、不做 I/O、不返回 error（§15.3）；非法配置在 `Build` 里报错，由容器在 `start.New` 之内调用它时返回。校验只是从构造期挪到装配期，同样早于 `Run`。
- `Build` 做校验、建资源、登记。它在容器调用 provider 的调用栈里同步执行，收到 `New` 的 ctx；做 I/O 时尊重它的取消。
- 建好的资源**当场**用 `Builder.Closer` 登记，之后的步骤再失败也不需要自己回滚——回滚由 `New` 逆序完成。
- 返回 error 或 panic 都算失败：装配层把 panic 转成带堆栈的错误（§15.4），停止调用后面的 provider。
- 定制项是该 starter 包自己的 `Option`（形如 `func(*产物)`），经 `[]Option` 的 provider 带上，在 `Build` 之前按书写顺序作用到产物上。依赖 `Build` 时才有的东西的定制（如 `sqlstart.WithLogging` 要日志器）只存参数，到 `Build` 里再向 `Builder` 要。
- starter 的 `New` 自己也可以要别的 provider 的产物——依赖什么声明成参数就行。`webstart.New` 的根 handler（`http.Handler` 参数）就是这么接上的：业务构造函数返回什么 mux，它就挂什么（探针先挂，再把 handler 挂到 `/`）。手工路由的应用不用根 handler：包一个自己的 provider 传 nil（与 `webstart.New` 不能同时登记，产出同为 `*Server`），路由挂在 `Server` 的 `Mux()` / `Handle` 上。
- 产物在 `Build` 之后还要由应用补齐的（`kafkastart`：订阅端点的 handler），挂在依赖 `*Kafka` 的动作函数里——容器把它排在 `New` 之后调用；`New` 返回之后自己调 `Subscribe` 也行。消费 unit 在 `Up` 里核对每个订阅端点都有 handler，缺了就带着缺的名字报错。消费还没开始，不会带着半个配置去跑；错误与 `Build` 的失败一样让 `Run` 返回。

**官方与第三方是同一个入口**：给一个模块补一个 starter 不需要改装配层一行，`_examples/start/internal/ops` 是手写的一个。现有的 starter：`contrib/web/start`（HTTP 监听、探针、中间件链）、`contrib/sql/start`（批量连接池、启动期 Ping、逐库健康检查）与 `contrib/messaging/kafka/start`（集群连接、发布器、订阅器、消费 unit、健康检查），形态见 §14。

### 16.4 收尾顺序

**所有收尾都按登记的逆序执行**，三条路径用同一张表：

| 路径 | 谁执行 |
|---|---|
| 正常关停 | 内核的关资源阶段（unit 全部停止之后）执行整张表，共享 `close_timeout` 预算；`Run` 返回后只补关内核没轮到的条目，每个条目恰好执行一次 |
| 装配失败（某个 provider 返回 error 或 panic） | `New` 自己逆序执行整张表，再返回错误 |
| 启动前 ctx 已取消 | `orbit.Run` 早退；`Run` 返回后逆序执行整张表 |

provider 交出的 `func()` 由容器自动登记进收尾表（`Cleanup`），与 `Builder.Closer` 登记的资源同表、按登记逆序。登记顺序因此决定收尾顺序：调用顺序由依赖关系决定——业务组件把它用到的资源声明成参数，容器先构造资源、后构造组件，组件的收尾因此登记在后面、逆序时先执行，抢在连接池与监听关闭之前。**不提供"`Run` 返回之后"的回调**：那样的回调会排在 closer 之后执行，业务收尾要用到的连接池已经关了。日志刷出恒为最后一个动作，另有自己的一份预算。

带 unit 的 starter（`kafkastart` 的消费 unit）多一层，顺序不变：unit 在关资源阶段**之前**停止——排空在途 handler、提交位点；随后才执行收尾表，业务 closer 先关，再关发布器，最后关集群连接。

### 16.5 Google Wire

装配层与 Wire 不再配合：容器就是 Wire 在运行时的替身。`start.Provide` 登记的构造函数就是依赖图；provider 的 `(P, func(), error)` 与 Wire 的 cleanup 约定同形——由容器自动登记进收尾表，`New` 失败时自己逆序执行完。`Bootstrap` 不进 Wire 图：没有注入器、没有 `deps` 结构体，接线只发生在 `start.New` 一处。

Wire 仍然照顾不用装配层的路径：`contrib/builtin/wire`（§14）不变——`wire.NewCleanup` 的幂等适配器、`wire.Build` provider 模板，cleanup 在 `run()` 里 `defer`。

### 16.6 边界

- **内核零改动**。`orbit.Run` 仍是唯一入口，`[]Unit` + `[]Option` 仍能表达 `Bootstrap` 表达的一切。
- **容器替应用接线，不替应用决定**。依赖注入按类型解析、接口绑定到唯一实现者，但登记哪些 provider 仍然全部写在装配点的 `start.Provide(...)` 里；没有 import 即生效、`init` 自注册；多于一个实现者的接口参数报错，不猜。构造完的产物按类型取（`Resolve`），不按名字解析。
- **不读环境变量、不读 `os.Args`、不读配置文件、不调 `slog.SetDefault`**：配置由应用加载后作为值传入；日志输出目标由 `WithWriter` 给。
- **一次性**：一个进程生命周期对应一个 `Bootstrap`，`Run` 只能调用一次；`New` 返回之后不能再登记。
- **不做**：动态重载配置（用 `contrib/config` 的 `Store[T]`）、服务发现式的组件发现、运行期再登记 provider、覆盖 `orbit.Run` 已有的语义。经 `Run` 的 `opts` 传入的 closer 只有内核语义，不参与补关与回滚。

### 16.7 示例

`_examples/start`：同一个服务经容器装配的完整形态——ops / kv / api 业务组件与 sql / web 两个 starter 都登记在根目录 `main.go` 的 `start.Provide` 里，跑同一组端到端测试。`_examples/clean-arch`：分层服务（HTTP + PostgreSQL + Kafka）的完整依赖图——sql / kafka / web 三个 starter，仓储、发布器、outbox 中继、应用服务、HTTP handler、后台 unit 与消费订阅全在一张图里，由容器接线。`_examples/web` 是不经装配层、从零接线的版本。