package igniti

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// —— 生命周期事件：每种一个纯值类型，没有公共基类与 Kind 枚举 ——

// AppRunningEvent 表示 Run 已开始，unit 即将并发启动。
// Time 是事件进入 Emitter 的时间，与事件投递顺序一致。
type AppRunningEvent struct{ Time time.Time }

// AppDrainingEvent 表示摘流开始：readiness 已置失败（Draining），workCtx 尚未取消。
type AppDrainingEvent struct{ Time time.Time }

// AppStoppingEvent 表示 drain 结束，workCtx 即将取消，随后调用各 unit 的 Shutdown。
type AppStoppingEvent struct{ Time time.Time }

// AppClosingEvent 表示停止阶段已结束，开始按 LIFO 关闭资源。
type AppClosingEvent struct{ Time time.Time }

// AppExitedEvent 表示 Run 即将返回。Err 是聚合结果，与 Run 的返回值相同。
// 这是能收到的最后一个事件；它入队后 Emitter 封口，之后的发布一律丢弃。
type AppExitedEvent struct {
	Time time.Time
	Err  error
}

// UnitStartEvent 表示框架即将调用该 unit 的 Run（按 units 顺序同步发出）。
type UnitStartEvent struct {
	Time time.Time
	// Unit 是 Named 包装的名字；未包装时为 "#序号"（如 "#0"）。
	Unit string
}

// UnitExitEvent 表示该 unit 的 Run 已返回。
type UnitExitEvent struct {
	Time time.Time
	// Unit 是 Named 包装的名字；未包装时为 "#序号"（如 "#0"）。
	Unit string
	// Err 非 nil 即失败，且该错误会计入 Run 的返回值；nil 表示正常退出。
	Err error
}

// UnitShutdownEvent 表示框架即将调用该 unit 的 Shutdown（按 units 顺序同步发出）。
type UnitShutdownEvent struct {
	Time time.Time
	// Unit 是 Named 包装的名字；未包装时为 "#序号"（如 "#0"）。
	Unit string
}

// UnitShutdownDoneEvent 表示该 unit 的 Shutdown 已返回。
type UnitShutdownDoneEvent struct {
	Time time.Time
	// Unit 是 Named 包装的名字；未包装时为 "#序号"（如 "#0"）。
	Unit string
	// Err 是 Shutdown 的结果；非 nil 即会计入 Run 的返回值。
	Err error
}

// Topic 是绑定到一个 Emitter 的强类型事件通道。
// Topic 的身份由指针决定；两个同名 Topic 仍然是两条独立通道。
type Topic[T any] struct {
	kind      string
	em        *Emitter
	framework bool // 框架通道只许框架发布
}

// NewTopic 在 em 上创建一条自定义事件通道。kind 是通道名，并作为日志属性 igniti.event；
// 约定使用 "<包名>.<事件>"（如 "schedule.task.executed"）。同一模块实例应创建一次并复用。
// Go 不支持带类型参数的方法，因此构造函数是包级函数，而不是 em.NewTopic[T](kind)。
func NewTopic[T any](em *Emitter, kind string) (*Topic[T], error) {
	if em == nil {
		return nil, errors.New("igniti: NewTopic requires a non-nil Emitter")
	}
	return &Topic[T]{kind: kind, em: em}, nil
}

// Kind 返回通道名。nil Topic 返回空串。
func (t *Topic[T]) Kind() string {
	if t == nil {
		return ""
	}
	return t.kind
}

// Subscribe 在 Topic 绑定的 Emitter 上登记 h。可重复订阅，同一事件按登记顺序调用。
// 回调拿到发布该事件时传入的 ctx；t 或 h 为 nil 时忽略。
// 发布时会取得订阅者快照，因此在回调内新增的订阅只接收后续发布。
func (t *Topic[T]) Subscribe(h func(context.Context, T)) {
	if t == nil || t.em == nil || h == nil {
		return
	}
	em := t.em
	em.mu.Lock()
	defer em.mu.Unlock()
	if em.closed {
		return
	}
	if em.subs == nil {
		em.subs = make(map[any][]any)
	}
	em.subs[t] = append(em.subs[t], h)
}

// Publish 向 Topic 绑定的 Emitter 发布 ev，ctx 原样交给本次事件的全部回调。
// ctx 只用于回调，不控制是否投递；即使 ctx 已取消，事件仍会投递，回调自行检查 ctx。
// ctx 不得为 nil；nil 时 panic。t 为 nil 或 Emitter 已封口时不投递。
//
// 没有回调在执行时，Publish 当场执行本事件的回调和由回调链式发布的事件再返回；
// 已有回调在执行时（包括本调用发生在回调里），事件入队后立即返回，由当前投递者按序投递。
// 框架生命周期 Topic 只能由框架发布；外部调用其 Publish 会 panic。
func (t *Topic[T]) Publish(ctx context.Context, ev T) {
	if t == nil || t.em == nil {
		return
	}
	if t.framework {
		panic("igniti: publish to framework topic " + strconv.Quote(t.kind))
	}
	if ctx == nil {
		panic("igniti: Topic.Publish requires a non-nil context")
	}
	publish(t.em, t, nil, false, ctx, func(time.Time) T { return ev })
}

// Emitter 是一个 Run 的事件作用域：生命周期 Topic 和自定义 Topic 共用它的订阅表与队列。
// 回调全局串行、按发布顺序执行；执行回调时不持 Emitter 锁，因此回调内可再次发布或订阅。
type Emitter struct {
	logger atomic.Pointer[slog.Logger]

	// 生命周期 Topic 只读地通过同名访问方法暴露。
	topicAppRunning   *Topic[AppRunningEvent]
	unitStart         *Topic[UnitStartEvent]
	unitExit          *Topic[UnitExitEvent]
	topicAppDraining  *Topic[AppDrainingEvent]
	topicAppStopping  *Topic[AppStoppingEvent]
	topicUnitShutdown *Topic[UnitShutdownEvent]
	topicShutdownDone *Topic[UnitShutdownDoneEvent]
	topicAppClosing   *Topic[AppClosingEvent]
	topicAppExited    *Topic[AppExitedEvent]

	mu         sync.Mutex // 只保护下面的状态；执行回调时不持有
	subs       map[any][]any
	queue      []pending     // 已发布、尚未投递的事件（FIFO）
	delivering bool          // 此刻有 goroutine 正在执行回调
	closed     bool          // AppExited 入队后封口
	idle       chan struct{} // 有等待者时才创建；投递停止时关闭
	used       bool          // 已被某次 Run 接手
}

// NewEmitter 创建一个事件作用域和它自己的 9 条生命周期通道。
// 不交给 Run 也可用于单独的自定义事件；默认 logger 为 slog.Default()。
func NewEmitter() *Emitter {
	em := &Emitter{}
	em.logger.Store(slog.Default())
	em.topicAppRunning = newFrameworkTopic[AppRunningEvent](em, "app.running")
	em.unitStart = newFrameworkTopic[UnitStartEvent](em, "unit.start")
	em.unitExit = newFrameworkTopic[UnitExitEvent](em, "unit.exit")
	em.topicAppDraining = newFrameworkTopic[AppDrainingEvent](em, "app.draining")
	em.topicAppStopping = newFrameworkTopic[AppStoppingEvent](em, "app.stopping")
	em.topicUnitShutdown = newFrameworkTopic[UnitShutdownEvent](em, "unit.shutdown")
	em.topicShutdownDone = newFrameworkTopic[UnitShutdownDoneEvent](em, "unit.shutdown_done")
	em.topicAppClosing = newFrameworkTopic[AppClosingEvent](em, "app.closing")
	em.topicAppExited = newFrameworkTopic[AppExitedEvent](em, "app.exited")
	return em
}

func newFrameworkTopic[T any](em *Emitter, kind string) *Topic[T] {
	return &Topic[T]{kind: kind, em: em, framework: true}
}

// AppRunning 返回此 Emitter 的 app.running 通道。
func (em *Emitter) AppRunning() *Topic[AppRunningEvent] { return em.topicAppRunning }

// UnitStart 返回此 Emitter 的 unit.start 通道。
func (em *Emitter) UnitStart() *Topic[UnitStartEvent] { return em.unitStart }

// UnitExit 返回此 Emitter 的 unit.exit 通道。
func (em *Emitter) UnitExit() *Topic[UnitExitEvent] { return em.unitExit }

// AppDraining 返回此 Emitter 的 app.draining 通道。
func (em *Emitter) AppDraining() *Topic[AppDrainingEvent] { return em.topicAppDraining }

// AppStopping 返回此 Emitter 的 app.stopping 通道。
func (em *Emitter) AppStopping() *Topic[AppStoppingEvent] { return em.topicAppStopping }

// UnitShutdown 返回此 Emitter 的 unit.shutdown 通道。
func (em *Emitter) UnitShutdown() *Topic[UnitShutdownEvent] { return em.topicUnitShutdown }

// UnitShutdownDone 返回此 Emitter 的 unit.shutdown_done 通道。
func (em *Emitter) UnitShutdownDone() *Topic[UnitShutdownDoneEvent] { return em.topicShutdownDone }

// AppClosing 返回此 Emitter 的 app.closing 通道。
func (em *Emitter) AppClosing() *Topic[AppClosingEvent] { return em.topicAppClosing }

// AppExited 返回此 Emitter 的 app.exited 通道。
func (em *Emitter) AppExited() *Topic[AppExitedEvent] { return em.topicAppExited }

// adopt 让 Run 接手 Emitter、更新日志出口。同一个 Emitter 只能被 Run 接手一次。
func (em *Emitter) adopt(logger *slog.Logger) error {
	em.mu.Lock()
	defer em.mu.Unlock()
	if em.used {
		return errors.New("igniti: emitter has already been used by Run")
	}
	em.used = true
	if logger == nil {
		logger = slog.Default()
	}
	em.logger.Store(logger)
	return nil
}

type pending struct {
	topic    any
	ev       any
	handlers []any
	ctx      context.Context
}

type dispatcher interface {
	dispatch(context.Context, pending)
}

func (t *Topic[T]) dispatch(ctx context.Context, p pending) {
	for _, h := range p.handlers {
		t.em.guard(t.kind, func() { h.(func(context.Context, T))(ctx, p.ev.(T)) })
	}
}

// publish 在锁内确定时间戳、日志顺序和订阅者快照；回调始终在锁外执行。
func publish[T any](em *Emitter, t *Topic[T], log func(), seal bool, ctx context.Context, makeEvent func(time.Time) T) {
	if em == nil || t == nil {
		return
	}
	em.mu.Lock()
	if em.closed {
		em.mu.Unlock()
		return
	}
	at := time.Now()
	ev := makeEvent(at)
	if log != nil {
		log()
	}
	handlers := em.subs[t] // 发布时刻的订阅者快照
	if seal {
		em.closed = true
	}
	if em.delivering || len(em.queue) > 0 {
		em.queue = append(em.queue, pending{topic: t, ev: ev, handlers: handlers, ctx: ctx})
		if em.delivering {
			em.mu.Unlock()
			return // 当前投递者接着投递，发布立即返回
		}
		em.delivering = true
		em.mu.Unlock()
		em.deliverBy(nil) // 先处理投递者被打断后留下的队列
		return
	}
	em.delivering = true
	em.mu.Unlock()
	em.deliverBy(func() { t.dispatch(ctx, pending{ev: ev, handlers: handlers}) })
}

func (em *Emitter) deliverBy(first func()) {
	finished := false
	defer func() {
		if !finished {
			em.finish() // panic/Goexit 兜底；正常收尾在空队列检查的同一临界区内完成
		}
	}()
	if first != nil {
		first()
	}
	for {
		em.mu.Lock()
		if len(em.queue) == 0 {
			// 在持锁时同时确认队列为空并释放 delivering：发布者不能把事件
			// 入队到“无投递者但 queue 非空”的状态里。
			em.finishLocked()
			finished = true
			em.mu.Unlock()
			return
		}
		p := em.queue[0]
		em.queue[0] = pending{}
		em.queue = em.queue[1:]
		em.mu.Unlock()
		p.topic.(dispatcher).dispatch(p.ctx, p)
	}
}

func (em *Emitter) finish() {
	em.mu.Lock()
	em.finishLocked()
	em.mu.Unlock()
}

// finishLocked releases the active-deliverer claim and wakes settle waiters.
// em.mu must be held; delivery completion uses this atomically with the empty check.
func (em *Emitter) finishLocked() {
	em.delivering = false
	if em.idle != nil {
		close(em.idle)
		em.idle = nil
	}
}

// settle 等到队列排空且没有回调在执行。AppExited 封口后调用，保证 Run 返回后无回调运行。
func (em *Emitter) settle() {
	for {
		em.mu.Lock()
		if !em.delivering {
			if len(em.queue) == 0 {
				em.mu.Unlock()
				return
			}
			em.delivering = true
			em.mu.Unlock()
			em.deliverBy(nil)
			continue
		}
		if em.idle == nil {
			em.idle = make(chan struct{})
		}
		ch := em.idle
		em.mu.Unlock()
		<-ch
	}
}

func (em *Emitter) guard(kind string, fn func()) {
	defer func() {
		if r := recover(); r != nil {
			em.out().Error("igniti: event handler panicked", "igniti.event", kind, "panic", r)
		}
	}()
	fn()
}

func (em *Emitter) out() *slog.Logger {
	if logger := em.logger.Load(); logger != nil {
		return logger
	}
	return slog.Default()
}

// —— 框架生命周期发布：Run 是唯一调用方，所有事件都传同一个 run-scoped eventCtx ——

func (em *Emitter) appRunning(ctx context.Context) {
	publish(em, em.topicAppRunning, func() { em.log(em.topicAppRunning.kind, "", nil) }, false, ctx,
		func(at time.Time) AppRunningEvent { return AppRunningEvent{Time: at} })
}

func (em *Emitter) unitStartEvent(ctx context.Context, unit string) {
	publish(em, em.unitStart, func() { em.log(em.unitStart.kind, unit, nil) }, false, ctx,
		func(at time.Time) UnitStartEvent { return UnitStartEvent{Time: at, Unit: unit} })
}

func (em *Emitter) unitExitEvent(ctx context.Context, unit string, err error) {
	publish(em, em.unitExit, func() { em.log(em.unitExit.kind, unit, err) }, false, ctx,
		func(at time.Time) UnitExitEvent { return UnitExitEvent{Time: at, Unit: unit, Err: err} })
}

func (em *Emitter) appDraining(ctx context.Context) {
	publish(em, em.topicAppDraining, func() { em.log(em.topicAppDraining.kind, "", nil) }, false, ctx,
		func(at time.Time) AppDrainingEvent { return AppDrainingEvent{Time: at} })
}

func (em *Emitter) appStopping(ctx context.Context) {
	publish(em, em.topicAppStopping, func() { em.log(em.topicAppStopping.kind, "", nil) }, false, ctx,
		func(at time.Time) AppStoppingEvent { return AppStoppingEvent{Time: at} })
}

func (em *Emitter) unitShutdown(ctx context.Context, unit string) {
	publish(em, em.topicUnitShutdown, func() { em.log(em.topicUnitShutdown.kind, unit, nil) }, false, ctx,
		func(at time.Time) UnitShutdownEvent { return UnitShutdownEvent{Time: at, Unit: unit} })
}

func (em *Emitter) unitShutdownDone(ctx context.Context, unit string, err error) {
	publish(em, em.topicShutdownDone, func() { em.log(em.topicShutdownDone.kind, unit, err) }, false, ctx,
		func(at time.Time) UnitShutdownDoneEvent {
			return UnitShutdownDoneEvent{Time: at, Unit: unit, Err: err}
		})
}

func (em *Emitter) appClosing(ctx context.Context) {
	publish(em, em.topicAppClosing, func() { em.log(em.topicAppClosing.kind, "", nil) }, false, ctx,
		func(at time.Time) AppClosingEvent { return AppClosingEvent{Time: at} })
}

func (em *Emitter) appExited(ctx context.Context, err error) {
	publish(em, em.topicAppExited, func() { em.log(em.topicAppExited.kind, "", err) }, true, ctx,
		func(at time.Time) AppExitedEvent { return AppExitedEvent{Time: at, Err: err} })
	em.settle()
}

func (em *Emitter) log(kind, unit string, err error) {
	attrs := []any{"igniti.event", kind}
	if unit != "" {
		attrs = append(attrs, "unit", unit)
	}
	if err != nil {
		attrs = append(attrs, "err", err)
		em.out().Error("igniti lifecycle", attrs...)
		return
	}
	em.out().Info("igniti lifecycle", attrs...)
}
