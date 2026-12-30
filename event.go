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

// AppStartingEvent 表示 Run 已进入生命周期运行轨道：Health 已置 Running，
// 即将按 units 顺序发出 unit.up_invoking 并并发调用各 unit 的 Up。
// Time 是事件进入 Emitter 的时间，与事件投递顺序一致。
type AppStartingEvent struct{ Time time.Time }

// AppDrainingEvent 表示摘流开始：readiness 已置失败（Draining），workCtx 尚未取消。
type AppDrainingEvent struct{ Time time.Time }

// AppStoppingEvent 表示 drain 结束，workCtx 即将取消，随后调用各 unit 的 Down。
type AppStoppingEvent struct{ Time time.Time }

// AppClosingEvent 表示停止阶段已结束，开始按 LIFO 关闭资源。
type AppClosingEvent struct{ Time time.Time }

// AppStoppedEvent 表示应用收尾全部完成、Run 即将返回：所有 unit 的 Down 已结束等待
// （返回或预算到期被放弃），Closer 已按 LIFO 处理完，Err 是聚合结果，与 Run 的返回值相同。
// 它只表示框架已到达终态，不承诺正常退出（启动失败等异常路径同样会走到这里）。
// 这是能收到的最后一个事件；它入队后 Emitter 封口，之后的发布一律丢弃。
type AppStoppedEvent struct {
	Time time.Time
	Err  error
}

// UnitUpInvokingEvent 表示框架即将调用该 unit 的 Up（按 units 顺序同步发出，Up 尚未执行）。
type UnitUpInvokingEvent struct {
	Time time.Time
	// Unit 是 Named 包装的名字；未包装时为 "#序号"（如 "#0"）。
	Unit string
}

// UnitUpInvokedEvent 表示该 unit 的 Up 调用已返回（`-invoked` 在调用返回后发出，而非调用发起时）。
// 它只陈述调用已结束，不代表就绪或成功；成功与否看 Err。
type UnitUpInvokedEvent struct {
	Time time.Time
	// Unit 是 Named 包装的名字；未包装时为 "#序号"（如 "#0"）。
	Unit string
	// Err 为 Up 的返回值（带 `unit <label>: ` 包装）；非 nil 会计入 Run 的返回值，nil 表示正常退出。
	Err error
}

// UnitDownInvokingEvent 表示框架即将调用该 unit 的 Down（按 units 顺序同步发出，Down 尚未执行）。
type UnitDownInvokingEvent struct {
	Time time.Time
	// Unit 是 Named 包装的名字；未包装时为 "#序号"（如 "#0"）。
	Unit string
}

// UnitDownInvokedEvent 表示该 unit 的 Down 调用已返回；Err 为其返回值。
type UnitDownInvokedEvent struct {
	Time time.Time
	// Unit 是 Named 包装的名字；未包装时为 "#序号"（如 "#0"）。
	Unit string
	// Err 是 Down 的结果；非 nil 即会计入 Run 的返回值。
	Err error
}

// Topic 是绑定到一个 Emitter 的强类型事件通道。
// Topic 的身份由指针决定；两个同名 Topic 仍然是两条独立通道。
type Topic[T any] struct {
	kind           string
	em             *Emitter
	lifecycleTopic bool // 生命周期通道仅允许框架发布；外部仍可订阅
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
	if t.lifecycleTopic {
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
	topicAppStarting      *Topic[AppStartingEvent]
	topicUnitUpInvoking   *Topic[UnitUpInvokingEvent]
	topicUnitUpInvoked    *Topic[UnitUpInvokedEvent]
	topicAppDraining      *Topic[AppDrainingEvent]
	topicAppStopping      *Topic[AppStoppingEvent]
	topicUnitDownInvoking *Topic[UnitDownInvokingEvent]
	topicUnitDownInvoked  *Topic[UnitDownInvokedEvent]
	topicAppClosing       *Topic[AppClosingEvent]
	topicAppStopped       *Topic[AppStoppedEvent]

	mu         sync.Mutex // 只保护下面的状态；执行回调时不持有
	subs       map[any][]any
	queue      []pending     // 已发布、尚未投递的事件（FIFO）
	delivering bool          // 此刻有 goroutine 正在执行回调
	closed     bool          // AppStopped 入队后封口
	idle       chan struct{} // 有等待者时才创建；投递停止时关闭
	used       bool          // 已被某次 Run 接手
}

// NewEmitter 创建一个事件作用域和它自己的 9 条生命周期通道。
// 不交给 Run 也可用于单独的自定义事件；默认 logger 为 slog.Default()。
func NewEmitter() *Emitter {
	em := &Emitter{}
	em.logger.Store(slog.Default())
	em.topicAppStarting = newLifecycleTopic[AppStartingEvent](em, "app.starting")
	em.topicUnitUpInvoking = newLifecycleTopic[UnitUpInvokingEvent](em, "unit.up_invoking")
	em.topicUnitUpInvoked = newLifecycleTopic[UnitUpInvokedEvent](em, "unit.up_invoked")
	em.topicAppDraining = newLifecycleTopic[AppDrainingEvent](em, "app.draining")
	em.topicAppStopping = newLifecycleTopic[AppStoppingEvent](em, "app.stopping")
	em.topicUnitDownInvoking = newLifecycleTopic[UnitDownInvokingEvent](em, "unit.down_invoking")
	em.topicUnitDownInvoked = newLifecycleTopic[UnitDownInvokedEvent](em, "unit.down_invoked")
	em.topicAppClosing = newLifecycleTopic[AppClosingEvent](em, "app.closing")
	em.topicAppStopped = newLifecycleTopic[AppStoppedEvent](em, "app.stopped")
	return em
}

func newLifecycleTopic[T any](em *Emitter, kind string) *Topic[T] {
	return &Topic[T]{kind: kind, em: em, lifecycleTopic: true}
}

// AppStarting 返回此 Emitter 的 app.starting 通道。
func (em *Emitter) AppStarting() *Topic[AppStartingEvent] { return em.topicAppStarting }

// UnitUpInvoking 返回此 Emitter 的 unit.up_invoking 通道。
func (em *Emitter) UnitUpInvoking() *Topic[UnitUpInvokingEvent] { return em.topicUnitUpInvoking }

// UnitUpInvoked 返回此 Emitter 的 unit.up_invoked 通道。
func (em *Emitter) UnitUpInvoked() *Topic[UnitUpInvokedEvent] { return em.topicUnitUpInvoked }

// AppDraining 返回此 Emitter 的 app.draining 通道。
func (em *Emitter) AppDraining() *Topic[AppDrainingEvent] { return em.topicAppDraining }

// AppStopping 返回此 Emitter 的 app.stopping 通道。
func (em *Emitter) AppStopping() *Topic[AppStoppingEvent] { return em.topicAppStopping }

// UnitDownInvoking 返回此 Emitter 的 unit.down_invoking 通道。
func (em *Emitter) UnitDownInvoking() *Topic[UnitDownInvokingEvent] { return em.topicUnitDownInvoking }

// UnitDownInvoked 返回此 Emitter 的 unit.down_invoked 通道。
func (em *Emitter) UnitDownInvoked() *Topic[UnitDownInvokedEvent] { return em.topicUnitDownInvoked }

// AppClosing 返回此 Emitter 的 app.closing 通道。
func (em *Emitter) AppClosing() *Topic[AppClosingEvent] { return em.topicAppClosing }

// AppStopped 返回此 Emitter 的 app.stopped 通道。
func (em *Emitter) AppStopped() *Topic[AppStoppedEvent] { return em.topicAppStopped }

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

// settle 等到队列排空且没有回调在执行。AppStopped 封口后调用，保证 Run 返回后无回调运行。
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

func (em *Emitter) appStarting(ctx context.Context) {
	publish(em, em.topicAppStarting, func() { em.log(em.topicAppStarting.kind, "", nil) }, false, ctx,
		func(at time.Time) AppStartingEvent { return AppStartingEvent{Time: at} })
}

func (em *Emitter) unitUpInvoking(ctx context.Context, unit string) {
	publish(em, em.topicUnitUpInvoking, func() { em.log(em.topicUnitUpInvoking.kind, unit, nil) }, false, ctx,
		func(at time.Time) UnitUpInvokingEvent { return UnitUpInvokingEvent{Time: at, Unit: unit} })
}

func (em *Emitter) unitUpInvoked(ctx context.Context, unit string, err error) {
	publish(em, em.topicUnitUpInvoked, func() { em.log(em.topicUnitUpInvoked.kind, unit, err) }, false, ctx,
		func(at time.Time) UnitUpInvokedEvent { return UnitUpInvokedEvent{Time: at, Unit: unit, Err: err} })
}

func (em *Emitter) appDraining(ctx context.Context) {
	publish(em, em.topicAppDraining, func() { em.log(em.topicAppDraining.kind, "", nil) }, false, ctx,
		func(at time.Time) AppDrainingEvent { return AppDrainingEvent{Time: at} })
}

func (em *Emitter) appStopping(ctx context.Context) {
	publish(em, em.topicAppStopping, func() { em.log(em.topicAppStopping.kind, "", nil) }, false, ctx,
		func(at time.Time) AppStoppingEvent { return AppStoppingEvent{Time: at} })
}

func (em *Emitter) unitDownInvoking(ctx context.Context, unit string) {
	publish(em, em.topicUnitDownInvoking, func() { em.log(em.topicUnitDownInvoking.kind, unit, nil) }, false, ctx,
		func(at time.Time) UnitDownInvokingEvent { return UnitDownInvokingEvent{Time: at, Unit: unit} })
}

func (em *Emitter) unitDownInvoked(ctx context.Context, unit string, err error) {
	publish(em, em.topicUnitDownInvoked, func() { em.log(em.topicUnitDownInvoked.kind, unit, err) }, false, ctx,
		func(at time.Time) UnitDownInvokedEvent {
			return UnitDownInvokedEvent{Time: at, Unit: unit, Err: err}
		})
}

func (em *Emitter) appClosing(ctx context.Context) {
	publish(em, em.topicAppClosing, func() { em.log(em.topicAppClosing.kind, "", nil) }, false, ctx,
		func(at time.Time) AppClosingEvent { return AppClosingEvent{Time: at} })
}

func (em *Emitter) appStopped(ctx context.Context, err error) {
	publish(em, em.topicAppStopped, func() { em.log(em.topicAppStopped.kind, "", err) }, true, ctx,
		func(at time.Time) AppStoppedEvent { return AppStoppedEvent{Time: at, Err: err} })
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
