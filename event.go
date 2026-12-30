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

// TopicOption configures a custom Topic at construction time.
type TopicOption func(*topicOptions)

type topicOptions struct {
	async bool
}

// WithAsyncDelivery makes Publish enqueue the event to a Topic-owned worker and return
// without waiting for its handlers. Events on that Topic are still processed in FIFO order.
func WithAsyncDelivery() TopicOption {
	return func(o *topicOptions) { o.async = true }
}

// Topic 是绑定到一个 Emitter 的强类型事件通道。
// Topic 的身份由指针决定；两个同名 Topic 仍然是两条独立通道。
type Topic[T any] struct {
	kind           string
	em             *Emitter
	lifecycleTopic bool // 生命周期通道仅允许框架发布；外部仍可订阅
	async          bool

	mu         sync.Mutex
	subs       []func(context.Context, T)
	queue      []pending[T]
	delivering bool
	idle       chan struct{}
}

type pending[T any] struct {
	ev       T
	handlers []func(context.Context, T)
	ctx      context.Context
}

type topicSettler interface {
	settle()
}

// NewTopic 在 em 上创建一条自定义事件通道。kind 是通道名，并作为日志属性 igniti.event；
// 约定使用 "<包名>.<事件>"（如 "schedule.task.executed"）。同一模块实例应创建一次并复用。
// Go 不支持带类型参数的方法，因此构造函数是包级函数，而不是 em.NewTopic[T](kind)。
func NewTopic[T any](em *Emitter, kind string, opts ...TopicOption) (*Topic[T], error) {
	if em == nil {
		return nil, errors.New("igniti: NewTopic requires a non-nil Emitter")
	}
	o := &topicOptions{}
	for _, opt := range opts {
		if opt != nil {
			opt(o)
		}
	}
	t := &Topic[T]{kind: kind, em: em, async: o.async}
	em.mu.Lock()
	em.topics = append(em.topics, t)
	em.mu.Unlock()
	return t, nil
}

// Kind 返回通道名。nil Topic 返回空串。
func (t *Topic[T]) Kind() string {
	if t == nil {
		return ""
	}
	return t.kind
}

// Subscribe 在 Topic 上登记 h。可重复订阅；同一事件的 handlers 并行执行。
// 回调拿到发布该事件时传入的 ctx；t 或 h 为 nil 时忽略。
// 发布时会取得订阅者快照，因此在回调内新增的订阅只接收后续发布。
func (t *Topic[T]) Subscribe(h func(context.Context, T)) {
	if t == nil || t.em == nil || h == nil {
		return
	}
	em := t.em
	em.mu.Lock()
	closed := em.closed
	em.mu.Unlock()
	if closed {
		return
	}
	t.mu.Lock()
	t.subs = append(t.subs, h)
	t.mu.Unlock()
}

// Publish 向 Topic 绑定的 Emitter 发布 ev，ctx 原样交给本次事件的全部回调。
// ctx 只用于回调，不控制是否投递；即使 ctx 已取消，事件仍会投递，回调自行检查 ctx。
// ctx 不得为 nil；nil 时 panic。t 为 nil 或 Emitter 已封口时不投递。
//
// 默认同步投递：Topic 空闲时等本事件的所有 handler 完成后返回；若该 Topic 正在投递，
// 则只入队并立即返回，由该 Topic 的投递者按 FIFO 继续处理。WithAsyncDelivery 下始终入队到
// Topic 自己的 worker 并立即返回。不同 Topic 的队列与投递互不阻塞。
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

// Emitter 是一个 Run 的事件作用域：生命周期 Topic 和自定义 Topic 各自拥有独立队列与投递状态。
// Emitter 只协调 Topic 注册、全局封口和 Run 返回前的排空，不串行化不同 Topic 的回调。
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

	mu               sync.Mutex // 只保护 Emitter 级状态；不持锁执行日志或回调
	topics           []topicSettler
	activePublishers int
	publishersIdle   chan struct{}
	closed           bool // AppStopped 入队后封口
	used             bool // 已被某次 Run 接手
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
	t := &Topic[T]{kind: kind, em: em, lifecycleTopic: true}
	em.topics = append(em.topics, t) // NewEmitter 尚未对外暴露，无需加锁
	return t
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

func (t *Topic[T]) dispatch(p pending[T]) {
	var wg sync.WaitGroup
	for _, handler := range p.handlers {
		h := handler
		wg.Add(1)
		go func() {
			defer wg.Done()
			t.em.guard(t.kind, func() { h(p.ctx, p.ev) })
		}()
	}
	wg.Wait()
}

// beginPublish admits an event. AppStopped seals new publications, then waits for admitted events
// to finish before its own event is enqueued, preserving its terminal ordering across Topics.
func (em *Emitter) beginPublish(seal bool) bool {
	em.mu.Lock()
	if em.closed {
		em.mu.Unlock()
		return false
	}
	if seal {
		em.closed = true
		em.mu.Unlock()
		em.settle()
		em.mu.Lock()
	}
	if em.activePublishers == 0 {
		em.publishersIdle = make(chan struct{})
	}
	em.activePublishers++
	em.mu.Unlock()
	return true
}

func (em *Emitter) endPublish() {
	em.mu.Lock()
	em.activePublishers--
	if em.activePublishers == 0 {
		close(em.publishersIdle)
		em.publishersIdle = nil
	}
	em.mu.Unlock()
}

// publish admission/封口由 Emitter 协调；队列、日志顺序和投递状态归对应 Topic 所有。
func publish[T any](em *Emitter, t *Topic[T], log func(), seal bool, ctx context.Context, makeEvent func(time.Time) T) {
	if em == nil || t == nil || !em.beginPublish(seal) {
		return
	}
	defer em.endPublish()
	if !t.enqueue(log, ctx, makeEvent) {
		return
	}
	if t.async {
		go t.deliverBy()
		return
	}
	t.deliverBy()
}

func (t *Topic[T]) enqueue(log func(), ctx context.Context, makeEvent func(time.Time) T) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	at := time.Now()
	ev := makeEvent(at)
	if log != nil {
		log()
	}
	handlers := append([]func(context.Context, T){}, t.subs...)
	t.queue = append(t.queue, pending[T]{ev: ev, handlers: handlers, ctx: ctx})
	if t.delivering {
		return false
	}
	t.delivering = true
	return true
}

func (t *Topic[T]) deliverBy() {
	finished := false
	defer func() {
		if !finished {
			t.finish() // panic/Goexit 兜底；正常收尾与空队列检查在同一临界区完成
		}
	}()
	for {
		t.mu.Lock()
		if len(t.queue) == 0 {
			t.finishLocked()
			finished = true
			t.mu.Unlock()
			return
		}
		p := t.queue[0]
		t.queue[0] = pending[T]{}
		t.queue = t.queue[1:]
		t.mu.Unlock()
		t.dispatch(p)
	}
}

func (t *Topic[T]) finish() {
	t.mu.Lock()
	t.finishLocked()
	t.mu.Unlock()
}

// finishLocked releases the Topic's active-deliverer claim and wakes settle waiters.
// t.mu must be held; delivery completion uses this atomically with the empty check.
func (t *Topic[T]) finishLocked() {
	t.delivering = false
	if t.idle != nil {
		close(t.idle)
		t.idle = nil
	}
}

// settle 等到该 Topic 的队列排空且没有 handler 在执行。
func (t *Topic[T]) settle() {
	for {
		t.mu.Lock()
		if !t.delivering {
			if len(t.queue) == 0 {
				t.mu.Unlock()
				return
			}
			t.delivering = true
			t.mu.Unlock()
			t.deliverBy()
			continue
		}
		if t.idle == nil {
			t.idle = make(chan struct{})
		}
		ch := t.idle
		t.mu.Unlock()
		<-ch
	}
}

// settle waits for admitted publications and all Topic deliveries after AppStopped seals the Emitter.
func (em *Emitter) settle() {
	for {
		em.mu.Lock()
		if em.activePublishers == 0 {
			topics := append([]topicSettler(nil), em.topics...)
			em.mu.Unlock()
			for _, topic := range topics {
				topic.settle()
			}
			return
		}
		ch := em.publishersIdle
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
