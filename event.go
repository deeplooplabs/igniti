package ignite

import (
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// EventKind 标识一个生命周期事件。
//
// 事件只陈述框架动作，不承诺任何业务语义：框架不知道 unit 是否"就绪"
// （端口在 Run 之前就 Listen 了，应用层就绪由 Health 检查表达），
// 所以这里没有 started 这样的名字。
type EventKind int

const (
	// EventAppRunning 表示 Run 已开始，unit 即将并发启动。
	EventAppRunning EventKind = iota
	// EventAppDraining 表示摘流开始：readiness 已置失败（Draining），workCtx 尚未取消。
	EventAppDraining
	// EventAppStopping 表示 drain 结束，workCtx 即将取消，随后调用各 unit 的 Shutdown。
	EventAppStopping
	// EventAppClosing 表示停止阶段已结束，开始按 LIFO 关闭资源。
	// 若此前有 unit 超时未退出，它们的迟到事件不会到达 sink。
	EventAppClosing
	// EventAppExited 表示 Run 即将返回（Err 为聚合结果）。
	// 这是 sink 能收到的最后一个事件；发出后 emitter 封口，迟到事件一律丢弃。
	EventAppExited
	// EventUnitStart 表示框架即将调用该 unit 的 Run（按 units 顺序同步发出）。
	EventUnitStart
	// EventUnitExit 表示该 unit 的 Run 已返回（Err：nil / 失败 / panic）。
	EventUnitExit
	// EventUnitShutdown 表示框架即将调用该 unit 的 Shutdown（按 units 顺序同步发出）。
	EventUnitShutdown
	// EventUnitShutdownDone 表示该 unit 的 Shutdown 已返回（Err 为 Shutdown 结果）。
	EventUnitShutdownDone
)

func (k EventKind) String() string {
	switch k {
	case EventAppRunning:
		return "app.running"
	case EventAppDraining:
		return "app.draining"
	case EventAppStopping:
		return "app.stopping"
	case EventAppClosing:
		return "app.closing"
	case EventAppExited:
		return "app.exited"
	case EventUnitStart:
		return "unit.start"
	case EventUnitExit:
		return "unit.exit"
	case EventUnitShutdown:
		return "unit.shutdown"
	case EventUnitShutdownDone:
		return "unit.shutdown_done"
	default:
		return fmt.Sprintf("unknown(%d)", int(k))
	}
}

// Event 描述一个生命周期事件。
//
// 停止阶段有两条并行推进的轨道，不承诺彼此的完成先后：
//   - 运行轨道：UnitStart →（Run 执行中）→ UnitExit
//   - 关停轨道：UnitShutdown →（Shutdown 执行中）→ UnitShutdownDone
//
// 例如 HTTP 服务的 Serve（Run）通常在 Shutdown 关闭监听后先退出，而 Shutdown 还在等在途请求。
type Event struct {
	Kind EventKind
	// Unit 是 Named 包装的名字；未包装时为 "#序号"（如 "#0"）；应用级事件为空。
	Unit string
	// Err 是退出或失败原因，可能为 nil。
	Err error
	// Time 是事件进入 emitter 时的时间（因 sink 串行执行，发出顺序单调）。
	Time time.Time
}

type emitter struct {
	sinks  []func(Event)
	logger *slog.Logger

	mu     sync.Mutex
	closed bool
}

func newEmitter(sinks []func(Event), logger *slog.Logger) *emitter {
	return &emitter{sinks: sinks, logger: logger}
}

// emit 串行执行：同一进程内不会并发调用用户 sink；EventAppExited 发出后封口。
func (e *emitter) emit(kind EventKind, unit string, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return
	}

	ev := Event{Kind: kind, Unit: unit, Err: err, Time: time.Now()}

	// 默认免费层：结构化日志。即使不注册任何 sink 也能观测生命周期。
	e.log(ev)

	// 同步、串行 sink：recover panic，不影响关停，也不把锁重入进去。
	for _, sink := range e.sinks {
		if sink == nil {
			continue
		}
		e.callSink(sink, ev)
	}

	if kind == EventAppExited {
		e.closed = true
	}
}

// callSink 的调用方必须已持有 e.mu；panic 日志直接写 logger，不可再调 emit（避免重入死锁）。
func (e *emitter) callSink(sink func(Event), ev Event) {
	defer func() {
		if r := recover(); r != nil && e.logger != nil {
			e.logger.Error("ignite: event sink panicked", "ignite.event", ev.Kind.String(), "panic", r)
		}
	}()
	sink(ev)
}

func (e *emitter) log(ev Event) {
	if e.logger == nil {
		return
	}
	attrs := []any{"ignite.event", ev.Kind.String()}
	if ev.Unit != "" {
		attrs = append(attrs, "unit", ev.Unit)
	}
	if ev.Err != nil {
		attrs = append(attrs, "err", ev.Err)
		e.logger.Error("ignite lifecycle", attrs...)
		return
	}
	e.logger.Info("ignite lifecycle", attrs...)
}
