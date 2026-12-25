package ignite

import (
	"fmt"
	"log/slog"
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
	// EventAppDraining 表示摘流开始：readiness 已失败，workCtx 尚未取消。
	EventAppDraining
	// EventAppStopping 表示 drain 结束，workCtx 已取消，Shutdown 开始。
	EventAppStopping
	// EventAppClosing 表示所有 unit 已停，开始 LIFO 关闭资源。
	EventAppClosing
	// EventAppExited 表示 Run 即将返回，Err 为聚合结果。
	EventAppExited
	// EventUnitStart 表示框架开始调用该 unit 的 Run。
	EventUnitStart
	// EventUnitExit 表示该 unit 的 Run 已返回（Err：nil / 失败 / panic）。
	EventUnitExit
	// EventUnitShutdown 表示框架调用该 unit 的 Shutdown。
	EventUnitShutdown
	// EventUnitStopped 表示该 unit 的 Shutdown 已返回。
	EventUnitStopped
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
	case EventUnitStopped:
		return "unit.stopped"
	default:
		return fmt.Sprintf("unknown(%d)", int(k))
	}
}

// Event 描述一个生命周期事件。
type Event struct {
	Kind EventKind
	// Unit 是 Named 包装的名字；未包装时为 "#序号"。
	Unit string
	// Err 是退出或失败原因，可能为 nil。
	Err  error
	Time time.Time
}

type emitter struct {
	sinks  []func(Event)
	logger *slog.Logger
}

func newEmitter(sinks []func(Event), logger *slog.Logger) *emitter {
	return &emitter{sinks: sinks, logger: logger}
}

func (e *emitter) emit(kind EventKind, unit string, err error) {
	ev := Event{Kind: kind, Unit: unit, Err: err, Time: time.Now()}

	// 默认免费层：结构化日志。即使不注册任何 sink 也能观测生命周期。
	e.log(ev)

	// 同步 sink：非阻塞约定，框架 recover panic，不影响关停。
	for _, sink := range e.sinks {
		if sink == nil {
			continue
		}
		e.callSink(sink, ev)
	}
}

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
