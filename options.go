package igniti

import (
	"context"
	"log/slog"
	"os"
	"syscall"
	"time"
)

const (
	defaultShutdownTimeout  = 10 * time.Second
	defaultCloseTimeout     = 5 * time.Second
	defaultDrainFuncTimeout = 3 * time.Second
)

// Option 配置 Run。选项在构造期生效，彼此之间没有顺序依赖。
type Option func(*options)

type options struct {
	logger           *slog.Logger
	health           *Health
	drainFns         []func(context.Context) error
	drainTimeout     time.Duration
	drainFuncTimeout time.Duration
	shutdownTimeout  time.Duration
	closeTimeout     time.Duration
	closers          []Closer
	eventSinks       []func(Event)
	signals          []os.Signal
}

func newOptions(opts ...Option) *options {
	o := &options{
		logger:           slog.Default(),
		shutdownTimeout:  defaultShutdownTimeout,
		closeTimeout:     defaultCloseTimeout,
		drainFuncTimeout: defaultDrainFuncTimeout,
		signals:          []os.Signal{os.Interrupt, syscall.SIGTERM},
	}
	for _, fn := range opts {
		if fn != nil {
			fn(o)
		}
	}
	return o
}

// WithLogger 设置生命周期日志。默认 slog.Default()；框架从不调用 slog.SetDefault。
func WithLogger(l *slog.Logger) Option {
	return func(o *options) {
		if l != nil {
			o.logger = l
		}
	}
}

// WithHealth 把健康状态与检查注册表交给 Run：Run 开始时推进到 Running（除非已是 Draining），
// 摘流时推进到 Draining。不传则 Run 不接触任何健康状态。
func WithHealth(h *Health) Option {
	return func(o *options) { o.health = h }
}

// WithDrain 注册摘流动作（注销注册中心等），在优雅关停（信号或父 ctx 取消）与
// 全部 unit 自然完成时并发执行；异常失败（unit 失败/panic）时不执行。
// 动作失败或超预算只记录日志，不写入 Run 返回值。
func WithDrain(fns ...func(context.Context) error) Option {
	return func(o *options) { o.drainFns = append(o.drainFns, fns...) }
}

// WithDrainTimeout 设置 LB 传播等待窗口（默认 0 = 不等待窗口）。
// 窗口只在优雅关停路径生效（自然完成与异常失败不等窗口）；与 drain 函数的执行并行进行。
// d >= 0 均生效（显式 0 即不等待）；负数忽略。
func WithDrainTimeout(d time.Duration) Option {
	return func(o *options) {
		if d >= 0 {
			o.drainTimeout = d
		}
	}
}

// WithDrainFuncTimeout 设置 drain 函数（注销动作）的执行预算（默认 3s）。
// 与 WithDrainTimeout 窗口并行，不叠加：drain 阶段上界为两者的较大者。
// d >= 0 均生效（显式 0 表示不等待 drain 函数完成）；负数忽略。
func WithDrainFuncTimeout(d time.Duration) Option {
	return func(o *options) {
		if d >= 0 {
			o.drainFuncTimeout = d
		}
	}
}

// WithShutdownTimeout 设置停止阶段预算：取消 workCtx、并发 Shutdown、等待所有 Run 返回。默认 10s。
// d >= 0 均生效（显式 0 表示零等待预算）；负数忽略。
func WithShutdownTimeout(d time.Duration) Option {
	return func(o *options) {
		if d >= 0 {
			o.shutdownTimeout = d
		}
	}
}

// WithCloseTimeout 设置资源关闭阶段预算（所有 unit 停止之后，LIFO）。默认 5s。
// d >= 0 均生效（显式 0 表示零预算）；负数忽略。
func WithCloseTimeout(d time.Duration) Option {
	return func(o *options) {
		if d >= 0 {
			o.closeTimeout = d
		}
	}
}

// WithClosers 注册被动资源，在所有 unit 都停止之后按注册逆序（LIFO）关闭。
func WithClosers(cs ...Closer) Option {
	return func(o *options) { o.closers = append(o.closers, cs...) }
}

// WithEvents 注册生命周期事件 sink。
// 框架保证对 sink 串行调用（不会并发调用同一个 sink），并 recover sink 的 panic；
// sink 仍不得阻塞（否则会拖慢框架关停推进）。见 docs/DESIGN.md §13。
func WithEvents(sinks ...func(Event)) Option {
	return func(o *options) { o.eventSinks = append(o.eventSinks, sinks...) }
}

// WithSignals 设置监听的 OS 信号，默认 SIGINT / SIGTERM。
// 不传任何参数表示关闭内建信号处理（进程自己管信号时用）。
func WithSignals(sigs ...os.Signal) Option {
	return func(o *options) { o.signals = sigs }
}
