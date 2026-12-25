package ignite

import (
	"context"
	"log/slog"
	"os"
	"syscall"
	"time"
)

const (
	defaultShutdownTimeout = 10 * time.Second
	defaultCloseTimeout    = 5 * time.Second
	// defaultDrainBudget 是未设置 DrainTimeout 时给 drain 函数的预算。
	// 它只约束 drain 函数本身，不产生等待窗口。
	defaultDrainBudget = 5 * time.Second
)

// Option 配置 Run。选项在构造期生效，彼此之间没有顺序依赖。
type Option func(*options)

type options struct {
	logger          *slog.Logger
	health          *Health
	drainFns        []func(context.Context) error
	drainTimeout    time.Duration
	shutdownTimeout time.Duration
	closeTimeout    time.Duration
	closers         []Closer
	eventSinks      []func(Event)
	signals         []os.Signal
}

func newOptions(opts ...Option) *options {
	o := &options{
		logger:          slog.Default(),
		shutdownTimeout: defaultShutdownTimeout,
		closeTimeout:    defaultCloseTimeout,
		signals:         []os.Signal{os.Interrupt, syscall.SIGTERM},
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

// WithHealth 把健康注册表交给 Run：Run 开始时置 Running，摘流时置 Draining。
// 不传则 Run 不接触任何健康状态。
func WithHealth(h *Health) Option {
	return func(o *options) { o.health = h }
}

// WithDrain 注册摘流动作（注销注册中心等），在 drain 阶段并发执行。
// 失败或超时只记录日志，绝不阻塞关停。
func WithDrain(fns ...func(context.Context) error) Option {
	return func(o *options) { o.drainFns = append(o.drainFns, fns...) }
}

// WithDrainTimeout 设置摘流窗口：给外部 LB 的健康检查传播时间。
// 0（默认）表示不等待；注册了 drain 函数但窗口为 0 时，函数仍有 5s 预算。
func WithDrainTimeout(d time.Duration) Option {
	return func(o *options) { o.drainTimeout = d }
}

// WithShutdownTimeout 设置停止阶段预算：取消 workCtx、并发 Shutdown、等待所有 Run 返回。
// 默认 10s。
func WithShutdownTimeout(d time.Duration) Option {
	return func(o *options) {
		if d > 0 {
			o.shutdownTimeout = d
		}
	}
}

// WithCloseTimeout 设置资源关闭阶段预算（所有 unit 停止之后，LIFO）。默认 5s。
func WithCloseTimeout(d time.Duration) Option {
	return func(o *options) {
		if d > 0 {
			o.closeTimeout = d
		}
	}
}

// WithClosers 注册被动资源，在所有 unit 都停止之后按注册逆序关闭。
func WithClosers(cs ...Closer) Option {
	return func(o *options) { o.closers = append(o.closers, cs...) }
}

// WithEvents 注册生命周期事件 sink。同步调用、非阻塞约定，见 docs/DESIGN.md §13。
func WithEvents(sinks ...func(Event)) Option {
	return func(o *options) { o.eventSinks = append(o.eventSinks, sinks...) }
}

// WithSignals 设置监听的 OS 信号，默认 SIGINT / SIGTERM。
// 不传任何参数表示关闭内建信号处理（进程自己管信号时用）。
func WithSignals(sigs ...os.Signal) Option {
	return func(o *options) { o.signals = sigs }
}
