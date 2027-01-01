package start

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"runtime"
	"runtime/debug"
	"sync/atomic"
	"time"

	"github.com/deeplooplabs/orbit"
)

// Run 把登记的内容交给 orbit.Run，阻塞到它返回，然后收尾：补关内核没轮到的 closer、刷出日志。
// Run 返回后 Bootstrap 封口。
//
// 传给内核的选项由 Bootstrap 给齐：WithLogger、WithHealth、WithEmitter、WithClosers（Closer 与 Cleanup
// 登记的）、WithDrain（Drain 登记的）和 Config 里的四个预算（未设置的取内核默认值）。opts 排在它们
// 之后，可以覆盖（测试里常用 orbit.WithSignals() 关掉信号处理）。经 opts 传入的 closer 只有内核语义，
// 不参与补关与回滚。
//
// 收尾（Closer、Cleanup）按登记逆序执行，先建好的资源后关；日志刷出恒为最后一个动作。
//
// 返回值是内核结果与收尾结果的合并（errors.Join）：优雅关停且收尾无错时为 nil。
// 几条路径的行为：
//   - 有 starter 启用失败（经 Enable，New 里声明的失败不会走到这里）、而调用方没检查 Enable 的错误：
//     Run 回滚已建好的资源，返回 Enable 记下的那个错误；
//   - 一个 unit 都没登记：返回内核的 ErrNoUnits（附一句提示），收尾照常执行；
//   - Bootstrap 已被 Abort，或 Run 已经调用过：返回包裹 ErrSealed 的错误，不做任何事。
func (b *Bootstrap) Run(opts ...orbit.Option) error {
	b.mu.Lock()
	switch b.state {
	case stateFailed:
		cause := b.failed
		b.mu.Unlock()
		_ = b.Abort() // 回滚已建好的资源；收尾错误已由 Abort 记日志
		return cause
	case stateBuilding:
		b.state = stateRunning
	default:
		err := b.sealedLocked()
		b.mu.Unlock()
		return err
	}
	units := b.units
	starters := append([]string(nil), b.starters...)
	runOpts := b.runOptionsLocked(opts)
	b.mu.Unlock()

	b.logger.Info("start: assembled", "starters", starters, "units", len(units))
	runErr := orbit.Run(b.ctx, units, runOpts...)
	if errors.Is(runErr, orbit.ErrNoUnits) {
		runErr = fmt.Errorf("%w: register one with Bootstrap.Unit or a starter", runErr)
	}

	b.mu.Lock()
	b.state = stateFinished
	b.mu.Unlock()
	err := errors.Join(runErr, b.finish(nil))
	b.mu.Lock()
	b.ran = true // 之后 New 返回的 cleanup 只负责再刷一次日志
	b.mu.Unlock()
	return err
}

// Abort 回滚还没交给 Run 的 Bootstrap：逆序执行收尾表里的全部条目（Closer 与 Cleanup 登记的），
// 刷出日志，然后封口。经 Enable 启用 starter 失败后的回滚与 Wire 的 cleanup 都走这里。
//
// 返回收尾中出现的错误；Wire 的 cleanup 不返回错误，所以同样的错误也记一条 Error 日志。
// 幂等：重复调用、Run 已经开始之后的调用都是 no-op；并发调用会等第一次回滚做完才返回。
func (b *Bootstrap) Abort() error {
	b.abortOnce.Do(func() {
		b.abortErr = b.abort(func(err error) {
			b.logger.Error("start: rollback failed", "err", err)
		})
	})
	return b.abortErr
}

// abort 是回滚本身：把装配态或失败态的 Bootstrap 置为 aborted，逆序执行整张收尾表，最后刷出日志。
// report 非 nil 时用它报告收尾错误；已经不在装配态 / 失败态时什么都不做。
func (b *Bootstrap) abort(report func(error)) error {
	b.mu.Lock()
	switch b.state {
	case stateBuilding, stateFailed:
		b.state = stateAborted
	default:
		b.mu.Unlock()
		return nil
	}
	b.mu.Unlock()
	return b.finish(report)
}

// release 是 New 返回的 cleanup：没走到 Run 就回滚（即 Abort）；Run 已经返回，就把日志再刷一次，
// 让 Run 返回之后写的退出日志也落盘。
func (b *Bootstrap) release() {
	_ = b.Abort()
	b.mu.Lock()
	ran := b.ran
	b.mu.Unlock()
	if ran {
		_ = b.flush.Flush()
	}
}

// runOptionsLocked 把登记翻译成 orbit.Option（调用方持有 b.mu）。
func (b *Bootstrap) runOptionsLocked(extra []orbit.Option) []orbit.Option {
	opts := []orbit.Option{
		orbit.WithLogger(b.logger),
		orbit.WithHealth(b.health),
		orbit.WithEmitter(b.emitter),
	}
	if len(b.drains) > 0 {
		opts = append(opts, orbit.WithDrain(b.drains...))
	}
	if d := b.cfg.DrainTimeout; d > 0 {
		opts = append(opts, orbit.WithDrainTimeout(d))
	}
	if d := b.cfg.DrainFuncTimeout; d > 0 {
		opts = append(opts, orbit.WithDrainFuncTimeout(d))
	}
	if d := b.cfg.ShutdownTimeout; d > 0 {
		opts = append(opts, orbit.WithShutdownTimeout(d))
	}
	if d := b.cfg.CloseTimeout; d > 0 {
		opts = append(opts, orbit.WithCloseTimeout(d))
	}
	// 收尾表原样交给内核：内核在关资源阶段按逆序执行，登记顺序就是收尾顺序。
	if len(b.table) > 0 {
		closers := make([]orbit.Closer, 0, len(b.table))
		for _, c := range b.table {
			closers = append(closers, c)
		}
		opts = append(opts, orbit.WithClosers(closers...))
	}
	return append(opts, extra...)
}

// finish 是 Run 返回后（只差内核没轮到的条目）与 Abort 回滚（整张表）共用的收尾：
// 逆序执行表里还没执行过的条目，最后刷出日志。日志刷出恒为最后一个动作。
//
// 整张表共用一份 close_timeout 预算，与内核的关资源阶段同一套规则：每个条目在独立 goroutine 里
// 执行（panic 转成带堆栈的错误），超时记错误后继续下一个，预算耗尽后剩余条目不再执行、逐个计错误。
// 日志刷出另给一份同样的预算，不与收尾条目抢：收尾出错时写下的日志最需要落盘。
// report 非 nil 时用它报告收尾错误（Abort 没有返回值通道，交给它记日志）。
func (b *Bootstrap) finish(report func(error)) error {
	fctx, cancel := context.WithTimeout(context.WithoutCancel(b.ctx), b.closeBudget())
	defer cancel()

	var errs []error
	for i := len(b.table) - 1; i >= 0; i-- {
		c := b.table[i]
		if c.invoked.Load() {
			continue // 内核已经关过
		}
		if fctx.Err() != nil {
			errs = append(errs, fmt.Errorf("start: closer %d (%s): skipped because close budget exhausted", i, c.label()))
			continue
		}
		if err := runBounded(fctx, c.Close); err != nil {
			errs = append(errs, fmt.Errorf("start: closer %d (%s): %w", i, c.label(), err))
		}
	}
	if err := errors.Join(errs...); err != nil && report != nil {
		report(err)
	}

	flushCtx, cancelFlush := context.WithTimeout(context.WithoutCancel(b.ctx), b.closeBudget())
	defer cancelFlush()
	flushErr := runBounded(flushCtx, func(context.Context) error { return b.flush.Flush() })
	if flushErr != nil {
		errs = append(errs, fmt.Errorf("start: flush logs: %w", flushErr))
	}
	return errors.Join(errs...)
}

// closeBudget 是 Run 返回后的收尾与回滚的预算：取 close_timeout，未设置时与内核默认值一致。
func (b *Bootstrap) closeBudget() time.Duration {
	if d := b.cfg.CloseTimeout; d > 0 {
		return d
	}
	return defaultCloseTimeout
}

// runBounded 在独立 goroutine 里执行 fn，只等到 ctx 截止；fn 的 panic 转成带堆栈的错误。
func runBounded(ctx context.Context, fn func(context.Context) error) error {
	done := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				done <- fmt.Errorf("panicked: %v\n%s", r, debug.Stack())
			}
		}()
		done <- fn(ctx)
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("did not finish within budget: %w", ctx.Err())
	}
}

// trackedCloser 是收尾表里的一行，记录内核有没有调用过 Close。Run 返回后的收尾只补关内核没轮到的
// closer（orbit.Run 在启动前早退，或关资源预算耗尽被跳过），绝不重复调用。
type trackedCloser struct {
	orbit.Closer
	invoked atomic.Bool
}

func (t *trackedCloser) Close(ctx context.Context) error {
	t.invoked.Store(true)
	return t.Closer.Close(ctx)
}

// label 是报错里认得出这一行的名字。
func (t *trackedCloser) label() string { return closerLabel(t.Closer) }

// cleanupCloser 把 Cleanup 登记的函数适配成 orbit.Closer；报错时的名字是函数的限定名。
type cleanupCloser func()

func (c cleanupCloser) Close(context.Context) error {
	c()
	return nil
}

func (c cleanupCloser) String() string { return fnLabel(c) }

func closerLabel(c orbit.Closer) string {
	if s, ok := c.(fmt.Stringer); ok {
		return s.String()
	}
	if reflect.ValueOf(c).Kind() == reflect.Func {
		return fnLabel(c) // orbit.CloseFunc 适配出来的函数 closer：报函数名比报类型名有用
	}
	return fmt.Sprintf("%T", c)
}

// fnLabel 返回函数的限定名（如 main.run.func1）；拿不到时退回类型名。
func fnLabel(fn any) string {
	if fn == nil {
		return "<nil>"
	}
	rv := reflect.ValueOf(fn)
	if name := runtime.FuncForPC(rv.Pointer()).Name(); name != "" {
		return name
	}
	return rv.Type().String()
}
