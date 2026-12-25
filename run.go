package ignite

import (
	"context"
	"errors"
	"fmt"
	"os/signal"
	"runtime/debug"
	"sync"
	"sync/atomic"
)

// ErrNoUnits 在 units 为空时返回（不空等）。
var ErrNoUnits = errors.New("ignite: no units")

type triggerKind int

const (
	triggerGraceful triggerKind = iota
	triggerFailed
	triggerCompleted
)

// Run 并发运行全部 units 并阻塞至关停流程结束。
//
// 触发源：OS 信号 / 调用方取消 ctx（优雅）；任一 Run 返回非 nil error 或 panic（异常）；
// 所有 Run 都返回 nil（自然完成）。
//
// 阶段：摘流 → drain 窗口 → 停止（cancelWork + 并发 Shutdown + 有界等待）→ LIFO 关资源 → 返回。
// 返回时间上界 = DrainTimeout + ShutdownTimeout + CloseTimeout，与 unit 数量无关。
//
// 外部停止只需要取消传给 Run 的 ctx；不需要任何框架专属的 Stop 方法。
func Run(ctx context.Context, units []Unit, opts ...Option) error {
	if ctx == nil {
		return errors.New("ignite: nil context")
	}
	o := newOptions(opts...)
	if len(units) == 0 {
		return ErrNoUnits
	}
	for i, u := range units {
		if u == nil {
			return fmt.Errorf("ignite: units[%d] is nil", i)
		}
	}

	// —— 外部触发源：OS 信号 + 调用方 ctx ——
	sigCtx := ctx
	if len(o.signals) > 0 {
		var stopSignals context.CancelFunc
		sigCtx, stopSignals = signal.NotifyContext(ctx, o.signals...)
		defer stopSignals()
	}

	// workCtx 携带父 ctx 的 Value，但不继承取消：取消权只在框架手里。
	// 这样 drain 窗口期间业务 ctx 仍然活着，在途请求不会被提前腰斩。
	workCtx, cancelWork := context.WithCancelCause(context.WithoutCancel(sigCtx))
	defer cancelWork(nil)

	em := newEmitter(o.eventSinks, o.logger)

	if o.health != nil {
		o.health.setRunning()
	}
	em.emit(EventAppRunning, "", nil)

	// —— 阶段 0：并发启动全部 unit ——
	type outcome struct {
		idx int
		err error
	}
	results := make(chan outcome, len(units))
	for i, u := range units {
		go func(i int, u Unit) {
			label := unitLabel(u, i)
			em.emit(EventUnitStart, label, nil)
			err := safeRun(u, workCtx, label)
			em.emit(EventUnitExit, label, err)
			results <- outcome{i, err}
		}(i, u)
	}

	// —— 等待第一个触发事件 ——
	pending := len(units)
	runErrs := make([]error, len(units))
	var (
		trigger    triggerKind
		triggerIdx = -1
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
				trigger, triggerIdx, triggerErr = triggerFailed, r.idx, r.err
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
	em.emit(EventAppDraining, "", nil)

	// —— 阶段 2：drain ——
	// 两个旋钮分开：drain 函数 = 把注销动作做完（失败只记录）；
	// DrainTimeout = 给 LB 留多久传播时间（0 = 不等待）。
	if len(o.drainFns) > 0 || o.drainTimeout > 0 {
		budget := o.drainTimeout
		if budget <= 0 {
			budget = defaultDrainBudget
		}
		drainCtx, cancelDrain := context.WithTimeout(context.WithoutCancel(sigCtx), budget)
		var wg sync.WaitGroup
		for _, fn := range o.drainFns {
			if fn == nil {
				continue
			}
			wg.Add(1)
			go func(fn func(context.Context) error) {
				defer wg.Done()
				if err := safeDrain(fn, drainCtx); err != nil {
					o.logger.Error("ignite: drain func failed", "err", err)
				}
			}(fn)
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

	em.emit(EventAppStopping, "", nil)
	cancelWork(triggerErr) // 唯一的停止信号；cause 让 unit 能读到"为什么停"

	shutdownErrs := make([]error, len(units))
	var shutdownWG sync.WaitGroup
	var shutdownRunning atomic.Int32
	for i, u := range units {
		shutdownWG.Add(1)
		shutdownRunning.Add(1)
		go func(i int, u Unit) {
			defer shutdownWG.Done()
			defer shutdownRunning.Add(-1)
			label := unitLabel(u, i)
			em.emit(EventUnitShutdown, label, nil)
			err := safeShutdown(u, stopCtx, label)
			shutdownErrs[i] = err
			em.emit(EventUnitStopped, label, err)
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
	em.emit(EventAppClosing, "", nil)
	closeCtx, cancelClose := context.WithTimeout(context.WithoutCancel(sigCtx), o.closeTimeout)
	defer cancelClose()

	var closeErrs []error
	for i := len(o.closers) - 1; i >= 0; i-- {
		c := o.closers[i]
		if c == nil {
			continue
		}
		if err := closeBounded(c, closeCtx); err != nil {
			closeErrs = append(closeErrs, fmt.Errorf("closer %d: %w", i, err))
		}
	}

	// —— 阶段 5：归一化 + 聚合 ——
	err := buildResult(trigger, triggerIdx, triggerErr, runErrs, shutdownErrs, closeErrs,
		pending, shutdownRunning.Load(), sigCtx)
	em.emit(EventAppExited, "", err)
	return err
}

func buildResult(
	trigger triggerKind,
	triggerIdx int,
	triggerErr error,
	runErrs, shutdownErrs []error,
	closeErrs []error,
	pending int,
	shutdownRunning int32,
	sigCtx context.Context,
) error {
	var errs []error

	// 异常触发错误：等待阶段 workCtx 从未被取消，所以它一定是真失败，不做归一化。
	if trigger == triggerFailed && triggerErr != nil {
		errs = append(errs, triggerErr)
	}

	for i, err := range runErrs {
		if err == nil || i == triggerIdx {
			continue
		}
		// 停止阶段框架取消了 workCtx，由此产生的 context.Canceled 视为正常退出。
		if errors.Is(err, context.Canceled) {
			continue
		}
		errs = append(errs, err)
	}

	// Shutdown 的错误一律计入：预算耗尽（DeadlineExceeded）是必须被看见的关停失败。
	for _, err := range shutdownErrs {
		if err != nil {
			errs = append(errs, err)
		}
	}

	errs = append(errs, closeErrs...)

	if pending > 0 {
		errs = append(errs, fmt.Errorf("ignite: %d unit(s) did not exit within shutdown timeout", pending))
	}
	if shutdownRunning > 0 {
		errs = append(errs, fmt.Errorf("ignite: %d unit(s) did not finish Shutdown within timeout", shutdownRunning))
	}

	// 优雅触发时，如果调用方用 WithCancelCause 给了非 context.Canceled 的原因，
	// 让它体现在返回值里（这样"主动带原因关停"能反映到退出码）。
	if trigger == triggerGraceful {
		if cause := context.Cause(sigCtx); cause != nil && !errors.Is(cause, context.Canceled) {
			errs = append(errs, cause)
		}
	}

	return errors.Join(errs...)
}

func safeRun(u Unit, ctx context.Context, label string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("unit %s panicked: %v\n%s", label, r, debug.Stack())
		}
	}()
	if e := u.Run(ctx); e != nil {
		return fmt.Errorf("unit %s: %w", label, e)
	}
	return nil
}

func safeShutdown(u Unit, ctx context.Context, label string) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("unit %s shutdown panicked: %v", label, r)
		}
	}()
	if e := u.Shutdown(ctx); e != nil {
		return fmt.Errorf("unit %s shutdown: %w", label, e)
	}
	return nil
}

func safeDrain(fn func(context.Context) error, ctx context.Context) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("drain func panicked: %v", r)
		}
	}()
	return fn(ctx)
}

// waitBounded 等 wg 或 ctx.Done()，先到先返回。返回 false 表示预算耗尽。
// 预算耗尽时被放弃的 goroutine 会继续运行到自行返回 —— 这是有界关停的代价。
func waitBounded(wg *sync.WaitGroup, ctx context.Context) bool {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-ctx.Done():
		return false
	}
}

// closeBounded 在 goroutine 里调用 Close，保证单个卡死的资源不会拖住整个关停。
func closeBounded(c Closer, ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				errCh <- fmt.Errorf("closer panicked: %v", r)
			}
		}()
		errCh <- c.Close(ctx)
	}()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		return fmt.Errorf("close did not return within budget: %w", ctx.Err())
	}
}
