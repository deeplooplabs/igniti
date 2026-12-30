package igniti

import (
	"context"
	"errors"
	"fmt"
	"os/signal"
	"runtime/debug"
	"sync"
	"time"
)

// ErrNoUnits 在 units 为空时返回（不空等）。
var ErrNoUnits = errors.New("igniti: no units")

type triggerKind int

const (
	triggerGraceful triggerKind = iota
	triggerFailed
	triggerCompleted
)

type outcome struct {
	idx         int
	err         error
	ctxCanceled bool // u.Run 返回时 workCtx 是否已被框架取消
}

// Run 并发运行全部 units 并阻塞至关停流程结束。
//
// 触发源：OS 信号 / 调用方取消 ctx（优雅）；任一 Run 返回非 nil error 或 panic（异常）；
// 所有 Run 都返回 nil（自然完成）。
//
// 阶段：摘流 → drain → 停止（cancelWork + 并发 Shutdown + 有界等待，预算 ShutdownTimeout）
// → LIFO 关资源（预算 CloseTimeout）→ 返回。
// drain 阶段规则：drain 函数在优雅退出与自然完成时并发执行（预算 DrainFuncTimeout），异常失败跳过；
// LB 传播窗口 DrainTimeout 只在优雅退出时等待（与自然完成的 drain 函数不同，窗口是为在线服务摘流预留的）。
// 若 ctx 在 Run 开始前已取消，直接返回 ctx.Err()，不启动任何 unit。
// 返回时间上界（自摘流起算，设 W=DrainTimeout，F=有 drain 函数时的 DrainFuncTimeout 否则 0）：
//   - 优雅路径：max(W, F) + ShutdownTimeout + CloseTimeout
//   - 自然完成路径：F + ShutdownTimeout + CloseTimeout
//   - 异常失败路径：ShutdownTimeout + CloseTimeout
//
// 上界与 unit 数量无关（各 unit 并发处理；Closer 之间串行但共享同一个 CloseTimeout）。
// 外部停止只需要取消传给 Run 的 ctx；不需要任何框架专属的 Stop 方法。
func Run(ctx context.Context, units []Unit, opts ...Option) error {
	if ctx == nil {
		return errors.New("igniti: nil context")
	}
	if len(units) == 0 {
		return ErrNoUnits
	}
	for i, u := range units {
		if u == nil {
			return fmt.Errorf("igniti: units[%d] is nil", i)
		}
	}
	// 启动前已取消：按 Go 惯例快速失败，不把服务拉起来再立刻杀掉。
	if err := ctx.Err(); err != nil {
		return err
	}

	o := newOptions(opts...)

	// —— 事件作用域：外部传入或新建，Run 只接手一次 ——
	em := o.emitter
	if em == nil {
		em = NewEmitter()
	}
	if err := em.adopt(o.logger); err != nil {
		return err
	}
	// 所有框架事件使用一个独立的 run-scoped ctx：继承调用方的值，不继承取消与 deadline。
	// caller cancel 只是关停触发器；摘流和收尾回调仍需要活 ctx。Run 返回时取消派生 goroutine。
	eventCtx, cancelEvents := context.WithCancel(context.WithoutCancel(ctx))
	defer cancelEvents()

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

	labels := make([]string, len(units))
	for i, u := range units {
		labels[i] = unitLabel(u, i)
	}

	if o.health != nil {
		o.health.setRunning()
	}
	em.appRunning(eventCtx)

	// —— 阶段 0：并发启动全部 unit（UnitStart 在主 goroutine 按序同步发出）——
	results := make(chan outcome, len(units))
	for i := range units {
		em.unitStartEvent(eventCtx, labels[i])
	}
	for i, u := range units {
		go func(i int, u Unit) {
			err := safeRun(u, workCtx, labels[i])
			// 在 Run 刚返回时采样 workCtx 是否已被框架取消，用于后续精确归一化。
			canceled := workCtx.Err() != nil
			em.unitExitEvent(eventCtx, labels[i], err)
			results <- outcome{idx: i, err: err, ctxCanceled: canceled}
		}(i, u)
	}

	// —— 等待第一个触发事件 ——
	pending := len(units)
	runErrs := make([]error, len(units))
	runCanceled := make([]bool, len(units))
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
			runCanceled[r.idx] = r.ctxCanceled
			if r.err != nil { // 等待阶段 workCtx 从未被框架取消，任何非 nil 都是真失败
				trigger, triggerIdx, triggerErr = triggerFailed, r.idx, r.err
				break wait
			}
			if pending == 0 {
				trigger = triggerCompleted
				break wait
			}
		}
	}

	// —— 阶段 1：摘流（readiness 置失败；workCtx 不动，在途请求照常处理）——
	if o.health != nil {
		o.health.setDraining()
	}
	em.appDraining(eventCtx)

	// —— 阶段 2：drain（drain 函数在优雅/自然完成时跑；传播窗口只在优雅路径等）——
	runDrain(o, sigCtx, trigger)

	// —— 阶段 3：停止（一个预算，三件事）——
	stopCtx, cancelStop := context.WithTimeout(context.WithoutCancel(sigCtx), o.shutdownTimeout)
	defer cancelStop()

	em.appStopping(eventCtx)

	// 停止原因经 context.Cause(workCtx) 传给 unit：失败传触发错误，优雅传调用方取消原因。
	var cause error
	switch trigger {
	case triggerFailed:
		cause = triggerErr
	case triggerGraceful:
		cause = context.Cause(sigCtx)
		if cause == nil {
			cause = context.Canceled
		}
	default: // triggerCompleted：所有 unit 已自然完成，此时 cancelWork 只为兜底清理
		cause = context.Canceled
	}
	cancelWork(cause)

	// UnitShutdown 在主 goroutine 按序同步发出，保证先于任何实际 Shutdown 调用。
	for i := range units {
		em.unitShutdown(eventCtx, labels[i])
	}
	// Shutdown 结果统一经带缓冲 channel 交主 goroutine 写 shutdownErrs（与 runErrs 机制一致）：
	// 预算到期被放弃等待的迟到 Shutdown goroutine 只向有缓冲 channel 发送（容量 len(units) 保证绝不阻塞），
	// 绝不直接写共享切片 shutdownErrs —— 否则它会与主 goroutine 在 buildResult 中的读取形成数据竞争。
	type shutdownOutcome struct {
		idx int
		err error
	}
	shutdownErrs := make([]error, len(units))
	shutdownDone := make(chan shutdownOutcome, len(units))
	for i, u := range units {
		go func(i int, u Unit) {
			err := safeShutdown(u, stopCtx, labels[i])
			em.unitShutdownDone(eventCtx, labels[i], err)
			shutdownDone <- shutdownOutcome{idx: i, err: err}
		}(i, u)
	}

	shutdownFinished := 0
collect:
	for pending > 0 || shutdownFinished < len(units) {
		select {
		case r := <-results:
			pending--
			runErrs[r.idx] = r.err
			runCanceled[r.idx] = r.ctxCanceled
		case r := <-shutdownDone:
			shutdownFinished++
			shutdownErrs[r.idx] = r.err
		case <-stopCtx.Done():
			// 预算到期：先把已到达的结果非阻塞排空，避免 select 随机性把期限内已退出的 unit 误报为超时。
			for {
				select {
				case r := <-results:
					pending--
					runErrs[r.idx] = r.err
					runCanceled[r.idx] = r.ctxCanceled
				case r := <-shutdownDone:
					shutdownFinished++
					shutdownErrs[r.idx] = r.err
				default:
					break collect
				}
			}
		}
	}

	// —— 阶段 4：关资源（LIFO，独立预算）——
	em.appClosing(eventCtx)
	closeCtx, cancelClose := context.WithTimeout(context.WithoutCancel(sigCtx), o.closeTimeout)
	defer cancelClose()

	var closeErrs []error
	for i := len(o.closers) - 1; i >= 0; i-- {
		c := o.closers[i]
		if c == nil {
			continue
		}
		if err := closeCtx.Err(); err != nil {
			// 剩余预算已耗尽：不再向已过期的 ctx 塞任务，直接显式记录跳过原因。
			closeErrs = append(closeErrs, fmt.Errorf("closer %d: skipped because close budget exhausted: %w", i, err))
			continue
		}
		if err := closeBounded(c, fmt.Sprintf("closer %d", i), closeCtx); err != nil {
			closeErrs = append(closeErrs, err)
		}
	}

	// —— 阶段 5：归一化 + 聚合 ——
	err := buildResult(trigger, triggerIdx, triggerErr, runErrs, runCanceled, shutdownErrs, closeErrs,
		pending, len(units)-shutdownFinished, sigCtx)
	em.appExited(eventCtx, err)
	return err
}

// runDrain 执行 drain 阶段。异常失败路径直接跳过（不执行 drain 函数、不睡窗口）。
func runDrain(o *options, parent context.Context, trigger triggerKind) {
	if trigger == triggerFailed {
		return
	}
	fns := make([]func(context.Context) error, 0, len(o.drainFns))
	for _, fn := range o.drainFns {
		if fn != nil {
			fns = append(fns, fn)
		}
	}
	hasFns := len(fns) > 0
	waitWindow := trigger == triggerGraceful && o.drainTimeout > 0
	if !waitWindow && !hasFns {
		return
	}

	base := context.WithoutCancel(parent)

	// drain 函数并发执行，预算独立于传播窗口；失败或超预算只记日志，不影响关停与返回值。
	var fnsDoneC <-chan struct{}
	if hasFns {
		fnCtx, cancelFns := context.WithTimeout(base, o.drainFuncTimeout)
		defer cancelFns()

		var wg sync.WaitGroup
		for _, fn := range fns {
			wg.Add(1)
			go func(fn func(context.Context) error) {
				defer wg.Done()
				if err := safeDrain(fn, fnCtx); err != nil {
					o.logger.Error("igniti: drain func failed", "err", err)
				}
			}(fn)
		}
		done := make(chan struct{})
		go func() {
			wg.Wait()
			close(done)
		}()
		fnsDoneC = done
	}

	// 窗口等待与 drain 函数等待并行（不是串行相加）。自然完成路径不睡窗口。
	var winC <-chan time.Time
	if waitWindow {
		winTimer := time.NewTimer(o.drainTimeout)
		defer winTimer.Stop()
		winC = winTimer.C
	}

	stageBudget := o.drainTimeout
	if hasFns && o.drainFuncTimeout > stageBudget {
		stageBudget = o.drainFuncTimeout
	}
	stageTimer := time.NewTimer(stageBudget)
	defer stageTimer.Stop()

	winPending := winC != nil
	fnsPending := fnsDoneC != nil
	timedOut := false

	for winPending || fnsPending {
		select {
		case <-winC:
			winPending = false
			winC = nil
		case <-fnsDoneC:
			fnsPending = false
			fnsDoneC = nil
		case <-stageTimer.C:
			winPending = false
			fnsPending = false
			timedOut = true
		}
	}
	if timedOut && fnsDoneC != nil {
		o.logger.Warn("igniti: drain funcs did not finish within drain budget; proceeding to shutdown",
			"drain_func_timeout", o.drainFuncTimeout)
	}
}

func buildResult(
	trigger triggerKind,
	triggerIdx int,
	triggerErr error,
	runErrs []error,
	runCanceled []bool,
	shutdownErrs, closeErrs []error,
	pending, shutdownRunning int,
	sigCtx context.Context,
) error {
	var errs []error

	// 异常触发错误：发生在框架取消 workCtx 之前（或单元自身内部原因），一定是真失败，不做归一化。
	if trigger == triggerFailed && triggerErr != nil {
		errs = append(errs, triggerErr)
	}

	for i, err := range runErrs {
		if err == nil || i == triggerIdx {
			continue
		}
		// 仅当 unit 返回时 workCtx 已被框架取消，才把 context.Canceled 视为正常退出。
		// 在 workCtx 未取消时自己返回的 Canceled（哪怕被包装）属于真实失败，保留上抛。
		if runCanceled[i] && errors.Is(err, context.Canceled) {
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
		errs = append(errs, fmt.Errorf("igniti: %d unit(s) did not exit within shutdown timeout", pending))
	}
	if shutdownRunning > 0 {
		errs = append(errs, fmt.Errorf("igniti: %d unit(s) did not finish Shutdown within timeout", shutdownRunning))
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
			err = panicErr("unit "+label, r)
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
			err = panicErr("unit "+label+" shutdown", r)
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
			err = panicErr("drain func", r)
		}
	}()
	return fn(ctx)
}

func panicErr(what string, r any) error {
	return fmt.Errorf("%s panicked: %v\n%s", what, r, debug.Stack())
}

// closeBounded 在 goroutine 里调用 Close，保证单个卡死的资源不会拖住整个关停。
// label 形如 "closer 2"，包含在错误信息中。Close 超时后其后端 goroutine 可能仍在后台运行。
func closeBounded(c Closer, label string, ctx context.Context) error {
	errCh := make(chan error, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				errCh <- panicErr(label, r)
			}
		}()
		errCh <- c.Close(ctx)
	}()
	select {
	case err := <-errCh:
		if err != nil {
			return fmt.Errorf("%s: %w", label, err)
		}
		return nil
	case <-ctx.Done():
		return fmt.Errorf("%s: did not finish within budget: %w", label, ctx.Err())
	}
}
