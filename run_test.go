package igniti_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/ignititest"
)

var discardLog = slog.New(slog.NewTextHandler(io.Discard, nil))

type order struct {
	mu    sync.Mutex
	items []string
}

func (o *order) add(s string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.items = append(o.items, s)
}

func (o *order) snapshot() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := make([]string, len(o.items))
	copy(out, o.items)
	return out
}

func (o *order) indexOf(s string) int {
	for i, v := range o.snapshot() {
		if v == s {
			return i
		}
	}
	return -1
}

func waitFor(t testing.TB, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}

// blockingUnit 运行到 ctx 取消，并把生命周期记进 order。
func blockingUnit(o *order, name string) igniti.Unit {
	return igniti.Named(name, igniti.NewUnit(
		func(ctx context.Context) error {
			o.add(name + ":run")
			<-ctx.Done()
			o.add(name + ":exit")
			return nil
		},
		func(ctx context.Context) error {
			o.add(name + ":shutdown")
			return nil
		},
	))
}

func TestRun_NoUnits(t *testing.T) {
	err := igniti.Run(context.Background(), nil, igniti.WithSignals())
	if !errors.Is(err, igniti.ErrNoUnits) {
		t.Fatalf("Run() = %v, want ErrNoUnits", err)
	}
}

func TestRun_NilUnit(t *testing.T) {
	err := igniti.Run(context.Background(), []igniti.Unit{nil}, igniti.WithSignals())
	if err == nil || !strings.Contains(err.Error(), "units[0] is nil") {
		t.Fatalf("Run() = %v, want nil-unit error", err)
	}
}

func TestRun_NaturalCompletion(t *testing.T) {
	var shutdowns atomic.Int32
	newOne := func() igniti.Unit {
		return igniti.NewUnit(
			func(ctx context.Context) error { return nil },
			func(ctx context.Context) error { shutdowns.Add(1); return nil },
		)
	}

	if err := igniti.Run(context.Background(), []igniti.Unit{newOne(), newOne()}, igniti.WithSignals()); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if got := shutdowns.Load(); got != 2 {
		t.Fatalf("Shutdown calls = %d, want 2 (每个 unit 元素恰好一次)", got)
	}
}

func TestRun_UnitFailureTriggersShutdown(t *testing.T) {
	sentinel := errors.New("boom")
	var o order

	failing := igniti.Named("failing", igniti.NewUnit(
		func(ctx context.Context) error { return sentinel },
		func(ctx context.Context) error { o.add("failing:shutdown"); return nil },
	))

	start := time.Now()
	err := igniti.Run(context.Background(),
		[]igniti.Unit{failing, blockingUnit(&o, "other")},
		igniti.WithSignals(),
		igniti.WithDrainTimeout(300*time.Millisecond), // 异常路径必须跳过窗口
		igniti.WithDrain(func(ctx context.Context) error { o.add("drain"); return nil }),
	)
	elapsed := time.Since(start)

	if !errors.Is(err, sentinel) {
		t.Fatalf("Run() = %v, want wrapped %v", err, sentinel)
	}
	if elapsed > 200*time.Millisecond {
		t.Errorf("异常路径不应等待 drain 窗口，实际耗时 %s", elapsed)
	}
	if o.indexOf("other:shutdown") < 0 {
		t.Error("其他 unit 应被 Shutdown")
	}
	if o.indexOf("drain") >= 0 {
		t.Error("异常路径应跳过 drain 函数（不执行注销动作、不等待）")
	}
}

func TestRun_PanicRecovered(t *testing.T) {
	panicky := igniti.Named("panicky", igniti.NewUnit(
		func(ctx context.Context) error { panic("kaboom") },
		nil,
	))

	err := igniti.Run(context.Background(), []igniti.Unit{panicky}, igniti.WithSignals())
	if err == nil {
		t.Fatal("Run() = nil, want panic error")
	}
	if !strings.Contains(err.Error(), "panicked") || !strings.Contains(err.Error(), "kaboom") {
		t.Fatalf("Run() = %v, want panic error containing stack", err)
	}
	if !strings.Contains(err.Error(), "panicky") {
		t.Errorf("错误应带上 Named 的名字，实际 %v", err)
	}
}

func TestRun_GracefulOrderAndDrainWindow(t *testing.T) {
	var o order
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- igniti.Run(ctx,
			[]igniti.Unit{blockingUnit(&o, "a"), blockingUnit(&o, "b")},
			igniti.WithSignals(),
			igniti.WithDrainTimeout(30*time.Millisecond),
			igniti.WithDrain(func(ctx context.Context) error { o.add("drain"); return nil }),
			igniti.WithClosers(
				igniti.CloseFunc(func(ctx context.Context) error { o.add("close1"); return nil }),
				igniti.CloseFunc(func(ctx context.Context) error { o.add("close2"); return nil }),
			),
		)
	}()

	waitFor(t, time.Second, func() bool { return len(o.snapshot()) >= 2 })

	start := time.Now()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if elapsed := time.Since(start); elapsed < 30*time.Millisecond {
		t.Errorf("优雅路径应等满 drain 窗口，实际 %s", elapsed)
	}

	items := o.snapshot()
	drainIdx := o.indexOf("drain")
	if drainIdx < 0 {
		t.Fatal("缺少 drain 记录")
	}
	for _, name := range []string{"a:shutdown", "b:shutdown", "a:exit", "b:exit"} {
		idx := o.indexOf(name)
		if idx < 0 {
			t.Fatalf("缺少 %s，记录：%v", name, items)
		}
		if idx < drainIdx {
			t.Errorf("%s 应在 drain 之后，记录：%v", name, items)
		}
	}
	if o.indexOf("close2") > o.indexOf("close1") {
		t.Errorf("closers 应按注册逆序关闭，记录：%v", items)
	}
	if last := items[len(items)-1]; last != "close1" {
		t.Errorf("最后一步应是最后注册的 closer，实际 %s，记录：%v", last, items)
	}
}

func TestRun_DrainTimeoutZeroDoesNotWait(t *testing.T) {
	var o order
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		done <- igniti.Run(ctx,
			[]igniti.Unit{blockingUnit(&o, "a")},
			igniti.WithSignals(),
			igniti.WithDrain(func(ctx context.Context) error { o.add("drain"); return nil }),
		)
	}()

	waitFor(t, time.Second, func() bool { return o.indexOf("a:run") >= 0 })
	start := time.Now()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Errorf("DrainTimeout=0 不应等待，实际 %s", elapsed)
	}
	if o.indexOf("drain") < 0 {
		t.Error("drain 函数仍应执行")
	}
}

func TestRun_ShutdownExactlyOnce(t *testing.T) {
	var early, late atomic.Int32

	earlyUnit := igniti.Named("early", igniti.NewUnit(
		func(ctx context.Context) error { return nil }, // 立刻返回
		func(ctx context.Context) error { early.Add(1); return nil },
	))
	lateUnit := igniti.Named("late", igniti.NewUnit(
		func(ctx context.Context) error { <-ctx.Done(); return nil },
		func(ctx context.Context) error { late.Add(1); return nil },
	))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{earlyUnit, lateUnit}, igniti.WithSignals())
	}()

	time.Sleep(20 * time.Millisecond) // 让 early 先自然返回
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if got := early.Load(); got != 1 {
		t.Errorf("early Shutdown 调用 %d 次, want 1（Run 已返回也要恰好一次）", got)
	}
	if got := late.Load(); got != 1 {
		t.Errorf("late Shutdown 调用 %d 次, want 1", got)
	}
}

func TestRun_BoundedWhenUnitIgnoresShutdown(t *testing.T) {
	stuck := igniti.NewUnit(
		func(ctx context.Context) error { select {} }, // 永不返回，忽略 ctx
		func(ctx context.Context) error { select {} }, // Shutdown 也卡死
	)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err := igniti.Run(ctx, []igniti.Unit{stuck},
		igniti.WithSignals(),
		igniti.WithShutdownTimeout(50*time.Millisecond),
		igniti.WithCloseTimeout(50*time.Millisecond),
	)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("Run() = nil, want timeout error")
	}
	if !strings.Contains(err.Error(), "did not exit") {
		t.Errorf("错误应说明有 unit 未退出，实际 %v", err)
	}
	if elapsed > 2*time.Second {
		t.Errorf("Run 应有界返回，实际耗时 %s", elapsed)
	}
}

func TestRun_PreCanceledContextFailsFast(t *testing.T) {
	var ran atomic.Bool
	u := igniti.UnitFunc(func(ctx context.Context) error {
		ran.Store(true)
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // 调用 Run 之前已取消

	err := igniti.Run(ctx, []igniti.Unit{u}, igniti.WithSignals())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Run(已取消 ctx) = %v, want context.Canceled", err)
	}
	if ran.Load() {
		t.Fatal("父 ctx 在启动前已取消时，不应启动任何 unit")
	}
}

func TestRun_CanceledNormalized(t *testing.T) {
	started := make(chan struct{})
	u := igniti.NewUnit(
		func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return fmt.Errorf("worker loop: %w", ctx.Err()) // 框架取消 workCtx 导致的包装错误也应归一化
		},
		func(ctx context.Context) error { return nil },
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- igniti.Run(ctx, []igniti.Unit{u}, igniti.WithSignals()) }()
	<-started
	cancel()

	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil（框架取消导致的 Canceled 应归一化）", err)
	}
}

func TestRun_CausePropagation(t *testing.T) {
	sentinel := errors.New("disk full")
	var gotCause error

	watcher := igniti.NewUnit(
		func(ctx context.Context) error {
			<-ctx.Done()
			gotCause = context.Cause(ctx)
			return nil
		},
		nil,
	)
	failing := igniti.NewUnit(func(ctx context.Context) error { return sentinel }, nil)

	err := igniti.Run(context.Background(), []igniti.Unit{failing, watcher}, igniti.WithSignals())
	if !errors.Is(err, sentinel) {
		t.Fatalf("Run() = %v, want wrapped %v", err, sentinel)
	}
	if !errors.Is(gotCause, sentinel) {
		t.Fatalf("unit 读到的 cause = %v, want wrapped %v", gotCause, sentinel)
	}
}

func TestRun_CallerCancelCauseReturned(t *testing.T) {
	cause := errors.New("rolling restart")
	var o order

	ctx, cancel := context.WithCancelCause(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{blockingUnit(&o, "a")}, igniti.WithSignals())
	}()

	waitFor(t, time.Second, func() bool { return o.indexOf("a:run") >= 0 })
	cancel(cause)

	err := <-done
	if !errors.Is(err, cause) {
		t.Fatalf("Run() = %v, want wrapped %v", err, cause)
	}
}

func TestRun_EventContextSurvivesCallerCancellationUntilReturn(t *testing.T) {
	type eventContextKey struct{}
	parent, cancel := context.WithCancel(context.WithValue(context.Background(), eventContextKey{}, "trace-123"))
	defer cancel()

	em := igniti.NewEmitter()
	drainingCtx := make(chan context.Context, 1)
	releaseDrain := make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseDrain) }) }
	defer release()
	em.AppDraining().Subscribe(func(ctx context.Context, _ igniti.AppDrainingEvent) {
		drainingCtx <- ctx
		<-releaseDrain // 让测试观察 ctx 后再允许 Run 完成
	})

	var o order
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(parent, []igniti.Unit{blockingUnit(&o, "a")},
			igniti.WithSignals(), igniti.WithEmitter(em))
	}()
	waitFor(t, time.Second, func() bool { return o.indexOf("a:run") >= 0 })
	cancel()

	var eventCtx context.Context
	select {
	case eventCtx = <-drainingCtx:
	case <-time.After(time.Second):
		t.Fatal("Run did not publish app.draining after caller cancellation")
	}
	if got := eventCtx.Value(eventContextKey{}); got != "trace-123" {
		t.Errorf("event context value = %v, want trace-123", got)
	}
	if err := eventCtx.Err(); err != nil {
		t.Errorf("event context canceled during drain: %v", err)
	}
	select {
	case <-eventCtx.Done():
		t.Fatal("event context canceled before Run returned")
	default:
	}

	release()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	select {
	case <-eventCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("event context was not canceled after Run returned")
	}
}
func TestRun_EventsSequence(t *testing.T) {
	em := igniti.NewEmitter()
	rec := ignititest.RecordLifecycle(em)
	var o order

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx,
			[]igniti.Unit{blockingUnit(&o, "a"), blockingUnit(&o, "b")},
			igniti.WithSignals(),
			igniti.WithEmitter(em),
		)
	}()

	waitFor(t, time.Second, func() bool { return len(o.snapshot()) >= 2 })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}

	all := rec.All()
	kinds := rec.Kinds()
	if len(all) == 0 {
		t.Fatal("没有收到任何事件")
	}
	if kinds[0] != em.AppStarting().Kind() {
		t.Errorf("首个事件 = %v, want app.starting", kinds[0])
	}
	if last := kinds[len(kinds)-1]; last != em.AppStopped().Kind() {
		t.Errorf("末个事件 = %v, want app.stopped", last)
	}

	idx := func(k string) int {
		for i, kind := range kinds {
			if kind == k {
				return i
			}
		}
		return -1
	}
	draining, stopping, closing, stopped := idx(em.AppDraining().Kind()), idx(em.AppStopping().Kind()), idx(em.AppClosing().Kind()), idx(em.AppStopped().Kind())
	if draining < 0 || stopping < 0 || closing < 0 || stopped < 0 {
		t.Fatalf("缺少应用级事件：%v", kinds)
	}
	if !(draining < stopping && stopping < closing && closing < stopped) {
		t.Errorf("应用级事件顺序错误：draining=%d stopping=%d closing=%d stopped=%d", draining, stopping, closing, stopped)
	}

	nUpInvoking := len(ignititest.Of(rec, em.UnitUpInvoking()))
	nUpInvoked := len(ignititest.Of(rec, em.UnitUpInvoked()))
	nDownInvoking := len(ignititest.Of(rec, em.UnitDownInvoking()))
	nDownInvoked := len(ignititest.Of(rec, em.UnitDownInvoked()))
	if nUpInvoking != 2 || nUpInvoked != 2 || nDownInvoking != 2 || nDownInvoked != 2 {
		t.Errorf("unit 级事件计数 up_invoking=%d up_invoked=%d down_invoking=%d down_invoked=%d, want 各 2", nUpInvoking, nUpInvoked, nDownInvoking, nDownInvoked)
	}

	// 顺序保证：所有 UnitUpInvoking 在 AppDraining 之前；所有 UnitDownInvoking 在 AppStopping 之后、AppClosing 之前。
	for i, kind := range kinds {
		if kind == em.UnitUpInvoking().Kind() && i > draining {
			t.Errorf("UnitUpInvoking 出现在 AppDraining 之后")
		}
		if kind == em.UnitDownInvoking().Kind() && (i < stopping || i > closing) {
			t.Errorf("UnitDownInvoking 出现在 [%d, %d] 区间之外：i=%d", stopping, closing, i)
		}
	}
}

func TestRun_HealthStateTransitions(t *testing.T) {
	h := igniti.NewHealth()
	if h.State() != igniti.StateStarting {
		t.Fatalf("初始状态 = %v, want starting", h.State())
	}

	var o order
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{blockingUnit(&o, "a")},
			igniti.WithSignals(), igniti.WithHealth(h))
	}()

	waitFor(t, time.Second, func() bool { return o.indexOf("a:run") >= 0 })
	if h.State() != igniti.StateRunning {
		t.Errorf("运行中状态 = %v, want running", h.State())
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if h.State() != igniti.StateDraining {
		t.Errorf("关停后状态 = %v, want draining（单向不可回退）", h.State())
	}
}

func TestUnitFuncAndNamed(t *testing.T) {
	u := igniti.UnitFunc(func(ctx context.Context) error { return nil })
	if err := u.Down(context.Background()); err != nil {
		t.Fatalf("UnitFunc 的 Down 应为 no-op，实际 %v", err)
	}

	named := igniti.Named("x", u)
	if err := named.Up(context.Background()); err != nil {
		t.Fatalf("Named.Up() = %v", err)
	}
	if got := igniti.Named("x", nil); got != nil {
		t.Errorf("Named(name, nil) = %v, want nil", got)
	}
}

func TestRun_DrainBudgetParallelAndFuncTimeout(t *testing.T) {
	t.Run("零窗口时 drain 函数超预算受 DrainFuncTimeout 约束", func(t *testing.T) {
		var o order
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- igniti.Run(ctx, []igniti.Unit{blockingUnit(&o, "a")},
				igniti.WithSignals(), igniti.WithLogger(discardLog),
				igniti.WithDrainTimeout(0),
				igniti.WithDrainFuncTimeout(40*time.Millisecond),
				igniti.WithDrain(func(dctx context.Context) error {
					<-dctx.Done() // 模拟卡到预算到期的注销动作
					return dctx.Err()
				}),
			)
		}()
		waitFor(t, time.Second, func() bool { return o.indexOf("a:run") >= 0 })

		start := time.Now()
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("drain 函数超时只应记日志，不应写入 Run 返回值：%v", err)
		}
		elapsed := time.Since(start)
		if elapsed < 35*time.Millisecond || elapsed > time.Second {
			t.Errorf("零窗口下应按 DrainFuncTimeout≈40ms 返回，实际 %s", elapsed)
		}
	})

	t.Run("传播窗口与 drain 函数并行而非串行相加", func(t *testing.T) {
		var o order
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- igniti.Run(ctx, []igniti.Unit{blockingUnit(&o, "a")},
				igniti.WithSignals(), igniti.WithLogger(discardLog),
				igniti.WithDrainTimeout(100*time.Millisecond),
				igniti.WithDrainFuncTimeout(500*time.Millisecond),
				igniti.WithDrain(func(dctx context.Context) error {
					select {
					case <-time.After(150 * time.Millisecond):
						return nil
					case <-dctx.Done():
						return dctx.Err()
					}
				}),
			)
		}()
		waitFor(t, time.Second, func() bool { return o.indexOf("a:run") >= 0 })

		start := time.Now()
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run() = %v, want nil", err)
		}
		elapsed := time.Since(start)
		if elapsed < 100*time.Millisecond || elapsed > 235*time.Millisecond {
			t.Errorf("drain 阶段应约 150ms（max(100ms,150ms)），串行相加会变成 250ms；实际 %s", elapsed)
		}
	})

	t.Run("DrainFuncTimeout 显式 0 表示不等待 drain 函数", func(t *testing.T) {
		release := make(chan struct{})
		var fnReturned sync.WaitGroup
		fnReturned.Add(1)
		defer func() {
			close(release)
			fnReturned.Wait() // 收尾 drain goroutine，避免泄漏
		}()

		var o order
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- igniti.Run(ctx, []igniti.Unit{blockingUnit(&o, "a")},
				igniti.WithSignals(), igniti.WithLogger(discardLog),
				igniti.WithDrainTimeout(0),
				igniti.WithDrainFuncTimeout(0),
				igniti.WithDrain(func(dctx context.Context) error {
					defer fnReturned.Done()
					<-release
					return nil
				}),
			)
		}()
		waitFor(t, time.Second, func() bool { return o.indexOf("a:run") >= 0 })

		start := time.Now()
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("Run() = %v, want nil", err)
		}
		if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
			t.Errorf("DrainFuncTimeout=0 不应等待 drain 函数，实际 %s", elapsed)
		}
	})
}

func TestRun_NegativeTimeoutIgnored(t *testing.T) {
	var o order
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{blockingUnit(&o, "a")},
			igniti.WithSignals(), igniti.WithLogger(discardLog),
			igniti.WithDrainTimeout(-10*time.Millisecond),
			igniti.WithDrainFuncTimeout(-1), // 负数应忽略，保持默认 3s，因此 60ms 的 drain 函数会完整跑完
			igniti.WithDrain(func(dctx context.Context) error {
				select {
				case <-time.After(60 * time.Millisecond):
					o.add("drain-done")
					return nil
				case <-dctx.Done():
					return dctx.Err()
				}
			}),
		)
	}()
	waitFor(t, time.Second, func() bool { return o.indexOf("a:run") >= 0 })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if !(o.indexOf("drain-done") >= 0 && o.indexOf("drain-done") < o.indexOf("a:shutdown")) {
		t.Errorf("负数 DrainFuncTimeout 不应把默认预算折叠成 0；记录：%v", o.snapshot())
	}
}

func TestRun_ShutdownTimeoutExplicitZero(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	started := make(chan struct{})
	u := igniti.NewUnit(
		func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			return nil
		},
		func(ctx context.Context) error {
			<-release // Shutdown 卡住，测试显式 0 预算不会被折叠成默认 10s
			return nil
		},
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{u},
			igniti.WithSignals(), igniti.WithLogger(discardLog),
			igniti.WithShutdownTimeout(0))
	}()
	<-started

	start := time.Now()
	cancel()
	err := <-done
	elapsed := time.Since(start)
	if err == nil || !strings.Contains(err.Error(), "did not finish Down") {
		t.Fatalf("Run() = %v, want Shutdown 超时错误", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("ShutdownTimeout=0 应零等待返回，实际耗时 %s", elapsed)
	}
}

func TestRun_GracefulCausePassedToUnits(t *testing.T) {
	myReason := errors.New("rolling upgrade requested by operator")
	causeCh := make(chan error, 1)
	started := make(chan struct{})

	u := igniti.UnitFunc(func(ctx context.Context) error {
		close(started) // 确保 unit 已在 Run 内运行后再触发外部取消
		<-ctx.Done()
		causeCh <- context.Cause(ctx)
		return nil
	})

	ctx, cancel := context.WithCancelCause(context.Background())
	done := make(chan error, 1)
	go func() { done <- igniti.Run(ctx, []igniti.Unit{u}, igniti.WithSignals(), igniti.WithLogger(discardLog)) }()
	<-started
	cancel(myReason)

	select {
	case gotCause := <-causeCh:
		if !errors.Is(gotCause, myReason) {
			t.Errorf("unit 内 context.Cause(workCtx) = %v, want %v", gotCause, myReason)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("unit 未收到取消")
	}
	if err := <-done; !errors.Is(err, myReason) {
		t.Errorf("Run() 返回值 = %v, want 包含 %v", err, myReason)
	}
}

func TestRun_SelfCanceledErrorDuringDrainNotSwallowed(t *testing.T) {
	release := make(chan struct{})
	u := igniti.UnitFunc(func(ctx context.Context) error {
		select {
		case <-release:
			// workCtx 尚未取消时，unit 因自身内部原因返回包装过的 Canceled：必须视为真失败
			return fmt.Errorf("watch session aborted internally: %w", context.Canceled)
		case <-ctx.Done():
			return nil
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{u},
			igniti.WithSignals(), igniti.WithLogger(discardLog),
			igniti.WithDrainTimeout(60*time.Millisecond), // 留足 drain 窗口让 unit 先返回
			igniti.WithDrain(func(dctx context.Context) error {
				close(release)
				return nil
			}),
		)
	}()
	time.Sleep(20 * time.Millisecond) // 确保 unit 已进入 select
	cancel()

	err := <-done
	if err == nil || !strings.Contains(err.Error(), "watch session aborted internally") {
		t.Fatalf("drain 窗口内非框架原因返回的 Canceled 不应被吞掉，Run() = %v", err)
	}
}

func TestRun_BudgetBoundaryNoFalseTimeout(t *testing.T) {
	for iter := 0; iter < 25; iter++ {
		units := make([]igniti.Unit, 8)
		for i := range units {
			if i%2 == 0 {
				// 提前自然完成的 unit（触发前已退出）
				units[i] = igniti.UnitFunc(func(ctx context.Context) error { return nil })
			} else {
				units[i] = igniti.NewUnit(
					func(ctx context.Context) error {
						<-ctx.Done()
						return ctx.Err()
					},
					func(ctx context.Context) error { return nil },
				)
			}
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- igniti.Run(ctx, units, igniti.WithSignals(), igniti.WithLogger(discardLog))
		}()
		// 给部分 goroutine 先启动/退出的交错时间，然后取消
		time.Sleep(time.Duration(iter%5+1) * time.Millisecond)
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("iter %d: 正常快速关停不应误报超时，得到 %v", iter, err)
		}
	}
}

func TestRun_NoEventsAfterStopped(t *testing.T) {
	release := make(chan struct{})
	runReturned := make(chan struct{})
	u := igniti.UnitFunc(func(ctx context.Context) error {
		defer close(runReturned)
		<-release // 忽略 workCtx 取消，超出 ShutdownTimeout
		return nil
	})

	em := igniti.NewEmitter()
	rec := ignititest.RecordLifecycle(em)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{u},
			igniti.WithSignals(), igniti.WithLogger(discardLog),
			igniti.WithShutdownTimeout(30*time.Millisecond),
			igniti.WithCloseTimeout(30*time.Millisecond),
			igniti.WithEmitter(em),
		)
	}()
	time.Sleep(10 * time.Millisecond)
	cancel()

	err := <-done // 约 30ms 后因超时返回
	if err == nil {
		t.Fatal("卡死 unit 应导致超时错误")
	}
	all := rec.All()
	kinds := rec.Kinds()
	if len(all) == 0 || kinds[len(kinds)-1] != em.AppStopped().Kind() {
		t.Fatalf("Run 返回时最后一个事件应为 AppStopped，实际 %v", kinds)
	}
	n := len(all)

	close(release) // 释放卡死的 unit，它随后退出并尝试 emit UnitUpInvoked（应被封口丢弃）
	<-runReturned
	time.Sleep(50 * time.Millisecond)

	after := rec.All()
	afterKinds := rec.Kinds()
	if len(after) != n || afterKinds[len(afterKinds)-1] != em.AppStopped().Kind() {
		t.Fatalf("Run 返回后 sink 不应再收到迟到事件：之前 %d 个，之后 %d 个，Kinds=%v", n, len(after), afterKinds)
	}
}

func TestRun_EmitterCallbacksSerializedAndGroupedOrder(t *testing.T) {
	const n = 20
	type observedEvent struct {
		kind string
		unit string
	}
	var events []observedEvent // 故意不加锁：-race 下并发执行回调会暴露数据竞争
	em := igniti.NewEmitter()
	appendEvent := func(kind, unit string) {
		time.Sleep(10 * time.Microsecond) // 拉长回调占用时间，放大并发调用的可观测性
		events = append(events, observedEvent{kind: kind, unit: unit})
	}
	em.AppStarting().Subscribe(func(context.Context, igniti.AppStartingEvent) { appendEvent(em.AppStarting().Kind(), "") })
	em.UnitUpInvoking().Subscribe(func(_ context.Context, ev igniti.UnitUpInvokingEvent) {
		appendEvent(em.UnitUpInvoking().Kind(), ev.Unit)
	})
	em.UnitUpInvoked().Subscribe(func(_ context.Context, ev igniti.UnitUpInvokedEvent) { appendEvent(em.UnitUpInvoked().Kind(), ev.Unit) })
	em.AppDraining().Subscribe(func(context.Context, igniti.AppDrainingEvent) { appendEvent(em.AppDraining().Kind(), "") })
	em.AppStopping().Subscribe(func(context.Context, igniti.AppStoppingEvent) { appendEvent(em.AppStopping().Kind(), "") })
	em.UnitDownInvoking().Subscribe(func(_ context.Context, ev igniti.UnitDownInvokingEvent) {
		appendEvent(em.UnitDownInvoking().Kind(), ev.Unit)
	})
	em.UnitDownInvoked().Subscribe(func(_ context.Context, ev igniti.UnitDownInvokedEvent) {
		appendEvent(em.UnitDownInvoked().Kind(), ev.Unit)
	})
	em.AppClosing().Subscribe(func(context.Context, igniti.AppClosingEvent) { appendEvent(em.AppClosing().Kind(), "") })
	em.AppStopped().Subscribe(func(context.Context, igniti.AppStoppedEvent) { appendEvent(em.AppStopped().Kind(), "") })

	units := make([]igniti.Unit, n)
	for i := range units {
		units[i] = igniti.Named(fmt.Sprintf("u%02d", i), igniti.UnitFunc(func(ctx context.Context) error { return nil }))
	}
	if err := igniti.Run(context.Background(), units,
		igniti.WithSignals(), igniti.WithLogger(discardLog), igniti.WithEmitter(em)); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}

	kinds := func() []string {
		out := make([]string, len(events))
		for i, ev := range events {
			out[i] = ev.kind
		}
		return out
	}
	// 全部自然完成时的分组顺序完全确定（组内并行的 UnitUpInvoked / UnitDownInvoked 彼此顺序不限）。
	// 结构：AppStarting(1) + UnitUpInvoking(n) + UnitUpInvoked(n) + AppDraining(1) + AppStopping(1)
	//      + UnitDownInvoking(n) + UnitDownInvoked(n) + AppClosing(1) + AppStopped(1)  → 共 4n+5 个
	wantLen := 4*n + 5
	if len(events) != wantLen {
		t.Fatalf("事件总数 = %d, want %d", len(events), wantLen)
	}
	assertKind := func(i int, want string) {
		t.Helper()
		if events[i].kind != want {
			t.Fatalf("events[%d].kind = %v, want %v（序列：%v）", i, events[i].kind, want, kinds())
		}
	}
	assertKind(0, em.AppStarting().Kind())
	for i := 0; i < n; i++ {
		assertKind(1+i, em.UnitUpInvoking().Kind())
		if got, want := events[1+i].unit, fmt.Sprintf("u%02d", i); got != want {
			t.Fatalf("UnitUpInvoking 顺序错：got %q, want %q", got, want)
		}
		assertKind(1+n+i, em.UnitUpInvoked().Kind())
	}
	assertKind(1+2*n, em.AppDraining().Kind())
	assertKind(2+2*n, em.AppStopping().Kind())
	for i := 0; i < n; i++ {
		assertKind(3+2*n+i, em.UnitDownInvoking().Kind())
		if got, want := events[3+2*n+i].unit, fmt.Sprintf("u%02d", i); got != want {
			t.Fatalf("UnitDownInvoking 顺序错：got %q, want %q", got, want)
		}
		assertKind(3+3*n+i, em.UnitDownInvoked().Kind())
	}
	assertKind(3+4*n, em.AppClosing().Kind())
	assertKind(4+4*n, em.AppStopped().Kind())
}
func TestRun_NaturalCompletionRunsDrainFnsWithoutWindow(t *testing.T) {
	var o order
	start := time.Now()
	err := igniti.Run(context.Background(), []igniti.Unit{
		igniti.UnitFunc(func(ctx context.Context) error { return nil }),
	},
		igniti.WithSignals(), igniti.WithLogger(discardLog),
		igniti.WithDrainTimeout(500*time.Millisecond), // 窗口只在优雅路径等，自然完成不等这 500ms
		igniti.WithDrainFuncTimeout(time.Second),
		igniti.WithDrain(func(dctx context.Context) error {
			time.Sleep(20 * time.Millisecond)
			o.add("drain")
			return nil
		}),
		igniti.WithClosers(igniti.CloseFunc(func(ctx context.Context) error {
			o.add("close")
			return nil
		})),
	)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if elapsed >= 450*time.Millisecond {
		t.Errorf("自然完成不应空等 DrainTimeout 传播窗口，实际耗时 %s", elapsed)
	}
	if !(o.indexOf("drain") >= 0 && o.indexOf("drain") < o.indexOf("close")) {
		t.Errorf("自然完成应先执行 drain 函数再关闭资源，记录：%v", o.snapshot())
	}
}

func TestRun_PanicStackIncludedEverywhere(t *testing.T) {
	// Shutdown panic + Closer panic（Run 正常返回走自然完成路径）
	u := igniti.NewUnit(
		func(ctx context.Context) error { return nil },
		func(ctx context.Context) error { panic("shutdown-boom") },
	)
	c := igniti.CloseFunc(func(ctx context.Context) error { panic("close-boom") })

	err := igniti.Run(context.Background(), []igniti.Unit{u},
		igniti.WithSignals(), igniti.WithLogger(discardLog), igniti.WithClosers(c))
	if err == nil {
		t.Fatal("应有 panic 错误聚合返回")
	}
	s := err.Error()
	for _, want := range []string{"unit #0 down panicked: shutdown-boom", "closer 0 panicked: close-boom", "goroutine"} {
		if !strings.Contains(s, want) {
			t.Errorf("错误信息缺少 %q：\n%s", want, s)
		}
	}
}

// 回归测试（-race 主守卫）：Shutdown 贴着 ShutdownTimeout 边界返回时，
// 主 goroutine 超时排空与迟到 Shutdown 完成之间没有 happens-before 关系。
// 旧实现由 Shutdown goroutine 直接写 shutdownErrs[i] 会与主 goroutine 读 shutdownErrs 产生数据竞争（-race 必报）。
// 两种时序（被非阻塞排空捕获 vs 预算到期未完成）都是合法结果，测试断言两种合法结果下的共同不变量。
func TestRun_LateShutdownBoundaryRaceFree(t *testing.T) {
	for iter := 0; iter < 30; iter++ {
		shutdownReturned := make(chan struct{})
		u := igniti.NewUnit(
			func(ctx context.Context) error {
				<-ctx.Done()
				return nil
			},
			func(sctx context.Context) error {
				defer close(shutdownReturned)
				<-sctx.Done()
				time.Sleep(500 * time.Microsecond) // 落在预算截止与主 goroutine 收集循环收尾的交叠窗口内
				return errors.New("boundary-late-shutdown-error")
			},
		)

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			done <- igniti.Run(ctx, []igniti.Unit{u},
				igniti.WithSignals(), igniti.WithLogger(discardLog),
				igniti.WithShutdownTimeout(15*time.Millisecond),
			)
		}()
		time.Sleep(3 * time.Millisecond)
		cancel()

		select {
		case err := <-done:
			if err == nil {
				t.Fatalf("iter %d: Shutdown returned non-nil error, Run must return non-nil", iter)
			}
		case <-time.After(2 * time.Second):
			cancel()
			t.Fatalf("iter %d: Run did not return within bounded time", iter)
		}

		// 迟到完成的发送不阻塞、panic 不泄漏。
		select {
		case <-shutdownReturned:
		case <-time.After(time.Second):
			t.Fatalf("iter %d: late Shutdown goroutine did not finish cleanly", iter)
		}
	}
}

// 确定性迟到场景：Shutdown 一直等到 igniti.Run 已经返回之后才返回，
// 此时其错误绝不能污染已生成的 Run 结果，且向通道投递结果绝不能卡死（有缓冲 channel 吸收）。
func TestRun_StragglerShutdownAfterRunReturned(t *testing.T) {
	allowFinish := make(chan struct{})
	shutdownReturned := make(chan struct{})
	u := igniti.NewUnit(
		func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		},
		func(sctx context.Context) error {
			defer close(shutdownReturned)
			<-sctx.Done()
			<-allowFinish // 确定性等到 Run 返回之后再返回
			return errors.New("straggler-late-error")
		},
	)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{u},
			igniti.WithSignals(), igniti.WithLogger(discardLog),
			igniti.WithShutdownTimeout(20*time.Millisecond),
		)
	}()
	time.Sleep(5 * time.Millisecond)
	cancel()

	err := <-done
	close(allowFinish)
	if err == nil || !strings.Contains(err.Error(), "did not finish Down within timeout") {
		t.Fatalf("expected shutdown timeout count error, got: %v", err)
	}
	if strings.Contains(err.Error(), "straggler-late-error") {
		t.Fatalf("straggler error must not leak into Run result: %v", err)
	}

	select {
	case <-shutdownReturned:
	case <-time.After(time.Second):
		t.Fatal("straggler Shutdown goroutine did not finish after Run returned (send blocked)")
	}
}
