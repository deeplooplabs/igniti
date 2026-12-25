package ignite_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite"
	"github.com/deeplooplabs/ignite/ignitetest"
)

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
func blockingUnit(o *order, name string) ignite.Unit {
	return ignite.Named(name, ignite.NewUnit(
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
	err := ignite.Run(context.Background(), nil, ignite.WithSignals())
	if !errors.Is(err, ignite.ErrNoUnits) {
		t.Fatalf("Run() = %v, want ErrNoUnits", err)
	}
}

func TestRun_NilUnit(t *testing.T) {
	err := ignite.Run(context.Background(), []ignite.Unit{nil}, ignite.WithSignals())
	if err == nil || !strings.Contains(err.Error(), "units[0] is nil") {
		t.Fatalf("Run() = %v, want nil-unit error", err)
	}
}

func TestRun_NaturalCompletion(t *testing.T) {
	var shutdowns atomic.Int32
	u := ignite.NewUnit(
		func(ctx context.Context) error { return nil },
		func(ctx context.Context) error { shutdowns.Add(1); return nil },
	)

	if err := ignite.Run(context.Background(), []ignite.Unit{u, u}, ignite.WithSignals()); err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if got := shutdowns.Load(); got != 2 {
		t.Fatalf("Shutdown calls = %d, want 2 (每个 unit 恰好一次)", got)
	}
}

func TestRun_UnitFailureTriggersShutdown(t *testing.T) {
	sentinel := errors.New("boom")
	var o order

	failing := ignite.Named("failing", ignite.NewUnit(
		func(ctx context.Context) error { return sentinel },
		func(ctx context.Context) error { o.add("failing:shutdown"); return nil },
	))

	start := time.Now()
	err := ignite.Run(context.Background(),
		[]ignite.Unit{failing, blockingUnit(&o, "other")},
		ignite.WithSignals(),
		ignite.WithDrainTimeout(300*time.Millisecond), // 异常路径必须跳过窗口
		ignite.WithDrain(func(ctx context.Context) error { o.add("drain"); return nil }),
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
	if o.indexOf("drain") < 0 {
		t.Error("drain 函数仍应执行（只记录失败、不阻塞）")
	}
}

func TestRun_PanicRecovered(t *testing.T) {
	panicky := ignite.Named("panicky", ignite.NewUnit(
		func(ctx context.Context) error { panic("kaboom") },
		nil,
	))

	err := ignite.Run(context.Background(), []ignite.Unit{panicky}, ignite.WithSignals())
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
		done <- ignite.Run(ctx,
			[]ignite.Unit{blockingUnit(&o, "a"), blockingUnit(&o, "b")},
			ignite.WithSignals(),
			ignite.WithDrainTimeout(30*time.Millisecond),
			ignite.WithDrain(func(ctx context.Context) error { o.add("drain"); return nil }),
			ignite.WithClosers(
				ignite.CloseFunc(func(ctx context.Context) error { o.add("close1"); return nil }),
				ignite.CloseFunc(func(ctx context.Context) error { o.add("close2"); return nil }),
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
		done <- ignite.Run(ctx,
			[]ignite.Unit{blockingUnit(&o, "a")},
			ignite.WithSignals(),
			ignite.WithDrain(func(ctx context.Context) error { o.add("drain"); return nil }),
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

	earlyUnit := ignite.Named("early", ignite.NewUnit(
		func(ctx context.Context) error { return nil }, // 立刻返回
		func(ctx context.Context) error { early.Add(1); return nil },
	))
	lateUnit := ignite.Named("late", ignite.NewUnit(
		func(ctx context.Context) error { <-ctx.Done(); return nil },
		func(ctx context.Context) error { late.Add(1); return nil },
	))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ignite.Run(ctx, []ignite.Unit{earlyUnit, lateUnit}, ignite.WithSignals())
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
	stuck := ignite.NewUnit(
		func(ctx context.Context) error { select {} }, // 永不返回，忽略 ctx
		func(ctx context.Context) error { select {} }, // Shutdown 也卡死
	)

	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		time.Sleep(20 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	err := ignite.Run(ctx, []ignite.Unit{stuck},
		ignite.WithSignals(),
		ignite.WithShutdownTimeout(50*time.Millisecond),
		ignite.WithCloseTimeout(50*time.Millisecond),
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

func TestRun_CanceledNormalized(t *testing.T) {
	u := ignite.NewUnit(
		func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err() // 框架取消 workCtx 导致
		},
		func(ctx context.Context) error { return nil },
	)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // 父 ctx 已取消：走优雅路径

	if err := ignite.Run(ctx, []ignite.Unit{u}, ignite.WithSignals()); err != nil {
		t.Fatalf("Run() = %v, want nil（框架取消导致的 Canceled 应归一化）", err)
	}
}

func TestRun_CausePropagation(t *testing.T) {
	sentinel := errors.New("disk full")
	var gotCause error

	watcher := ignite.NewUnit(
		func(ctx context.Context) error {
			<-ctx.Done()
			gotCause = context.Cause(ctx)
			return nil
		},
		nil,
	)
	failing := ignite.NewUnit(func(ctx context.Context) error { return sentinel }, nil)

	err := ignite.Run(context.Background(), []ignite.Unit{failing, watcher}, ignite.WithSignals())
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
		done <- ignite.Run(ctx, []ignite.Unit{blockingUnit(&o, "a")}, ignite.WithSignals())
	}()

	waitFor(t, time.Second, func() bool { return o.indexOf("a:run") >= 0 })
	cancel(cause)

	err := <-done
	if !errors.Is(err, cause) {
		t.Fatalf("Run() = %v, want wrapped %v", err, cause)
	}
}

func TestRun_EventsSequence(t *testing.T) {
	rec := ignitetest.Events()
	var o order

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ignite.Run(ctx,
			[]ignite.Unit{blockingUnit(&o, "a"), blockingUnit(&o, "b")},
			ignite.WithSignals(),
			ignite.WithEvents(rec.Sink()),
		)
	}()

	waitFor(t, time.Second, func() bool { return len(o.snapshot()) >= 2 })
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}

	all := rec.All()
	if len(all) == 0 {
		t.Fatal("没有收到任何事件")
	}
	if all[0].Kind != ignite.EventAppRunning {
		t.Errorf("首个事件 = %v, want app.running", all[0].Kind)
	}
	if last := all[len(all)-1]; last.Kind != ignite.EventAppExited {
		t.Errorf("末个事件 = %v, want app.exited", last.Kind)
	}

	idx := func(k ignite.EventKind) int {
		for i, ev := range all {
			if ev.Kind == k {
				return i
			}
		}
		return -1
	}
	draining, stopping, closing, exited := idx(ignite.EventAppDraining), idx(ignite.EventAppStopping), idx(ignite.EventAppClosing), idx(ignite.EventAppExited)
	if draining < 0 || stopping < 0 || closing < 0 || exited < 0 {
		t.Fatalf("缺少应用级事件：%v", rec.Kinds())
	}
	if !(draining < stopping && stopping < closing && closing < exited) {
		t.Errorf("应用级事件顺序错误：draining=%d stopping=%d closing=%d exited=%d", draining, stopping, closing, exited)
	}

	var starts, exits, shutdowns, stopped int
	for _, ev := range all {
		switch ev.Kind {
		case ignite.EventUnitStart:
			starts++
		case ignite.EventUnitExit:
			exits++
		case ignite.EventUnitShutdown:
			shutdowns++
		case ignite.EventUnitStopped:
			stopped++
		}
	}
	if starts != 2 || exits != 2 || shutdowns != 2 || stopped != 2 {
		t.Errorf("unit 级事件计数 start=%d exit=%d shutdown=%d stopped=%d, want 各 2", starts, exits, shutdowns, stopped)
	}
}

func TestRun_HealthStateTransitions(t *testing.T) {
	h := ignite.NewHealth()
	if h.State() != ignite.StateStarting {
		t.Fatalf("初始状态 = %v, want starting", h.State())
	}

	var o order
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ignite.Run(ctx, []ignite.Unit{blockingUnit(&o, "a")},
			ignite.WithSignals(), ignite.WithHealth(h))
	}()

	waitFor(t, time.Second, func() bool { return o.indexOf("a:run") >= 0 })
	if h.State() != ignite.StateRunning {
		t.Errorf("运行中状态 = %v, want running", h.State())
	}

	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v, want nil", err)
	}
	if h.State() != ignite.StateDraining {
		t.Errorf("关停后状态 = %v, want draining（单向不可回退）", h.State())
	}
}

func TestUnitFuncAndNamed(t *testing.T) {
	u := ignite.UnitFunc(func(ctx context.Context) error { return nil })
	if err := u.Shutdown(context.Background()); err != nil {
		t.Fatalf("UnitFunc 的 Shutdown 应为 no-op，实际 %v", err)
	}

	named := ignite.Named("x", u)
	if err := named.Run(context.Background()); err != nil {
		t.Fatalf("Named.Run() = %v", err)
	}
	if got := ignite.Named("x", nil); got != nil {
		t.Errorf("Named(name, nil) = %v, want nil", got)
	}
}
