package schedule

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
)

type unitShape interface {
	Run(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

var _ unitShape = (*Scheduler)(nil)

func TestFakeClock_DeterministicTickAndExclusive(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	fc := clock.NewFake(base)

	armed := make(chan struct{}, 16)
	s, err := New(WithClock(fc), WithInflightTimeout(time.Minute), WithLogger(quietLog()))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	s.afterArmed = func() { armed <- struct{}{} }

	releaseFirst := make(chan struct{})
	calls := make(chan int32, 8)
	var count int32
	_, err = s.Every(10*time.Minute, func(ctx context.Context) error {
		count++
		n := count
		calls <- n
		if n == 1 {
			<-releaseFirst // 第一轮卡住不返回
		}
		return nil
	}, WithExclusive())
	if err != nil {
		t.Fatalf("Every() = %v", err)
	}

	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(context.Background()) }()

	// 等定时器已 armed，推进到第一个触发点
	<-armed
	fc.Advance(10 * time.Minute)
	if n := <-calls; n != 1 {
		t.Fatalf("第一次执行 n=%d", n)
	}
	// 第一轮还在执行时定时器已重新 armed：推进两轮，exclusive 应跳过（calls 收不到新值）
	<-armed
	fc.Advance(10 * time.Minute)
	<-armed
	fc.Advance(10 * time.Minute)
	select {
	case n := <-calls:
		t.Fatalf("exclusive 下不应并发执行，却收到第 %d 次", n)
	case <-time.After(30 * time.Millisecond):
	}

	// 释放第一轮后，等 execute 的 defer 把 running 标志清零（仅 close(releaseFirst) 不等于 execute 已退出），再推进下一轮
	close(releaseFirst)
	s.mu.Lock()
	var firstEntry *entry
	for _, e := range s.tasks {
		firstEntry = e
	}
	s.mu.Unlock()
	waitCondDeadline(t, time.Now().Add(time.Second), func() bool {
		firstEntry.mu.Lock()
		defer firstEntry.mu.Unlock()
		return !firstEntry.running
	})
	<-armed
	fc.Advance(10 * time.Minute)
	select {
	case n := <-calls:
		if n != 2 {
			t.Fatalf("释放后执行次数 n=%d, want 2", n)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("释放后第二轮未执行")
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
	select {
	case <-runDone:
	case <-time.After(time.Second):
		t.Fatal("Run 未在 Shutdown 后退出")
	}
	if err := s.Run(context.Background()); err == nil {
		t.Fatal("重复 Run 应返回错误")
	}
}

func TestFakeClock_CronSpec(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC) // 00:00:00，下一个 */15 是 00:15
	fc := clock.NewFake(base)
	armed := make(chan struct{}, 16)

	s, err := New(WithClock(fc), WithInflightTimeout(time.Minute), WithLogger(quietLog()))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	s.afterArmed = func() { armed <- struct{}{} }
	done := make(chan struct{}, 8)
	if _, err := s.Cron("*/15 * * * *", func(ctx context.Context) error {
		done <- struct{}{}
		return nil
	}); err != nil {
		t.Fatalf("Cron() = %v", err)
	}
	if _, err := s.Cron("not a cron", func(ctx context.Context) error { return nil }); err == nil {
		t.Fatal("非法 cron 表达式应在装配期报错")
	}

	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(context.Background()) }()
	<-armed
	fc.Advance(15 * time.Minute)
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cron 触发未执行")
	}

	s.Shutdown(context.Background())
	<-runDone
}

func TestRemove_StopsFutureRuns(t *testing.T) {
	s, err := New(WithInflightTimeout(time.Second), WithLogger(quietLog()))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	ran := make(chan struct{}, 32)
	id, err := s.Every(10*time.Millisecond, func(ctx context.Context) error {
		ran <- struct{}{}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.Run(ctx)

	// 等到至少执行了一次，然后 Remove，清空 channel 后观察不再有新执行
	select {
	case <-ran:
	case <-time.After(2 * time.Second):
		t.Fatal("周期任务未触发")
	}
	if !s.Remove(id) || s.Remove(id) {
		t.Fatal("Remove 幂等性/返回值不符合预期")
	}
	for {
		select {
		case <-ran:
			continue
		case <-time.After(20 * time.Millisecond):
		}
		break
	}
	// 清空后等 3 个周期（30ms），不应再出现新执行
	seen := 0
	timeout := time.After(50 * time.Millisecond)
loop:
	for {
		select {
		case <-ran:
			seen++
		case <-timeout:
			break loop
		}
	}
	if seen > 1 { // 允许 Remove 瞬间已有 1 次被 spawn，绝不允许持续触发
		t.Fatalf("Remove 后仍持续触发：%d 次", seen)
	}
	s.Shutdown(context.Background())
}

func TestShutdown_CancelsTaskCtx(t *testing.T) {
	s, err := New(WithInflightTimeout(time.Second), WithLogger(quietLog()))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	started := make(chan struct{})
	canceled := make(chan struct{})
	_, err = s.Every(time.Millisecond, func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		close(canceled)
		return nil
	}, WithImmediate())
	if err != nil {
		t.Fatal(err)
	}

	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(context.Background()) }()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
	<-canceled
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run() = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run 未返回")
	}
	// Shutdown 幂等
	if err := s.Shutdown(ctx); err != nil {
		t.Errorf("重复 Shutdown() = %v", err)
	}
}

func TestShutdown_BudgetExpiryReturnsDeadlineExceeded(t *testing.T) {
	s, err := New(WithInflightTimeout(50*time.Millisecond), WithLogger(quietLog()))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	started := make(chan struct{})
	release := make(chan struct{})
	_, err = s.Every(time.Millisecond, func(ctx context.Context) error {
		close(started)
		<-release // 故意忽略 ctx 取消（模拟卡死任务）
		return nil
	}, WithImmediate())
	if err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(context.Background()) }()
	<-started

	ctx, cancel := context.WithTimeout(context.Background(), 80*time.Millisecond)
	defer cancel()
	err = s.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown() = %v, want DeadlineExceeded", err)
	}
	close(release)
	select {
	case <-runDone:
	case <-time.After(time.Second):
		t.Fatal("释放后 Run 未返回")
	}
}

type fakeLocker struct {
	mu        sync.Mutex
	ok        bool
	tryCount  int
	releases  int
	sawCancel bool // release 调用时传入的 ctx 是否已取消（我们期望未取消）
}

func (l *fakeLocker) TryLock(ctx context.Context, key string) (func(context.Context) error, bool, error) {
	l.mu.Lock()
	l.tryCount++
	l.mu.Unlock()
	if !l.ok {
		return nil, false, nil
	}
	return func(rctx context.Context) error {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.releases++
		l.sawCancel = rctx.Err() != nil
		return nil
	}, true, nil
}

func (l *fakeLocker) tries() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.tryCount
}

func TestWithLock_SkipAndReleaseWithoutCancel(t *testing.T) {
	// 互斥锁拿不到 → 任务不执行
	skipLocker := &fakeLocker{ok: false}
	s1, err := New(WithInflightTimeout(time.Second), WithLogger(quietLog()))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	var ran atomic.Int32
	_, err = s1.Every(time.Millisecond, func(ctx context.Context) error {
		ran.Add(1)
		return nil
	}, WithImmediate(), WithLock(skipLocker, "k"))
	if err != nil {
		t.Fatal(err)
	}
	s1ctx, cancel1 := context.WithCancel(context.Background())
	go s1.Run(s1ctx)
	waitCond(t, func() bool { return skipLocker.tries() >= 2 })
	s1.Shutdown(context.Background())
	cancel1()
	if got := ran.Load(); got != 0 {
		t.Fatalf("锁被占用时任务不应执行，执行了 %d 次", got)
	}

	// 任务在运行中因 Shutdown 取消后，release 仍应收到未取消的 ctx
	locker := &fakeLocker{ok: true}
	s2, err := New(WithInflightTimeout(time.Second), WithLogger(quietLog()))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	started := make(chan struct{})
	_, err = s2.Every(time.Millisecond, func(ctx context.Context) error {
		close(started)
		<-ctx.Done()
		return nil
	}, WithImmediate(), WithLock(locker, "k"))
	if err != nil {
		t.Fatal(err)
	}
	go s2.Run(context.Background())
	<-started
	s2.Shutdown(context.Background())
	locker.mu.Lock()
	defer locker.mu.Unlock()
	if locker.releases != 1 {
		t.Fatalf("release 调用次数 = %d, want 1", locker.releases)
	}
	if locker.sawCancel {
		t.Fatal("release 不应拿到已取消的 ctx")
	}
}

func waitCond(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("条件在 2s 内未满足")
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func waitCondDeadline(t *testing.T, deadline time.Time, cond func() bool) {
	t.Helper()
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("条件在截止时间内未满足")
}
