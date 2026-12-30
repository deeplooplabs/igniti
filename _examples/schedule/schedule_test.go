package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/builtin/clock"
	"github.com/deeplooplabs/igniti/contrib/schedule"
	"github.com/deeplooplabs/igniti/ignititest"
)

// spyClock 包装公开的 clock.Fake，通过公开的 clock.Clock 接口感知“定时器已注册”事件。
// 这样无需 sleep 就能在每次 After 注册之后再安全地 Advance，消除 Fake 时钟最常见的时序竞态。
type spyClock struct {
	base  *clock.Fake
	armed chan struct{}
}

func newSpyClock(base *clock.Fake) *spyClock {
	return &spyClock{base: base, armed: make(chan struct{}, 64)}
}

func (c *spyClock) Now() time.Time { return c.base.Now() }

func (c *spyClock) After(d time.Duration) <-chan time.Time {
	ch := c.base.After(d) // 先注册进 Fake 再发信号
	c.armed <- struct{}{}
	return ch
}

func TestEveryWithFakeClockNoSleep(t *testing.T) {
	fake := clock.NewFake(time.Unix(1_700_000_000, 0))
	clk := newSpyClock(fake)
	sched, err := schedule.New(schedule.WithClock(clk), schedule.WithLogger(ignititest.Logger(t)))
	if err != nil {
		t.Fatal(err)
	}

	hits := make(chan time.Time, 8)
	if _, err := sched.Every(10*time.Second, func(ctx context.Context) error {
		hits <- fake.Now()
		return nil
	}, schedule.Named("tick")); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sched.Run(ctx) }()

	for i := 1; i <= 3; i++ {
		select {
		case <-clk.armed: // 定时器已挂到 Fake 上
		case <-time.After(time.Second):
			t.Fatal("scheduler never armed timer on fake clock")
		}
		fake.Advance(10 * time.Second)
		select {
		case got := <-hits:
			wantUnix := fake.Now().Unix()
			if got.Unix() != wantUnix {
				t.Fatalf("tick %d observed time %v, want %v", i, got, fake.Now())
			}
		case <-time.After(time.Second):
			t.Fatalf("no task run after advancing 10s (iteration %d)", i)
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("scheduler Run returned %v on cancel", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("scheduler Run did not exit after cancel")
	}
}

// measurePeak 在指定时间窗口内统计任务的最大并发执行数。
func measurePeak(window time.Duration, fn schedule.TaskFunc, opts ...schedule.TaskOption) int {
	s, err := schedule.New(schedule.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	if err != nil {
		panic(err)
	}
	var active, peak atomic.Int32
	task := func(ctx context.Context) error {
		cur := active.Add(1)
		for {
			old := peak.Load()
			if cur <= old || peak.CompareAndSwap(old, cur) {
				break
			}
		}
		defer active.Add(-1)
		return fn(ctx)
	}
	if _, err := s.Every(20*time.Millisecond, task, opts...); err != nil {
		panic(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Run(ctx) }()
	time.Sleep(window)
	cancel()
	<-done
	return int(peak.Load())
}

func TestExclusiveSkipsOverlappingRuns(t *testing.T) {
	work := func(ctx context.Context) error {
		time.Sleep(80 * time.Millisecond) // 每次执行 80ms，远大于 20ms 触发间隔
		return nil
	}
	if peak := measurePeak(300*time.Millisecond, work, schedule.WithExclusive()); peak != 1 {
		t.Fatalf("with WithExclusive peak concurrency = %d, want 1", peak)
	}
	if peak := measurePeak(300*time.Millisecond, work); peak <= 1 {
		t.Fatalf("without WithExclusive peak concurrency = %d, want >1 (loop starts each tick independently)", peak)
	}
}

func TestTaskTimeoutCancelsTaskContext(t *testing.T) {
	s, err := schedule.New(schedule.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
	if err != nil {
		t.Fatal(err)
	}
	errCh := make(chan error, 1)
	if _, err := s.Every(20*time.Millisecond, func(ctx context.Context) error {
		<-ctx.Done() // 只等 ctx 取消的任务：能被 WithTaskTimeout 在 50ms 准时取消
		select {
		case errCh <- ctx.Err():
		default:
		}
		return ctx.Err()
	}, schedule.WithTaskTimeout(50*time.Millisecond)); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = s.Run(ctx) }()

	select {
	case err := <-errCh:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("task ctx err = %v, want DeadlineExceeded from WithTaskTimeout", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("task timeout did not fire")
	}
}

func TestSharedLockPreventsOverlapAcrossSchedulers(t *testing.T) {
	locker := newMemLocker()
	var inCritical, peakInCritical, totalRuns atomic.Int32

	newSched := func() *schedule.Scheduler {
		s, err := schedule.New(schedule.WithLogger(slog.New(slog.NewTextHandler(io.Discard, nil))))
		if err != nil {
			t.Fatal(err)
		}
		_, err = s.Every(15*time.Millisecond, func(ctx context.Context) error {
			cur := inCritical.Add(1)
			for {
				old := peakInCritical.Load()
				if cur <= old || peakInCritical.CompareAndSwap(old, cur) {
					break
				}
			}
			time.Sleep(40 * time.Millisecond)
			inCritical.Add(-1)
			totalRuns.Add(1)
			return nil
		}, schedule.WithLock(locker, "shared-key"))
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	s1, s2 := newSched(), newSched()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	// 两个 Scheduler 同时运行模拟两个竞争同一锁的实例。
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{s1, s2}, igniti.WithSignals(), igniti.WithLogger(ignititest.Logger(t)))
	}()

	deadline := time.Now().Add(3 * time.Second)
	for totalRuns.Load() < 4 {
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("two schedulers graceful run error: %v", err)
	}

	if runs := totalRuns.Load(); runs < 2 {
		t.Fatalf("too few lock-acquired executions (%d), lock test did not exercise tasks", runs)
	}
	if peak := peakInCritical.Load(); peak != 1 {
		t.Fatalf("peak concurrent executions inside shared lock = %d, want 1", peak)
	}
}

func TestRunStopsGracefullyOnCancel(t *testing.T) {
	em := igniti.NewEmitter()
	rec := ignititest.RecordLifecycle(em)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	cfg := defaultConfig()
	cfg.InflightTimeout = 200 * time.Millisecond
	go func() {
		done <- run(ctx, cfg, Deps{
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Locker: newMemLocker(),
		}, igniti.WithSignals(), igniti.WithEmitter(em))
	}()

	rec.Wait(t, 2*time.Second, 1) // 等 app.running，确保已过“启动前已取消快速返回”检查
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned error on graceful cancel: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not exit within timeout")
	}
}
