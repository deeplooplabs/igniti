package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/ignititest"
)

// traceLog 并发安全地记录步骤顺序。
type traceLog struct {
	mu    sync.Mutex
	steps []string
	ch    chan string
}

func newTraceLog() *traceLog { return &traceLog{ch: make(chan string, 256)} }

func (l *traceLog) add(s string) {
	l.mu.Lock()
	l.steps = append(l.steps, s)
	l.mu.Unlock()
	select {
	case l.ch <- s:
	default:
	}
}

func (l *traceLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, len(l.steps))
	copy(out, l.steps)
	return out
}

func (l *traceLog) indexOf(step string) int {
	for i, s := range l.snapshot() {
		if s == step {
			return i
		}
	}
	return -1
}

func waitForStep(t *testing.T, ch <-chan string, want string) {
	t.Helper()
	timeout := time.After(3 * time.Second)
	for {
		select {
		case s := <-ch:
			if s == want {
				return
			}
		case <-timeout:
			t.Fatalf("timed out waiting for step %q", want)
		}
	}
}

func TestNaturalCompletionDoesNotStopOthers(t *testing.T) {
	trace := newTraceLog()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	done := make(chan error, 1)
	cfg := Config{TickEvery: 15 * time.Millisecond, DrainWait: 30 * time.Millisecond}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() {
		done <- run(ctx, cfg, logger, Hooks{Step: trace.add}, igniti.WithSignals())
	}()

	// 等一次性迁移任务自然完成。
	waitForStep(t, trace.ch, "migrate:done")
	ticksAfterMigrate := 0
	deadline := time.After(2 * time.Second)
	for ticksAfterMigrate < 3 {
		select {
		case s := <-trace.ch:
			if s == "worker:tick" {
				ticksAfterMigrate++
			}
		case <-deadline:
			t.Fatal("migrate returning nil wrongly stopped the worker")
		}
	}

	// 外部 ctx 取消（等价于收到 SIGINT/SIGTERM）：返回 nil。
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("graceful shutdown returned error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("run did not return after cancel")
	}

	// 顺序契约：drain 在 unit 停止之前；Closer 在所有 Shutdown 之后；LIFO 先关 cache 后关 db。
	idxDrain := trace.indexOf("drain:deregister")
	idxShutdown := trace.indexOf("worker:down:done")
	idxCloseCache := trace.indexOf("close:cache")
	idxCloseDB := trace.indexOf("close:db")
	if idxDrain < 0 || idxShutdown < 0 || idxCloseCache < 0 || idxCloseDB < 0 {
		t.Fatalf("missing expected steps in trace: %v", trace.snapshot())
	}
	if !(idxDrain < idxShutdown && idxShutdown < idxCloseCache && idxCloseCache < idxCloseDB) {
		t.Fatalf("unexpected order: drain=%d shutdown=%d cache=%d db=%d (steps=%v)",
			idxDrain, idxShutdown, idxCloseCache, idxCloseDB, trace.snapshot())
	}
}

func TestFailFastSkipsDrainButStillShutsDownAndCloses(t *testing.T) {
	trace := newTraceLog()
	causeCh := make(chan error, 1)
	cfg := Config{TickEvery: 10 * time.Millisecond, DrainWait: 200 * time.Millisecond, FailAfter: 50 * time.Millisecond}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	// 父 ctx 不取消：关停完全由 flaky Unit 的失败触发。
	err := run(context.Background(), cfg, logger, Hooks{Step: trace.add, CauseCh: causeCh}, igniti.WithSignals())
	if !errors.Is(err, ErrUpstreamDown) {
		t.Fatalf("run error = %v, want wrapping ErrUpstreamDown", err)
	}

	// 异常失败跳过 drain（不重跑摘流窗口白等 200ms），但 Shutdown 与 Closers 照常执行。
	if trace.indexOf("drain:deregister") != -1 {
		t.Fatalf("drain must be skipped on failure, got trace: %v", trace.snapshot())
	}
	idxShutdown := trace.indexOf("worker:down:done")
	idxCloseCache := trace.indexOf("close:cache")
	idxCloseDB := trace.indexOf("close:db")
	if idxShutdown < 0 || !(idxShutdown < idxCloseCache && idxCloseCache < idxCloseDB) {
		t.Fatalf("Shutdown and Closers must still run after failure: %v", trace.snapshot())
	}

	// workCtx 的取消原因透传了触发失败的错误。
	select {
	case cause := <-causeCh:
		if !errors.Is(cause, ErrUpstreamDown) {
			t.Fatalf("worker observed cause = %v, want ErrUpstreamDown", cause)
		}
	case <-time.After(time.Second):
		t.Fatal("worker never observed workCtx cause")
	}
}

func TestCustomCancelCauseReadableAndReflectedInRunResult(t *testing.T) {
	trace := newTraceLog()
	causeCh := make(chan error, 1)
	ctx, cancel := context.WithCancelCause(context.Background())
	defer cancel(nil)

	errMaintenance := errors.New("rolling restart maintenance")
	done := make(chan error, 1)
	cfg := Config{TickEvery: 20 * time.Millisecond, DrainWait: 10 * time.Millisecond}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	go func() {
		done <- run(ctx, cfg, logger, Hooks{Step: trace.add, CauseCh: causeCh}, igniti.WithSignals())
	}()

	waitForStep(t, trace.ch, "worker:start")
	cancel(errMaintenance)

	select {
	case err := <-done:
		// 非 context.Canceled 的自定义优雅关停原因会计入 Run 返回值，方便直接决定进程退出码。
		if !errors.Is(err, errMaintenance) {
			t.Fatalf("run error = %v, want wrapping errMaintenance", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("run did not return after custom cause cancel")
	}

	select {
	case cause := <-causeCh:
		if !errors.Is(cause, errMaintenance) {
			t.Fatalf("context.Cause(workCtx) = %v, want errMaintenance", cause)
		}
	default:
		t.Fatal("worker did not report context.Cause")
	}
	// 自定义 cause 仍属优雅触发，drain 照跑。
	if trace.indexOf("drain:deregister") < 0 {
		t.Fatalf("custom cause cancel is graceful, drain should run: %v", trace.snapshot())
	}
}

func TestEventsWithIgnititest(t *testing.T) {
	em := igniti.NewEmitter()
	rec := ignititest.RecordLifecycle(em)
	cfg := Config{TickEvery: 50 * time.Millisecond, DrainWait: 0}

	// ignititest.Run 适合"运行期做断言、测试结束时自动取消并断言 Run 干净退出（返回 nil）"的场景。
	ignititest.Run(t, func(ctx context.Context) error {
		return run(ctx, cfg, ignititest.Logger(t), Hooks{},
			igniti.WithSignals(), // 显式关闭信号监听，避免测试进程劫持/响应外部信号
			igniti.WithEmitter(em),
		)
	})

	// 契约保证：app.starting 第一个发出，随后主 goroutine 按 units 切片顺序同步发 unit.up_invoking。
	// 订阅回调串行执行；Wait 到 3 条即可确定性断言。
	rec.Wait(t, 2*time.Second, 3)
	kinds := rec.Kinds()
	if kinds[0] != em.AppStarting().Kind() {
		t.Fatalf("first event kind = %v, want %s", kinds[0], em.AppStarting().Kind())
	}
	starts := ignititest.Of(rec, em.UnitUpInvoking())
	if len(starts) < 2 {
		t.Fatalf("unit.up_invoking events = %d, want at least 2", len(starts))
	}
	if starts[0].Unit != "migrate" {
		t.Fatalf("first unit.up_invoking = %+v, want migrate", starts[0])
	}
	if starts[1].Unit != "worker" {
		t.Fatalf("second unit.up_invoking = %+v, want worker", starts[1])
	}
}
