// Package ignititest 提供 igniti 应用的测试辅助。
//
// 它是核心的测试配套（定位类似标准库的 httptest），不是与外部系统的集成，
// 所以放在仓库根目录而不是 contrib/。
package ignititest

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
)

// runWaitTimeout 是 Run 在 t.Cleanup 取消 ctx 后等待 fn 返回的上限。
const runWaitTimeout = 30 * time.Second

// Run 在测试进程内运行 fn，并注册 t.Cleanup：测试结束时取消 ctx、等待 fn 退出。
//
// fn 应当在 ctx 取消后优雅退出并返回 nil（内部调用 igniti.Run 时天然满足）。
// 若 fn 返回非 nil 或发生 panic，t.Cleanup 会通过 t.Errorf 报出（带 panic 堆栈）。
// 因为 cleanup 会等 fn 返回，所以 fn 内部注册的日志不会打到已结束的测试上。
func Run(t testing.TB, fn func(ctx context.Context) error) {
	t.Helper()
	if fn == nil {
		t.Fatal("ignititest: fn is nil")
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runGuarded(ctx, fn) }()

	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("ignititest: run returned error: %v", err)
			}
		case <-time.After(runWaitTimeout):
			t.Errorf("ignititest: run did not return within %s after cancel", runWaitTimeout)
		}
	})
}

func runGuarded(ctx context.Context, fn func(ctx context.Context) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("ignititest: fn panicked: %v\n%s", r, debug.Stack())
		}
	}()
	return fn(ctx)
}

// Logger 返回一个接到 testing.TB 的 logger（-v 可见）。
func Logger(t testing.TB) *slog.Logger {
	return slog.New(slog.NewTextHandler(&tbWriter{t: t}, &slog.HandlerOptions{Level: slog.LevelDebug}))
}

type tbWriter struct{ t testing.TB }

func (w *tbWriter) Write(p []byte) (int, error) {
	w.t.Log(string(bytes.TrimRight(p, "\n")))
	return len(p), nil
}

// Recorder 收集生命周期事件，用于断言时序（并发安全）。
type Recorder struct {
	mu     sync.Mutex
	events []igniti.Event
}

// Events 返回一个空记录器。
func Events() *Recorder { return &Recorder{} }

// Sink 返回可传给 igniti.WithEvents 的回调。
func (r *Recorder) Sink() func(igniti.Event) {
	return func(ev igniti.Event) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.events = append(r.events, ev)
	}
}

// All 返回已收集事件的副本。
func (r *Recorder) All() []igniti.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]igniti.Event, len(r.events))
	copy(out, r.events)
	return out
}

// Kinds 返回已收集事件的类型序列。
func (r *Recorder) Kinds() []igniti.EventKind {
	all := r.All()
	kinds := make([]igniti.EventKind, len(all))
	for i, ev := range all {
		kinds[i] = ev.Kind
	}
	return kinds
}

// Wait 轮询直到收集到至少 n 个事件或超时，返回当前已收集事件的副本。
func (r *Recorder) Wait(t testing.TB, timeout time.Duration, n int) []igniti.Event {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if all := r.All(); len(all) >= n {
			return all
		}
		time.Sleep(time.Millisecond)
	}
	all := r.All()
	t.Fatalf("ignititest: only %d event(s) collected within %s, want %d", len(all), timeout, n)
	return nil
}

// Reset 清空已收集的事件。
func (r *Recorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = nil
}
