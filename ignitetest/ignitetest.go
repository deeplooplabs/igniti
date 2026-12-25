// Package ignitetest 提供 ignite 应用的测试辅助。
//
// 它是核心的测试配套（定位类似标准库的 httptest），不是与外部系统的集成，
// 所以放在仓库根目录而不是 contrib/。
package ignitetest

import (
	"bytes"
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite"
)

// Run 在测试进程内运行 fn。fn 应当在内部调用 ignite.Run，并在 ctx 取消时优雅退出。
//
// t.Cleanup 里取消 ctx 并等待 fn 返回；返回非 nil 则 t.Errorf。
// 因为 cleanup 会等 fn 返回，所以 fn 内部注册的日志不会打到已结束的测试上。
func Run(t testing.TB, fn func(ctx context.Context) error) {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- fn(ctx) }()

	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Errorf("ignitetest: run returned error: %v", err)
			}
		case <-time.After(30 * time.Second):
			t.Errorf("ignitetest: run did not return within 30s after cancel")
		}
	})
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

// Recorder 收集生命周期事件，用于断言时序。
type Recorder struct {
	mu     sync.Mutex
	events []ignite.Event
}

// Events 返回一个空记录器。
func Events() *Recorder { return &Recorder{} }

// Sink 返回可传给 ignite.WithEvents 的回调。
func (r *Recorder) Sink() func(ignite.Event) {
	return func(ev ignite.Event) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.events = append(r.events, ev)
	}
}

// All 返回已收集事件的副本。
func (r *Recorder) All() []ignite.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]ignite.Event, len(r.events))
	copy(out, r.events)
	return out
}

// Kinds 返回已收集事件的类型序列。
func (r *Recorder) Kinds() []ignite.EventKind {
	all := r.All()
	kinds := make([]ignite.EventKind, len(all))
	for i, ev := range all {
		kinds[i] = ev.Kind
	}
	return kinds
}

// Wait 轮询直到收集到至少 n 个事件或超时。
func (r *Recorder) Wait(t testing.TB, timeout time.Duration, n int) []ignite.Event {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if all := r.All(); len(all) >= n {
			return all
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("ignitetest: only %d event(s) collected within %s, want %d", len(r.All()), timeout, n)
	return nil
}

// Reset 清空已收集的事件。
func (r *Recorder) Reset() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = nil
}
