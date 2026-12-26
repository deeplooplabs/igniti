package schedule

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// captureHandler 捕获日志记录供断言。
type captureHandler struct {
	mu      sync.Mutex
	records []slog.Record
}

func (h *captureHandler) Enabled(context.Context, slog.Level) bool { return true }

func (h *captureHandler) Handle(_ context.Context, r slog.Record) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.records = append(h.records, r)
	return nil
}

func (h *captureHandler) WithAttrs([]slog.Attr) slog.Handler { return h }

func (h *captureHandler) WithGroup(string) slog.Handler { return h }

func (h *captureHandler) has(msg string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, r := range h.records {
		if r.Message == msg {
			return true
		}
	}
	return false
}

func TestWithInflightTimeout(t *testing.T) {
	// 未传 → 默认 5s
	s, err := New()
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	if s.inflightTimeout != 5*time.Second {
		t.Fatalf("默认 inflight timeout = %s, want 5s", s.inflightTimeout)
	}

	// 0 → 零预算生效
	s0, err := New(WithInflightTimeout(0))
	if err != nil {
		t.Fatalf("New(WithInflightTimeout(0)) = %v", err)
	}
	if s0.inflightTimeout != 0 {
		t.Fatalf("inflight timeout = %s, want 0", s0.inflightTimeout)
	}

	// 负数 → New 返回错误
	_, err = New(WithInflightTimeout(-time.Second))
	if err == nil || !strings.Contains(err.Error(), "schedule: inflight timeout must not be negative, got -1s") {
		t.Fatalf("New(WithInflightTimeout(-1s)) = %v, want 负数报错", err)
	}
}

func TestWithTaskTimeout(t *testing.T) {
	s, err := New()
	if err != nil {
		t.Fatalf("New() = %v", err)
	}

	// 0 生效为无超时（保持默认零值语义）
	id, err := s.Every(time.Minute, func(ctx context.Context) error { return nil }, WithTaskTimeout(0))
	if err != nil {
		t.Fatalf("Every() = %v", err)
	}
	s.mu.Lock()
	e := s.tasks[id]
	s.mu.Unlock()
	if e.timeout != 0 {
		t.Fatalf("task timeout = %s, want 0", e.timeout)
	}

	// 负数 → Add 返回错误
	s2, err := New()
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	_, err = s2.Every(time.Minute, func(ctx context.Context) error { return nil }, WithTaskTimeout(-time.Second))
	if err == nil || !strings.Contains(err.Error(), "schedule: task timeout must not be negative, got -1s") {
		t.Fatalf("Every(WithTaskTimeout(-1s)) = %v, want 负数报错", err)
	}
}

func TestWithLoggerDefaultsToSlogDefault(t *testing.T) {
	// 未传
	s, err := New()
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	if s.log != slog.Default() {
		t.Fatal("未传 WithLogger 时应使用 slog.Default()")
	}
	// 显式 nil
	s2, err := New(WithLogger(nil))
	if err != nil {
		t.Fatalf("New(WithLogger(nil)) = %v", err)
	}
	if s2.log != slog.Default() {
		t.Fatal("WithLogger(nil) 时应使用 slog.Default()")
	}
}

func TestRunTwiceReturnsError(t *testing.T) {
	s, err := New(WithInflightTimeout(time.Second))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	if _, err := s.Every(time.Minute, func(ctx context.Context) error { return nil }); err != nil {
		t.Fatalf("Every() = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(ctx) }()
	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("首次 Run() = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("首次 Run 未返回")
	}

	err = s.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "Run called more than once") {
		t.Fatalf("第二次 Run() = %v, want 重复 Run 报错", err)
	}
}

func TestShutdownBeforeRunThenRunTwice(t *testing.T) {
	s, err := New()
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	if err := s.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
	// Shutdown → Run：正常收尾返回 nil
	if err := s.Run(context.Background()); err != nil {
		t.Fatalf("Shutdown 后首次 Run() = %v", err)
	}
	// Shutdown → Run → Run：第二次 Run 返回错误而不是 panic
	err = s.Run(context.Background())
	if err == nil || !strings.Contains(err.Error(), "Run called more than once") {
		t.Fatalf("Shutdown → Run → Run 的第二次 Run() = %v, want 重复 Run 报错", err)
	}
}

// panicSchedule 在 Next 里 panic 的自定义 Schedule。
type panicSchedule struct{}

func (panicSchedule) Next(time.Time) time.Time { panic("boom next") }

func TestScheduleNextPanicDoesNotCrashRun(t *testing.T) {
	h := &captureHandler{}
	s, err := New(WithLogger(slog.New(h)), WithInflightTimeout(2*time.Second))
	if err != nil {
		t.Fatalf("New() = %v", err)
	}
	// 在 Next 里 panic 的任务：loop recover 后退出，不影响其他任务
	if _, err := s.Add(panicSchedule{}, func(ctx context.Context) error { return nil }, Named("panicky")); err != nil {
		t.Fatalf("Add() = %v", err)
	}
	var ran atomic.Int32
	if _, err := s.Every(5*time.Millisecond, func(ctx context.Context) error {
		ran.Add(1)
		return nil
	}, Named("healthy")); err != nil {
		t.Fatalf("Every() = %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runDone := make(chan error, 1)
	go func() { runDone <- s.Run(ctx) }()

	// 等 panic 日志出现（panic 已被 recover）
	deadline := time.Now().Add(2 * time.Second)
	for !h.has("schedule: schedule panicked") {
		if time.Now().After(deadline) {
			t.Fatal("未捕获到 schedule panicked 日志")
		}
		time.Sleep(time.Millisecond)
	}

	// 其他任务不受影响：panic 后 healthy 任务仍在继续执行
	base := ran.Load()
	deadline = time.Now().Add(2 * time.Second)
	for ran.Load() == base {
		if time.Now().After(deadline) {
			t.Fatal("panic 后其他任务未继续执行")
		}
		time.Sleep(time.Millisecond)
	}

	cancel()
	select {
	case err := <-runDone:
		if err != nil {
			t.Fatalf("Run() = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run 未返回")
	}
}
