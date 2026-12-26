package cluster

import (
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func noopTerm(context.Context) error { return nil }

func TestWithLeaseTTL(t *testing.T) {
	// 未传 → 默认 15s，续期间隔默认 TTL/3
	s, err := NewSingleton("job", nil, noopTerm)
	if err != nil {
		t.Fatalf("NewSingleton() = %v", err)
	}
	if s.ttl != 15*time.Second {
		t.Fatalf("默认 lease ttl = %s, want 15s", s.ttl)
	}
	if s.renewEvery != 5*time.Second {
		t.Fatalf("默认 renew interval = %s, want 5s (TTL/3)", s.renewEvery)
	}

	// 0 → 非法，NewSingleton 报错
	_, err = NewSingleton("job", nil, noopTerm, WithLeaseTTL(0))
	if err == nil || !strings.Contains(err.Error(), "cluster: lease ttl must be > 0, got 0s") {
		t.Fatalf("NewSingleton(WithLeaseTTL(0)) = %v, want ttl 报错", err)
	}

	// 负数 → 非法，NewSingleton 报错
	_, err = NewSingleton("job", nil, noopTerm, WithLeaseTTL(-time.Second))
	if err == nil || !strings.Contains(err.Error(), "cluster: lease ttl must be > 0, got -1s") {
		t.Fatalf("NewSingleton(WithLeaseTTL(-1s)) = %v, want ttl 报错", err)
	}
}

func TestWithRenewInterval(t *testing.T) {
	// 显式 > 0 生效（不折叠成 TTL/3）
	s, err := NewSingleton("job", nil, noopTerm, WithRenewInterval(time.Second))
	if err != nil {
		t.Fatalf("NewSingleton() = %v", err)
	}
	if s.renewEvery != time.Second {
		t.Fatalf("renew interval = %s, want 1s", s.renewEvery)
	}

	// 显式 0 → 非法（区别于未传的默认 TTL/3）
	_, err = NewSingleton("job", nil, noopTerm, WithRenewInterval(0))
	if err == nil || !strings.Contains(err.Error(), "cluster: renew interval must be > 0, got 0s") {
		t.Fatalf("NewSingleton(WithRenewInterval(0)) = %v, want renew interval 报错", err)
	}

	// 显式负数 → 非法
	_, err = NewSingleton("job", nil, noopTerm, WithRenewInterval(-time.Second))
	if err == nil || !strings.Contains(err.Error(), "cluster: renew interval must be > 0, got -1s") {
		t.Fatalf("NewSingleton(WithRenewInterval(-1s)) = %v, want renew interval 报错", err)
	}
}

func TestWithRetryInterval(t *testing.T) {
	// 未传 → 默认 50ms
	e, err := NewMemoryElector()
	if err != nil {
		t.Fatalf("NewMemoryElector() = %v", err)
	}
	if e.retry != 50*time.Millisecond {
		t.Fatalf("默认 retry interval = %s, want 50ms", e.retry)
	}

	// 0 → 非法
	_, err = NewMemoryElector(WithRetryInterval(0))
	if err == nil || !strings.Contains(err.Error(), "cluster: retry interval must be > 0, got 0s") {
		t.Fatalf("NewMemoryElector(WithRetryInterval(0)) = %v, want retry interval 报错", err)
	}

	// 负数 → 非法
	_, err = NewMemoryElector(WithRetryInterval(-time.Second))
	if err == nil || !strings.Contains(err.Error(), "cluster: retry interval must be > 0, got -1s") {
		t.Fatalf("NewMemoryElector(WithRetryInterval(-1s)) = %v, want retry interval 报错", err)
	}
}

func TestWithLoggerDefaultsToSlogDefault(t *testing.T) {
	// 未传
	s, err := NewSingleton("job", nil, noopTerm)
	if err != nil {
		t.Fatalf("NewSingleton() = %v", err)
	}
	if s.log != slog.Default() {
		t.Fatal("未传 WithLogger 时应使用 slog.Default()")
	}
	// 显式 nil
	s2, err := NewSingleton("job", nil, noopTerm, WithLogger(nil))
	if err != nil {
		t.Fatalf("NewSingleton(WithLogger(nil)) = %v", err)
	}
	if s2.log != slog.Default() {
		t.Fatal("WithLogger(nil) 时应使用 slog.Default()")
	}
}
