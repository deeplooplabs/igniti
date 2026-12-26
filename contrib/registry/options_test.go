package registry

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

var testInst = Instance{ID: "1", Name: "svc", Addr: "127.0.0.1:80"}

func TestWithHeartbeatTimeout(t *testing.T) {
	// 未传 → 默认 5s
	r, err := NewRegistrar(nil, testInst)
	if err != nil {
		t.Fatalf("NewRegistrar() = %v", err)
	}
	if r.hbTimeout != 5*time.Second {
		t.Fatalf("默认 heartbeat timeout = %s, want 5s", r.hbTimeout)
	}

	// 0 = 零预算，生效
	r0, err := NewRegistrar(nil, testInst, WithHeartbeatTimeout(0))
	if err != nil {
		t.Fatalf("NewRegistrar(WithHeartbeatTimeout(0)) = %v", err)
	}
	if r0.hbTimeout != 0 {
		t.Fatalf("heartbeat timeout = %s, want 0", r0.hbTimeout)
	}

	// 负数 → 非法，NewRegistrar 报错
	_, err = NewRegistrar(nil, testInst, WithHeartbeatTimeout(-time.Second))
	if err == nil || !strings.Contains(err.Error(), "registry: heartbeat timeout must not be negative, got -1s") {
		t.Fatalf("NewRegistrar(WithHeartbeatTimeout(-1s)) = %v, want 负数报错", err)
	}
}

func TestWithHeartbeatInterval(t *testing.T) {
	// 未传 → 0 = 不主动发心跳
	r, err := NewRegistrar(nil, testInst)
	if err != nil {
		t.Fatalf("NewRegistrar() = %v", err)
	}
	if r.hbInterval != 0 {
		t.Fatalf("默认 heartbeat interval = %s, want 0", r.hbInterval)
	}

	// 0 合法（不主动发心跳）
	r0, err := NewRegistrar(nil, testInst, WithHeartbeatInterval(0))
	if err != nil {
		t.Fatalf("NewRegistrar(WithHeartbeatInterval(0)) = %v", err)
	}
	if r0.hbInterval != 0 {
		t.Fatalf("heartbeat interval = %s, want 0", r0.hbInterval)
	}

	// 正数生效
	rp, err := NewRegistrar(nil, testInst, WithHeartbeatInterval(time.Second))
	if err != nil {
		t.Fatalf("NewRegistrar(WithHeartbeatInterval(1s)) = %v", err)
	}
	if rp.hbInterval != time.Second {
		t.Fatalf("heartbeat interval = %s, want 1s", rp.hbInterval)
	}

	// 负数 → 非法，NewRegistrar 报错
	_, err = NewRegistrar(nil, testInst, WithHeartbeatInterval(-time.Second))
	if err == nil || !strings.Contains(err.Error(), "registry: heartbeat interval must not be negative, got -1s") {
		t.Fatalf("NewRegistrar(WithHeartbeatInterval(-1s)) = %v, want 负数报错", err)
	}
}

func TestWithLoggerDefaultsToSlogDefault(t *testing.T) {
	// 未传
	r, err := NewRegistrar(nil, testInst)
	if err != nil {
		t.Fatalf("NewRegistrar() = %v", err)
	}
	if r.log != slog.Default() {
		t.Fatal("未传 WithLogger 时应使用 slog.Default()")
	}
	// 显式 nil
	r2, err := NewRegistrar(nil, testInst, WithLogger(nil))
	if err != nil {
		t.Fatalf("NewRegistrar(WithLogger(nil)) = %v", err)
	}
	if r2.log != slog.Default() {
		t.Fatal("WithLogger(nil) 时应使用 slog.Default()")
	}
}
