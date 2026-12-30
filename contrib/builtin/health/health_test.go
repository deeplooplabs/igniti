package health_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/builtin/health"
)

func do(h http.Handler) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

type body struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks"`
}

func decode(t *testing.T, rec *httptest.ResponseRecorder) body {
	t.Helper()
	var b body
	if err := json.Unmarshal(rec.Body.Bytes(), &b); err != nil {
		t.Fatalf("响应体不是合法 JSON：%v（%s）", err, rec.Body.String())
	}
	return b
}

func blockingUnit() igniti.Unit {
	return igniti.NewUnit(
		func(ctx context.Context) error { <-ctx.Done(); return nil },
		func(ctx context.Context) error { return nil },
	)
}

// mustReadiness 构造就绪探针；默认选项下不可能失败，失败直接判测试失败。
func mustReadiness(t *testing.T, h *igniti.Health, opts ...health.Option) http.Handler {
	t.Helper()
	hdl, err := health.ReadinessHandler(h, opts...)
	if err != nil {
		t.Fatalf("ReadinessHandler() = %v", err)
	}
	return hdl
}

func TestLivenessAlwaysOK(t *testing.T) {
	h := igniti.NewHealth()
	if err := h.Register("bad", func(ctx context.Context) error { return errors.New("nope") }); err != nil {
		t.Fatal(err)
	}

	rec := do(health.LivenessHandler(h))
	if rec.Code != http.StatusOK {
		t.Fatalf("liveness = %d, want 200（绝不调用业务检查）", rec.Code)
	}
}

func TestReadinessStates(t *testing.T) {
	h := igniti.NewHealth()
	var fail atomic.Bool
	h.Register("dep", func(ctx context.Context) error {
		if fail.Load() {
			return errors.New("connection refused")
		}
		return nil
	})
	h.Register("always-ok", func(ctx context.Context) error { return nil })

	// starting
	rec := do(mustReadiness(t, h))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("starting 时 readiness = %d, want 503", rec.Code)
	}
	if got := decode(t, rec).Status; got != "starting" {
		t.Errorf("status = %q, want starting", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{blockingUnit()},
			igniti.WithSignals(), igniti.WithHealth(h))
	}()

	deadline := time.Now().Add(time.Second)
	for h.State() != igniti.StateRunning && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if h.State() != igniti.StateRunning {
		t.Fatal("未进入 running 状态")
	}

	// running + healthy：checks 里两项都是 "ok"
	rec = do(mustReadiness(t, h))
	b := decode(t, rec)
	if rec.Code != http.StatusOK || b.Status != "ok" || b.Checks["dep"] != "ok" || b.Checks["always-ok"] != "ok" {
		t.Fatalf("healthy readiness = %d %v, want 200 ok 且逐项 checks 为 ok", rec.Code, b)
	}

	// running + unhealthy：失败项显示原因，通过项仍显示 ok
	fail.Store(true)
	rec = do(mustReadiness(t, h))
	b = decode(t, rec)
	if rec.Code != http.StatusServiceUnavailable || b.Status != "unhealthy" {
		t.Fatalf("unhealthy readiness = %d %v, want 503 unhealthy", rec.Code, b)
	}
	if b.Checks["dep"] != "connection refused" || b.Checks["always-ok"] != "ok" {
		t.Errorf("checks 内容不符预期：%v", b.Checks)
	}

	// draining
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v", err)
	}
	rec = do(mustReadiness(t, h))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("draining 时 readiness = %d, want 503", rec.Code)
	}
	if got := decode(t, rec).Status; got != "draining" {
		t.Errorf("status = %q, want draining", got)
	}
}

func TestReadinessCheckTimeout(t *testing.T) {
	h := igniti.NewHealth()
	h.Register("slow", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{blockingUnit()},
			igniti.WithSignals(), igniti.WithHealth(h))
	}()
	defer func() {
		cancel()
		<-done
	}()

	deadline := time.Now().Add(time.Second)
	for h.State() != igniti.StateRunning && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	start := time.Now()
	rec := do(mustReadiness(t, h, health.WithCheckTimeout(50*time.Millisecond)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("超时检查项应导致 503，实际 %d", rec.Code)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("检查超时未生效，耗时 %s", elapsed)
	}
}

func TestReadinessCheckIgnoresContextStillBounded(t *testing.T) {
	h := igniti.NewHealth()
	release := make(chan struct{})
	defer close(release) // 清理测试 goroutine
	// 故意写一个完全无视 ctx 的坏检查项
	h.Register("stuck-dep", func(ctx context.Context) error {
		<-release
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{blockingUnit()},
			igniti.WithSignals(), igniti.WithHealth(h))
	}()
	defer func() {
		cancel()
		<-done
	}()

	deadline := time.Now().Add(time.Second)
	for h.State() != igniti.StateRunning && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	start := time.Now()
	rec := do(mustReadiness(t, h, health.WithCheckTimeout(30*time.Millisecond)))
	elapsed := time.Since(start)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("卡死检查项应导致 503，实际 %d", rec.Code)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("检查项无视 ctx 时 handler 仍应按预算返回，实际耗时 %s", elapsed)
	}
	b := decode(t, rec)
	if b.Status != "unhealthy" || b.Checks["stuck-dep"] == "" || b.Checks["stuck-dep"] == "ok" {
		t.Fatalf("超时项应在 checks 中体现错误，实际 %v", b)
	}
}
