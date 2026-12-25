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

	"github.com/deeplooplabs/ignite"
	"github.com/deeplooplabs/ignite/contrib/health"
)

func do(h http.Handler) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decode(t *testing.T, rec *httptest.ResponseRecorder) map[string]string {
	t.Helper()
	var body map[string]string
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatalf("响应体不是 JSON：%v（%s）", err, rec.Body.String())
	}
	return body
}

func blockingUnit() ignite.Unit {
	return ignite.NewUnit(
		func(ctx context.Context) error { <-ctx.Done(); return nil },
		func(ctx context.Context) error { return nil },
	)
}

func TestLivenessAlwaysOK(t *testing.T) {
	h := ignite.NewHealth()
	h.Add("bad", func(ctx context.Context) error { return errors.New("nope") })

	rec := do(health.LivenessHandler(h))
	if rec.Code != http.StatusOK {
		t.Fatalf("liveness = %d, want 200（绝不调用业务检查）", rec.Code)
	}
}

func TestReadinessStates(t *testing.T) {
	h := ignite.NewHealth()
	var fail atomic.Bool
	h.Add("dep", func(ctx context.Context) error {
		if fail.Load() {
			return errors.New("connection refused")
		}
		return nil
	})

	// starting
	rec := do(health.ReadinessHandler(h))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("starting 时 readiness = %d, want 503", rec.Code)
	}
	if got := decode(t, rec)["status"]; got != "starting" {
		t.Errorf("status = %q, want starting", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ignite.Run(ctx, []ignite.Unit{blockingUnit()},
			ignite.WithSignals(), ignite.WithHealth(h))
	}()

	deadline := time.Now().Add(time.Second)
	for h.State() != ignite.StateRunning && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if h.State() != ignite.StateRunning {
		t.Fatal("未进入 running 状态")
	}

	// running + healthy
	rec = do(health.ReadinessHandler(h))
	if rec.Code != http.StatusOK {
		t.Fatalf("healthy 时 readiness = %d, want 200", rec.Code)
	}

	// running + unhealthy
	fail.Store(true)
	rec = do(health.ReadinessHandler(h))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("unhealthy 时 readiness = %d, want 503", rec.Code)
	}
	body := decode(t, rec)
	if body["status"] != "unhealthy" || body["error"] == "" {
		t.Errorf("响应体 = %v, want status=unhealthy 且带 error", body)
	}

	// draining
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Run() = %v", err)
	}
	rec = do(health.ReadinessHandler(h))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("draining 时 readiness = %d, want 503", rec.Code)
	}
	if got := decode(t, rec)["status"]; got != "draining" {
		t.Errorf("status = %q, want draining", got)
	}
}

func TestReadinessCheckTimeout(t *testing.T) {
	h := ignite.NewHealth()
	h.Add("slow", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ignite.Run(ctx, []ignite.Unit{blockingUnit()},
			ignite.WithSignals(), ignite.WithHealth(h))
	}()
	defer func() {
		cancel()
		<-done
	}()

	deadline := time.Now().Add(time.Second)
	for h.State() != ignite.StateRunning && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	start := time.Now()
	rec := do(health.ReadinessHandler(h, health.WithCheckTimeout(50*time.Millisecond)))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("超时检查项应导致 503，实际 %d", rec.Code)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("检查超时未生效，耗时 %s", elapsed)
	}
}
