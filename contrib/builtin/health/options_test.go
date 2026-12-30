package health_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/builtin/health"
)

// waitRunning 用 igniti.Run 把 Health 推到 StateRunning（探针只有 running 态才会执行检查项）。
func waitRunning(t *testing.T, h *igniti.Health) (cancel func(), wait func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- igniti.Run(ctx, []igniti.Unit{blockingUnit()},
			igniti.WithSignals(), igniti.WithHealth(h))
	}()
	deadline := time.Now().Add(2 * time.Second)
	for h.State() != igniti.StateRunning && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if h.State() != igniti.StateRunning {
		cancel()
		t.Fatal("未进入 running 状态")
	}
	return cancel, func() {
		cancel()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Error("Run 未在取消后退出")
		}
	}
}

// 卡死到 ctx 取消的检查项：预算生效时它会拖满预算（或立刻以 ctx 错误收场）。
func stuckCheck(t *testing.T, h *igniti.Health) {
	t.Helper()
	if err := h.Register("stuck", func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	}); err != nil {
		t.Fatalf("Health.Register() = %v", err)
	}
}

func TestReadinessHandler_NegativeCheckTimeoutIsError(t *testing.T) {
	hdl, err := health.ReadinessHandler(igniti.NewHealth(), health.WithCheckTimeout(-time.Second))
	if err == nil {
		t.Fatal("ReadinessHandler(负数预算) = nil error, want error")
	}
	if hdl != nil {
		t.Errorf("错误时 handler = %v, want nil", hdl)
	}
	const want = "health: check timeout must not be negative, got -1s"
	if err.Error() != want {
		t.Errorf("err = %q, want %q", err.Error(), want)
	}
}

func TestReadinessHandler_ZeroCheckTimeoutIsZeroBudget(t *testing.T) {
	h := igniti.NewHealth()
	stuckCheck(t, h)
	_, wait := waitRunning(t, h)
	defer wait()

	start := time.Now()
	rec := do(mustReadiness(t, h, health.WithCheckTimeout(0)))
	elapsed := time.Since(start)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("零预算 + 卡死检查项 = %d, want 503", rec.Code)
	}
	b := decode(t, rec)
	if b.Status != "unhealthy" || !strings.Contains(b.Checks["stuck"], "deadline exceeded") {
		t.Fatalf("零预算应立刻以 deadline exceeded 收场，实际 %v", b)
	}
	if elapsed > 500*time.Millisecond {
		t.Errorf("零预算应立即返回，实际耗时 %s", elapsed)
	}
}

func TestReadinessHandler_DefaultCheckTimeoutIsTwoSeconds(t *testing.T) {
	h := igniti.NewHealth()
	if health.DefaultCheckTimeout != 2*time.Second {
		t.Fatalf("DefaultCheckTimeout = %v, want 2s", health.DefaultCheckTimeout)
	}
	stuckCheck(t, h)
	_, wait := waitRunning(t, h)
	defer wait()

	start := time.Now()
	rec := do(mustReadiness(t, h)) // 未传选项：默认 2s 预算
	elapsed := time.Since(start)

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("默认预算 + 卡死检查项 = %d, want 503", rec.Code)
	}
	if elapsed < 1500*time.Millisecond || elapsed > 3500*time.Millisecond {
		t.Errorf("未传选项应使用默认 2s 预算，实际耗时 %s", elapsed)
	}
}
