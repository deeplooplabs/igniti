package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/contrib/builtin/clock"
	"github.com/deeplooplabs/orbit/contrib/builtin/health"
	"github.com/deeplooplabs/orbit/orbittest"
)

// 范式 1：用公开 clock.Fake 测时间逻辑，全程零 sleep 赌时间。
// 关键同步点：OnArmed 在 After 注册之后触发，测试先等 OnArmed 再 Advance，绝不产生"先推进时间后注册定时器"的竞态。
func TestHeartbeatWithFakeClock(t *testing.T) {
	fclk := clock.NewFake(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	armed := make(chan struct{}, 8)
	beats := make(chan struct{}, 8)

	deps := Deps{
		Clock:   fclk,
		Logger:  orbittest.Logger(t), // 日志接到 t.Log：go test -v 可见，且与普通测试并行互不污染
		OnArmed: func() { armed <- struct{}{} },
		OnBeat:  func() { beats <- struct{}{} },
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, Config{Interval: time.Second}, deps, orbit.WithSignals(), orbit.WithLogger(deps.Logger))
	}()

	for i := 1; i <= 3; i++ {
		select {
		case <-armed:
		case <-time.After(time.Second):
			t.Fatal("heartbeat timer was not armed")
		}
		fclk.Advance(time.Second)
		select {
		case <-beats:
		case <-time.After(time.Second):
			t.Fatalf("expected heartbeat #%d after advancing 1s", i)
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned error after cancel: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("run did not exit after cancel")
	}
}

// 范式 2：用 httptest + 同一 *orbit.Health 测探针状态机，不用真的监听端口。
// 同时演示 orbittest.Run 的经典定位：测试期间断言运行状态，测试结束自动取消并断言优雅退出返回 nil。
func TestHealthStatesWithHttptest(t *testing.T) {
	h := orbit.NewHealth()
	var backendDown atomic.Bool
	readiness, err := health.ReadinessHandler(h) // 默认选项下不可能失败
	if err != nil {
		t.Fatalf("ReadinessHandler() = %v", err)
	}
	liveness := health.LivenessHandler(h)

	// 未运行前：StateStarting → readiness 503，liveness 恒 200。
	assertProbe(t, readiness, http.StatusServiceUnavailable, "starting", "")
	assertProbe(t, liveness, http.StatusOK, "", "")

	em := orbit.NewEmitter()
	rec := orbittest.RecordLifecycle(em)
	orbittest.Run(t, func(ctx context.Context) error {
		return run(ctx, Config{Interval: time.Hour}, Deps{
			Health: h,
			Clock:  clock.Real(), // 本测试 Interval=1h 不会触发心跳
			Check: func(ctx context.Context) error {
				if backendDown.Load() {
					return errors.New("backend unreachable")
				}
				return nil
			},
			Logger: orbittest.Logger(t),
		}, orbit.WithSignals(), orbit.WithEmitter(em))
	})

	// 框架在发 app.starting 之前已把 Health 置为 StateRunning，因此等到事件后状态是确定的。
	rec.Wait(t, 2*time.Second, 1)
	assertProbe(t, readiness, http.StatusOK, "ok", "backend")

	// 业务依赖故障：readiness 变 503 并列出失败项，但 liveness 仍 200（避免下游抖动引发重启风暴）。
	backendDown.Store(true)
	assertProbe(t, readiness, http.StatusServiceUnavailable, "", "backend")
	assertProbe(t, liveness, http.StatusOK, "", "")
}

// 范式 3：需要断言"关停之后"的最终状态（LIFO 顺序、收尾结果）时，自己持有 ctx/cancel 和 done channel。
// 原因：orbittest.Run 的 cancel 发生在 t.Cleanup 里（即测试函数体结束之后），测试函数体内拿不到停机后的状态。
func TestPostShutdownOrderWithExplicitCtx(t *testing.T) {
	var (
		mu    sync.Mutex
		steps []string
	)
	appendStep := func(s string) {
		mu.Lock()
		steps = append(steps, s)
		mu.Unlock()
	}

	em := orbit.NewEmitter()
	evRec := orbittest.RecordLifecycle(em)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, Config{Interval: time.Hour}, Deps{
			Clock:  clock.Real(),
			Logger: orbittest.Logger(t),
			Drain:  func(context.Context) error { appendStep("drain"); return nil },
			Closers: []orbit.Closer{
				orbit.CloseFunc(func(context.Context) error { appendStep("close:first"); return nil }),
				orbit.CloseFunc(func(context.Context) error { appendStep("close:second"); return nil }),
			},
		}, orbit.WithSignals(), orbit.WithEmitter(em))
	}()

	// 必须等 app.starting 之后再取消：orbit.Run 对"进入时 ctx 已取消"会快速返回 ctx.Err()（不启动服务、不跑 drain/closers）。
	evRec.Wait(t, 2*time.Second, 1)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not exit")
	}

	mu.Lock()
	got := append([]string(nil), steps...)
	mu.Unlock()
	want := []string{"drain", "close:second", "close:first"} // drain 在前；Closer LIFO：后注册的 close:second 先关
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("steps = %v, want %v", got, want)
	}

	kinds := evRec.Kinds()
	if len(kinds) == 0 || kinds[len(kinds)-1] != em.AppClosing().Kind() {
		t.Fatalf("last event must be app.closing, got kinds: %v", kinds)
	}
}

// 范式 4：预期返回错误/panic 的测试直接调用 run 断言返回值，不要套 orbittest.Run（它会把非 nil error 当成测试失败报错）。
func TestExpectedFailureAndPanicContained(t *testing.T) {
	errBoom := errors.New("dependency permanently broken")

	t.Run("error", func(t *testing.T) {
		err := run(context.Background(), Config{Interval: time.Hour}, Deps{
			Clock:  clock.Real(),
			Logger: orbittest.Logger(t),
			ExtraUnits: []orbit.Unit{
				orbit.Named("broken", orbit.UnitFunc(func(context.Context) error { return errBoom })),
			},
		}, orbit.WithSignals())
		if !errors.Is(err, errBoom) || !strings.Contains(err.Error(), "broken") {
			t.Fatalf("run error = %v, want wrapping errBoom and unit name", err)
		}
	})

	t.Run("panic", func(t *testing.T) {
		// 单个 Unit panic 不会崩掉宿主测试进程：内核 recover 成带堆栈的错误并触发全应用关停。
		err := run(context.Background(), Config{Interval: time.Hour}, Deps{
			Clock:  clock.Real(),
			Logger: orbittest.Logger(t),
			ExtraUnits: []orbit.Unit{
				orbit.Named("panicker", orbit.UnitFunc(func(context.Context) error { panic("kaboom") })),
			},
		}, orbit.WithSignals())
		if err == nil || !strings.Contains(err.Error(), "kaboom") {
			t.Fatalf("expected recovered panic error containing kaboom, got: %v", err)
		}
	})
}

// 范式 5：没有全局状态，测试可以放心 t.Parallel()，无需保存/恢复全局 logger 或全局容器的样板代码。
func TestParallelSafeWithoutGlobalRestores(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"a", "b"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			fclk := clock.NewFake(time.Unix(0, 0))
			armed := make(chan struct{}, 4)
			orbittest.Run(t, func(ctx context.Context) error {
				return run(ctx, Config{Interval: time.Minute}, Deps{
					Clock:   fclk,
					Logger:  orbittest.Logger(t),
					OnArmed: func() { armed <- struct{}{} },
				}, orbit.WithSignals(), orbit.WithLogger(orbittest.Logger(t)))
			})
			select {
			case <-armed: // 确认定时器已在各自的 Fake 时钟上注册
			case <-time.After(time.Second):
				t.Fatal("timer not armed")
			}
		})
	}
}

func assertProbe(t *testing.T, h http.Handler, wantCode int, wantStatusPart, wantCheckKey string) {
	t.Helper()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest(http.MethodGet, "/", nil))
	if rr.Code != wantCode {
		t.Fatalf("probe status = %d (%s), want %d", rr.Code, rr.Body.String(), wantCode)
	}
	if wantStatusPart != "" && !strings.Contains(rr.Body.String(), wantStatusPart) {
		t.Fatalf("probe body %s missing %q", rr.Body.String(), wantStatusPart)
	}
	if wantCheckKey != "" {
		var body struct {
			Checks map[string]string `json:"checks"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
			t.Fatalf("decode probe json: %v (%s)", err, rr.Body.String())
		}
		if _, ok := body.Checks[wantCheckKey]; !ok {
			t.Fatalf("probe checks %v missing key %q", body.Checks, wantCheckKey)
		}
	}
}
