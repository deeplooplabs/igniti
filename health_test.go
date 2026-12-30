package igniti_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
)

func TestHealth_CheckJoinsErrors(t *testing.T) {
	h := igniti.NewHealth()
	h.Register("ok", func(ctx context.Context) error { return nil })
	h.Register("bad", func(ctx context.Context) error { return errors.New("nope") })
	h.Register("nil-ignored", nil)

	err := h.Check(context.Background())
	if err == nil {
		t.Fatal("Check() = nil, want error")
	}
	if !strings.Contains(err.Error(), "bad: nope") {
		t.Errorf("错误应带检查项名字前缀，实际 %v", err)
	}
	if strings.Contains(err.Error(), "ok:") {
		t.Errorf("成功的检查项不应出现在错误里，实际 %v", err)
	}
}

func TestHealth_CheckRecoversPanic(t *testing.T) {
	h := igniti.NewHealth()
	h.Register("panicky", func(ctx context.Context) error { panic("boom") })

	err := h.Check(context.Background())
	if err == nil || !strings.Contains(err.Error(), "panicky: check panicked") {
		t.Fatalf("Check() = %v, want panic error", err)
	}
}

func TestHealth_CheckEmpty(t *testing.T) {
	if err := igniti.NewHealth().Check(context.Background()); err != nil {
		t.Fatalf("空注册表的 Check() = %v, want nil", err)
	}
}

func TestHealth_CheckRunsConcurrently(t *testing.T) {
	const n = 4

	var arrived atomic.Int32
	release := make(chan struct{})

	h := igniti.NewHealth()
	for i := 0; i < n; i++ {
		err := h.Register(fmt.Sprintf("c%d", i), func(ctx context.Context) error {
			if arrived.Add(1) == n {
				close(release) // 全部检查项都进来了才放行：串行执行会超时
			}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
				return errors.New("checks did not run concurrently")
			}
		})
		if err != nil {
			t.Fatalf("Register 失败：%v", err)
		}
	}

	if err := h.Check(context.Background()); err != nil {
		t.Fatalf("Check() = %v, want nil（检查项应并发执行）", err)
	}
}

func TestStateString(t *testing.T) {
	cases := map[igniti.State]string{
		igniti.StateStarting: "starting",
		igniti.StateRunning:  "running",
		igniti.StateDraining: "draining",
	}
	for state, want := range cases {
		if got := state.String(); got != want {
			t.Errorf("State(%d).String() = %q, want %q", int32(state), got, want)
		}
	}
}

func TestHealth_RegisterValidation(t *testing.T) {
	h := igniti.NewHealth()
	okFn := func(ctx context.Context) error { return nil }

	if err := h.Register("", okFn); err == nil {
		t.Error("空 name 应报错")
	}
	if err := h.Register("nil-check", nil); err == nil {
		t.Error("nil check 应报错")
	}
	if err := h.Register("db", okFn); err != nil {
		t.Fatalf("首次注册 db 不应报错：%v", err)
	}
	if err := h.Register("db", okFn); err == nil {
		t.Error("重名注册 db 应报错")
	}

	// 校验失败项不应污染注册表：空名与 nil 项未进入，重名也未重复追加（Report 只有 db 一项）
	rep := h.Report(context.Background())
	if len(rep) != 1 {
		t.Fatalf("Report 应只有 1 个有效检查项，实际 %v", rep)
	}
}

func TestHealth_CheckHonorsContextEvenWhenCheckIgnoresIt(t *testing.T) {
	release := make(chan struct{})
	defer close(release) // 收尾故意卡死的坏检查 goroutine

	h := igniti.NewHealth()
	h.Register("stuck", func(ctx context.Context) error {
		<-release // 完全无视传入的 ctx
		return nil
	})
	h.Register("ok-fast", func(ctx context.Context) error { return nil })

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	start := time.Now()
	err := h.Check(ctx)
	elapsed := time.Since(start)

	if err == nil || !strings.Contains(err.Error(), "stuck") || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Check() = %v, want 包含 stuck 与 context.DeadlineExceeded 的错误", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("检查项无视 ctx 时 Check 也应按 ctx 预算返回，实际耗时 %s", elapsed)
	}

	// Report 同理：卡死项值非 nil，快速通过项即使在超时后查看也已在预算内完成为 nil
	ctx2, cancel2 := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel2()
	rep := h.Report(ctx2)
	if len(rep) != 2 {
		t.Fatalf("Report 长度 = %d, want 2", len(rep))
	}
	if rep["stuck"] == nil || !errors.Is(rep["stuck"], context.DeadlineExceeded) {
		t.Errorf("stuck 项应标记 DeadlineExceeded，实际 %v", rep["stuck"])
	}
	if rep["ok-fast"] != nil {
		t.Errorf("ok-fast 已通过，Report 值应为 nil，实际 %v", rep["ok-fast"])
	}
}

func TestHealth_ReportAllPassingAndEmpty(t *testing.T) {
	h := igniti.NewHealth()
	if rep := h.Report(context.Background()); rep == nil || len(rep) != 0 {
		t.Fatalf("空 Report 应为非 nil 空 map，实际 %#v", rep)
	}
	h.Register("a", func(ctx context.Context) error { return nil })
	h.Register("b", func(ctx context.Context) error { return nil })
	rep := h.Report(context.Background())
	if len(rep) != 2 || rep["a"] != nil || rep["b"] != nil {
		t.Fatalf("全通过 Report 每项应为 nil，实际 %v", rep)
	}
	if err := h.Check(context.Background()); err != nil {
		t.Fatalf("全通过 Check 应为 nil，实际 %v", err)
	}
}
