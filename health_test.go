package ignite_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite"
)

func TestHealth_CheckJoinsErrors(t *testing.T) {
	h := ignite.NewHealth()
	h.Add("ok", func(ctx context.Context) error { return nil })
	h.Add("bad", func(ctx context.Context) error { return errors.New("nope") })
	h.Add("nil-ignored", nil)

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
	h := ignite.NewHealth()
	h.Add("panicky", func(ctx context.Context) error { panic("boom") })

	err := h.Check(context.Background())
	if err == nil || !strings.Contains(err.Error(), "panicky: check panicked") {
		t.Fatalf("Check() = %v, want panic error", err)
	}
}

func TestHealth_CheckEmpty(t *testing.T) {
	if err := ignite.NewHealth().Check(context.Background()); err != nil {
		t.Fatalf("空注册表的 Check() = %v, want nil", err)
	}
}

func TestHealth_CheckRunsConcurrently(t *testing.T) {
	const n = 4

	var arrived atomic.Int32
	release := make(chan struct{})

	h := ignite.NewHealth()
	for i := 0; i < n; i++ {
		h.Add("c", func(ctx context.Context) error {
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
	}

	if err := h.Check(context.Background()); err != nil {
		t.Fatalf("Check() = %v, want nil（检查项应并发执行）", err)
	}
}

func TestStateString(t *testing.T) {
	cases := map[ignite.State]string{
		ignite.StateStarting: "starting",
		ignite.StateRunning:  "running",
		ignite.StateDraining: "draining",
	}
	for state, want := range cases {
		if got := state.String(); got != want {
			t.Errorf("State(%d).String() = %q, want %q", int32(state), got, want)
		}
	}
}
