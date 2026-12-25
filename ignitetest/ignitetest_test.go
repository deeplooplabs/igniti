package ignitetest_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite"
	"github.com/deeplooplabs/ignite/ignitetest"
)

func TestRun_CancelsAndWaitsBeforeOuterContinues(t *testing.T) {
	cleaned := false

	t.Run("inner", func(t *testing.T) {
		started := make(chan struct{})
		ignitetest.Run(t, func(ctx context.Context) error {
			close(started)
			<-ctx.Done()
			time.Sleep(10 * time.Millisecond) // 模拟优雅关停收尾
			cleaned = true
			return nil
		})
		<-started
		if cleaned {
			t.Fatal("测试主体未结束时 fn 不应提前收到取消")
		}
	})

	if !cleaned {
		t.Fatal("子测试 t.Run 返回时，ignitetest.Run 注册的 Cleanup 应已完成取消并等 fn 退出")
	}
}

func TestEventsRecorder_ConcurrentAndMethods(t *testing.T) {
	rec := ignitetest.Events()
	sink := rec.Sink()

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				sink(ignite.Event{Kind: ignite.EventUnitStart, Unit: "u"})
			}
		}()
	}
	wg.Wait()

	if got := len(rec.All()); got != 200 {
		t.Fatalf("收集事件数 = %d, want 200", got)
	}
	if got := len(rec.Kinds()); got != 200 {
		t.Fatalf("Kinds 长度 = %d, want 200", got)
	}

	// All 返回副本，外部修改不影响内部
	all := rec.All()
	all[0].Unit = "mutated"
	if rec.All()[0].Unit != "u" {
		t.Error("All() 应返回副本，不应泄露内部切片")
	}

	got := rec.Wait(t, time.Second, 10)
	if len(got) < 10 {
		t.Fatalf("Wait 应返回至少 10 个事件，实际 %d", len(got))
	}

	rec.Reset()
	if len(rec.All()) != 0 {
		t.Error("Reset 后应为空")
	}
}

func TestLogger_WritesToTB(t *testing.T) {
	l := ignitetest.Logger(t)
	l.Debug("debug message", "k", "v")
	l.Info("info message")
}
