package ignititest_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/ignititest"
)

func TestRun_CancelsAndWaitsBeforeOuterContinues(t *testing.T) {
	cleaned := false

	t.Run("inner", func(t *testing.T) {
		started := make(chan struct{})
		ignititest.Run(t, func(ctx context.Context) error {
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
		t.Fatal("子测试 t.Run 返回时，ignititest.Run 注册的 Cleanup 应已完成取消并等 fn 退出")
	}
}

type recEvent struct{ N int }

func TestEventsRecorder_ConcurrentAndMethods(t *testing.T) {
	em := igniti.NewEmitter()
	t1, err := igniti.NewTopic[recEvent](em, "test.record")
	if err != nil {
		t.Fatal(err)
	}
	t2, err := igniti.NewTopic[recEvent](em, "test.record") // 同名但身份不同
	if err != nil {
		t.Fatal(err)
	}
	rec := ignititest.Events()
	ignititest.Record(rec, t1)
	ignititest.Record(rec, t2)

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				t1.Publish(context.Background(), recEvent{N: j})
				t2.Publish(context.Background(), recEvent{N: j})
			}
		}()
	}
	wg.Wait()

	if got := len(rec.All()); got != 400 {
		t.Fatalf("收集事件数 = %d, want 400", got)
	}
	if got := len(rec.Kinds()); got != 400 {
		t.Fatalf("Kinds 长度 = %d, want 400", got)
	}
	if got := len(ignititest.Of(rec, t1)); got != 200 {
		t.Fatalf("Of(t1) = %d, want 200", got)
	}
	if got := len(ignititest.Of(rec, t2)); got != 200 {
		t.Fatalf("Of(t2) = %d, want 200", got)
	}

	// All 返回切片副本，外部修改副本不影响记录器。
	all := rec.All()
	all[0] = "mutated"
	if rec.All()[0] == "mutated" {
		t.Error("All() 应返回副本，不应泄露内部切片")
	}

	got := rec.Wait(t, time.Second, 10)
	if len(got) < 10 {
		t.Fatalf("Wait 应返回至少 10 个事件，实际 %d", len(got))
	}

	rec.Reset()
	if len(rec.All()) != 0 || len(rec.Kinds()) != 0 {
		t.Error("Reset 后事件和 Kinds 都应为空")
	}
}

func TestLogger_WritesToTB(t *testing.T) {
	l := ignititest.Logger(t)
	l.Debug("debug message", "k", "v")
	l.Info("info message")
}
