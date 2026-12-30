package messaging_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/messaging"
)

func TestOrderingModesAndConcurrency(t *testing.T) {
	t.Run("OrderAuto 同 Key 严格串行且 FIFO（N=8）", func(t *testing.T) {
		r := newFakeReceiver(false)
		const total = 30
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for i := range total {
				m := messaging.NewMessage([]byte(fmt.Sprintf("%d", i)), messaging.WithKey("same-key"))
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r})
		var inflight, maxInflight atomic.Int32
		var mu sync.Mutex
		var seq []int
		mustSubscribe(t, sm, "t", func(_ context.Context, m *messaging.Message) error {
			cur := inflight.Add(1)
			for {
				old := maxInflight.Load()
				if cur <= old || maxInflight.CompareAndSwap(old, cur) {
					break
				}
			}
			mu.Lock()
			var v int
			fmt.Sscanf(string(m.Payload), "%d", &v)
			seq = append(seq, v)
			mu.Unlock()
			inflight.Add(-1)
			return nil
		}, messaging.WithConcurrency(8))

		runDone := startManager(context.Background(), sm)
		waitCond(t, 2*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(seq) == total }, "all 30 processed")
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sm.Down(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run")

		if maxInflight.Load() != 1 {
			t.Fatalf("same Key max inflight = %d, want 1", maxInflight.Load())
		}
		for i := range total {
			if seq[i] != i {
				t.Fatalf("same Key FIFO violated at %d: %v", i, seq)
			}
		}
	})

	t.Run("OrderAuto 不同 Key 在多 worker 间并发执行", func(t *testing.T) {
		r := newFakeReceiver(false)
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for i := range 16 {
				m := messaging.NewMessage([]byte("x"), messaging.WithKey(fmt.Sprintf("k%d", i)))
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r})
		arrived := make(chan struct{}, 16)
		release := make(chan struct{})
		mustSubscribe(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			arrived <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		}, messaging.WithConcurrency(8))

		runDone := startManager(context.Background(), sm)
		var count int
		for count < 2 {
			select {
			case <-arrived:
				count++
			case <-time.After(2 * time.Second):
				t.Fatalf("expected parallel handlers across different keys, only got %d", count)
			}
		}
		close(release)
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sm.Down(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run")
	})

	t.Run("未声明分区能力的 Receiver 即使填 Partition=0 也按 NoPartition 轮询（OrderAuto）", func(t *testing.T) {
		r := newFakeReceiver(false)
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for range 2 {
				m := messaging.NewMessage([]byte("x"))
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r})
		arrived := make(chan struct{}, 4)
		release := make(chan struct{})
		mustSubscribe(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			arrived <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		}, messaging.WithConcurrency(2), messaging.WithOrdering(messaging.OrderAuto))

		runDone := startManager(context.Background(), sm)
		for i := 0; i < 2; i++ {
			recvWithTimeout(t, arrived, 2*time.Second, fmt.Sprintf("parallel no-partition arrival %d", i))
		}
		close(release)
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sm.Down(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run")
	})

	t.Run("OrderAuto 无 Key 按分区落槽：同分区串行", func(t *testing.T) {
		r := newFakeReceiver(true)
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for range 20 {
				m := messaging.NewMessage([]byte("x"))
				m.Partition = 3
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r})
		var inflight, maxInflight, processed atomic.Int32
		mustSubscribe(t, sm, "t", func(context.Context, *messaging.Message) error {
			c := inflight.Add(1)
			if c > maxInflight.Load() {
				maxInflight.Store(c)
			}
			time.Sleep(time.Millisecond)
			inflight.Add(-1)
			processed.Add(1)
			return nil
		}, messaging.WithConcurrency(8), messaging.WithOrdering(messaging.OrderAuto))

		runDone := startManager(context.Background(), sm)
		waitCond(t, 2*time.Second, func() bool { return processed.Load() == 20 }, "all 20 partition messages processed")
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sm.Down(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run")
		if maxInflight.Load() != 1 {
			t.Fatalf("same partition max inflight = %d, want 1", maxInflight.Load())
		}
	})

	t.Run("OrderByPartition 分区内严格按序、声明了分区却产出负分区报错", func(t *testing.T) {
		r := newFakeReceiver(true)
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for i := range 20 {
				m := messaging.NewMessage([]byte(fmt.Sprintf("%d", i)), messaging.WithKey("ignored-key"))
				m.Partition = int32(i % 2)
				if i%2 != 0 {
					continue
				}
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r})
		var seq []string
		var mu sync.Mutex
		mustSubscribe(t, sm, "t", func(_ context.Context, m *messaging.Message) error {
			mu.Lock()
			seq = append(seq, string(m.Payload))
			mu.Unlock()
			return nil
		}, messaging.WithConcurrency(4), messaging.WithOrdering(messaging.OrderByPartition))
		runDone := startManager(context.Background(), sm)
		waitCond(t, 2*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(seq) == 10 }, "partition 0 messages")
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sm.Down(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run")
		for i := range 10 {
			want := fmt.Sprintf("%d", i*2)
			if seq[i] != want {
				t.Fatalf("OrderByPartition order mismatch at %d: got %s want %s (%v)", i, seq[i], want, seq)
			}
		}

		bad := newFakeReceiver(true)
		bad.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			m := messaging.NewMessage([]byte("x"))
			m.Partition = messaging.NoPartition
			select {
			case msgCh <- m:
			case <-pctx.Done():
			}
			<-pctx.Done()
		}
		sm2, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("b", "b"): bad},
			messaging.WithSubscriberLogger(quietLogger()))
		mustSubscribe(t, sm2, "b", func(context.Context, *messaging.Message) error { return nil },
			messaging.WithOrdering(messaging.OrderByPartition))
		err := recvWithTimeout(t, startManager(context.Background(), sm2), 2*time.Second, "bad partition Run")
		if err == nil || !strings.Contains(err.Error(), "partition") {
			t.Fatalf("want partition ordering error, got %v", err)
		}
	})
}

func TestDrainStopOrderingAndBudgets(t *testing.T) {
	t.Run("在途 Ack 先于 Receiver.Close 提交（先排空后关驱动），优雅停止返回 nil", func(t *testing.T) {
		r := newFakeReceiver(false)
		entered := make(chan struct{})
		release := make(chan struct{})
		var acks atomic.Int32
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			m := messaging.NewMessage([]byte("work"))
			m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error {
				r.recordEvent("ack")
				acks.Add(1)
				return nil
			}))
			select {
			case msgCh <- m:
			case <-pctx.Done():
				return
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r})
		mustSubscribe(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return errors.New("interrupted unexpectedly")
			}
		}, messaging.WithInflightTimeout(2*time.Second))

		runCtx, cancelRun := context.WithCancel(context.Background())
		runDone := startManager(runCtx, sm)
		recvWithTimeout(t, entered, 2*time.Second, "handler entered")

		cancelRun()
		time.Sleep(40 * time.Millisecond)
		if r.closeCount() != 0 {
			t.Fatal("Receiver.Close must NOT be called while in-flight handler is still draining")
		}
		close(release)
		err := recvWithTimeout(t, runDone, 2*time.Second, "Run exit after drain")
		if err != nil {
			t.Fatalf("graceful drain want nil Run error, got %v", err)
		}
		if acks.Load() != 1 {
			t.Fatalf("in-flight ack completed during drain must count, acks=%d", acks.Load())
		}
		events := r.eventLog()
		if len(events) < 2 || events[len(events)-2] != "ack" || events[len(events)-1] != "close" {
			t.Fatalf("expected ack before close, event log = %v", events)
		}
	})

	t.Run("超过 InflightTimeout 取消 handler ctx，消息不确认留给后端", func(t *testing.T) {
		r := newFakeReceiver(false)
		entered := make(chan struct{})
		sawCancel := make(chan struct{})
		var acks atomic.Int32
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			m := messaging.NewMessage([]byte("slow"))
			m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error { acks.Add(1); return nil }))
			select {
			case msgCh <- m:
			case <-pctx.Done():
				return
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r})
		mustSubscribe(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			close(entered)
			<-ctx.Done()
			close(sawCancel)
			return ctx.Err()
		}, messaging.WithInflightTimeout(80*time.Millisecond))

		runCtx, cancelRun := context.WithCancel(context.Background())
		runDone := startManager(runCtx, sm)
		recvWithTimeout(t, entered, 2*time.Second, "entered")
		cancelRun()
		err := recvWithTimeout(t, runDone, 2*time.Second, "Run exit after inflight timeout")
		if !errors.Is(err, messaging.ErrInflightTimeout) {
			t.Fatalf("want ErrInflightTimeout, got %v", err)
		}
		recvWithTimeout(t, sawCancel, 2*time.Second, "handler ctx canceled")
		if acks.Load() != 0 {
			t.Fatalf("abandoned message must not be acked, got %d", acks.Load())
		}
	})

	t.Run("Shutdown 预算耗尽立即返回超时并触发强制取消，后台仍完成 Receiver 关闭", func(t *testing.T) {
		r := newFakeReceiver(false)
		entered := make(chan struct{})
		sawCancel := make(chan struct{})
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			m := messaging.NewMessage([]byte("hang"))
			select {
			case msgCh <- m:
			case <-pctx.Done():
				return
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r})
		mustSubscribe(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			close(entered)
			<-ctx.Done()
			close(sawCancel)
			return ctx.Err()
		}, messaging.WithInflightTimeout(30*time.Second))

		runDone := startManager(context.Background(), sm)
		recvWithTimeout(t, entered, 2*time.Second, "entered")

		shortCtx, cancelShort := context.WithTimeout(context.Background(), 80*time.Millisecond)
		err := sm.Down(shortCtx)
		cancelShort()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown with tiny budget should return DeadlineExceeded, got %v", err)
		}
		recvWithTimeout(t, sawCancel, 2*time.Second, "force cancel handler ctx")
		recvWithTimeout(t, runDone, 3*time.Second, "background cleanup complete")

		ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel2()
		if err := sm.Down(ctx2); err != nil {
			t.Fatalf("second Shutdown after cleanup want nil, got %v", err)
		}
	})

	t.Run("停止时队列中未开始的消息不处理也不确认", func(t *testing.T) {
		r := newFakeReceiver(false)
		entered1 := make(chan struct{})
		release1 := make(chan struct{})
		var acks atomic.Int32
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for i := range 3 {
				m := messaging.NewMessage([]byte(fmt.Sprintf("m%d", i)))
				m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error { acks.Add(1); return nil }))
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r})
		var handled atomic.Int32
		mustSubscribe(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			n := handled.Add(1)
			if n == 1 {
				close(entered1)
				select {
				case <-release1:
				case <-ctx.Done():
				}
			}
			return nil
		}, messaging.WithConcurrency(1), messaging.WithBuffer(2))

		runCtx, cancelRun := context.WithCancel(context.Background())
		runDone := startManager(runCtx, sm)
		recvWithTimeout(t, entered1, 2*time.Second, "handler 1 entered")
		time.Sleep(30 * time.Millisecond)
		cancelRun()
		time.Sleep(30 * time.Millisecond)
		close(release1)
		recvWithTimeout(t, runDone, 2*time.Second, "Run exit")

		if handled.Load() != 1 {
			t.Fatalf("queued unstarted messages must not run on stop, handled=%d", handled.Load())
		}
		if acks.Load() != 1 {
			t.Fatalf("only started & finished message should be acked, acks=%d", acks.Load())
		}
	})
}

func TestBackpressureIsolationAndEngineErrors(t *testing.T) {
	t.Run("纯背压不丢弃：槽位满时停止从 Receiver 拉取，停机只处理在途且不提前 Ack 排队消息", func(t *testing.T) {
		r := newFakeReceiver(false)
		sent := make(chan string, 8)
		release0 := make(chan struct{})
		var mu sync.Mutex
		var handled []string
		var acks atomic.Int32
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for i := range 6 {
				idx := i
				m := messaging.NewMessage([]byte(fmt.Sprintf("%d", i)))
				m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error {
					// 用 key 记录具体哪条被确认，验证被排队跳过的 m1/m2 绝不被确认
					r.recordEvent(fmt.Sprintf("ack:%d", idx))
					acks.Add(1)
					return nil
				}))
				select {
				case msgCh <- m:
					sent <- string(m.Payload)
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r})
		// 并发 1 + buffer 1 → slot 容量 2：m0 在处理，m1、m2 进 slot 缓冲（满），m3 必须卡在泵上背压
		mustSubscribe(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			mu.Lock()
			handled = append(handled, string(m.Payload))
			mu.Unlock()
			if string(m.Payload) == "0" {
				select {
				case <-release0:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		}, messaging.WithConcurrency(1), messaging.WithBuffer(1))

		runDone := startManager(context.Background(), sm)
		// 流水线在途上界 = 1（handler 中的 m0）+ buffer（slot 缓冲里的 m1、m2）+ 1（dispatcher 手中阻塞在 slot 写入的 m3）= 4 条。
		// 第 5 条 m4 必须卡在泵的 msgCh 发送上（背压传导到驱动），绝不丢弃也不无限预取。
		for _, want := range []string{"0", "1", "2", "3"} {
			if got := recvWithTimeout(t, sent, 2*time.Second, "pump send "+want); got != want {
				t.Fatalf("expected pump sent %s, got %s", want, got)
			}
		}
		select {
		case extra := <-sent:
			t.Fatalf("backpressure violated: pump delivered extra message %s beyond pipeline capacity", extra)
		case <-time.After(60 * time.Millisecond):
		}
		if acks.Load() != 0 {
			t.Fatalf("no message finished yet, acks must be 0, got %d", acks.Load())
		}

		// 在 m0 仍在处理、m1/m2 仍在缓冲、m3 卡在拉取时停机：
		// 用 Shutdown 发停机信号（取消内部 subCtx 停止派发，同时让 handler 在 handlerCtx 上完成排空）。
		sctx, cancelS := context.WithTimeout(context.Background(), 2*time.Second)
		shDone := make(chan error, 1)
		go func() { shDone <- sm.Down(sctx) }()
		time.Sleep(40 * time.Millisecond) // 等 runner 进入 drain 窗口（停止向 slot 投递新消息）
		close(release0)
		if err := recvWithTimeout(t, shDone, 2*time.Second, "Shutdown complete"); err != nil {
			t.Fatalf("Shutdown returned %v", err)
		}
		cancelS()
		if err := recvWithTimeout(t, runDone, 2*time.Second, "Run exit"); err != nil {
			t.Fatalf("graceful Run exit returned %v", err)
		}

		mu.Lock()
		gotHandled := strings.Join(handled, ",")
		mu.Unlock()
		if gotHandled != "0" {
			t.Fatalf("only in-flight message 0 should run on stop, handled=[%s]", gotHandled)
		}
		if acks.Load() != 1 {
			t.Fatalf("only message 0 should be acked (m1/m2 never acked), acks=%d events=%v", acks.Load(), r.eventLog())
		}
		events := r.eventLog()
		if len(events) == 0 || events[len(events)-1] != "close" {
			t.Fatalf("receiver close must come after final ack, events=%v", events)
		}
	})

	t.Run("WithErrorIsolation：单条订阅失败不影响其他订阅，失败实时回调且停机 Run 返回 nil", func(t *testing.T) {
		ra, rb := newFakeReceiver(false), newFakeReceiver(false)
		ra.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			select {
			case msgCh <- messaging.NewMessage([]byte("fail-me")):
			case <-pctx.Done():
				return
			}
			<-pctx.Done()
		}
		rb.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for range 3 {
				select {
				case msgCh <- messaging.NewMessage([]byte("ok")):
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		failures := make(chan string, 4)
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping("a", "a"): ra,
			messaging.NewTopicMapping("b", "b"): rb,
		}, messaging.WithSubscriberLogger(quietLogger()), messaging.WithErrorIsolation(func(topic string, err error) {
			failures <- topic + ":" + err.Error()
		}))
		mustSubscribe(t, sm, "a", func(context.Context, *messaging.Message) error { return errors.New("a failed") })
		var bCount atomic.Int32
		bDone := make(chan struct{}, 4)
		mustSubscribe(t, sm, "b", func(context.Context, *messaging.Message) error {
			if bCount.Add(1) == 3 {
				close(bDone)
			}
			return nil
		})

		runDone := startManager(context.Background(), sm)
		f := recvWithTimeout(t, failures, 2*time.Second, "isolation failure callback")
		if len(f) == 0 || f[:2] != "a:" {
			t.Fatalf("unexpected failure callback: %q", f)
		}
		recvWithTimeout(t, bDone, 2*time.Second, "subscription b still processing after a failed")
		if ra.closeCount() != 1 {
			t.Fatalf("failed receiver a should be closed by its runner, closes=%d", ra.closeCount())
		}

		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := sm.Down(sctx); err != nil {
			t.Fatal(err)
		}
		if err := recvWithTimeout(t, runDone, 2*time.Second, "isolated Run exit"); err != nil {
			t.Fatalf("isolated Run should return nil on Shutdown, got %v", err)
		}
		if ra.closeCount() != 1 || rb.closeCount() != 1 {
			t.Fatalf("each receiver closed once: ra=%d rb=%d", ra.closeCount(), rb.closeCount())
		}
	})

	t.Run("驱动错误出口：Receive 立即启动失败 / errCh 致命错误 / 流意外关闭 / nil 通道", func(t *testing.T) {
		startBoom := errors.New("start boom")
		r1 := newFakeReceiver(false)
		r1.startErr = startBoom
		r2 := newFakeReceiver(false)
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping("a", "a"): r1,
			messaging.NewTopicMapping("b", "b"): r2,
		}, messaging.WithSubscriberLogger(quietLogger()))
		mustSubscribe(t, sm, "a", func(context.Context, *messaging.Message) error { return nil })
		mustSubscribe(t, sm, "b", func(context.Context, *messaging.Message) error { return nil })
		err := recvWithTimeout(t, startManager(context.Background(), sm), 2*time.Second, "startup fail-fast")
		if !errors.Is(err, startBoom) {
			t.Fatalf("want start error propagated, got %v", err)
		}
		if r1.closeCount() != 1 || r2.closeCount() != 1 {
			t.Fatalf("both receivers closed once after startup failure: r1=%d r2=%d", r1.closeCount(), r2.closeCount())
		}

		r3 := newFakeReceiver(false)
		engineErr := errors.New("reader died unexpectedly")
		r3.pumpFn = func(_ context.Context, _ chan<- *messaging.Message, errCh chan<- error) {
			errCh <- engineErr
		}
		sm3, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("c", "c"): r3},
			messaging.WithSubscriberLogger(quietLogger()))
		mustSubscribe(t, sm3, "c", func(context.Context, *messaging.Message) error { return nil })
		err = recvWithTimeout(t, startManager(context.Background(), sm3), 2*time.Second, "errCh failure")
		if !errors.Is(err, engineErr) || r3.closeCount() != 1 {
			t.Fatalf("want engineErr from errCh and single close, err=%v closes=%d", err, r3.closeCount())
		}

		r4 := newFakeReceiver(false)
		r4.pumpFn = func(context.Context, chan<- *messaging.Message, chan<- error) {}
		sm4, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("d", "d"): r4},
			messaging.WithSubscriberLogger(quietLogger()))
		mustSubscribe(t, sm4, "d", func(context.Context, *messaging.Message) error { return nil })
		err = recvWithTimeout(t, startManager(context.Background(), sm4), 2*time.Second, "unexpected close")
		if err == nil || !strings.Contains(err.Error(), "subscription stopped unexpectedly") {
			t.Fatalf("want unexpected stop error, got %v", err)
		}

		r5 := newFakeReceiver(false)
		r5.nilStream = true
		sm5, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("e", "e"): r5},
			messaging.WithSubscriberLogger(quietLogger()))
		mustSubscribe(t, sm5, "e", func(context.Context, *messaging.Message) error { return nil })
		err = recvWithTimeout(t, startManager(context.Background(), sm5), 2*time.Second, "nil stream")
		if err == nil || !strings.Contains(err.Error(), "nil message or error channel") {
			t.Fatalf("want nil stream contract error, got %v", err)
		}
	})
}
