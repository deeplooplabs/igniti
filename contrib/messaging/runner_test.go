package messaging_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite/contrib/messaging"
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
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r})
		var inflight, maxInflight atomic.Int32
		var mu sync.Mutex
		var seq []int
		mustSubscriber(t, sm, "t", func(_ context.Context, m *messaging.Message) error {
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
		_ = sm.Shutdown(sctx)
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
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r})
		arrived := make(chan struct{}, 16)
		release := make(chan struct{})
		mustSubscriber(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			arrived <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		}, messaging.WithConcurrency(8))

		runDone := startManager(context.Background(), sm)
		// 必须至少有 2 个 handler 同时进入（如果不并发，只会有 1 个到达 arrived）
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
		_ = sm.Shutdown(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run")
	})

	t.Run("未声明分区能力的 Receiver 即使填 Partition=0 也按 NoPartition 轮询（OrderAuto）", func(t *testing.T) {
		r := newFakeReceiver(false) // partitioned = false
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for range 2 {
				m := messaging.NewMessage([]byte("x")) // 故意留零值 Partition=0
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r})
		arrived := make(chan struct{}, 4)
		release := make(chan struct{})
		mustSubscriber(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			arrived <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil
		}, messaging.WithConcurrency(2), messaging.WithOrdering(messaging.OrderAuto))

		runDone := startManager(context.Background(), sm)
		// 两条 Partition=0 无 Key 消息必须落到不同 slot（轮询），从而同时到达 2 个 worker。
		for i := 0; i < 2; i++ {
			recvWithTimeout(t, arrived, 2*time.Second, fmt.Sprintf("parallel no-partition arrival %d", i))
		}
		close(release)
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sm.Shutdown(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run")
	})

	t.Run("OrderAuto 无 Key 按分区落槽：同分区串行", func(t *testing.T) {
		r := newFakeReceiver(true)
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for range 20 {
				m := messaging.NewMessage([]byte("x"))
				m.Partition = 3 // 全部来自分区 3，无 Key
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r})
		var inflight, maxInflight atomic.Int32
		mustSubscriber(t, sm, "t", func(context.Context, *messaging.Message) error {
			c := inflight.Add(1)
			if c > maxInflight.Load() {
				maxInflight.Store(c)
			}
			time.Sleep(time.Millisecond)
			inflight.Add(-1)
			return nil
		}, messaging.WithConcurrency(8), messaging.WithOrdering(messaging.OrderAuto))

		runDone := startManager(context.Background(), sm)
		waitCond(t, 2*time.Second, func() bool { return maxInflight.Load() >= 1 && inflight.Load() == 0 && drainedOnce(sm) }, "partition processed")
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sm.Shutdown(sctx)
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
				// 保持分区 0 顺序：i=0,2,4...；只收集分区 0 验证顺序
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
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r})
		var seq []string
		var mu sync.Mutex
		mustSubscriber(t, sm, "t", func(_ context.Context, m *messaging.Message) error {
			mu.Lock()
			seq = append(seq, string(m.Payload))
			mu.Unlock()
			return nil
		}, messaging.WithConcurrency(4), messaging.WithOrdering(messaging.OrderByPartition))
		runDone := startManager(context.Background(), sm)
		waitCond(t, 2*time.Second, func() bool { mu.Lock(); defer mu.Unlock(); return len(seq) == 10 }, "partition 0 messages")
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sm.Shutdown(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run")
		for i := range 10 {
			want := fmt.Sprintf("%d", i*2)
			if seq[i] != want {
				t.Fatalf("OrderByPartition order mismatch at %d: got %s want %s (%v)", i, seq[i], want, seq)
			}
		}

		// 违反契约产出负分区的分区引擎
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
		sm2, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("b"): bad})
		mustSubscriber(t, sm2, "b", func(context.Context, *messaging.Message) error { return nil },
			messaging.WithOrdering(messaging.OrderByPartition))
		err := recvWithTimeout(t, startManager(context.Background(), sm2), 2*time.Second, "bad partition Run")
		if !errors.Is(err, messaging.ErrPartitionOrderingUnsupported) {
			t.Fatalf("want ErrPartitionOrderingUnsupported, got %v", err)
		}
	})
}

func drainedOnce(sm *messaging.SubscriberManager) bool {
	return sm.Subscribers()[0].Stats().Received >= 10
}

func TestDrainStopOrderingAndBudgets(t *testing.T) {
	t.Run("在途 Ack 先于 Receiver.Close 提交（先排空后关引擎），优雅停止返回 nil", func(t *testing.T) {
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
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r})
		mustSubscriber(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return errors.New("interrupted unexpectedly") // 正常排空期间 ctx 不应被取消
			}
		}, messaging.WithDrainTimeout(2*time.Second))

		runCtx, cancelRun := context.WithCancel(context.Background())
		runDone := startManager(runCtx, sm)
		recvWithTimeout(t, entered, 2*time.Second, "handler entered")

		cancelRun() // 外部取消（与 ignite cancelWork 等价）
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

	t.Run("超过 DrainTimeout 取消 handler ctx，消息不确认留给后端", func(t *testing.T) {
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
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r})
		mustSubscriber(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			close(entered)
			<-ctx.Done()
			close(sawCancel)
			return ctx.Err()
		}, messaging.WithDrainTimeout(80*time.Millisecond))

		runCtx, cancelRun := context.WithCancel(context.Background())
		runDone := startManager(runCtx, sm)
		recvWithTimeout(t, entered, 2*time.Second, "entered")
		cancelRun()
		err := recvWithTimeout(t, runDone, 2*time.Second, "Run exit after drain timeout")
		if !errors.Is(err, messaging.ErrDrainTimeout) {
			t.Fatalf("want ErrDrainTimeout, got %v", err)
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
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r})
		mustSubscriber(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			close(entered)
			<-ctx.Done()
			close(sawCancel)
			return ctx.Err()
		}, messaging.WithDrainTimeout(30*time.Second))

		runDone := startManager(context.Background(), sm)
		recvWithTimeout(t, entered, 2*time.Second, "entered")

		shortCtx, cancelShort := context.WithTimeout(context.Background(), 80*time.Millisecond)
		err := sm.Shutdown(shortCtx)
		cancelShort()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Shutdown with tiny budget should return DeadlineExceeded, got %v", err)
		}
		// forceCtx 取消后 handlerCtx 立即被取消，handler 很快退出
		recvWithTimeout(t, sawCancel, 2*time.Second, "force cancel handler ctx")
		recvWithTimeout(t, runDone, 3*time.Second, "background cleanup complete")

		// 再次调用 Shutdown（新预算）应等到清理完成并返回 nil
		ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel2()
		if err := sm.Shutdown(ctx2); err != nil {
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
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r})
		var handled atomic.Int32
		mustSubscriber(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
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
		// 给 dispatcher 一点时间把 m1/m2 放进容量为 3 的 slot
		time.Sleep(30 * time.Millisecond)
		cancelRun()
		time.Sleep(30 * time.Millisecond) // 确认 dispatcher 已退出、slot 已关闭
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

func TestOverflowDropIsolationAndEngineErrors(t *testing.T) {
	t.Run("OverflowDrop：缓冲满时丢弃新到消息但确认推进位点，缓冲内保持 FIFO", func(t *testing.T) {
		r := newFakeReceiver(false)
		release := make(chan struct{})
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for i := range 5 {
				m := messaging.NewMessage([]byte(fmt.Sprintf("%d", i)))
				m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error { return nil }))
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r})
		var mu sync.Mutex
		var handled []string
		overflowed := make(chan struct{}, 10)
		sub := mustSubscriber(t, sm, "t", func(ctx context.Context, m *messaging.Message) error {
			mu.Lock()
			handled = append(handled, string(m.Payload))
			mu.Unlock()
			if string(m.Payload) == "0" {
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return nil
		},
			messaging.WithConcurrency(1),
			messaging.WithBuffer(1), // slot 容量 = 1 + 1 = 2；m1 在处理，slot 里能放 m2/m3，m4/m5 触发丢弃？需 push 到满
			messaging.WithOverflow(messaging.OverflowDrop),
			messaging.WithOverflowHandler(func(_ context.Context, m *messaging.Message) {
				_ = m
				overflowed <- struct{}{}
			}))

		runDone := startManager(context.Background(), sm)
		// 至少收到 1 次溢出回调后统计并释放（5 条消息下槽位最多装 m1(处理中)+m2,m3(槽位 2 格)，m4/m5 恰好溢出 2 条）
		recvWithTimeout(t, overflowed, 2*time.Second, "first overflow")
		recvWithTimeout(t, overflowed, 2*time.Second, "second overflow")
		close(release)
		waitCond(t, 2*time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return len(handled) == 3
		}, "buffered messages drained")
		st := sub.Stats()
		if st.Dropped != 2 || st.Received != 5 {
			t.Fatalf("Stats = %+v, want Dropped=2 Received=5", st)
		}
		mu.Lock()
		got := fmt.Sprint(handled)
		mu.Unlock()
		if got != "[0 1 2]" {
			t.Fatalf("buffered FIFO order violated: %s", got)
		}
		sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = sm.Shutdown(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run")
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
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{
			messaging.NewTopic("a"): ra,
			messaging.NewTopic("b"): rb,
		}, messaging.WithErrorIsolation(func(topic string, err error) {
			failures <- topic + ":" + err.Error()
		}))
		mustSubscriber(t, sm, "a", func(context.Context, *messaging.Message) error { return errors.New("a failed") })
		var bCount atomic.Int32
		bDone := make(chan struct{}, 4)
		mustSubscriber(t, sm, "b", func(context.Context, *messaging.Message) error {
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
		if err := sm.Shutdown(sctx); err != nil {
			t.Fatal(err)
		}
		if err := recvWithTimeout(t, runDone, 2*time.Second, "isolated Run exit"); err != nil {
			t.Fatalf("isolated Run should return nil on Shutdown, got %v", err)
		}
		if ra.closeCount() != 1 || rb.closeCount() != 1 {
			t.Fatalf("each receiver closed once: ra=%d rb=%d", ra.closeCount(), rb.closeCount())
		}
	})

	t.Run("引擎错误出口：Receive 立即启动失败 / errCh 致命错误 / 流意外关闭 / nil 通道", func(t *testing.T) {
		startBoom := errors.New("start boom")
		r1 := newFakeReceiver(false)
		r1.startErr = startBoom
		r2 := newFakeReceiver(false)
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{
			messaging.NewTopic("a"): r1,
			messaging.NewTopic("b"): r2,
		})
		mustSubscriber(t, sm, "a", func(context.Context, *messaging.Message) error { return nil })
		mustSubscriber(t, sm, "b", func(context.Context, *messaging.Message) error { return nil })
		err := recvWithTimeout(t, startManager(context.Background(), sm), 2*time.Second, "startup fail-fast")
		if !errors.Is(err, startBoom) {
			t.Fatalf("want start error propagated, got %v", err)
		}
		if r1.closeCount() != 1 || r2.closeCount() != 1 {
			t.Fatalf("both receivers closed once after startup failure: r1=%d r2=%d", r1.closeCount(), r2.closeCount())
		}

		// errCh 运行期不可恢复错误
		r3 := newFakeReceiver(false)
		engineErr := errors.New("reader died unexpectedly")
		r3.pumpFn = func(_ context.Context, _ chan<- *messaging.Message, errCh chan<- error) {
			errCh <- engineErr
		}
		sm3, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("c"): r3})
		mustSubscriber(t, sm3, "c", func(context.Context, *messaging.Message) error { return nil })
		err = recvWithTimeout(t, startManager(context.Background(), sm3), 2*time.Second, "errCh failure")
		if !errors.Is(err, engineErr) || r3.closeCount() != 1 {
			t.Fatalf("want engineErr from errCh and single close, err=%v closes=%d", err, r3.closeCount())
		}

		// 消息流意外关闭（未报错且未要求停止）
		r4 := newFakeReceiver(false)
		r4.pumpFn = func(context.Context, chan<- *messaging.Message, chan<- error) {} // 立即 return → 关流
		sm4, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("d"): r4})
		mustSubscriber(t, sm4, "d", func(context.Context, *messaging.Message) error { return nil })
		err = recvWithTimeout(t, startManager(context.Background(), sm4), 2*time.Second, "unexpected close")
		if !errors.Is(err, messaging.ErrSubscriptionStopped) {
			t.Fatalf("want ErrSubscriptionStopped, got %v", err)
		}

		// nil 通道且未报错
		r5 := newFakeReceiver(false)
		r5.nilStream = true
		sm5, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("e"): r5})
		mustSubscriber(t, sm5, "e", func(context.Context, *messaging.Message) error { return nil })
		err = recvWithTimeout(t, startManager(context.Background(), sm5), 2*time.Second, "nil stream")
		if !errors.Is(err, messaging.ErrInvalidReceiverStream) {
			t.Fatalf("want ErrInvalidReceiverStream, got %v", err)
		}
	})
}
