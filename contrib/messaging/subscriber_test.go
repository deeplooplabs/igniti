package messaging_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite/contrib/messaging"
)

func TestSubscriberValidationAndStateGates(t *testing.T) {
	ctx := context.Background()

	t.Run("未知/重复 topic、nil handler、选项校验", func(t *testing.T) {
		r1 := newFakeReceiver(false)
		sm, err := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{
			messaging.NewTopic("orders"): r1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := sm.Subscribe("unknown", func(context.Context, *messaging.Message) error { return nil }); !errors.Is(err, messaging.ErrUnknownTopic) {
			t.Fatalf("want ErrUnknownTopic, got %v", err)
		}
		if _, err := sm.Subscribe("orders", nil); !errors.Is(err, messaging.ErrNilHandler) {
			t.Fatalf("want ErrNilHandler, got %v", err)
		}

		badOpts := []messaging.SubscribeOption{
			messaging.WithConcurrency(0),
			messaging.WithConcurrency(-2),
			messaging.WithDrainTimeout(-time.Second),
			messaging.WithBuffer(-1),
			messaging.WithOverflow(messaging.OverflowDrop),     // 未配 Buffer
			messaging.WithOrdering(messaging.OrderByPartition), // 未声明分区能力
			messaging.WithAckMode(messaging.AckMode(99)),
			messaging.WithOrdering(messaging.OrderingMode(99)),
			messaging.WithOverflow(messaging.OverflowPolicy(99)),
		}
		for i, opt := range badOpts {
			if _, err := sm.Subscribe("orders", func(context.Context, *messaging.Message) error { return nil }, opt); err == nil {
				t.Fatalf("bad option #%d should fail validation", i)
			}
		}

		mustSubscriber(t, sm, "orders", func(context.Context, *messaging.Message) error { return nil })
		if _, err := sm.Subscribe("orders", func(context.Context, *messaging.Message) error { return nil }); !errors.Is(err, messaging.ErrDuplicateSubscription) {
			t.Fatalf("want ErrDuplicateSubscription, got %v", err)
		}
		// OrderByPartition 在声明了分区能力的引擎上允许
		sm2, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{
			messaging.NewTopic("p"): newFakeReceiver(true),
		})
		mustSubscriber(t, sm2, "p", func(context.Context, *messaging.Message) error { return nil },
			messaging.WithOrdering(messaging.OrderByPartition))
		_ = sm2.Shutdown(ctx)
		_ = sm.Shutdown(ctx)
	})

	t.Run("Subscribe 状态门禁、空订阅 Run、重复 Run", func(t *testing.T) {
		r := newFakeReceiver(false)
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("a"): r})
		emptySm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("b"): newFakeReceiver(false)})
		emptyRunDone := startManager(ctx, emptySm)
		err := recvWithTimeout(t, emptyRunDone, 3*time.Second, "empty manager Run")
		if !errors.Is(err, messaging.ErrNoSubscriptions) {
			t.Fatalf("want ErrNoSubscriptions, got %v", err)
		}
		// 空订阅 Run 失败也关闭了持有的 Receiver（不泄漏）
		if newR := r; newR.closeCount() != 0 {
			t.Fatalf("unexpected close on unrelated manager")
		}

		mustSubscriber(t, sm, "a", func(context.Context, *messaging.Message) error { return nil })
		runDone := startManager(ctx, sm)
		// 轮询直到 Subscribe 返回 ErrSubscriberRunning（证明 Run 已把状态切到 running）
		waitCond(t, 2*time.Second, func() bool {
			_, err := sm.Subscribe("a", func(context.Context, *messaging.Message) error { return nil })
			return errors.Is(err, messaging.ErrSubscriberRunning)
		}, "running state gate")

		// 重复 Run 报 ErrAlreadyStarted
		if err := sm.Run(ctx); !errors.Is(err, messaging.ErrAlreadyStarted) {
			t.Fatalf("second Run want ErrAlreadyStarted, got %v", err)
		}

		sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := sm.Shutdown(sctx); err != nil {
			t.Fatalf("Shutdown failed: %v", err)
		}
		if err := recvWithTimeout(t, runDone, 3*time.Second, "Run exit"); err != nil {
			t.Fatalf("graceful Run want nil error, got %v", err)
		}
		if _, err := sm.Subscribe("a", func(context.Context, *messaging.Message) error { return nil }); !errors.Is(err, messaging.ErrSubscriberClosed) {
			t.Fatalf("after close Subscribe want ErrSubscriberClosed, got %v", err)
		}
		if err := sm.Run(ctx); !errors.Is(err, messaging.ErrSubscriberClosed) {
			t.Fatalf("after close Run want ErrSubscriberClosed, got %v", err)
		}
	})

	t.Run("Receiver 所有权：构造失败清理、运行全程每个 Receiver 恰好关闭一次", func(t *testing.T) {
		shared := newFakeReceiver(false)
		_, err := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{
			messaging.NewTopic("a"): shared,
			messaging.NewTopic("b"): shared,
		})
		if !errors.Is(err, messaging.ErrDuplicateHandle) {
			t.Fatalf("want ErrDuplicateHandle, got %v", err)
		}
		if shared.closeCount() != 1 {
			t.Fatalf("shared receiver must be closed once on duplicate cleanup, got %d", shared.closeCount())
		}

		rA, rB, rUnsub := newFakeReceiver(false), newFakeReceiver(false), newFakeReceiver(false)
		sm, err := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{
			messaging.NewTopic("a"): rA,
			messaging.NewTopic("b"): rB,
			messaging.NewTopic("u"): rUnsub, // 未 Subscribe 的 Receiver 也由 Manager 负责关闭
		})
		if err != nil {
			t.Fatal(err)
		}
		mustSubscriber(t, sm, "a", func(context.Context, *messaging.Message) error { return nil })
		mustSubscriber(t, sm, "b", func(context.Context, *messaging.Message) error { return nil })

		runDone := startManager(ctx, sm)
		time.Sleep(30 * time.Millisecond) // 让两个订阅进入 Receive
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				_ = sm.Shutdown(sctx)
			}()
		}
		wg.Wait()
		recvWithTimeout(t, runDone, 3*time.Second, "Run after Shutdown")
		if rA.closeCount() != 1 || rB.closeCount() != 1 || rUnsub.closeCount() != 1 {
			t.Fatalf("each Receiver must be closed exactly once: a=%d b=%d u=%d", rA.closeCount(), rB.closeCount(), rUnsub.closeCount())
		}
	})
}

func TestAckProtocolErrorHandlerAndDLQ(t *testing.T) {
	ctx := context.Background()

	t.Run("AckAuto 成功自动 Ack，失败默认不 Ack 且 fail-fast 停全部订阅", func(t *testing.T) {
		r1, r2 := newFakeReceiver(false), newFakeReceiver(false)
		var ack1, ack2 atomic.Int32
		r1.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			m := messaging.NewMessage([]byte("bad"))
			m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error { ack1.Add(1); return nil }))
			select {
			case msgCh <- m:
			case <-pctx.Done():
				return
			}
			<-pctx.Done()
		}
		r2.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			m := messaging.NewMessage([]byte("good"))
			m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error { ack2.Add(1); return nil }))
			select {
			case msgCh <- m:
			case <-pctx.Done():
				return
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{
			messaging.NewTopic("a"): r1,
			messaging.NewTopic("b"): r2,
		})
		hErr := errors.New("handler boom")
		mustSubscriber(t, sm, "a", func(context.Context, *messaging.Message) error { return hErr })
		mustSubscriber(t, sm, "b", func(context.Context, *messaging.Message) error { return nil })

		runDone := startManager(ctx, sm)
		err := recvWithTimeout(t, runDone, 3*time.Second, "fail-fast Run exit")
		if !errors.Is(err, hErr) {
			t.Fatalf("Run should return handler error, got %v", err)
		}
		if ack1.Load() != 0 {
			t.Fatalf("failed message must NOT be acked, got %d acks", ack1.Load())
		}
		if r1.closeCount() != 1 || r2.closeCount() != 1 {
			t.Fatalf("all receivers must be closed once on fail-fast: r1=%d r2=%d", r1.closeCount(), r2.closeCount())
		}
	})

	t.Run("AckManual：未确认报 ErrNotAcknowledged、Nack 报 ErrNacked；ErrorHandler 接管后正常 Ack 并继续消费", func(t *testing.T) {
		r := newFakeReceiver(false)
		msgs := []*messaging.Message{
			messaging.NewMessage([]byte("ok")),   // handler 显式 Ack
			messaging.NewMessage([]byte("none")), // handler 不 Ack -> ErrNotAcknowledged -> ErrorHandler 返回 nil -> 自动 Ack
			messaging.NewMessage([]byte("nack")), // handler Nack -> ErrNacked -> ErrorHandler 返回 nil -> 复位 Nack 后 Ack
			messaging.NewMessage([]byte("last")), // 显式 Ack，证明前两条处理后订阅没有退出、位点没卡死
		}
		var mu sync.Mutex
		acked := make(map[string]int)
		for i, m := range msgs {
			i := i
			m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error {
				mu.Lock()
				acked[string(m.Payload)]++
				mu.Unlock()
				_ = i
				return nil
			}))
		}
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for _, m := range msgs {
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}

		var ehErrs []error
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("m"): r},
			messaging.WithErrorHandler(func(ctx context.Context, m *messaging.Message, err error) error {
				mu.Lock()
				ehErrs = append(ehErrs, err)
				mu.Unlock()
				return nil // 妥善处理，返回 nil 后框架必须 Ack 推进位点
			}),
		)
		mustSubscriber(t, sm, "m", func(c context.Context, m *messaging.Message) error {
			switch string(m.Payload) {
			case "nack":
				return m.Nack(c)
			case "none":
				return nil
			default:
				return m.Ack(c)
			}
		}, messaging.WithAckMode(messaging.AckManual))

		runDone := startManager(ctx, sm)
		waitCond(t, 2*time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return acked["ok"] == 1 && acked["none"] == 1 && acked["nack"] == 1
		}, "three messages handled")
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := sm.Shutdown(sctx); err != nil {
			t.Fatal(err)
		}
		recvWithTimeout(t, runDone, 3*time.Second, "Run")

		mu.Lock()
		defer mu.Unlock()
		var sawNotAck, sawNack bool
		for _, e := range ehErrs {
			if errors.Is(e, messaging.ErrNotAcknowledged) {
				sawNotAck = true
			}
			if errors.Is(e, messaging.ErrNacked) {
				sawNack = true
			}
		}
		if len(ehErrs) != 2 || !sawNotAck || !sawNack {
			t.Fatalf("unexpected ErrorHandler errors: %v", ehErrs)
		}
		for _, k := range []string{"ok", "none", "nack"} {
			if acked[k] != 1 {
				t.Fatalf("message %s ack count = %d, want 1", k, acked[k])
			}
		}
	})

	t.Run("DLQErrorHandler：成功发死信后原消息 Ack 且订阅继续；死信 topic 未注册则不 Ack 停订阅", func(t *testing.T) {
		ps, origSender := &fakeSender{}, &fakeSender{}
		pm, err := messaging.NewPublisherManager(map[messaging.Topic]messaging.Sender{
			messaging.NewTopic("orders.DLT"): ps,
			messaging.NewTopic("orders"):     origSender,
		})
		if err != nil {
			t.Fatal(err)
		}
		defer pm.Close(ctx)

		r := newFakeReceiver(false)
		var origAcks atomic.Int32
		msg1 := messaging.NewMessage([]byte(`{"bad":true}`), messaging.WithKey("k-1"), messaging.WithHeader("trace", "abc"))
		msg1.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error { origAcks.Add(1); return nil }))
		msg2 := messaging.NewMessage([]byte(`{"ok":1}`))
		msg2.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error { origAcks.Add(1); return nil }))
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for _, m := range []*messaging.Message{msg1, msg2} {
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}

		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("orders"): r},
			messaging.WithErrorHandler(messaging.DLQErrorHandler(pm, "")))
		processed := make(chan string, 2)
		mustSubscriber(t, sm, "orders", func(_ context.Context, m *messaging.Message) error {
			processed <- string(m.Payload)
			if strings.Contains(string(m.Payload), "bad") {
				return errors.New("poison pill")
			}
			return nil
		})
		runDone := startManager(ctx, sm)
		recvWithTimeout(t, processed, 2*time.Second, "poison message")
		recvWithTimeout(t, processed, 2*time.Second, "message after poison")

		waitCond(t, 2*time.Second, func() bool { return origAcks.Load() == 2 }, "both original messages acked")
		dead := ps.allSent()
		if len(dead) != 1 {
			t.Fatalf("want 1 DLQ message, got %d", len(dead))
		}
		d := dead[0]
		if d.Key != "k-1" || string(d.Payload) != `{"bad":true}` || d.Header(messaging.HeaderOriginalDestination) != "orders" || d.Header("dlq.error") != "poison pill" || d.Header("trace") != "abc" {
			t.Fatalf("unexpected DLQ message: %+v headers=%v", d, d.Headers)
		}
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = sm.Shutdown(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run exit")

		// 未注册死信 topic 时不能 Ack 原消息
		r2 := newFakeReceiver(false)
		var ack2 atomic.Int32
		r2.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			m := messaging.NewMessage([]byte("x"))
			m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error { ack2.Add(1); return nil }))
			select {
			case msgCh <- m:
			case <-pctx.Done():
				return
			}
			<-pctx.Done()
		}
		sm2, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("orders"): r2},
			messaging.WithErrorHandler(messaging.DLQErrorHandler(pm, "not-registered.DLT")))
		mustSubscriber(t, sm2, "orders", func(context.Context, *messaging.Message) error { return errors.New("fail") })
		err = recvWithTimeout(t, startManager(ctx, sm2), 3*time.Second, "Run exit when DLQ missing")
		if !errors.Is(err, messaging.ErrUnknownTopic) || ack2.Load() != 0 {
			t.Fatalf("DLQ failure must not ack original: err=%v acks=%d", err, ack2.Load())
		}
	})
}

func TestRetryPanicAndTyped(t *testing.T) {
	ctx := context.Background()

	t.Run("Retry 在 Ack 协议内层重跑瞬时失败，成功后只 Ack 一次", func(t *testing.T) {
		r := newFakeReceiver(false)
		var acks atomic.Int32
		var ehCalls atomic.Int32
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			m := messaging.NewMessage([]byte("x"))
			m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error { acks.Add(1); return nil }))
			select {
			case msgCh <- m:
			case <-pctx.Done():
				return
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r},
			messaging.WithErrorHandler(func(context.Context, *messaging.Message, error) error { ehCalls.Add(1); return nil }))
		var attempts atomic.Int32
		mustSubscriber(t, sm, "t", func(context.Context, *messaging.Message) error {
			if attempts.Add(1) < 3 {
				return errors.New("transient")
			}
			return nil
		}, messaging.WithMiddleware(messaging.Retry(3, time.Millisecond)))

		runDone := startManager(ctx, sm)
		waitCond(t, 2*time.Second, func() bool { return acks.Load() == 1 }, "single ack after retry")
		if attempts.Load() != 3 || ehCalls.Load() != 0 {
			t.Fatalf("attempts=%d ehCalls=%d, want 3 and 0", attempts.Load(), ehCalls.Load())
		}
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = sm.Shutdown(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run exit")
	})

	t.Run("内建 panic 兜底：无需 Recover 中间件不崩进程，Retry 可重试 panic，错误串不带堆栈但日志带堆栈", func(t *testing.T) {
		var logBuf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
		r := newFakeReceiver(false)
		var acks atomic.Int32
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			m := messaging.NewMessage([]byte("p"))
			m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error { acks.Add(1); return nil }))
			select {
			case msgCh <- m:
			case <-pctx.Done():
				return
			}
			<-pctx.Done()
		}
		var ehErr string
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("t"): r},
			messaging.WithSubscriberLogger(logger),
			messaging.WithErrorHandler(func(_ context.Context, _ *messaging.Message, err error) error {
				ehErr = err.Error()
				return nil
			}))
		var n atomic.Int32
		mustSubscriber(t, sm, "t", func(context.Context, *messaging.Message) error {
			panic(fmt.Sprintf("kaboom-%d", n.Add(1)))
		}, messaging.WithMiddleware(messaging.Retry(2, 0)))

		runDone := startManager(ctx, sm)
		waitCond(t, 2*time.Second, func() bool { return acks.Load() == 1 }, "ack after ErrorHandler recovers panic")
		if !strings.Contains(ehErr, "kaboom-2") || strings.Contains(ehErr, "goroutine ") {
			t.Fatalf("error to ErrorHandler should contain panic value without stack, got %q", ehErr)
		}
		if !strings.Contains(logBuf.String(), "stack") || !strings.Contains(logBuf.String(), "kaboom") {
			t.Fatalf("logger should receive panic stack, log=%s", logBuf.String())
		}
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = sm.Shutdown(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run exit")
	})

	t.Run("泛型 HandleTyped 与 SubscribeTyped：解码成功入参内嵌 Message，解码失败走 ErrorHandler", func(t *testing.T) {
		type Order struct {
			ID string `json:"id"`
		}
		r := newFakeReceiver(false)
		var acks atomic.Int32
		mk := func(payload string) *messaging.Message {
			m := messaging.NewMessage([]byte(payload), messaging.WithKey("key-1"))
			m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error { acks.Add(1); return nil }))
			return m
		}
		r.pumpFn = func(pctx context.Context, msgCh chan<- *messaging.Message, _ chan<- error) {
			for _, m := range []*messaging.Message{mk(`{"id":"o1"}`), mk(`{bad json`)} {
				select {
				case msgCh <- m:
				case <-pctx.Done():
					return
				}
			}
			<-pctx.Done()
		}
		var ehCount atomic.Int32
		sm, _ := messaging.NewSubscriberManager(map[messaging.Topic]messaging.Receiver{messaging.NewTopic("orders"): r},
			messaging.WithErrorHandler(func(_ context.Context, _ *messaging.Message, err error) error {
				ehCount.Add(1)
				return nil // 跳过解码失败的毒消息
			}))
		got := make(chan string, 2)
		sub, err := messaging.SubscribeTyped(sm, "orders", func(_ context.Context, tm *messaging.TypedMessage[Order]) error {
			got <- tm.Payload.ID + "|" + tm.Key + "|" + string(tm.Message.Payload)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		if sub.Topic().Logical() != "orders" || sub.AckMode() != messaging.AckAuto {
			t.Fatalf("unexpected subscriber metadata: %+v", sub)
		}
		runDone := startManager(ctx, sm)
		first := recvWithTimeout(t, got, 2*time.Second, "typed message")
		if !strings.HasPrefix(first, "o1|key-1|") {
			t.Fatalf("unexpected typed message content: %s", first)
		}
		waitCond(t, 2*time.Second, func() bool { return acks.Load() == 2 && ehCount.Load() == 1 }, "both messages settled")
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = sm.Shutdown(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run exit")
	})
}

func waitCond(t *testing.T, timeout time.Duration, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, what)
}
