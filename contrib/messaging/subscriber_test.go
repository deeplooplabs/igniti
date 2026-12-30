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

	"github.com/deeplooplabs/igniti/contrib/messaging"
)

func TestSubscriberValidationAndStateGates(t *testing.T) {
	ctx := context.Background()

	t.Run("未知/重复 topic、nil handler、选项校验", func(t *testing.T) {
		r1 := newFakeReceiver(false)
		sm, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping("orders", "orders"): r1,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := sm.Subscribe("unknown", func(context.Context, *messaging.Message) error { return nil }); !errors.Is(err, messaging.ErrUnknownTopic) {
			t.Fatalf("want ErrUnknownTopic, got %v", err)
		}
		if err := sm.Subscribe("orders", nil); err == nil {
			t.Fatal("nil handler must fail")
		}

		badOpts := []messaging.SubscribeOption{
			messaging.WithConcurrency(0),
			messaging.WithConcurrency(-2),
			messaging.WithInflightTimeout(-time.Second),
			messaging.WithBuffer(-1),
			messaging.WithOrdering(messaging.OrderByPartition), // 未声明分区能力
			messaging.WithAckMode(messaging.AckMode(99)),
			messaging.WithOrdering(messaging.OrderingMode(99)),
		}
		for i, opt := range badOpts {
			if err := sm.Subscribe("orders", func(context.Context, *messaging.Message) error { return nil }, opt); err == nil {
				t.Fatalf("bad option #%d should fail validation", i)
			}
		}

		mustSubscribe(t, sm, "orders", func(context.Context, *messaging.Message) error { return nil })
		if err := sm.Subscribe("orders", func(context.Context, *messaging.Message) error { return nil }); !errors.Is(err, messaging.ErrDuplicateSubscription) {
			t.Fatalf("want ErrDuplicateSubscription, got %v", err)
		}
		sm2, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping("p", "p"): newFakeReceiver(true),
		})
		mustSubscribe(t, sm2, "p", func(context.Context, *messaging.Message) error { return nil },
			messaging.WithOrdering(messaging.OrderByPartition))
		_ = sm2.Down(ctx)
		_ = sm.Down(ctx)
	})

	t.Run("WithReceiverCloseTimeout：显式 0 为零预算不折叠成默认值，负数构造报错且清理 Receiver", func(t *testing.T) {
		rNeg := newFakeReceiver(false)
		_, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping("neg", "neg"): rNeg,
		}, messaging.WithReceiverCloseTimeout(-time.Millisecond))
		if err == nil {
			t.Fatal("negative WithReceiverCloseTimeout must fail construction")
		}
		if rNeg.closeCount() != 1 {
			t.Fatalf("failed construction must close receiver once, got %d", rNeg.closeCount())
		}

		// 显式 0 预算：Close 内 select ctx.Done() 立即到期；若错误地折叠成默认 10s 这里就不会报超时。
		rZero := newFakeReceiver(false)
		rZero.closeFn = func(c context.Context) error { <-c.Done(); return c.Err() }
		smZero, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping("z", "z"): rZero,
		}, messaging.WithReceiverCloseTimeout(0))
		if err != nil {
			t.Fatal(err)
		}
		mustSubscribe(t, smZero, "z", func(context.Context, *messaging.Message) error { return nil })
		runDone := startManager(ctx, smZero)
		time.Sleep(30 * time.Millisecond)
		start := time.Now()
		_ = smZero.Down(ctx)
		runErr := recvWithTimeout(t, runDone, 2*time.Second, "Run exit with zero close budget")
		if time.Since(start) > time.Second || runErr == nil || !errors.Is(runErr, context.DeadlineExceeded) {
			t.Fatalf("explicit close timeout 0 must yield immediate DeadlineExceeded, elapsed=%s err=%v", time.Since(start), runErr)
		}
	})

	t.Run("Subscribe 状态门禁、空订阅 Run、重复 Run", func(t *testing.T) {
		r := newFakeReceiver(false)
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("a", "a"): r})
		emptySm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("b", "b"): newFakeReceiver(false)})
		err := recvWithTimeout(t, startManager(ctx, emptySm), 3*time.Second, "empty manager Run")
		if !errors.Is(err, messaging.ErrNoSubscriptions) {
			t.Fatalf("want ErrNoSubscriptions, got %v", err)
		}

		mustSubscribe(t, sm, "a", func(context.Context, *messaging.Message) error { return nil })
		runDone := startManager(ctx, sm)
		waitCond(t, 2*time.Second, func() bool {
			err := sm.Subscribe("a", func(context.Context, *messaging.Message) error { return nil })
			return err != nil && strings.Contains(err.Error(), "running")
		}, "running state gate")

		if err := sm.Up(ctx); err == nil || !strings.Contains(err.Error(), "already started") {
			t.Fatalf("second Up want already started error, got %v", err)
		}

		sctx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		if err := sm.Down(sctx); err != nil {
			t.Fatalf("Shutdown failed: %v", err)
		}
		if err := recvWithTimeout(t, runDone, 3*time.Second, "Run exit"); err != nil {
			t.Fatalf("graceful Run want nil error, got %v", err)
		}
		if err := sm.Subscribe("a", func(context.Context, *messaging.Message) error { return nil }); !errors.Is(err, messaging.ErrClosed) {
			t.Fatalf("after close Subscribe want ErrClosed, got %v", err)
		}
		if err := sm.Up(ctx); !errors.Is(err, messaging.ErrClosed) {
			t.Fatalf("after close Run want ErrClosed, got %v", err)
		}
	})

	t.Run("Receiver 所有权：构造失败清理、运行全程每个 Receiver 恰好关闭一次", func(t *testing.T) {
		shared := newFakeReceiver(false)
		_, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping("a", "a"): shared,
			messaging.NewTopicMapping("b", "b"): shared,
		})
		if err == nil {
			t.Fatal("duplicate receiver instance must fail")
		}
		if shared.closeCount() != 1 {
			t.Fatalf("shared receiver must be closed once on duplicate cleanup, got %d", shared.closeCount())
		}

		rA, rB, rUnsub := newFakeReceiver(false), newFakeReceiver(false), newFakeReceiver(false)
		sm, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping("a", "a"): rA,
			messaging.NewTopicMapping("b", "b"): rB,
			messaging.NewTopicMapping("u", "u"): rUnsub,
		})
		if err != nil {
			t.Fatal(err)
		}
		mustSubscribe(t, sm, "a", func(context.Context, *messaging.Message) error { return nil })
		mustSubscribe(t, sm, "b", func(context.Context, *messaging.Message) error { return nil })

		runDone := startManager(ctx, sm)
		time.Sleep(30 * time.Millisecond)
		var wg sync.WaitGroup
		for i := 0; i < 4; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				defer cancel()
				_ = sm.Down(sctx)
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
		var ack1 atomic.Int32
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
			select {
			case msgCh <- m:
			case <-pctx.Done():
				return
			}
			<-pctx.Done()
		}
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping("a", "a"): r1,
			messaging.NewTopicMapping("b", "b"): r2,
		}, messaging.WithSubscriberLogger(quietLogger()))
		hErr := errors.New("handler boom")
		mustSubscribe(t, sm, "a", func(context.Context, *messaging.Message) error { return hErr })
		mustSubscribe(t, sm, "b", func(context.Context, *messaging.Message) error { return nil })

		err := recvWithTimeout(t, startManager(ctx, sm), 3*time.Second, "fail-fast Run exit")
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

	t.Run("AckManual：未 Ack 报 ErrNotAcknowledged 交 ErrorHandler，Ack 幂等不重复，失败后重试 Ack 可成功", func(t *testing.T) {
		r := newFakeReceiver(false)
		msgs := []*messaging.Message{
			messaging.NewMessage([]byte("ok")),   // handler 显式 Ack（连调两次验证幂等）
			messaging.NewMessage([]byte("none")), // handler 不 Ack -> ErrNotAcknowledged -> ErrorHandler 返回 nil -> 自动 Ack
			messaging.NewMessage([]byte("fail")), // handler 返回错误 -> ErrorHandler 返回 nil -> 自动 Ack
		}
		var mu sync.Mutex
		acked := make(map[string]int)
		for _, m := range msgs {
			m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error {
				mu.Lock()
				acked[string(m.Payload)]++
				mu.Unlock()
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
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("m", "m"): r},
			messaging.WithErrorHandler(func(ctx context.Context, m *messaging.Message, err error) error {
				mu.Lock()
				ehErrs = append(ehErrs, err)
				mu.Unlock()
				return nil
			}),
		)
		mustSubscribe(t, sm, "m", func(c context.Context, m *messaging.Message) error {
			if string(m.Payload) == "fail" {
				return errors.New("explicit handler failure")
			}
			if string(m.Payload) == "ok" {
				// 连调两次 Ack，第二次必须是幂等 no-op，底层只被调用一次
				_ = m.Ack(c)
				return m.Ack(c)
			}
			return nil
		}, messaging.WithAckMode(messaging.AckManual))

		runDone := startManager(ctx, sm)
		waitCond(t, 2*time.Second, func() bool {
			mu.Lock()
			defer mu.Unlock()
			return acked["ok"] == 1 && acked["none"] == 1 && acked["fail"] == 1
		}, "three messages settled")
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		if err := sm.Down(sctx); err != nil {
			t.Fatal(err)
		}
		recvWithTimeout(t, runDone, 3*time.Second, "Run")

		mu.Lock()
		defer mu.Unlock()
		var sawNotAck bool
		for _, e := range ehErrs {
			if errors.Is(e, messaging.ErrNotAcknowledged) {
				sawNotAck = true
			}
		}
		if len(ehErrs) != 2 || !sawNotAck {
			t.Fatalf("unexpected ErrorHandler errors: %v", ehErrs)
		}
		for _, k := range []string{"ok", "none", "fail"} {
			if acked[k] != 1 {
				t.Fatalf("message %s ack count = %d, want 1", k, acked[k])
			}
		}
	})

	t.Run("Message.Ack 底层失败返回错误且保持未确认状态，可再次 Ack 成功", func(t *testing.T) {
		m := messaging.NewMessage([]byte("x"))
		var calls atomic.Int32
		boom := errors.New("commit rpc failed")
		m.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error {
			if calls.Add(1) == 1 {
				return boom
			}
			return nil
		}))
		if err := m.Ack(ctx); !errors.Is(err, boom) {
			t.Fatalf("first Ack should return underlying error, got %v", err)
		}
		if err := m.Ack(ctx); err != nil {
			t.Fatalf("retry Ack should succeed, got %v", err)
		}
		_ = m.Ack(ctx)
		if calls.Load() != 2 {
			t.Fatalf("underlying ack called %d times, want 2", calls.Load())
		}
	})

	t.Run("DLQErrorHandler：成功发死信后原消息 Ack 且订阅继续；死信 topic 未注册则不 Ack 停订阅", func(t *testing.T) {
		ps := &fakeSender{}
		pm, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
			messaging.NewTopicMapping("orders.DLT", "orders.DLT"): ps,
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

		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("orders", "orders"): r},
			messaging.WithErrorHandler(messaging.DLQErrorHandler(pm, "")))
		processed := make(chan string, 2)
		mustSubscribe(t, sm, "orders", func(_ context.Context, m *messaging.Message) error {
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
		_ = sm.Down(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run exit")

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
		sm2, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("orders", "orders"): r2},
			messaging.WithSubscriberLogger(quietLogger()),
			messaging.WithErrorHandler(messaging.DLQErrorHandler(pm, "not-registered.DLT")))
		mustSubscribe(t, sm2, "orders", func(context.Context, *messaging.Message) error { return errors.New("fail") })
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
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r},
			messaging.WithErrorHandler(func(context.Context, *messaging.Message, error) error { ehCalls.Add(1); return nil }))
		var attempts atomic.Int32
		mustSubscribe(t, sm, "t", func(context.Context, *messaging.Message) error {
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
		_ = sm.Down(sctx)
		recvWithTimeout(t, runDone, 2*time.Second, "Run exit")
	})

	t.Run("Retry 边界语义明确：maxAttempts<=1 不重试，delay<=0 立即重试不等待", func(t *testing.T) {
		var once atomic.Int32
		h := messaging.Retry(0, -time.Hour)(func(context.Context, *messaging.Message) error {
			once.Add(1)
			return errors.New("fail")
		})
		_ = h(ctx, messaging.NewMessage([]byte("x")))
		if once.Load() != 1 {
			t.Fatalf("maxAttempts=0 must execute exactly 1 time, got %d", once.Load())
		}

		var fast atomic.Int32
		start := time.Now()
		h2 := messaging.Retry(3, -time.Second)(func(context.Context, *messaging.Message) error {
			fast.Add(1)
			return errors.New("fail")
		})
		_ = h2(ctx, messaging.NewMessage([]byte("x")))
		if fast.Load() != 3 || time.Since(start) > 500*time.Millisecond {
			t.Fatalf("negative delay must retry immediately 3 times, got n=%d elapsed=%s", fast.Load(), time.Since(start))
		}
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
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("t", "t"): r},
			messaging.WithSubscriberLogger(logger),
			messaging.WithErrorHandler(func(_ context.Context, _ *messaging.Message, err error) error {
				ehErr = err.Error()
				return nil
			}))
		var n atomic.Int32
		mustSubscribe(t, sm, "t", func(context.Context, *messaging.Message) error {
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
		_ = sm.Down(sctx)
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
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("orders", "orders"): r},
			messaging.WithErrorHandler(func(_ context.Context, _ *messaging.Message, err error) error {
				ehCount.Add(1)
				return nil
			}))
		got := make(chan string, 2)
		if err := messaging.SubscribeTyped(sm, "orders", func(_ context.Context, tm *messaging.TypedMessage[Order]) error {
			got <- tm.Payload.ID + "|" + tm.Key + "|" + string(tm.Message.Payload)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		runDone := startManager(ctx, sm)
		first := recvWithTimeout(t, got, 2*time.Second, "typed message")
		if !strings.HasPrefix(first, "o1|key-1|") {
			t.Fatalf("unexpected typed message content: %s", first)
		}
		waitCond(t, 2*time.Second, func() bool { return acks.Load() == 2 && ehCount.Load() == 1 }, "both messages settled")
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		_ = sm.Down(sctx)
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
