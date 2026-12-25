package eventbus_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite/contrib/eventbus"
)

type order struct {
	ID     string `json:"id"`
	Amount int    `json:"amount"`
}

var OrderCreated = eventbus.NewTopic[order]("order.created")

// 编译期保证：*eventbus.SubUnit 满足 Unit 形状（结构化接口断言，不 import 核心）。
type unitShape interface {
	Run(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

var _ unitShape = (*eventbus.SubUnit)(nil)

func waitFor(t testing.TB, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("condition not met within %s", timeout)
}

// capturingTransport 包一层内存 transport，记录 Bus dispatch 返回的错误。
type capturingTransport struct {
	eventbus.Transport

	mu   sync.Mutex
	last error
	n    int
}

func (t *capturingTransport) Subscribe(ctx context.Context, topic string, h eventbus.HandlerFunc) (eventbus.Subscription, error) {
	return t.Transport.Subscribe(ctx, topic, func(ctx context.Context, e *eventbus.RawEvent) error {
		err := h(ctx, e)
		t.mu.Lock()
		t.last = err
		t.n++
		t.mu.Unlock()
		return err
	})
}

func (t *capturingTransport) snapshot() (error, int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.last, t.n
}

func TestPublishSubscribe_RoundTrip(t *testing.T) {
	b := eventbus.NewMemoryBus()
	defer b.Close(context.Background())

	got := make(chan *eventbus.Event[order], 1)
	sub, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error {
			got <- e
			return nil
		})
	if err != nil {
		t.Fatalf("Subscribe() = %v", err)
	}
	defer sub.Close(context.Background())

	id, err := eventbus.Publish(context.Background(), b, OrderCreated, order{ID: "o-1", Amount: 42},
		eventbus.WithKey("o-1"),
		eventbus.WithHeaders(map[string]string{"trace": "t1"}),
	)
	if err != nil {
		t.Fatalf("Publish() = %v", err)
	}
	if id == "" {
		t.Error("Publish 应返回消息 ID")
	}

	select {
	case e := <-got:
		if e.Payload.ID != "o-1" || e.Payload.Amount != 42 {
			t.Errorf("payload = %+v, want {o-1 42}", e.Payload)
		}
		if e.Key != "o-1" {
			t.Errorf("key = %q, want o-1", e.Key)
		}
		if e.Headers["trace"] != "t1" {
			t.Errorf("headers = %v, want trace=t1", e.Headers)
		}
		if e.Topic != "order.created" {
			t.Errorf("topic = %q, want order.created", e.Topic)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("未收到消息")
	}
}

func TestPublish_DoesNotMutateCallerEvent(t *testing.T) {
	b := eventbus.NewMemoryBus()
	defer b.Close(context.Background())

	raw := &eventbus.RawEvent{Payload: []byte(`{}`)}
	if _, err := b.Publish(context.Background(), "t", raw, eventbus.WithKey("k")); err != nil {
		t.Fatalf("Publish() = %v", err)
	}
	if raw.ID != "" || raw.Topic != "" || raw.Key != "" {
		t.Errorf("Publish 不应修改调用方传入的对象，实际 %+v", raw)
	}
}

func TestFanOut_AllHandlersReceive(t *testing.T) {
	b := eventbus.NewMemoryBus()
	defer b.Close(context.Background())

	var a, c atomic.Int32
	subA, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error { a.Add(1); return nil })
	if err != nil {
		t.Fatalf("Subscribe() = %v", err)
	}
	defer subA.Close(context.Background())

	subB, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error { c.Add(1); return nil })
	if err != nil {
		t.Fatalf("Subscribe() = %v", err)
	}
	defer subB.Close(context.Background())

	if _, err := eventbus.Publish(context.Background(), b, OrderCreated, order{ID: "o-1"}); err != nil {
		t.Fatalf("Publish() = %v", err)
	}

	waitFor(t, 2*time.Second, func() bool { return a.Load() == 1 && c.Load() == 1 })
}

func TestRetry_ThenSuccess(t *testing.T) {
	b := eventbus.NewMemoryBus()
	defer b.Close(context.Background())

	var attempts atomic.Int32
	sub, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error {
			if attempts.Add(1) < 3 {
				return errors.New("transient")
			}
			return nil
		},
		eventbus.WithRetry(eventbus.Retry{MaxRetries: 3, Backoff: time.Millisecond}),
	)
	if err != nil {
		t.Fatalf("Subscribe() = %v", err)
	}
	defer sub.Close(context.Background())

	if _, err := eventbus.Publish(context.Background(), b, OrderCreated, order{}); err != nil {
		t.Fatalf("Publish() = %v", err)
	}

	waitFor(t, 2*time.Second, func() bool { return attempts.Load() == 3 })
}

func TestPanic_IsTerminal(t *testing.T) {
	tr := &capturingTransport{Transport: eventbus.NewMemoryTransport()}
	b := eventbus.NewBus(tr)
	defer b.Close(context.Background())

	var attempts atomic.Int32
	sub, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error {
			attempts.Add(1)
			panic("kaboom")
		},
		eventbus.WithRetry(eventbus.Retry{MaxRetries: 3, Backoff: time.Millisecond}),
	)
	if err != nil {
		t.Fatalf("Subscribe() = %v", err)
	}
	defer sub.Close(context.Background())

	if _, err := eventbus.Publish(context.Background(), b, OrderCreated, order{}); err != nil {
		t.Fatalf("Publish() = %v", err)
	}

	waitFor(t, 2*time.Second, func() bool { _, n := tr.snapshot(); return n > 0 })
	if got := attempts.Load(); got != 1 {
		t.Errorf("panic 应是终态不重试，实际调用 %d 次", got)
	}
	last, _ := tr.snapshot()
	if last == nil || !strings.Contains(last.Error(), "panicked") {
		t.Errorf("dispatch 错误 = %v, want 含 panicked", last)
	}
}

func TestAutoAck_SwallowsHandlerError(t *testing.T) {
	tr := &capturingTransport{Transport: eventbus.NewMemoryTransport()}
	b := eventbus.NewBus(tr)
	defer b.Close(context.Background())

	sub, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error { return errors.New("nope") },
		eventbus.WithAutoAck(),
	)
	if err != nil {
		t.Fatalf("Subscribe() = %v", err)
	}
	defer sub.Close(context.Background())

	if _, err := eventbus.Publish(context.Background(), b, OrderCreated, order{}); err != nil {
		t.Fatalf("Publish() = %v", err)
	}

	waitFor(t, 2*time.Second, func() bool { _, n := tr.snapshot(); return n > 0 })
	if last, _ := tr.snapshot(); last != nil {
		t.Errorf("AutoAck 下 dispatch 应返回 nil，实际 %v", last)
	}
}

func TestWithoutAutoAck_DispatchReturnsError(t *testing.T) {
	tr := &capturingTransport{Transport: eventbus.NewMemoryTransport()}
	b := eventbus.NewBus(tr)
	defer b.Close(context.Background())

	sub, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error { return errors.New("nope") },
	)
	if err != nil {
		t.Fatalf("Subscribe() = %v", err)
	}
	defer sub.Close(context.Background())

	if _, err := eventbus.Publish(context.Background(), b, OrderCreated, order{}); err != nil {
		t.Fatalf("Publish() = %v", err)
	}

	waitFor(t, 2*time.Second, func() bool { _, n := tr.snapshot(); return n > 0 })
	if last, _ := tr.snapshot(); last == nil {
		t.Error("默认应把 handler 失败当作未确认")
	}
}

func TestSubscriptionClose_StopsDelivery(t *testing.T) {
	b := eventbus.NewMemoryBus()
	defer b.Close(context.Background())

	var got atomic.Int32
	sub, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error { got.Add(1); return nil })
	if err != nil {
		t.Fatalf("Subscribe() = %v", err)
	}

	if err := sub.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	if err := sub.Close(context.Background()); err != nil {
		t.Errorf("重复 Close() = %v, want nil（幂等）", err)
	}

	if _, err := eventbus.Publish(context.Background(), b, OrderCreated, order{}); err != nil {
		t.Fatalf("Publish() = %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	if got.Load() != 0 {
		t.Errorf("关闭后不应再投递，实际收到 %d 条", got.Load())
	}
}

func TestSubscriptionUnit(t *testing.T) {
	b := eventbus.NewMemoryBus()
	defer b.Close(context.Background())

	sub, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error { return nil })
	if err != nil {
		t.Fatalf("Subscribe() = %v", err)
	}
	unit := eventbus.SubscriptionUnit(sub)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- unit.Run(ctx) }()

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run() = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ctx 取消后 Run 未返回")
	}

	if err := unit.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown() = %v", err)
	}
}

func TestBusClose(t *testing.T) {
	b := eventbus.NewMemoryBus()

	sub, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error { return nil })
	if err != nil {
		t.Fatalf("Subscribe() = %v", err)
	}
	_ = sub

	if err := b.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	if _, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error { return nil }); err == nil {
		t.Error("Bus 关闭后 Subscribe 应报错")
	}
}

func TestSubscribe_FailsSynchronouslyOnClosedBus(t *testing.T) {
	b := eventbus.NewBus(eventbus.NewMemoryTransport())
	if err := b.Close(context.Background()); err != nil {
		t.Fatalf("Close() = %v", err)
	}
	if _, err := eventbus.Subscribe(context.Background(), b, OrderCreated,
		func(ctx context.Context, e *eventbus.Event[order]) error { return nil }); err == nil {
		t.Fatal("Subscribe() = nil, want error（失败应当场同步返回）")
	}
}
