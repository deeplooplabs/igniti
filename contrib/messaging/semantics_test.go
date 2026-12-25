package messaging_test

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite/contrib/messaging"
)

// —— 确认语义：未确认消息必须停止推进并让流以错误退出（内存与 Kafka 同构） ——

func TestMemory_UnackedMessageStopsStreamAndSurfacesError(t *testing.T) {
	b := messaging.NewMemory(discardOptions(messaging.WithDLQ(func(ctx context.Context, msg *messaging.RawEvent, cause error) error {
		return errors.New("dlq unreachable")
	}))...)
	defer b.Close(context.Background())

	var calls atomic.Int32
	sub, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		calls.Add(1)
		return errors.New("always fail")
	}, messaging.WithMaxRedeliveries(0), messaging.WithRedeliveryBackoff(time.Millisecond, time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	unit := messaging.SubscriptionUnit(sub)
	errCh := make(chan error, 1)
	go func() { errCh <- unit.Run(context.Background()) }()

	if _, err := messaging.Publish(context.Background(), b, testTopic, map[string]int{"x": 1}); err != nil {
		t.Fatal(err)
	}

	select {
	case err := <-errCh:
		if !errors.Is(err, messaging.ErrUnacknowledged) {
			t.Fatalf("死信发送失败后流必须以 ErrUnacknowledged 退出，实际 %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("死信发送失败后流应停止并让 SubscriptionUnit.Run 返回错误（否则进程装健康）")
	}
	if !errors.Is(sub.Err(), messaging.ErrUnacknowledged) {
		t.Fatalf("Subscription.Err() = %v, want ErrUnacknowledged", sub.Err())
	}

	// 成员已停止推进：后续消息不得再被处理
	if _, err := messaging.Publish(context.Background(), b, testTopic, map[string]int{"x": 2}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if got := calls.Load(); got != 1 {
		t.Fatalf("未确认消息之后不得继续处理后续消息，handler 调用次数 = %d，want 1", got)
	}
}

func TestMemory_QueueReleasedAfterLastConsumerExits(t *testing.T) {
	d := messaging.NewMemoryDriver(messaging.WithMemoryBuffer(1))
	defer d.Close(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	ready := make(chan struct{}, 1)
	consumeDone := make(chan error, 1)
	go func() {
		consumeDone <- d.Consume(ctx, messaging.ConsumeRequest{Topic: "t", Group: "g", Members: 1, Ready: ready},
			func(c context.Context, ev messaging.RawEvent) bool { return true })
	}()
	<-ready
	cancel()
	select {
	case err := <-consumeDone:
		if err != nil {
			t.Fatalf("ctx 取消后 Consume 应返回 nil，实际 %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Consume 未退出")
	}

	// 队列必须已回收：否则容量 1 的孤儿队列会让 Publish 永久阻塞
	pctx, pcancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer pcancel()
	for i := 0; i < 5; i++ {
		if err := d.Publish(pctx, "t", messaging.RawEvent{Payload: []byte("x")}); err != nil {
			t.Fatalf("订阅全部退出后 Publish 不应阻塞或报错（第 %d 条）: %v", i, err)
		}
	}
}

func TestAllFailedHandlersUnsubscribed_DoesNotAck(t *testing.T) {
	d := &blockingDriver{deliverC: make(chan deliverCall, 4)}
	b := messaging.New(d, discardOptions()...)
	defer b.Close(context.Background())

	streamOpts := []messaging.SubscribeOption{
		messaging.WithMaxRedeliveries(5),
		messaging.WithRedeliveryBackoff(80*time.Millisecond, 80*time.Millisecond),
	}
	var aCalls atomic.Int32
	subA, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		aCalls.Add(1)
		return errors.New("always fail")
	}, streamOpts...)
	if err != nil {
		t.Fatal(err)
	}
	// B 成功：保证流在 A 注销后仍存活（不走"流已取消"路径）
	if _, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		return nil
	}, streamOpts...); err != nil {
		t.Fatal(err)
	}

	resC := make(chan bool, 1)
	d.deliverC <- deliverCall{ev: messaging.RawEvent{ID: "m1", Payload: []byte(`{}`)}, resC: resC}

	waitUntil(t, 2*time.Second, "失败 handler 已进入退避窗口", func() bool { return aCalls.Load() >= 1 })
	// 注销唯一失败的 handler（B 仍在，流存活）
	if err := subA.Close(context.Background()); err != nil {
		t.Fatal(err)
	}

	select {
	case ack := <-resC:
		if ack {
			t.Fatal("剩余失败 handler 全部注销时不得确认消息（否则静默丢失）")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("deliver 未返回")
	}
}

// —— handler 超时：必须真取消 ctx、绝不遗弃 goroutine、绝不并发重入 ——

func TestHandlerTimeout_CancelsCtxAndNeverReinvokesConcurrently(t *testing.T) {
	b := messaging.NewMemory(discardOptions()...)
	defer b.Close(context.Background())

	var inFlight, maxInFlight atomic.Int32
	var sawCancel atomic.Bool
	var calls atomic.Int32

	_, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		n := calls.Add(1)
		cur := inFlight.Add(1)
		for {
			m := maxInFlight.Load()
			if cur <= m || maxInFlight.CompareAndSwap(m, cur) {
				break
			}
		}
		defer inFlight.Add(-1)
		if n == 1 {
			<-ctx.Done() // 超时必须真的取消 handler 的 ctx
			sawCancel.Store(true)
			time.Sleep(30 * time.Millisecond) // 模拟"收到取消后仍需收尾"
			return ctx.Err()
		}
		return nil
	}, messaging.WithHandlerTimeout(20*time.Millisecond),
		messaging.WithMaxRedeliveries(3),
		messaging.WithRedeliveryBackoff(time.Millisecond, 2*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := messaging.Publish(context.Background(), b, testTopic, map[string]int{"x": 1}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 3*time.Second, "超时后重投成功", func() bool { return calls.Load() == 2 })

	if !sawCancel.Load() {
		t.Fatal("超时时必须取消 handler 的 ctx（框架不得只在外层返回而放任 handler 继续跑）")
	}
	if got := maxInFlight.Load(); got != 1 {
		t.Fatalf("同一条消息不得并发重入 handler（最大并发 = %d，want 1）", got)
	}
}

func TestSubscriptionClose_WaitsEvenAfterHandlerTimeout(t *testing.T) {
	b := messaging.NewMemory(discardOptions()...)
	defer b.Close(context.Background())

	started := make(chan struct{})
	release := make(chan struct{})
	var startOnce sync.Once
	var finished atomic.Bool

	sub, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		startOnce.Do(func() { close(started) })
		<-release // 故意忽略 ctx 取消
		finished.Store(true)
		return nil
	}, messaging.WithHandlerTimeout(20*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := messaging.Publish(context.Background(), b, testTopic, map[string]int{"x": 1}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("handler 未开始")
	}

	closeReturned := make(chan error, 1)
	go func() { closeReturned <- sub.Close(context.Background()) }()
	select {
	case <-closeReturned:
		t.Fatal("handler 仍在运行时 Close 不得返回（即使已过 handler 超时）")
	case <-time.After(80 * time.Millisecond):
	}

	close(release)
	select {
	case err := <-closeReturned:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handler 返回后 Close 应完成")
	}
	if !finished.Load() {
		t.Fatal("Close 返回时 handler 必须已真正结束（不得遗弃 goroutine）")
	}
}

func TestHandlerGoexit_TreatedAsFailureNotSuccess(t *testing.T) {
	b := messaging.NewMemory(discardOptions()...)
	defer b.Close(context.Background())

	var calls atomic.Int32
	if _, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		if calls.Add(1) == 1 {
			runtime.Goexit() // 不是 panic：recover 抓不到，绝不能被当成成功
		}
		return nil
	}, messaging.WithMaxRedeliveries(2), messaging.WithRedeliveryBackoff(time.Millisecond, 2*time.Millisecond)); err != nil {
		t.Fatal(err)
	}

	if _, err := messaging.Publish(context.Background(), b, testTopic, map[string]int{"x": 1}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 2*time.Second, "Goexit 按失败重投", func() bool { return calls.Load() == 2 })

	// 流仍然健康：下一条正常处理
	if _, err := messaging.Publish(context.Background(), b, testTopic, map[string]int{"x": 2}); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 2*time.Second, "下一条消息正常处理", func() bool { return calls.Load() == 3 })
}

// —— 流/订阅/所有权语义 ——

func TestTopicMappingConflict_SamePhysicalAndGroupRejected(t *testing.T) {
	b := messaging.NewMemory(discardOptions(messaging.WithTopicMapping(map[string]string{
		"logical.a": "phys.shared",
		"logical.b": "phys.shared",
	}))...)
	defer b.Close(context.Background())

	h := func(ctx context.Context, e *messaging.Event[map[string]int]) error { return nil }
	ta := messaging.NewTopic[map[string]int]("logical.a")
	tb := messaging.NewTopic[map[string]int]("logical.b")

	if _, err := messaging.Subscribe(context.Background(), b, ta, h); err != nil {
		t.Fatal(err)
	}
	_, err := messaging.Subscribe(context.Background(), b, tb, h)
	if !errors.Is(err, messaging.ErrTopicMappingConflict) {
		t.Fatalf("两个逻辑 topic 映射到同一物理 topic 且同组应返回 ErrTopicMappingConflict，实际 %v", err)
	}
	// 不同 group 允许（各自独立消费组，广播）
	if _, err := messaging.Subscribe(context.Background(), b, tb, h, messaging.WithGroup("other")); err != nil {
		t.Fatalf("不同 group 应允许: %v", err)
	}
}

func TestWithoutDriverOwnership_BusCloseLeavesDriverOpen(t *testing.T) {
	d := &blockingDriver{deliverC: make(chan deliverCall, 1)}
	b := messaging.New(d, discardOptions(messaging.WithoutDriverOwnership())...)

	if _, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if d.closed.Load() != 0 {
		t.Fatal("WithoutDriverOwnership 时 Bus.Close 不得关闭 Driver")
	}
	if _, err := messaging.Publish(context.Background(), b, testTopic, map[string]int{}); !errors.Is(err, messaging.ErrClosed) {
		t.Fatalf("Bus 关闭后 Publish 应返回 ErrClosed，实际 %v", err)
	}
}

func TestSubscriptionErr_SurvivesLaterClose(t *testing.T) {
	sentinel := errors.New("stream fatal error")
	d := &blockingDriver{}
	d.consumeF = func(ctx context.Context, req messaging.ConsumeRequest, deliver messaging.DeliverFunc) error {
		if req.Ready != nil {
			select {
			case req.Ready <- struct{}{}:
			default:
			}
		}
		time.Sleep(10 * time.Millisecond)
		return sentinel
	}
	b := messaging.New(d, discardOptions()...)
	defer b.Close(context.Background())

	sub, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-sub.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("流异常退出后 Done 应关闭")
	}
	if !errors.Is(sub.Err(), sentinel) {
		t.Fatalf("Subscription.Err() = %v, want %v", sub.Err(), sentinel)
	}
	if err := sub.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !errors.Is(sub.Err(), sentinel) {
		t.Fatalf("后续 Close 不得抹掉流异常退出错误，实际 %v", sub.Err())
	}
}
