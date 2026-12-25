package messaging_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/ignite/contrib/messaging"
)

var testTopic = messaging.NewTopic[map[string]int]("orders.created")

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func discardOptions(extra ...messaging.Option) []messaging.Option {
	base := []messaging.Option{messaging.WithLogger(quietLogger())}
	return append(base, extra...)
}

func waitUntil(t *testing.T, d time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	if !cond() {
		t.Fatalf("条件在 %v 内未满足：%s", d, desc)
	}
}

// blockingDriver 用于精确控制底层消息投递与返回值（验证 commit=true/false 与流退出传播）。
type blockingDriver struct {
	reqCh    chan messaging.ConsumeRequest
	deliverC chan deliverCall
	consumeF func(ctx context.Context, req messaging.ConsumeRequest, d messaging.DeliverFunc) error
	closed   atomic.Int32
	pubMu    sync.Mutex
	pubTopic []string
}

type deliverCall struct {
	ev   messaging.RawEvent
	resC chan bool
}

func (d *blockingDriver) Publish(ctx context.Context, topic string, evs ...messaging.RawEvent) error {
	d.pubMu.Lock()
	defer d.pubMu.Unlock()
	for _, e := range evs {
		if e.Topic != topic {
			return errors.New("ev.Topic 与 Publish 参数 topic 不一致")
		}
		d.pubTopic = append(d.pubTopic, topic)
	}
	return nil
}

func (d *blockingDriver) Consume(ctx context.Context, req messaging.ConsumeRequest, deliver messaging.DeliverFunc) error {
	if d.consumeF != nil {
		return d.consumeF(ctx, req, deliver)
	}
	if d.reqCh != nil {
		d.reqCh <- req
	}
	// 通知 ready
	if req.Ready != nil {
		select {
		case req.Ready <- struct{}{}:
		default:
		}
	}
	for {
		select {
		case <-ctx.Done():
			return nil
		case c := <-d.deliverC:
			res := deliver(ctx, c.ev)
			c.resC <- res
		}
	}
}

func (d *blockingDriver) Close(ctx context.Context) error {
	d.closed.Add(1)
	return nil
}

func TestPublishSubscribe_EndToEndAndLogicalTopic(t *testing.T) {
	d := &blockingDriver{deliverC: make(chan deliverCall, 4)}
	b := messaging.New(d, discardOptions(messaging.WithTopicMapping(map[string]string{"orders.created": "phys_orders_prod"}))...)
	defer b.Close(context.Background())

	type ev struct {
		seen messaging.Event[map[string]int]
	}
	seenC := make(chan ev, 1)
	sub, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		seenC <- ev{*e}
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// 底层消费的物理 topic 必须是映射后的名字，Group 为默认 "default"（无自动拼接）
	id, err := messaging.Publish(context.Background(), b, testTopic, map[string]int{"qty": 3}, messaging.WithKey("order-1"), messaging.WithHeader("trace", "abc"))
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if id == "" {
		t.Fatal("Publish 应返回非空消息 ID")
	}

	// 从 fake driver 手动塞一条带该 id 的线上消息（Physical topic）
	resC := make(chan bool, 1)
	d.deliverC <- deliverCall{ev: messaging.RawEvent{
		ID: id, Topic: "phys_orders_prod", Key: "order-1",
		Headers: map[string]string{"trace": "abc", messaging.HeaderID: id},
		Payload: []byte(`{"qty":3}`),
	}, resC: resC}
	select {
	case ack := <-resC:
		if !ack {
			t.Fatal("成功处理应返回 ack=true")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("deliver 未返回")
	}

	got := <-seenC
	if got.seen.ID != id || got.seen.Topic != "orders.created" || got.seen.Key != "order-1" || got.seen.Payload["qty"] != 3 || got.seen.Header("trace") != "abc" {
		t.Fatalf("事件字段不符合预期: %+v", got.seen)
	}
	_ = sub.Close(context.Background())
}

func TestGroupNamingAndStreamSharing(t *testing.T) {
	d := &blockingDriver{}
	var mu sync.Mutex
	var reqs []messaging.ConsumeRequest
	d.consumeF = func(ctx context.Context, req messaging.ConsumeRequest, deliver messaging.DeliverFunc) error {
		mu.Lock()
		reqs = append(reqs, req)
		mu.Unlock()
		if req.Ready != nil {
			select {
			case req.Ready <- struct{}{}:
			default:
			}
		}
		<-ctx.Done()
		return nil
	}
	b := messaging.New(d, discardOptions()...)
	defer b.Close(context.Background())

	h := func(ctx context.Context, e *messaging.Event[map[string]int]) error { return nil }
	s1, err := messaging.Subscribe(context.Background(), b, testTopic, h)
	if err != nil {
		t.Fatal(err)
	}
	// 同 topic 同 group（未显式指定 = default）共享流，只建 1 条 Consume
	s2, err := messaging.Subscribe(context.Background(), b, testTopic, h)
	if err != nil {
		t.Fatal(err)
	}
	// 显式不同 group → 独立流
	s3, err := messaging.Subscribe(context.Background(), b, testTopic, h, messaging.WithGroup("billing"), messaging.WithMembers(4))
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		_ = s1.Close(context.Background())
		_ = s2.Close(context.Background())
		_ = s3.Close(context.Background())
	}()

	mu.Lock()
	defer mu.Unlock()
	if len(reqs) != 2 {
		t.Fatalf("Consume 调用次数 = %d, want 2（default 组共享 1 条 + billing 组 1 条）", len(reqs))
	}
	var defaultReq, billingReq *messaging.ConsumeRequest
	for i := range reqs {
		switch reqs[i].Group {
		case "default":
			defaultReq = &reqs[i]
		case "billing":
			billingReq = &reqs[i]
		}
	}
	if defaultReq == nil || defaultReq.Group != "default" {
		t.Fatalf("默认消费组应为固定 default，实际 %+v", reqs)
	}
	if billingReq == nil || billingReq.Members != 4 {
		t.Fatalf("billing 组参数错误: %+v", reqs)
	}
}

func TestStreamConfigConflict_ReturnsErrorAndHandlerOptsDoNot(t *testing.T) {
	b := messaging.NewMemory(discardOptions()...)
	defer b.Close(context.Background())
	h := func(ctx context.Context, e *messaging.Event[map[string]int]) error { return nil }

	_, err := messaging.Subscribe(context.Background(), b, testTopic, h, messaging.WithMaxRedeliveries(3))
	if err != nil {
		t.Fatal(err)
	}
	// 流级参数不一致 → 报冲突
	_, err = messaging.Subscribe(context.Background(), b, testTopic, h, messaging.WithMaxRedeliveries(10))
	if !errors.Is(err, messaging.ErrStreamConfigConflict) {
		t.Fatalf("期望 ErrStreamConfigConflict，实际 %v", err)
	}
	// handler 级参数不同（超时不同）→ 允许共享流，不冲突
	_, err = messaging.Subscribe(context.Background(), b, testTopic, h, messaging.WithMaxRedeliveries(3), messaging.WithHandlerTimeout(time.Second))
	if err != nil {
		t.Fatalf("handler 级超时不同不应触发流配置冲突: %v", err)
	}
	// 不同 group 配置不同 → 独立流，允许
	_, err = messaging.Subscribe(context.Background(), b, testTopic, h, messaging.WithGroup("other"), messaging.WithMaxRedeliveries(99))
	if err != nil {
		t.Fatalf("不同 group 允许独立参数: %v", err)
	}
}

func TestFanOut_RedeliveryOnlyRerunsFailedHandlers(t *testing.T) {
	b := messaging.NewMemory(discardOptions()...)
	defer b.Close(context.Background())

	var okCalls atomic.Int32
	var flakyCalls atomic.Int32
	doneC := make(chan struct{}, 1)

	_, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		okCalls.Add(1)
		return nil
	}, messaging.WithMaxRedeliveries(5), messaging.WithRedeliveryBackoff(time.Millisecond, 5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	_, err = messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		n := flakyCalls.Add(1)
		if n < 3 {
			return errors.New("temporary downstream failure")
		}
		select {
		case doneC <- struct{}{}:
		default:
		}
		return nil
	}, messaging.WithMaxRedeliveries(5), messaging.WithRedeliveryBackoff(time.Millisecond, 5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	_, err = messaging.Publish(context.Background(), b, testTopic, map[string]int{"id": 1})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-doneC:
	case <-time.After(2 * time.Second):
		t.Fatal("flaky handler 未完成")
	}
	// 再发第二条确认消费位点正常推进
	_, err = messaging.Publish(context.Background(), b, testTopic, map[string]int{"id": 2})
	if err != nil {
		t.Fatal(err)
	}
	waitUntil(t, time.Second, "第二条消息被两个 handler 处理", func() bool {
		return okCalls.Load() >= 2
	})
	// 核心断言：ok handler 只处理 2 条消息各一次（绝不因隔壁 flaky handler 重投而连坐重跑）
	if got := okCalls.Load(); got != 2 {
		t.Fatalf("成功 handler 被调用了 %d 次，期望恰好 2 次（发生连坐重跑）", got)
	}
	if got := flakyCalls.Load(); got != 4 { // 第一条 3 次 + 第二条 1 次
		t.Fatalf("flaky handler 调用次数 = %d，期望 4", got)
	}
}

func TestDifferentGroups_EachReceivesFullCopy(t *testing.T) {
	b := messaging.NewMemory(discardOptions()...)
	defer b.Close(context.Background())

	var g1, g2 atomic.Int32
	for _, g := range []string{"g1", "g2"} {
		g := g
		_, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
			if g == "g1" {
				g1.Add(1)
			} else {
				g2.Add(1)
			}
			return nil
		}, messaging.WithGroup(g))
		if err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 10; i++ {
		if _, err := messaging.Publish(context.Background(), b, testTopic, map[string]int{"i": i}); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, 2*time.Second, "两个不同消费组各收到 10 条", func() bool { return g1.Load() == 10 && g2.Load() == 10 })
}

func TestPoisonMessage_SkippedAfterMaxRedeliveriesAndDoesNotBlockQueue(t *testing.T) {
	b := messaging.NewMemory(discardOptions()...)
	defer b.Close(context.Background())

	var poisonCalls, goodCalls atomic.Int32
	sub, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		if e.Payload["poison"] == 1 {
			poisonCalls.Add(1)
			return errors.New("permanent poison error")
		}
		goodCalls.Add(1)
		return nil
	}, messaging.WithMaxRedeliveries(3), messaging.WithRedeliveryBackoff(time.Millisecond, 3*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close(context.Background())

	_, _ = messaging.Publish(context.Background(), b, testTopic, map[string]int{"poison": 1})
	_, _ = messaging.Publish(context.Background(), b, testTopic, map[string]int{"poison": 0})

	// Members 默认 1 串行：毒消息必须在止损后放行后面的好消息
	waitUntil(t, 2*time.Second, "毒消息止损后后续好消息正常处理", func() bool { return goodCalls.Load() == 1 })
	// 原始 1 次 + 重投 3 次 = 4 次尝试
	if got := poisonCalls.Load(); got != 4 {
		t.Fatalf("毒消息调用次数 = %d，期望 4（1 次原始 + 3 次重投）", got)
	}
}

func TestPanicGoesThroughUnifiedRedeliveryAndDLQ(t *testing.T) {
	dlqC := make(chan *messaging.RawEvent, 2)
	causeC := make(chan error, 1)
	// 死信钩子：收集死信事件（实际应用中也可闭包捕获 bus 后 b.Publish 发到指定死信 topic）
	bDlq := messaging.NewMemory(discardOptions(messaging.WithDLQ(func(ctx context.Context, msg *messaging.RawEvent, cause error) error {
		dlqC <- msg
		causeC <- cause
		return nil
	}))...)
	defer bDlq.Close(context.Background())

	var panics atomic.Int32
	_, err := messaging.Subscribe(context.Background(), bDlq, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		panics.Add(1)
		panic("boom in handler")
	}, messaging.WithMaxRedeliveries(2), messaging.WithRedeliveryBackoff(time.Millisecond, 2*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	_, err = messaging.Publish(context.Background(), bDlq, testTopic, map[string]int{"a": 1}, messaging.WithKey("k-panic"))
	if err != nil {
		t.Fatal(err)
	}
	select {
	case msg := <-dlqC:
		if msg.Key != "k-panic" {
			t.Fatalf("DLQ 收到消息 Key = %q，期望 k-panic", msg.Key)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("超时未收到 DLQ 死信")
	}
	select {
	case cause := <-causeC:
		if cause == nil {
			t.Fatal("DLQ cause 不应为 nil")
		}
	case <-time.After(time.Second):
		t.Fatal("未收到 DLQ cause")
	}
	if got := panics.Load(); got != 3 { // 原始 1 + 重投 2
		t.Fatalf("panic 重投次数不符合预期: %d（期望 3）", got)
	}
}

func TestDLQFailure_LeavesOriginalMessageUnacknowledged(t *testing.T) {
	d := &blockingDriver{deliverC: make(chan deliverCall, 4)}
	b := messaging.New(d, discardOptions(messaging.WithDLQ(func(ctx context.Context, msg *messaging.RawEvent, cause error) error {
		return errors.New("dlq broker unreachable")
	}))...)
	defer b.Close(context.Background())

	sub, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		return errors.New("always fail")
	}, messaging.WithMaxRedeliveries(0), messaging.WithRedeliveryBackoff(time.Millisecond, time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close(context.Background())

	resC := make(chan bool, 1)
	d.deliverC <- deliverCall{ev: messaging.RawEvent{ID: "m1", Payload: []byte(`{}`)}, resC: resC}
	select {
	case ack := <-resC:
		if ack {
			t.Fatal("死信发送失败时绝不能确认原消息（ack 应为 false）")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("等待 deliver 结果超时")
	}
}

func TestHandlerTimeout_TriggersRedelivery(t *testing.T) {
	b := messaging.NewMemory(discardOptions()...)
	defer b.Close(context.Background())

	var calls atomic.Int32
	_, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		n := calls.Add(1)
		if n == 1 {
			<-ctx.Done() // 第一次故意等到超时被取消 ctx
			return ctx.Err()
		}
		return nil
	}, messaging.WithHandlerTimeout(30*time.Millisecond), messaging.WithMaxRedeliveries(3), messaging.WithRedeliveryBackoff(time.Millisecond, 5*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	_, _ = messaging.Publish(context.Background(), b, testTopic, map[string]int{"x": 1})
	waitUntil(t, 2*time.Second, "超时后重投成功", func() bool { return calls.Load() == 2 })
	time.Sleep(50 * time.Millisecond)
	if calls.Load() != 2 {
		t.Fatalf("不应继续多调 handler: %d", calls.Load())
	}
}

func TestSubscriptionClose_WaitsInFlightAndDoesNotAffectPeers(t *testing.T) {
	b := messaging.NewMemory(discardOptions()...)
	defer b.Close(context.Background())

	started := make(chan struct{})
	release := make(chan struct{})
	var slowCalls, peerCalls atomic.Int32

	slowSub, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		if slowCalls.Add(1) == 1 {
			close(started)
			<-release
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		peerCalls.Add(1)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	_, _ = messaging.Publish(context.Background(), b, testTopic, map[string]int{"n": 1})
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("slow handler 未开始")
	}

	closeReturned := make(chan error, 1)
	go func() { closeReturned <- slowSub.Close(context.Background()) }()
	// 给一点调度时间确认 Close 正在等待在途
	select {
	case <-closeReturned:
		t.Fatal("在途 handler 未完成时 Close 不应提前返回")
	case <-time.After(30 * time.Millisecond):
	}

	// 在 slow 在途期间关闭后，peer 仍应能处理后续消息
	// 先发 peer 验证消息（注意 Members=1 单 worker 串行，本条正在 slow 里阻塞，peer 消息排在队列里，等 release 后执行）
	close(release)
	if err := <-closeReturned; err != nil {
		t.Fatalf("Close 返回错误: %v", err)
	}
	select {
	case <-slowSub.Done():
	case <-time.After(time.Second):
		t.Fatal("Close 完成后 Done 未关闭")
	}
	if slowSub.Err() != nil {
		t.Fatalf("正常 Close 后 Err 应为 nil，实际 %v", slowSub.Err())
	}

	_, _ = messaging.Publish(context.Background(), b, testTopic, map[string]int{"n": 2})
	waitUntil(t, time.Second, "peer handler 继续收到第二条消息", func() bool { return peerCalls.Load() >= 1 })
	time.Sleep(30 * time.Millisecond)
	if slowCalls.Load() != 1 {
		t.Fatalf("Close 后 slow handler 不应再被调用，实际调用 %d 次", slowCalls.Load())
	}
}

func TestParentContextCancel_AutoClosesSubscription(t *testing.T) {
	b := messaging.NewMemory(discardOptions()...)
	defer b.Close(context.Background())

	ctx, cancel := context.WithCancel(context.Background())
	sub, err := messaging.Subscribe(ctx, b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	select {
	case <-sub.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("父 ctx 取消后订阅未自动关闭")
	}
}

func TestUnderlyingStreamFailure_PropagatesToSubscriptionAndUnit(t *testing.T) {
	sentinel := errors.New("broker fatal error")
	d := &blockingDriver{}
	d.consumeF = func(ctx context.Context, req messaging.ConsumeRequest, deliver messaging.DeliverFunc) error {
		if req.Ready != nil {
			select {
			case req.Ready <- struct{}{}:
			default:
			}
		}
		time.Sleep(20 * time.Millisecond)
		return sentinel
	}
	b := messaging.New(d, discardOptions()...)
	defer b.Close(context.Background())

	sub, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error { return nil })
	if err != nil {
		t.Fatalf("Subscribe 应已同步建立（ready 已发）: %v", err)
	}
	unit := messaging.SubscriptionUnit(sub)
	errCh := make(chan error, 1)
	go func() { errCh <- unit.Run(context.Background()) }()
	select {
	case got := <-errCh:
		if !errors.Is(got, sentinel) {
			t.Fatalf("SubUnit.Run 应返回底层致命错误 %v，实际 %v", sentinel, got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("底层流退出未传播给 SubUnit.Run")
	}
	if !errors.Is(sub.Err(), sentinel) {
		t.Fatalf("Subscription.Err() = %v, want %v", sub.Err(), sentinel)
	}
}

func TestBusClose_ClosesDriverOnceAndRejectsFurtherOps(t *testing.T) {
	d := &blockingDriver{deliverC: make(chan deliverCall, 1)}
	b := messaging.New(d, discardOptions()...)
	sub, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	_ = sub

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := b.Close(ctx); err != nil {
		t.Fatalf("Bus.Close: %v", err)
	}
	if err := b.Close(ctx); err != nil {
		t.Fatalf("第二次 Bus.Close: %v", err)
	}
	if d.closed.Load() != 1 {
		t.Fatalf("Driver.Close 调用次数 = %d，期望 1", d.closed.Load())
	}
	if _, err := messaging.Publish(context.Background(), b, testTopic, map[string]int{}); !errors.Is(err, messaging.ErrClosed) {
		t.Fatalf("关闭后 Publish 应返回 ErrClosed，实际 %v", err)
	}
	if _, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error { return nil }); !errors.Is(err, messaging.ErrClosed) {
		t.Fatalf("关闭后 Subscribe 应返回 ErrClosed，实际 %v", err)
	}
}

func TestPublisherInjectionAndBytesMarshaler(t *testing.T) {
	b := messaging.NewMemory(discardOptions(messaging.WithMarshaler(messaging.BytesMarshaler{}))...)
	defer b.Close(context.Background())

	bt := messaging.NewTopic[string]("raw.bytes")
	pub := messaging.NewPublisher(b, bt)
	gotC := make(chan string, 2)
	sub, err := messaging.Subscribe(context.Background(), b, bt, func(ctx context.Context, e *messaging.Event[string]) error {
		gotC <- e.Payload
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close(context.Background())

	if _, err := pub.Publish(context.Background(), "hello-bytes"); err != nil {
		t.Fatal(err)
	}
	select {
	case s := <-gotC:
		if s != "hello-bytes" {
			t.Fatalf("收到 = %q", s)
		}
	case <-time.After(time.Second):
		t.Fatal("BytesMarshaler 消息未收到")
	}
}

func TestConcurrentPublishAndDynamicSubscribeClose_RaceClean(t *testing.T) {
	b := messaging.NewMemory(discardOptions()...)
	defer b.Close(context.Background())

	var total atomic.Int32
	baseSub, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
		total.Add(1)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer baseSub.Close(context.Background())

	var wg sync.WaitGroup
	// 并发动态订阅与关闭（同 group 共享流）
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 15; j++ {
				s, err := messaging.Subscribe(context.Background(), b, testTopic, func(ctx context.Context, e *messaging.Event[map[string]int]) error {
					return nil
				})
				if err == nil {
					cctx, cancel := context.WithTimeout(context.Background(), time.Second)
					_ = s.Close(cctx)
					cancel()
				}
			}
		}()
	}
	// 并发发布
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 40; j++ {
				if _, err := messaging.Publish(context.Background(), b, testTopic, map[string]int{"j": j}); err != nil {
					t.Errorf("并发 Publish 失败: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
	waitUntil(t, 5*time.Second, "基础订阅收到全部 240 条消息", func() bool { return total.Load() == 240 })
}
