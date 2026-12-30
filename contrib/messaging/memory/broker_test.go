package memory_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/messaging"
	"github.com/deeplooplabs/igniti/contrib/messaging/memory"
)

func TestMemoryInterfaceCompliance(t *testing.T) {
	b := mustBroker(t)
	var s messaging.Sender = b.NewSender("x")
	var r messaging.Receiver = b.NewReceiver("x", memory.ConsumerConfig{Group: "g"})
	if s == nil || r == nil {
		t.Fatal("nil handle")
	}
	// memory 无分区能力：绝不能实现 PartitionedReceiver
	if _, ok := r.(messaging.PartitionedReceiver); ok {
		t.Fatal("memory receiver must NOT implement PartitionedReceiver")
	}
	_ = b.Close(context.Background())
}

func TestMemoryGroupAndRetentionSemantics(t *testing.T) {
	b := mustBroker(t)
	defer b.Close(context.Background())

	// 1) 没有消费者时 Publish 正常成功（不报无消费者错误）
	s := b.NewSender("orders")
	for i := range 3 {
		if err := s.Send(context.Background(), msgBytes(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatalf("publish without consumer must succeed, got %v", err)
		}
	}

	// 2) 后建的 StartFromLatest=true 组不应收到历史消息；默认（earliest）组应收到全部历史消息。
	rLatest := b.NewReceiver("orders", memory.ConsumerConfig{Group: "late", StartFromLatest: true})
	lmc, _, err := rLatest.Receive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	rEarly := b.NewReceiver("orders", memory.ConsumerConfig{Group: "early"})
	emc, _, err := rEarly.Receive(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var earlyGot []string
	for range 3 {
		m := <-emc
		earlyGot = append(earlyGot, string(m.Payload))
		if err := m.Ack(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if fmt.Sprint(earlyGot) != "[m0 m1 m2]" {
		t.Fatalf("earliest group should read all retained history, got %v", earlyGot)
	}

	// late 组在新消息到来前不应收到历史消息
	select {
	case m := <-lmc:
		t.Fatalf("StartFromLatest group must not receive pre-group-creation messages, got %s", m.Payload)
	case <-time.After(80 * time.Millisecond):
	}

	// 再发一条：late 与 early 两个独立组各自收到一份
	if err := s.Send(ctx, msgBytes("m3")); err != nil {
		t.Fatal(err)
	}
	lm := <-lmc
	em := <-emc
	if string(lm.Payload) != "m3" || string(em.Payload) != "m3" {
		t.Fatalf("both groups should get m3 independently: late=%s early=%s", lm.Payload, em.Payload)
	}
	lm.Headers["k"] = "v"
	em.Payload[0] = 'X'
	if string(lm.Payload) != "m3" || lm.Header("k") != "v" {
		t.Fatal("payload of independent groups must be isolated copies")
	}
	_ = rLatest.Close(ctx)
	_ = rEarly.Close(ctx)
}

func TestMemoryContiguousPrefixCommitAndRedelivery(t *testing.T) {
	b := mustBroker(t)
	defer b.Close(context.Background())
	s := b.NewSender("orders")
	for i := range 4 {
		if err := s.Send(context.Background(), msgBytes(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatal(err)
		}
	}

	// 直接驱动 SPI：取出 offset 0,1,2，只乱序 Ack 1 和 2（0 未确认）
	r1 := b.NewReceiver("orders", memory.ConsumerConfig{Group: "g"})
	mc1, _, err := r1.Receive(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var got1 []*messaging.Message
	for range 3 {
		select {
		case m := <-mc1:
			got1 = append(got1, m)
		case <-ctx.Done():
			t.Fatal("timeout fetching initial 3")
		}
	}
	if err := got1[1].Ack(ctx); err != nil {
		t.Fatal(err)
	}
	if err := got1[2].Ack(ctx); err != nil {
		t.Fatal(err)
	}

	// 不确认 offset 0 直接关闭会话
	cctx, ccancel := context.WithTimeout(ctx, time.Second)
	if err := r1.Close(cctx); err != nil {
		t.Fatal(err)
	}
	ccancel()

	// 同组新会话：必须先收到未确认的 offset 0，确认后跳过了已确认的 1、2，直接给从未投递的 offset 3。
	r2 := b.NewReceiver("orders", memory.ConsumerConfig{Group: "g"})
	mc2, _, err := r2.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m0 := <-mc2
	if memory.Offset(m0) != 0 {
		t.Fatalf("first redelivered message must be unacked offset 0, got %d", memory.Offset(m0))
	}
	if err := m0.Ack(ctx); err != nil {
		t.Fatal(err)
	}
	m3 := <-mc2
	if memory.Offset(m3) != 3 {
		t.Fatalf("expected offset 3 next (offsets 1,2 already acked, continuous prefix advanced to 3), got %d", memory.Offset(m3))
	}
	select {
	case extra := <-mc2:
		t.Fatalf("unexpected extra message after offset 3: offset=%d", memory.Offset(extra))
	case <-time.After(80 * time.Millisecond):
	}
	_ = r2.Close(ctx)
}

func TestMemoryGroupSessionFailoverAndCompetition(t *testing.T) {
	b := mustBroker(t)
	defer b.Close(context.Background())
	s := b.NewSender("t")

	// 会话 A 取出 2 条但不确认即退出
	ra := b.NewReceiver("t", memory.ConsumerConfig{Group: "g"})
	ma, _, _ := ra.Receive(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	if err := s.Send(ctx, msgBytes("a"), msgBytes("b"), msgBytes("c"), msgBytes("d")); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		select {
		case <-ma:
		case <-ctx.Done():
			t.Fatal("timeout A receive")
		}
	}
	_ = ra.Close(ctx) // 这 2 条未 Ack，释放回组

	// 两个同组会话 B、C 竞争：每条只被一个会话拿到一次，合计不重不丢。
	rb := b.NewReceiver("t", memory.ConsumerConfig{Group: "g"})
	rc := b.NewReceiver("t", memory.ConsumerConfig{Group: "g"})
	mb, _, _ := rb.Receive(ctx)
	mc, _, _ := rc.Receive(ctx)

	seen := make(chan string, 16)
	var wg sync.WaitGroup
	collect := func(ch <-chan *messaging.Message, stop <-chan struct{}) {
		defer wg.Done()
		for {
			select {
			case m := <-ch:
				seen <- string(m.Payload)
				_ = m.Ack(ctx)
			case <-stop:
				return
			}
		}
	}
	stopCollect := make(chan struct{})
	wg.Add(2)
	go collect(mb, stopCollect)
	go collect(mc, stopCollect)

	got := map[string]int{}
	deadline := time.After(2 * time.Second)
	for len(got) < 4 {
		select {
		case k := <-seen:
			got[k]++
		case <-deadline:
			t.Fatalf("timed out collecting 4 distinct messages across competing group sessions, got %v", got)
		}
	}
	close(stopCollect)
	_ = rb.Close(ctx)
	_ = rc.Close(ctx)
	wg.Wait()

	for _, k := range []string{"a", "b", "c", "d"} {
		if got[k] != 1 {
			t.Fatalf("message %q delivered %d times across competing group sessions, want exactly 1, full=%v", k, got[k], got)
		}
	}
}

func TestMemoryCapacityBackpressureAndClose(t *testing.T) {
	b := mustBroker(t, memory.WithCapacity(2))
	s := b.NewSender("bounded")
	ctx := context.Background()
	if err := s.Send(ctx, msgBytes("1"), msgBytes("2")); err != nil {
		t.Fatal(err)
	}

	shortCtx, cancelShort := context.WithTimeout(ctx, 60*time.Millisecond)
	defer cancelShort()
	if err := s.Send(shortCtx, msgBytes("3")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("full log must backpressure Send until ctx expires, got %v", err)
	}

	r := b.NewReceiver("bounded", memory.ConsumerConfig{Group: "g"})
	mc, _, err := r.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m := <-mc
	if err := m.Ack(ctx); err != nil {
		t.Fatal(err)
	}
	sendCtx, cancelSend := context.WithTimeout(ctx, 2*time.Second)
	defer cancelSend()
	if err := s.Send(sendCtx, msgBytes("3")); err != nil {
		t.Fatalf("Send after space freed must succeed: %v", err)
	}
	_ = r.Close(ctx)

	if err := b.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.Send(ctx, msgBytes("x")); !errors.Is(err, messaging.ErrClosed) {
		t.Fatalf("Send after Broker.Close should return ErrClosed, got %v", err)
	}
	_, _, err = b.NewReceiver("bounded", memory.ConsumerConfig{Group: "new"}).Receive(ctx)
	if !errors.Is(err, messaging.ErrClosed) {
		t.Fatalf("Receive after Broker.Close should return ErrClosed, got %v", err)
	}
}

func TestEndToEndWithCoreManagersAndRestartRedelivery(t *testing.T) {
	b := mustBroker(t)
	defer b.Close(context.Background())

	pm, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
		messaging.NewTopicMapping("orders", "orders"): b.NewSender("orders"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pm.Close(context.Background())
	p, _ := pm.Get("orders")

	// 1) 第一轮：m0 成功确认，m1 始终失败导致默认 fail-fast 停订阅
	r1 := b.NewReceiver("orders", memory.ConsumerConfig{Group: "billing"})
	sm1, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
		messaging.NewTopicMapping("orders", "orders"): r1,
	}, messaging.WithSubscriberLogger(discardLogger()))
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var firstRun []string
	err = sm1.Subscribe("orders", func(_ context.Context, m *messaging.Message) error {
		mu.Lock()
		firstRun = append(firstRun, string(m.Payload))
		mu.Unlock()
		if string(m.Payload) == "m1" {
			return errors.New("downstream unavailable")
		}
		return nil
	}, messaging.WithConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}

	done1 := make(chan error, 1)
	go func() { done1 <- sm1.Up(context.Background()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.WaitSubscribed(ctx, "orders", 1); err != nil {
		t.Fatal(err)
	}
	for i := range 4 {
		if err := p.Publish(ctx, msgBytes(fmt.Sprintf("m%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case runErr := <-done1:
		if runErr == nil || !strings.Contains(runErr.Error(), "downstream unavailable") {
			t.Fatalf("first run should fail on m1, got %v", runErr)
		}
	case <-ctx.Done():
		mu.Lock()
		seen := append([]string(nil), firstRun...)
		mu.Unlock()
		t.Fatalf("first run did not fail-fast on m1 error, firstRun=%v", seen)
	}
	sctx1, cancelS1 := context.WithTimeout(context.Background(), time.Second)
	_ = sm1.Down(sctx1)
	cancelS1()

	// 2) 第二轮：同组新订阅重启，m0 已确认绝不重投；从 m1 接着消费 m1,m2,m3 全部成功
	r2 := b.NewReceiver("orders", memory.ConsumerConfig{Group: "billing"})
	sm2, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
		messaging.NewTopicMapping("orders", "orders"): r2,
	})
	if err != nil {
		t.Fatal(err)
	}
	var secondRun []string
	allDone := make(chan struct{})
	err = sm2.Subscribe("orders", func(_ context.Context, m *messaging.Message) error {
		mu.Lock()
		secondRun = append(secondRun, string(m.Payload))
		if len(secondRun) == 3 {
			close(allDone)
		}
		mu.Unlock()
		return nil
	}, messaging.WithConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}

	runDone2 := make(chan error, 1)
	go func() { runDone2 <- sm2.Up(context.Background()) }()

	select {
	case <-allDone:
	case <-ctx.Done():
		mu.Lock()
		seen := append([]string(nil), secondRun...)
		mu.Unlock()
		t.Fatalf("second run did not receive m1,m2,m3, got %v", seen)
	}
	shCtx, cancelSh := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelSh()
	if err := sm2.Down(shCtx); err != nil {
		t.Fatal(err)
	}
	if err := <-runDone2; err != nil {
		t.Fatalf("second run should succeed, got %v", err)
	}

	mu.Lock()
	if fmt.Sprint(secondRun) != "[m1 m2 m3]" {
		t.Fatalf("second run messages = %v, want [m1 m2 m3] (m0 already acked, m1 not skipped)", secondRun)
	}
	if len(firstRun) < 2 || firstRun[0] != "m0" || firstRun[1] != "m1" {
		t.Fatalf("first run order unexpected: %v", firstRun)
	}
	mu.Unlock()

	// 3) OrderByPartition 在内存装配期直接拒绝
	sm3, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
		messaging.NewTopicMapping("t", "t"): b.NewReceiver("t", memory.ConsumerConfig{Group: "g3"}),
	})
	if err := sm3.Subscribe("t", func(context.Context, *messaging.Message) error { return nil },
		messaging.WithOrdering(messaging.OrderByPartition)); err == nil {
		t.Fatal("OrderByPartition on memory must fail at assembly")
	}
	_ = sm3.Down(context.Background())
}

func msgBytes(s string) *messaging.Message { return messaging.NewMessage([]byte(s)) }

// mustBroker 构造 Broker 并在失败时终止测试（未传 capacity 选项时验证默认 1024 生效）。
func mustBroker(t *testing.T, opts ...memory.Option) *memory.Broker {
	t.Helper()
	b, err := memory.NewBroker(opts...)
	if err != nil {
		t.Fatalf("NewBroker failed: %v", err)
	}
	return b
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestNewBrokerCapacityValidation(t *testing.T) {
	t.Run("未传 WithCapacity 时默认 1024 生效", func(t *testing.T) {
		b := mustBroker(t)
		defer b.Close(context.Background())
		s := b.NewSender("cap")
		for i := range 1024 {
			if err := s.Send(context.Background(), msgBytes(fmt.Sprintf("m%d", i))); err != nil {
				t.Fatalf("send #%d: %v", i, err)
			}
		}
		// 第 1025 条必须因容量已满而背压阻塞（短预算内到期），证明默认容量恰好是 1024。
		fullCtx, cancelFull := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer cancelFull()
		if err := s.Send(fullCtx, msgBytes("overflow")); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("default capacity must be exactly 1024 (send #1025 must backpressure), got %v", err)
		}
	})

	t.Run("WithCapacity(0) 与负数在构造期报错", func(t *testing.T) {
		for _, n := range []int{0, -1, -128} {
			_, err := memory.NewBroker(memory.WithCapacity(n))
			if err == nil {
				t.Fatalf("WithCapacity(%d) must fail construction", n)
			}
			if !strings.Contains(err.Error(), fmt.Sprintf("memory: capacity must be > 0, got %d", n)) {
				t.Fatalf("unexpected capacity error for n=%d: %v", n, err)
			}
		}
	})
}
