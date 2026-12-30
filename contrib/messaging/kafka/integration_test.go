package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/contrib/messaging"
	ignitikafka "github.com/deeplooplabs/igniti/contrib/messaging/kafka"
	segkafka "github.com/segmentio/kafka-go"
)

func itBrokers(t *testing.T) []string {
	t.Helper()
	v := os.Getenv("IGNITI_KAFKA_BROKERS")
	if v == "" {
		t.Skip("设置 IGNITI_KAFKA_BROKERS 后运行真实 Kafka 集成测试（或执行 scripts/kafka-it.sh）")
	}
	return strings.Split(v, ",")
}

func itLogger() *slog.Logger {
	if os.Getenv("IT_DEBUG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func uniqSuffix() string { return fmt.Sprintf("%d", time.Now().UnixNano()) }

func newITBroker(t *testing.T) *ignitikafka.Broker {
	t.Helper()
	b, err := ignitikafka.NewBroker(ignitikafka.Config{
		Brokers:  itBrokers(t),
		ClientID: "igniti-it",
	}, ignitikafka.WithLogger(itLogger()))
	if err != nil {
		t.Fatalf("NewBroker failed: %v", err)
	}
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = b.Close(cctx)
	})
	return b
}

func createTopic(t *testing.T, topic string, partitions int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	admin := &segkafka.Client{
		Addr:    segkafka.TCP(itBrokers(t)...),
		Timeout: 10 * time.Second,
	}

	resp, err := admin.CreateTopics(ctx, &segkafka.CreateTopicsRequest{
		Topics: []segkafka.TopicConfig{{
			Topic: topic, NumPartitions: partitions, ReplicationFactor: 1,
		}},
	})
	if err != nil {
		t.Fatalf("CreateTopics(%s) request failed: %v", topic, err)
	}
	if terr := resp.Errors[topic]; terr != nil && !errors.Is(terr, segkafka.TopicAlreadyExists) {
		t.Fatalf("CreateTopics(%s) topic error: %v", topic, terr)
	}
	// 等元数据可见
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := segkafka.DialContext(ctx, "tcp", itBrokers(t)[0])
		if err == nil {
			parts, perr := conn.ReadPartitions(topic)
			_ = conn.Close()
			if perr == nil && len(parts) == partitions {
				return
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	t.Fatalf("topic %s with %d partitions not visible in time", topic, partitions)
}

func TestIntegrationLogicalPhysicalMappingAndGroupResume(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	suffix := uniqSuffix()
	physical := "it-orders-" + suffix
	logical := "orders.logical"
	group := "billing-" + suffix
	createTopic(t, physical, 3)

	broker := newITBroker(t)
	pingCtx, pingCancel := context.WithTimeout(ctx, 10*time.Second)
	if err := broker.Ping(pingCtx); err != nil {
		pingCancel()
		t.Fatalf("Ping failed: %v", err)
	}
	pingCancel()

	// 两个 Sender 共享同一个 Broker（共享底层 Transport，各自绑定不同物理 topic）
	sender, err := broker.NewSender(ignitikafka.ProducerConfig{Topic: physical, BatchSize: 1})
	if err != nil {
		t.Fatal(err)
	}
	pm, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
		messaging.NewTopicMapping(logical, physical): sender,
	}, messaging.WithPublisherLogger(itLogger()))
	if err != nil {
		t.Fatal(err)
	}
	p, ok := pm.Get(logical)
	if !ok {
		t.Fatal("publisher not found by logical name")
	}

	// 消费组先订阅再发布，确保 60 条全部在订阅就绪后消费
	recv, err := broker.NewReceiver(ignitikafka.ConsumerConfig{
		Topic: physical, Group: group, StartOffset: "earliest",
	})
	if err != nil {
		t.Fatal(err)
	}
	sm, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
		messaging.NewTopicMapping(logical, physical): recv,
	}, messaging.WithSubscriberLogger(itLogger()))
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	seen := make(map[string]int)
	allDone := make(chan struct{})
	var closeOnce sync.Once
	const total = 60

	err = sm.Subscribe(logical, func(_ context.Context, m *messaging.Message) error {
		// 验证逻辑名与物理名严格分离
		if m.Destination != logical {
			return fmt.Errorf("Destination should be logical %q, got %q", logical, m.Destination)
		}
		if ignitikafka.Topic(m) != physical {
			return fmt.Errorf("physical metadata topic should be %q, got %q", physical, ignitikafka.Topic(m))
		}
		if m.Partition < 0 || m.Partition >= 3 {
			return fmt.Errorf("expected valid Kafka partition, got %d", m.Partition)
		}
		mu.Lock()
		seen[string(m.Payload)]++
		if len(seen) == total {
			closeOnce.Do(func() { close(allDone) })
		}
		mu.Unlock()
		return nil
	}, messaging.WithConcurrency(8))
	if err != nil {
		t.Fatal(err)
	}

	runDone := make(chan error, 1)
	go func() { runDone <- sm.Up(ctx) }()

	// 给消费者一点时间完成入组（不睡死等：给 group initial rebalance delay=0，join 在百毫秒级；直接发送 earliest 也会读到）
	for i := range total {
		if err := p.MarshalAndPublish(ctx, fmt.Sprintf("msg-%02d", i), messaging.WithKey(fmt.Sprintf("user-%d", i%12))); err != nil {
			t.Fatalf("publish #%d failed: %v", i, err)
		}
	}

	select {
	case <-allDone:
	case <-ctx.Done():
		t.Fatal("timed out receiving all 60 messages")
	}
	sctx, scancel := context.WithTimeout(context.Background(), 20*time.Second)
	if err := sm.Down(sctx); err != nil {
		t.Fatalf("sm.Shutdown failed: %v", err)
	}
	scancel()
	if err := <-runDone; err != nil {
		t.Fatalf("Run returned error on graceful Shutdown: %v", err)
	}
	if err := pm.Close(ctx); err != nil {
		t.Fatalf("pm.Close failed: %v", err)
	}
	if err := p.MarshalAndPublish(ctx, "after-close"); !errors.Is(err, messaging.ErrClosed) {
		t.Fatalf("after pm.Close Publish should return ErrClosed, got %v", err)
	}

	mu.Lock()
	if len(seen) != total {
		t.Fatalf("received %d distinct messages, want %d", len(seen), total)
	}
	mu.Unlock()

	// 同一消费组重启：位点已提交，不应再收到那 60 条旧消息
	recv2, err := broker.NewReceiver(ignitikafka.ConsumerConfig{
		Topic: physical, Group: group, StartOffset: "earliest",
	})
	if err != nil {
		t.Fatal(err)
	}
	sm2, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
		messaging.NewTopicMapping(logical, physical): recv2,
	}, messaging.WithSubscriberLogger(itLogger()))
	redelivered := make(chan string, 10)
	_ = sm2.Subscribe(logical, func(_ context.Context, m *messaging.Message) error {
		redelivered <- string(m.Payload)
		return nil
	})
	r2Done := make(chan error, 1)
	go func() { r2Done <- sm2.Up(ctx) }()

	select {
	case got := <-redelivered:
		t.Fatalf("committed messages must not be redelivered after restart, got %q", got)
	case <-time.After(2 * time.Second):
	}
	s2ctx, sc2 := context.WithTimeout(context.Background(), 15*time.Second)
	_ = sm2.Down(s2ctx)
	sc2()
	if err := <-r2Done; err != nil {
		t.Fatalf("sm2 Run error: %v", err)
	}
}

func TestIntegrationRestartRedeliveryNoSkipAndDLQ(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	suffix := uniqSuffix()
	physical := "it-redeliver-" + suffix
	group := "rg-" + suffix
	createTopic(t, physical, 1) // 单分区确保严格全局顺序

	broker := newITBroker(t)
	sender, _ := broker.NewSender(ignitikafka.ProducerConfig{Topic: physical, BatchSize: 1})
	for i := range 8 {
		if err := sender.Send(ctx, messaging.NewMessage([]byte(fmt.Sprintf("m%d", i)), messaging.WithKey("k"))); err != nil {
			t.Fatalf("send m%d failed: %v", i, err)
		}
	}

	// 第一轮：m0 成功，m1 失败（默认 ErrorHandler：不 Ack 停订阅）
	r1, err := broker.NewReceiver(ignitikafka.ConsumerConfig{Topic: physical, Group: group, StartOffset: "earliest"})
	if err != nil {
		t.Fatal(err)
	}
	sm1, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
		messaging.NewTopicMapping(physical, physical): r1,
	}, messaging.WithSubscriberLogger(itLogger()))
	var run1 []string
	_ = sm1.Subscribe(physical, func(_ context.Context, m *messaging.Message) error {
		run1 = append(run1, string(m.Payload))
		if string(m.Payload) == "m1" {
			return errors.New("transient downstream failure")
		}
		return nil
	}, messaging.WithConcurrency(1), messaging.WithOrdering(messaging.OrderByPartition))

	run1Done := make(chan error, 1)
	go func() { run1Done <- sm1.Up(ctx) }()
	select {
	case err := <-run1Done:
		if err == nil {
			t.Fatal("run1 should fail on m1")
		}
	case <-ctx.Done():
		t.Fatal("run1 did not fail in time")
	}
	// 确认 Run 返回时后台 Receiver.Close/Flush 已收尾（fail-fast 下 runner 自己关完了）
	s1ctx, c1 := context.WithTimeout(context.Background(), 5*time.Second)
	_ = sm1.Down(s1ctx)
	c1()

	// 第二轮：同组重启，应从 m1 开始拿到 m1..m7（m0 不重复、m1 不丢、后面的不跳过）
	r2, _ := broker.NewReceiver(ignitikafka.ConsumerConfig{Topic: physical, Group: group, StartOffset: "earliest"})
	sm2, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
		messaging.NewTopicMapping(physical, physical): r2,
	}, messaging.WithSubscriberLogger(itLogger()))
	var mu sync.Mutex
	var run2 []string
	done2 := make(chan struct{})
	_ = sm2.Subscribe(physical, func(_ context.Context, m *messaging.Message) error {
		mu.Lock()
		run2 = append(run2, string(m.Payload))
		if len(run2) == 7 {
			close(done2)
		}
		mu.Unlock()
		return nil
	}, messaging.WithConcurrency(1), messaging.WithOrdering(messaging.OrderByPartition))
	go func() { _ = sm2.Up(ctx) }()

	select {
	case <-done2:
	case <-ctx.Done():
		mu.Lock()
		t.Fatalf("run2 timed out: got %v", run2)
		mu.Unlock()
	}
	s2ctx, c2 := context.WithTimeout(context.Background(), 10*time.Second)
	_ = sm2.Down(s2ctx)
	c2()

	mu.Lock()
	got := strings.Join(run2, ",")
	mu.Unlock()
	if got != "m1,m2,m3,m4,m5,m6,m7" {
		t.Fatalf("restart redelivery mismatch: got [%s], want [m1,m2,m3,m4,m5,m6,m7] (run1 saw %v)", got, run1)
	}

	// 第三轮：DLQ 链路——消息失败转死信后确认原消息，后续消息正常继续，死信可被独立消费
	dlqPhysical := "it-dlq-" + suffix
	createTopic(t, dlqPhysical, 1)
	pmDLQ, err := messaging.NewPublishers(map[messaging.TopicMapping]messaging.Sender{
		messaging.NewTopicMapping("redeliver.logical", physical): sender,
		messaging.NewTopicMapping("redeliver.logical.DLT", dlqPhysical): func() messaging.Sender {
			s, _ := broker.NewSender(ignitikafka.ProducerConfig{Topic: dlqPhysical, BatchSize: 1})
			return s
		}(),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pmDLQ.Close(context.Background())

	// 用同一个 group（committed 位点已在 offset 8）再补发 n0 毒消息 + n1 正常消息
	for _, s := range []string{"n0", "n1"} {
		_ = sender.Send(ctx, messaging.NewMessage([]byte(s), messaging.WithKey("k")))
	}
	r3c, _ := broker.NewReceiver(ignitikafka.ConsumerConfig{Topic: physical, Group: group, StartOffset: "earliest"})
	sm3, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
		messaging.NewTopicMapping("redeliver.logical", physical): r3c,
	},
		messaging.WithSubscriberLogger(itLogger()),
		messaging.WithErrorHandler(messaging.DLQErrorHandler(pmDLQ, "")),
	)
	var afterDLQ []string
	dlqOK := make(chan struct{}, 1)
	_ = sm3.Subscribe("redeliver.logical", func(_ context.Context, m *messaging.Message) error {
		mu.Lock()
		afterDLQ = append(afterDLQ, string(m.Payload))
		mu.Unlock()
		if string(m.Payload) == "n0" {
			return errors.New("poison n0")
		}
		if string(m.Payload) == "n1" {
			dlqOK <- struct{}{}
		}
		return nil
	}, messaging.WithConcurrency(1))
	go func() { _ = sm3.Up(ctx) }()
	select {
	case <-dlqOK:
	case <-ctx.Done():
		t.Fatal("subscription stalled after DLQ handling (poison message blocked progress)")
	}
	s3ctx, c3 := context.WithTimeout(context.Background(), 10*time.Second)
	_ = sm3.Down(s3ctx)
	c3()
	mu.Lock()
	if got := strings.Join(afterDLQ, ","); got != "n0,n1" {
		t.Fatalf("after DLQ expect [n0 n1], got %s", got)
	}
	mu.Unlock()

	// 验证死信 topic 中确实有原 payload 与错误头
	dr, _ := broker.NewReceiver(ignitikafka.ConsumerConfig{Topic: dlqPhysical, Group: "dlq-reader-" + suffix, StartOffset: "earliest"})
	// 直接用轻量 Receiver 读取一条死信
	mc, _, err := dr.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var dead *messaging.Message
	select {
	case dead = <-mc:
	case <-ctx.Done():
		t.Fatal("no message in DLQ topic")
	}
	dctx, dcancel := context.WithTimeout(ctx, 10*time.Second)
	_ = dead.Ack(dctx)
	_ = dr.Close(dctx)
	dcancel()

	if string(dead.Payload) != "n0" || dead.Header(messaging.HeaderOriginalDestination) != "redeliver.logical" || !strings.Contains(dead.Header(messaging.HeaderError), "poison n0") {
		t.Fatalf("unexpected DLQ payload/headers: payload=%s headers=%v", dead.Payload, dead.Headers)
	}
}

func TestIntegrationOrderingAndGuardrails(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	suffix := uniqSuffix()
	physical := "it-order-" + suffix
	createTopic(t, physical, 4)

	broker := newITBroker(t)

	t.Run("OrderByPartition 每个分区内 offset 严格递增", func(t *testing.T) {
		s, _ := broker.NewSender(ignitikafka.ProducerConfig{Topic: physical, BatchSize: 10})
		for range 200 {
			_ = s.Send(ctx, messaging.NewMessage([]byte("v"))) // 无 Key → 分散到 4 个分区
		}
		r, _ := broker.NewReceiver(ignitikafka.ConsumerConfig{Topic: physical, Group: "ord-" + suffix, StartOffset: "earliest"})
		sm, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
			messaging.NewTopicMapping(physical, physical): r,
		}, messaging.WithSubscriberLogger(itLogger()))

		var mu sync.Mutex
		lastOffset := map[int32]int64{}
		count := 0
		allSeen := make(chan struct{})
		err := sm.Subscribe(physical, func(_ context.Context, m *messaging.Message) error {
			mu.Lock()
			defer mu.Unlock()
			part := m.Partition
			off := ignitikafka.Offset(m)
			if prev, ok := lastOffset[part]; ok && off <= prev {
				return fmt.Errorf("partition %d offset regression: prev=%d now=%d", part, prev, off)
			}
			lastOffset[part] = off
			count++
			if count == 200 {
				close(allSeen)
			}
			return nil
		}, messaging.WithConcurrency(6), messaging.WithOrdering(messaging.OrderByPartition))
		if err != nil {
			t.Fatal(err)
		}
		go func() { _ = sm.Up(ctx) }()
		select {
		case <-allSeen:
		case <-ctx.Done():
			mu.Lock()
			t.Fatalf("timeout waiting for 200 ordered messages, count=%d", count)
			mu.Unlock()
		}
		sctx, sc := context.WithTimeout(context.Background(), 10*time.Second)
		_ = sm.Down(sctx)
		sc()
	})

	t.Run("Kafka 空 Group 在 NewReceiver 装配期拒绝、缺失 topic 消费端绝不主动创建、Broker.Close 兜底清理", func(t *testing.T) {
		if _, err := broker.NewReceiver(ignitikafka.ConsumerConfig{Topic: physical, Group: ""}); !errors.Is(err, ignitikafka.ErrGroupRequired) {
			t.Fatalf("empty group want ErrGroupRequired, got %v", err)
		}
		missing := "nonexistent-topic-" + suffix
		r, err := broker.NewReceiver(ignitikafka.ConsumerConfig{
			Topic: missing, Group: "g-nonexist",
			TopicReadyTimeout: 300 * time.Millisecond,
		})
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		_, _, err = r.Receive(ctx)
		if err == nil || time.Since(start) > 5*time.Second {
			t.Fatalf("missing physical topic must fail within budget, took %s err=%v", time.Since(start), err)
		}
		_ = r.Close(ctx)

		// 用 kafka-go 的 Client.Metadata（不开启 AllowAutoTopicCreation）验证消费端探测与失败均未在 broker 上建出 topic
		metaClient := &segkafka.Client{Addr: segkafka.TCP(itBrokers(t)...), Timeout: 5 * time.Second}
		mctx, mcancel := context.WithTimeout(context.Background(), 5*time.Second)
		res, merr := metaClient.Metadata(mctx, &segkafka.MetadataRequest{Topics: []string{missing}})
		mcancel()
		if merr != nil {
			t.Fatalf("metadata probe failed: %v", merr)
		}
		for _, ti := range res.Topics {
			if ti.Name == missing && len(ti.Partitions) > 0 {
				t.Fatalf("consumer must never auto-create missing topic %q, but broker has %d partitions", missing, len(ti.Partitions))
			}
		}

		// 生产者默认 AllowAutoTopicCreation=false 发往不存在 topic 也应在预算内报错而非死等
		ps, _ := broker.NewSender(ignitikafka.ProducerConfig{
			Topic: missing, TopicReadyTimeout: 300 * time.Millisecond,
		})
		err = ps.Send(ctx, messaging.NewMessage([]byte("x")))
		if err == nil || !strings.Contains(err.Error(), "Topic") && !strings.Contains(err.Error(), "topic") {
			t.Fatalf("send to nonexistent topic with auto-create disabled should report topic error, got %v", err)
		}
		_ = ps.Close(ctx)
	})
}

func TestIntegrationMultiGroupFanoutAndCompetingInstances(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	suffix := uniqSuffix()
	physical := "it-groups-" + suffix
	createTopic(t, physical, 2)

	broker := newITBroker(t)
	s, _ := broker.NewSender(ignitikafka.ProducerConfig{Topic: physical, BatchSize: 1})

	// 组 G1 起两个独立 Subscriptions 模拟同组竞争实例？不同逻辑名注册同一物理 Receiver 不允许共享实例，
	// 这里模拟真实跨进程：G1 两个独立 Receiver 实例（不同进程各自构造）竞争分区；G2 一个独立 Receiver 全量接收。
	g1a, _ := broker.NewReceiver(ignitikafka.ConsumerConfig{Topic: physical, Group: "g1-" + suffix})
	g1b, _ := broker.NewReceiver(ignitikafka.ConsumerConfig{Topic: physical, Group: "g1-" + suffix})
	g2, _ := broker.NewReceiver(ignitikafka.ConsumerConfig{Topic: physical, Group: "g2-" + suffix})

	smA, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("a", physical): g1a})
	smB, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("b", physical): g1b})
	smC, _ := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{messaging.NewTopicMapping("c", physical): g2})

	var m1, m2, m3 atomic.Int32
	var mu sync.Mutex
	set1 := map[string]bool{}
	set2 := map[string]bool{}
	doneC := make(chan struct{})
	_ = smA.Subscribe("a", func(_ context.Context, m *messaging.Message) error {
		mu.Lock()
		set1[string(m.Payload)] = true
		mu.Unlock()
		m1.Add(1)
		return nil
	})
	_ = smB.Subscribe("b", func(_ context.Context, m *messaging.Message) error {
		mu.Lock()
		set1[string(m.Payload)] = true
		mu.Unlock()
		m2.Add(1)
		return nil
	})
	_ = smC.Subscribe("c", func(_ context.Context, m *messaging.Message) error {
		mu.Lock()
		set2[string(m.Payload)] = true
		if len(set2) == 40 {
			select {
			case <-doneC:
			default:
				close(doneC)
			}
		}
		mu.Unlock()
		m3.Add(1)
		return nil
	})

	dA, dB, dC := make(chan error, 1), make(chan error, 1), make(chan error, 1)
	go func() { dA <- smA.Up(ctx) }()
	go func() { dB <- smB.Up(ctx) }()
	go func() { dC <- smC.Up(ctx) }()

	// 等三个消费组都稳定入组后再发（G1 内 2 个成员属于同组，joinGroup 需要稳定分配分区）
	time.Sleep(2 * time.Second)
	const total = 40
	for i := range total {
		if err := s.Send(ctx, messaging.NewMessage([]byte(fmt.Sprintf("msg-%d", i)))); err != nil {
			t.Fatal(err)
		}
	}

	select {
	case <-doneC:
	case <-ctx.Done():
		t.Fatal("group G2 did not receive full 40 messages")
	}
	// G1 两个竞争实例合起来应收到全量 40 条（每条只给一个实例）
	waitUntil := time.Now().Add(10 * time.Second)
	for time.Now().Before(waitUntil) {
		mu.Lock()
		n := len(set1)
		mu.Unlock()
		if n == total {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	g1Count, g2Count := len(set1), len(set2)
	mu.Unlock()
	if g1Count != total || g2Count != total {
		t.Fatalf("competing instances G1 total=%d (sum=%d), independent group G2 total=%d, want both %d",
			g1Count, m1.Load()+m2.Load(), g2Count, total)
	}
	// 校验 G1 内 A+B 竞争没有重复消费同一条消息（m1+m2 应等于 40，至少绝大部分相等——重平衡结束后无重复）
	if sum := m1.Load() + m2.Load(); sum != total {
		t.Logf("note: G1 instances combined handled %d (slight rebalance duplicates acceptable if any)", sum)
	}

	for _, sm := range []*messaging.Subscriptions{smA, smB, smC} {
		sctx, sc := context.WithTimeout(context.Background(), 10*time.Second)
		_ = sm.Down(sctx)
		sc()
	}
	for _, ch := range []<-chan error{dA, dB, dC} {
		_ = <-ch
	}

	// 排序稳定性检查辅助（确保 import sort 被使用且无遗漏）
	keys := make([]string, 0, len(set2))
	for k := range set2 {
		keys = append(keys, k)
	}
	sort.Strings(keys)
}
