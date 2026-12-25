package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ignitekafka "github.com/deeplooplabs/ignite/contrib/kafka"
	"github.com/deeplooplabs/ignite/contrib/messaging"
)

func itBrokers(t *testing.T) []string {
	t.Helper()
	v := os.Getenv("IGNITE_KAFKA_BROKERS")
	if v == "" {
		t.Skip("设置 IGNITE_KAFKA_BROKERS 后运行真实 Kafka 集成测试（如 127.0.0.1:19092）")
	}
	return []string{v}
}

func itLogger() *slog.Logger {
	if os.Getenv("IT_DEBUG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func uniqSuffix() string { return fmt.Sprintf("%d", time.Now().UnixNano()) }

func newKafkaDriver(t *testing.T, extraCfg func(*ignitekafka.Config)) *ignitekafka.Driver {
	t.Helper()
	cfg := ignitekafka.Config{
		Brokers: itBrokers(t),
		Producer: ignitekafka.ProducerConfig{
			BatchSize:    1, // 集成测试单条立即 flush，降低等待
			BatchTimeout: 5 * time.Millisecond,
		},
		Consumer: ignitekafka.ConsumerConfig{
			SessionTimeout:    10 * time.Second,
			HeartbeatInterval: 2 * time.Second,
			RebalanceTimeout:  10 * time.Second,
			MaxWait:           100 * time.Millisecond,
		},
	}
	if extraCfg != nil {
		extraCfg(&cfg)
	}
	d, err := ignitekafka.New(cfg, ignitekafka.WithLogger(itLogger()))
	if err != nil {
		t.Fatalf("New kafka driver: %v", err)
	}
	return d
}

type orderMsg struct {
	ID string `json:"id"`
}

func TestIntegration_PingAndSubscribeThenImmediatePublish(t *testing.T) {
	d := newKafkaDriver(t, nil)
	defer d.Close(context.Background())

	pingCtx, cancelPing := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelPing()
	if err := d.Ping(pingCtx); err != nil {
		t.Fatalf("Ping 真实 Kafka 失败: %v", err)
	}

	suffix := uniqSuffix()
	logical := "it.ping." + suffix
	phys := "it_ping_" + suffix

	b := messaging.New(d, messaging.WithLogger(itLogger()), messaging.WithTopicMapping(map[string]string{logical: phys}))
	defer b.Close(context.Background())

	got := make(chan messaging.Event[orderMsg], 1)
	sub, err := messaging.Subscribe(context.Background(), b, messaging.NewTopic[orderMsg](logical), func(ctx context.Context, e *messaging.Event[orderMsg]) error {
		got <- *e
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	defer sub.Close(context.Background())

	// Subscribe 返回后立即发布：默认 earliest 保证新消费组不丢启动窗口消息
	id, err := messaging.Publish(context.Background(), b, messaging.NewTopic[orderMsg](logical), orderMsg{ID: "O-1"}, messaging.WithKey("O-1"), messaging.WithHeader("custom", "yes"))
	if err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case e := <-got:
		if e.ID != id || e.Payload.ID != "O-1" || e.Key != "O-1" || e.Topic != logical || e.Header("custom") != "yes" {
			t.Fatalf("收到的事件内容不符: %+v", e)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("20s 内未收到真实 Kafka 消息")
	}
}

func TestIntegration_FanOutNoCollateralsAndGroupIsolation(t *testing.T) {
	d := newKafkaDriver(t, nil)
	defer d.Close(context.Background())

	suffix := uniqSuffix()
	logical := "it.fanout." + suffix
	topic := messaging.NewTopic[orderMsg](logical)

	b := messaging.New(d, messaging.WithLogger(itLogger()))
	defer b.Close(context.Background())

	var okA atomic.Int32
	var flakyA atomic.Int32
	flakyDone := make(chan struct{}, 2)
	var groupB atomic.Int32

	// Group A（默认组名 "default"）下的两个 handler：流级参数保持一致
	streamOpts := []messaging.SubscribeOption{
		messaging.WithGroup("it-group-A-" + suffix),
		messaging.WithMaxRedeliveries(5),
		messaging.WithRedeliveryBackoff(50*time.Millisecond, 200*time.Millisecond),
	}
	_, err := messaging.Subscribe(context.Background(), b, topic, func(ctx context.Context, e *messaging.Event[orderMsg]) error {
		okA.Add(1)
		return nil
	}, streamOpts...)
	if err != nil {
		t.Fatal(err)
	}
	_, err = messaging.Subscribe(context.Background(), b, topic, func(ctx context.Context, e *messaging.Event[orderMsg]) error {
		n := flakyA.Add(1)
		// 只对 O-first 前两次失败，之后都成功
		if e.Payload.ID == "first" && n <= 2 {
			return errors.New("downstream transient failure")
		}
		flakyDone <- struct{}{}
		return nil
	}, streamOpts...)
	if err != nil {
		t.Fatal(err)
	}

	// 独立消费组 Group B：应独立收到全量消息
	_, err = messaging.Subscribe(context.Background(), b, topic, func(ctx context.Context, e *messaging.Event[orderMsg]) error {
		groupB.Add(1)
		return nil
	}, messaging.WithGroup("it-group-B-"+suffix), messaging.WithMaxRedeliveries(5), messaging.WithRedeliveryBackoff(50*time.Millisecond, 200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := messaging.Publish(context.Background(), b, topic, orderMsg{ID: "first"}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-flakyDone:
	case <-time.After(20 * time.Second):
		t.Fatalf("flaky handler 未在重投后成功: okA=%d flakyA=%d groupB=%d", okA.Load(), flakyA.Load(), groupB.Load())
	}

	// 再发一条全部成功的消息，确认消费位点正常推进
	if _, err := messaging.Publish(context.Background(), b, topic, orderMsg{ID: "second"}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if okA.Load() >= 2 && groupB.Load() >= 2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}

	if got := okA.Load(); got != 2 {
		t.Fatalf("okA 调用次数 = %d，期望 2（若 >2 说明在 Kafka 下也发生了成功 handler 连坐重跑）", got)
	}
	if got := flakyA.Load(); got != 4 { // 第一条 3 次 + 第二条 1 次
		t.Fatalf("flakyA 调用次数 = %d，期望 4", got)
	}
	if got := groupB.Load(); got != 2 {
		t.Fatalf("groupB 调用次数 = %d，期望 2（独立消费组全量接收）", got)
	}
}

func TestIntegration_PoisonMessageToDLQAndProgress(t *testing.T) {
	d := newKafkaDriver(t, nil)
	defer d.Close(context.Background())

	suffix := uniqSuffix()
	logical := "it.poison." + suffix
	dlqLogical := "it.poison.dlq." + suffix
	topic := messaging.NewTopic[orderMsg](logical)
	dlqTopic := messaging.NewTopic[orderMsg](dlqLogical)

	// 死信通过钩子显式 b.Publish 到约定的死信 topic（真实生产写法示范）
	var b *messaging.Bus
	b = messaging.New(d, messaging.WithLogger(itLogger()), messaging.WithDLQ(func(ctx context.Context, msg *messaging.RawEvent, cause error) error {
		var orig orderMsg
		// 原样把失败消息转发到死信 topic（保留 Key/Headers/Payload）
		_, err := b.Publish(ctx, dlqLogical, msg, messaging.WithHeader("x-dlq-cause", cause.Error()))
		_ = orig
		return err
	}))
	defer b.Close(context.Background())

	// 订阅 DLQ topic 验证死信确实落到了 Kafka 物理 topic
	dlqGot := make(chan *messaging.Event[orderMsg], 2)
	_, err := messaging.Subscribe(context.Background(), b, dlqTopic, func(ctx context.Context, e *messaging.Event[orderMsg]) error {
		c := *e
		dlqGot <- &c
		return nil
	}, messaging.WithGroup("dlq-check-"+suffix))
	if err != nil {
		t.Fatal(err)
	}

	var poisonAttempts, goodCount atomic.Int32
	_, err = messaging.Subscribe(context.Background(), b, topic, func(ctx context.Context, e *messaging.Event[orderMsg]) error {
		if e.Payload.ID == "poison" {
			poisonAttempts.Add(1)
			return errors.New("poison payload cannot be processed")
		}
		goodCount.Add(1)
		return nil
	}, messaging.WithGroup("poison-worker-"+suffix), messaging.WithMaxRedeliveries(2), messaging.WithRedeliveryBackoff(30*time.Millisecond, 100*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	var poisonID string
	poisonID, err = messaging.Publish(context.Background(), b, topic, orderMsg{ID: "poison"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := messaging.Publish(context.Background(), b, topic, orderMsg{ID: "good-after"}); err != nil {
		t.Fatal(err)
	}

	select {
	case ev := <-dlqGot:
		if ev.ID != poisonID || ev.Payload.ID != "poison" || ev.Header("x-dlq-cause") == "" {
			t.Fatalf("DLQ 消息不符: id=%s key/header=%+v", ev.ID, ev.Headers)
		}
	case <-time.After(20 * time.Second):
		t.Fatalf("20s 内未收到死信: poisonAttempts=%d goodCount=%d", poisonAttempts.Load(), goodCount.Load())
	}

	// 后续正常消息未被毒消息卡死
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if goodCount.Load() == 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if goodCount.Load() != 1 {
		t.Fatalf("毒消息后的正常消息未处理: goodCount=%d", goodCount.Load())
	}
	if got := poisonAttempts.Load(); got != 3 {
		t.Fatalf("毒消息 handler 尝试次数 = %d，期望 3（1 原始 + 2 重投）", got)
	}
}

func TestIntegration_CommittedOffsetsSurviveRestartAndUnackedAreRedelivered(t *testing.T) {
	suffix := uniqSuffix()
	logical := "it.commit." + suffix
	topic := messaging.NewTopic[orderMsg](logical)
	group := "it-commit-group-" + suffix

	// —— 第一轮：消费 msg-1 成功并提交，msg-2 在途未完成被关停取消（不提交）——
	d1 := newKafkaDriver(t, nil)
	b1 := messaging.New(d1, messaging.WithLogger(itLogger()))

	var mu sync.Mutex
	var round1IDs []string
	inFlight := make(chan struct{}, 1)
	sub1, err := messaging.Subscribe(context.Background(), b1, topic, func(ctx context.Context, e *messaging.Event[orderMsg]) error {
		mu.Lock()
		round1IDs = append(round1IDs, e.Payload.ID)
		mu.Unlock()
		if e.Payload.ID == "msg-1" {
			return nil // 立即成功提交
		}
		// msg-2：通知主测试已进入在途，然后等待 ctx 取消返回错误（模拟关停打断未完成处理）
		select {
		case inFlight <- struct{}{}:
		default:
		}
		<-ctx.Done()
		return ctx.Err()
	}, messaging.WithGroup(group), messaging.WithMembers(1), messaging.WithMaxRedeliveries(20), messaging.WithRedeliveryBackoff(20*time.Millisecond, 50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := messaging.Publish(context.Background(), b1, topic, orderMsg{ID: "msg-1"}, messaging.WithKey("k-fixed")); err != nil {
		t.Fatal(err)
	}
	// 等 msg-1 处理完后再发 msg-2（间隔确保 msg-1 先提交位移；同 Key 确保落在同一分区）
	time.Sleep(800 * time.Millisecond)
	if _, err := messaging.Publish(context.Background(), b1, topic, orderMsg{ID: "msg-2"}, messaging.WithKey("k-fixed")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-inFlight:
	case <-time.After(15 * time.Second):
		t.Fatal("msg-2 未进入在途 handler")
	}

	// 触发优雅关停序列：关闭订阅（在途 ctx 被取消，msg-2 不应提交位移）
	cctx, cancelC := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelC()
	if err := sub1.Close(cctx); err != nil {
		t.Fatalf("sub1.Close: %v", err)
	}
	_ = b1.Close(cctx)
	_ = d1.Close(cctx)

	// —— 第二轮：用相同 Group 新建 Driver/Bus 重新订阅 ——
	d2 := newKafkaDriver(t, nil)
	b2 := messaging.New(d2, messaging.WithLogger(itLogger()))
	defer b2.Close(context.Background())

	redelivered := make(chan string, 8)
	sub2, err := messaging.Subscribe(context.Background(), b2, topic, func(ctx context.Context, e *messaging.Event[orderMsg]) error {
		redelivered <- e.Payload.ID
		return nil
	}, messaging.WithGroup(group), messaging.WithMembers(1), messaging.WithMaxRedeliveries(3))
	if err != nil {
		t.Fatal(err)
	}
	defer sub2.Close(context.Background())

	// 等重平衡后收到 msg-2（它未完成所以必须被重新投递）
	gotMsg2 := false
	deadline := time.After(20 * time.Second)
	for !gotMsg2 {
		select {
		case id := <-redelivered:
			if id == "msg-1" {
				// msg-1 理论上不应重投（offset 已提交）；如果是 kafka-go 在提交后 rebalance 导致的重复容忍打印，
				// 但我们这里不放宽，严格验证同步提交已生效（除极端重平衡外默认单 partition 稳定）。
				t.Fatalf("msg-1 已成功提交但重启后被重复消费（位移提交未生效）")
			}
			if id == "msg-2" {
				gotMsg2 = true
			}
		case <-deadline:
			t.Fatal("20s 内未收到未确认的 msg-2 重投")
		}
	}

	// 发 msg-3 验证新消费者组位点继续正常工作
	if _, err := messaging.Publish(context.Background(), b2, topic, orderMsg{ID: "msg-3"}, messaging.WithKey("k-fixed")); err != nil {
		t.Fatal(err)
	}
	deadline2 := time.After(15 * time.Second)
	got3 := false
	for !got3 {
		select {
		case id := <-redelivered:
			if id == "msg-3" {
				got3 = true
			}
		case <-deadline2:
			t.Fatal("15s 内未收到 msg-3")
		}
	}
}
