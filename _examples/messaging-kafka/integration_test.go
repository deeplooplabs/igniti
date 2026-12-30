package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti"
	"github.com/deeplooplabs/igniti/contrib/messaging"
	kafka "github.com/deeplooplabs/igniti/contrib/messaging/kafka"
	segkafka "github.com/segmentio/kafka-go"
)

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func itBrokers(t *testing.T) []string {
	t.Helper()
	v := os.Getenv("IGNITI_KAFKA_BROKERS")
	if v == "" {
		t.Skip("未设置 IGNITI_KAFKA_BROKERS，跳过真实 Kafka 集成测试（可先 docker compose up -d 后设 IGNITI_KAFKA_BROKERS=127.0.0.1:19092）")
	}
	return strings.Split(v, ",")
}

// 显式用管理接口 CreateTopics 预建测试 topic（对应 docker-compose.yaml 里的 init-topics 角色，不在驱动里建 topic）。
func createTopic(t *testing.T, brokers []string, topic string, partitions int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	client := &segkafka.Client{Addr: segkafka.TCP(brokers...), Timeout: 10 * time.Second}
	resp, err := client.CreateTopics(ctx, &segkafka.CreateTopicsRequest{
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
}

// assertOffsetsFlushed 直接读取 broker 上该 Group 的已提交位点，断言已追平当前 topic 各分区的末端位点。
// 这直接证明：① 成功消息已 Ack；② DLQ 落盘后的 poison 原消息也已 Ack；③ 优雅关停在 Close 里完成了最终位点 Flush。
func assertOffsetsFlushed(t *testing.T, brokers []string, topic, group string, partitions int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	admin := &segkafka.Client{Addr: segkafka.TCP(brokers...), Timeout: 10 * time.Second}

	offsetsReq := map[string][]segkafka.OffsetRequest{}
	partIDs := make([]int, 0, partitions)
	for p := 0; p < partitions; p++ {
		offsetsReq[topic] = append(offsetsReq[topic], segkafka.FirstOffsetOf(p), segkafka.LastOffsetOf(p))
		partIDs = append(partIDs, p)
	}
	loResp, err := admin.ListOffsets(ctx, &segkafka.ListOffsetsRequest{Topics: offsetsReq})
	if err != nil {
		t.Fatalf("ListOffsets(%s): %v", topic, err)
	}
	firstByPart := map[int]int64{}
	lastByPart := map[int]int64{}
	for _, po := range loResp.Topics[topic] {
		if po.Error != nil {
			t.Fatalf("ListOffsets partition %d error: %v", po.Partition, po.Error)
		}
		lastByPart[po.Partition] = po.LastOffset
		if cur, ok := firstByPart[po.Partition]; !ok || po.FirstOffset < cur {
			firstByPart[po.Partition] = po.FirstOffset
		}
	}

	ofResp, err := admin.OffsetFetch(ctx, &segkafka.OffsetFetchRequest{
		GroupID: group,
		Topics:  map[string][]int{topic: partIDs},
	})
	if err != nil {
		t.Fatalf("OffsetFetch(%s): %v", group, err)
	}
	if ofResp.Error != nil {
		t.Fatalf("OffsetFetch group %s error: %v", group, ofResp.Error)
	}
	for _, op := range ofResp.Topics[topic] {
		last := lastByPart[op.Partition]
		first := firstByPart[op.Partition]
		// 从未提交过的分区 broker 返回 -1（未设置）：若该分区本就为空（first == last），折算为 first 后即表示已追平。
		// 若分区里有消息（last > first）而 committed 仍为 -1，折算成 first 后依然不等于 last，会正确报错。
		committed := op.CommittedOffset
		if committed < first {
			committed = first
		}
		if committed != last {
			t.Fatalf("group %s topic %s partition %d committed offset = %d (first=%d), want end offset %d (位点未完全 Flush)",
				group, topic, op.Partition, op.CommittedOffset, first, last)
		}
	}
}

func TestKafkaRetryDLQAndOffsetFlush(t *testing.T) {
	brokers := itBrokers(t)
	suffix := fmt.Sprintf("%d", time.Now().UnixNano())
	ordersTopic := "ex-orders-" + suffix
	dlqTopic := "ex-dlq-" + suffix
	createTopic(t, brokers, ordersTopic, 3)
	createTopic(t, brokers, dlqTopic, 3)

	cfg := defaultConfig()
	cfg.Kafka.Brokers = brokers
	cfg.OrdersPhysical = ordersTopic
	cfg.DLQPhysical = dlqTopic
	cfg.Group = "ex-group-" + suffix
	cfg.DLQGroup = "ex-dlq-group-" + suffix
	cfg.InflightTimeout = 5 * time.Second
	cfg.ShutdownTimeout = 25 * time.Second

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	stats := newStats()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- run(ctx, cfg, logger, stats, igniti.WithSignals())
	}()

	// 真实 broker 首次组加入 + 消费 + 进程内重试 + DLQ 投递 + DLQ 组消费，给足 45s 上限。
	deadline := time.Now().Add(45 * time.Second)
	for {
		_, okIDs, _, dead := stats.snapshot()
		if len(okIDs) >= 4 && len(dead) >= 2 {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			_, ok, _, d := stats.snapshot()
			t.Fatalf("timed out waiting for kafka outcomes: succeeded=%v dead=%+v", ok, d)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// 触发优雅关停：drain 等在途 handler → Receiver.Close Flush 连续前缀位点 → 关 Publisher → 关共享 Broker。
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("graceful shutdown returned error: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("run did not exit within ShutdownTimeout")
	}

	attempts, okIDs, headerCounts, dead := stats.snapshot()
	wantOK := map[string]bool{"o-flaky-1": true, "o-ok-1": true, "o-ok-2": true, "o-ok-3": true}
	if len(okIDs) != len(wantOK) {
		t.Fatalf("succeeded orders = %v, want keys of %v", okIDs, wantOK)
	}
	for _, id := range okIDs {
		if !wantOK[id] {
			t.Fatalf("unexpected succeeded order %q in %v", id, okIDs)
		}
	}
	if attempts["o-ok-1"] != 1 || attempts["o-flaky-1"] != 3 || attempts["o-poison-1"] != 3 || attempts["o-poison-2"] != 3 {
		t.Fatalf("unexpected attempt counts on kafka: %v", attempts)
	}
	for id, n := range headerCounts {
		if n != 1 {
			t.Fatalf("order %s header count = %d on kafka wire, want 1 (no auto headers)", id, n)
		}
	}
	if len(dead) != 2 {
		t.Fatalf("dead letters = %+v, want exactly 2", dead)
	}
	for _, d := range dead {
		if d.Origin != logicalOrders || d.Reason == "" || d.SourceHeader != "checkout" {
			t.Fatalf("bad DLQ message headers on kafka: %+v", d)
		}
	}

	// 核心断言：broker 上两个消费组的提交位点都已追平末端（含 poison 原消息与 DLQ 消息本身）。
	assertOffsetsFlushed(t, brokers, ordersTopic, cfg.Group, 3)
	assertOffsetsFlushed(t, brokers, dlqTopic, cfg.DLQGroup, 3)
}

// TestConsumerDoesNotCreateMissingTopic 验证：
// ① 物理 topic 不存在时订阅快速失败报错（交给 igniti fail-fast），而不是交给 kafka.Reader 永久空转卡死；
// ② 启动与探测全程没有隐式创建这个 topic。
func TestConsumerDoesNotCreateMissingTopic(t *testing.T) {
	brokers := itBrokers(t)
	missingTopic := fmt.Sprintf("ex-missing-%d", time.Now().UnixNano())

	broker, err := kafka.NewBroker(kafka.Config{Brokers: brokers})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = broker.Close(context.Background()) }()

	// TopicReadyTimeout 传负数：只探测一次不等待，topic 不存在立即报错。
	recv, err := broker.NewReceiver(kafka.ConsumerConfig{
		Topic:             missingTopic,
		Group:             "ex-missing-group",
		TopicReadyTimeout: -1,
	})
	if err != nil {
		t.Fatalf("NewReceiver assembly failed (expected lazy check at Receive): %v", err)
	}

	subs, err := messaging.NewSubscriptions(map[messaging.TopicMapping]messaging.Receiver{
		messaging.NewTopicMapping("missing.logical", missingTopic): recv,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := subs.Subscribe("missing.logical", func(context.Context, *messaging.Message) error { return nil }); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	err = igniti.Run(context.Background(), []igniti.Unit{subs}, igniti.WithSignals(), igniti.WithLogger(discardLogger()))
	if err == nil {
		t.Fatal("expected error for nonexistent topic, got nil")
	}
	if time.Since(start) > 20*time.Second {
		t.Fatalf("missing topic detection took too long: %v", time.Since(start))
	}

	// 用只读 Metadata 查询确认 broker 上仍然没有这个 topic（Partitions 为空或带错误即不存在）。
	admin := &segkafka.Client{Addr: segkafka.TCP(brokers...), Timeout: 10 * time.Second}
	mctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	resp, err := admin.Metadata(mctx, &segkafka.MetadataRequest{Topics: []string{missingTopic}})
	if err != nil {
		t.Fatalf("Metadata request failed: %v", err)
	}
	for _, tp := range resp.Topics {
		if tp.Name == missingTopic && len(tp.Partitions) > 0 {
			t.Fatalf("topic %s was unexpectedly created on broker: %+v", missingTopic, tp)
		}
	}
}
