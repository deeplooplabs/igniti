package kafkastarter_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/contrib/messaging"
	orbitkafka "github.com/deeplooplabs/orbit/contrib/messaging/kafka"
	kafkastarter "github.com/deeplooplabs/orbit/contrib/messaging/kafka/starter"
	"github.com/deeplooplabs/orbit/contrib/start"
	segkafka "github.com/segmentio/kafka-go"
)

// itBrokers 返回 ORBIT_KAFKA_BROKERS；没设置就跳过。
func itBrokers(t *testing.T) []string {
	t.Helper()
	v := os.Getenv("ORBIT_KAFKA_BROKERS")
	if v == "" {
		t.Skip("设置 ORBIT_KAFKA_BROKERS 后运行真实 Kafka 集成测试（或执行 scripts/kafka-it.sh）")
	}
	return strings.Split(v, ",")
}

// uniqSuffix 给 topic 与消费组名带上时间戳：每次运行各用各的，互不干扰。
func uniqSuffix() string { return fmt.Sprintf("%d", time.Now().UnixNano()) }

// itOutput 是装配层日志的输出目标：设了 IT_DEBUG 才打到 stderr。
func itOutput() io.Writer {
	if os.Getenv("IT_DEBUG") != "" {
		return os.Stderr
	}
	return io.Discard
}

// createTopic 建一个 topic（已存在不算错），等它的分区在元数据里可见。
func createTopic(t *testing.T, brokers []string, topic string, partitions int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	admin := &segkafka.Client{
		Addr:    segkafka.TCP(brokers...),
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
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		conn, err := segkafka.DialContext(ctx, "tcp", brokers[0])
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

// wait 等通道里的一个值，超时即失败。
func wait[T any](t *testing.T, ch <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(60 * time.Second):
		t.Fatalf("等不到 %s", what)
		var zero T
		return zero
	}
}

type orderEvent struct {
	ID   string `json:"id"`
	Kind string `json:"kind"`
}

// dlqSeen 是死信 topic 上一条消息的快照。
type dlqSeen struct{ key, origin, failure string }

// itConfig 是集成测试的应用配置：Kafka 段放在它习惯的位置 orbit.messaging.kafka。
type itConfig struct {
	start.Config
	Messaging struct {
		Kafka kafkastarter.Config `yaml:"kafka"`
	} `yaml:"messaging"`
}

// 全链路：装配（打开集群、Ping、建生产者与消费者）→ 挂 handler → Run → 发布 → 消费、处理失败转死信
// → 优雅关停并提交位点；同一消费组重启之后，处理完的消息不会再投递一遍。
func TestIntegrationStarterRoundTrip(t *testing.T) {
	brokers := itBrokers(t)
	suffix := uniqSuffix()
	orders := "it-starter-orders-" + suffix
	events := "it-starter-events-" + suffix
	dlt := "it-starter-dlt-" + suffix
	group := "it-starter-" + suffix
	createTopic(t, brokers, orders, 3)
	createTopic(t, brokers, events, 3)
	createTopic(t, brokers, dlt, 1)

	conn := orbitkafka.Config{Brokers: brokers, ClientID: "orbit-it"}
	newApp := func() itConfig {
		var app itConfig
		app.Messaging.Kafka = kafkastarter.Config{
			// orders 只有生产端。
			"orders": {Config: conn, Topic: orders, Producer: &orbitkafka.ProducerConfig{BatchSize: 1}},
			"events": {
				Config: conn, Topic: events, Producer: &orbitkafka.ProducerConfig{BatchSize: 1},
				Consumer: &kafkastarter.Subscription{
					ConsumerConfig: orbitkafka.ConsumerConfig{Group: group},
					Concurrency:    3,
					DeadLetter:     "dlt",
				},
			},
			// dlt 收死信；这里也订阅它，好在测试里看到转投过来的消息。
			"dlt": {
				Config:   conn,
				Topic:    dlt,
				Producer: &orbitkafka.ProducerConfig{BatchSize: 1},
				Consumer: &kafkastarter.Subscription{ConsumerConfig: orbitkafka.ConsumerConfig{Group: group + "-dlt"}},
			},
		}
		return app
	}
	boot := func(t *testing.T, ctx context.Context, app itConfig) (*start.Bootstrap, func(), *kafkastarter.Kafka) {
		t.Helper()
		b, abort, err := start.New(ctx, app, start.WithWriter(itOutput()), start.With(kafkastarter.Starter))
		if err != nil {
			t.Fatalf("start.New() = %v", err)
		}
		return b, abort, kafkastarter.Starter.Get(b)
	}
	run := func(b *start.Bootstrap) <-chan error {
		done := make(chan error, 1)
		go func() { done <- b.Run(orbit.WithSignals()) }()
		return done
	}

	// 第一轮：消费、转死信、关停。
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	b, abort, k := boot(t, ctx, newApp())
	defer abort()

	// 启动期 Ping 过一遍：健康检查项 kafka 通过。
	if got := b.Health().Report(ctx)["kafka"]; got != nil {
		t.Errorf("健康检查 kafka = %v, want nil", got)
	}

	handled := make(chan string, 16)
	err := kafkastarter.SubscribeTyped(k, "events", func(_ context.Context, msg *messaging.TypedMessage[orderEvent]) error {
		handled <- msg.Key
		if msg.Key == "bad" {
			return fmt.Errorf("poison message %s", msg.Payload.ID)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("SubscribeTyped(events) = %v", err)
	}
	dead := make(chan dlqSeen, 4)
	err = k.Subscribe("dlt", func(_ context.Context, msg *messaging.Message) error {
		dead <- dlqSeen{
			key:     msg.Key,
			origin:  msg.Header(messaging.HeaderOriginalDestination),
			failure: msg.Header(messaging.HeaderError),
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Subscribe(dlt) = %v", err)
	}

	done := run(b)
	// 消费组还没加入也没关系：默认从最早的位点开始读，先发的消息不会漏。
	p, err := k.Publisher("events")
	if err != nil {
		t.Fatalf("Publisher(events) = %v", err)
	}
	for _, key := range []string{"bad", "good-1", "good-2"} {
		if err := p.MarshalAndPublish(ctx, orderEvent{ID: key, Kind: "created"}, messaging.WithKey(key)); err != nil {
			t.Fatalf("MarshalAndPublish(%s) = %v", key, err)
		}
	}
	po, err := k.Publisher("orders")
	if err != nil {
		t.Fatalf("Publisher(orders) = %v", err)
	}
	if err := po.MarshalAndPublish(ctx, orderEvent{ID: "o-1", Kind: "created"}); err != nil {
		t.Fatalf("MarshalAndPublish(orders) = %v", err)
	}

	// 三条消息都到了 handler（坏消息也到了，只是处理失败）。
	var keys []string
	for range 3 {
		keys = append(keys, wait(t, handled, "events 的一条消息"))
	}
	if got, want := slices.Sorted(slices.Values(keys)), []string{"bad", "good-1", "good-2"}; !slices.Equal(got, want) {
		t.Errorf("handler 处理了 %v, want %v", got, want)
	}
	// 坏消息转投到了死信 topic，带着原目的地与失败原因。
	if got := wait(t, dead, "死信"); got.key != "bad" || got.origin != "events" || !strings.Contains(got.failure, "poison message bad") {
		t.Errorf("死信 = %+v, want Key bad、来自 events、带失败原因", got)
	}

	// 优雅关停：排空、提交位点、关闭生产者与集群连接都没有出错时 Run 返回 nil。
	cancel()
	if err := wait(t, done, "第一轮 Run 返回"); err != nil {
		t.Fatalf("Run() = %v", err)
	}

	// 第二轮：同一消费组重启。位点已经提交，上一轮处理完的消息不会再投递一遍。
	ctx2, cancel2 := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel2()
	b2, abort2, k2 := boot(t, ctx2, newApp())
	defer abort2()
	again := make(chan string, 16)
	err = kafkastarter.SubscribeTyped(k2, "events", func(_ context.Context, msg *messaging.TypedMessage[orderEvent]) error {
		again <- msg.Key
		return nil
	})
	if err != nil {
		t.Fatalf("SubscribeTyped(events) = %v", err)
	}
	err = k2.Subscribe("dlt", func(context.Context, *messaging.Message) error { return nil })
	if err != nil {
		t.Fatalf("Subscribe(dlt) = %v", err)
	}
	done2 := run(b2)
	select {
	case key := <-again:
		t.Errorf("重启后又收到了处理过的消息 %q：位点没有提交", key)
	case <-time.After(5 * time.Second):
	}
	cancel2()
	if err := wait(t, done2, "第二轮 Run 返回"); err != nil {
		t.Fatalf("Run() = %v", err)
	}
}
