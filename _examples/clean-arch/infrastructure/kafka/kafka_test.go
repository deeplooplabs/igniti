package kafka_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/outbox"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/infrastructure/kafka"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/internal/testutil"
	"github.com/deeplooplabs/orbit/contrib/messaging"
	driver "github.com/deeplooplabs/orbit/contrib/messaging/kafka"
	kafkastarter "github.com/deeplooplabs/orbit/contrib/messaging/kafka/starter"
)

// outbox 行里的逻辑名没有对应端点时，投递当场报错（事件留在 outbox 里等修复配置），不是发到某个默认 topic。
func TestEventPublisherRejectsUnknownTopic(t *testing.T) {
	pubs, err := messaging.NewPublishers(nil)
	if err != nil {
		t.Fatalf("NewPublishers: %v", err)
	}
	publisher, err := kafka.NewEventPublisher(pubs)
	if err != nil {
		t.Fatalf("NewEventPublisher: %v", err)
	}
	err = publisher.Publish(context.Background(), outbox.Event{Topic: "order.created"})
	if !errors.Is(err, messaging.ErrUnknownTopic) {
		t.Errorf("Publish error = %v, want it to wrap messaging.ErrUnknownTopic", err)
	}
}

// 一个端点都没配 producer 时 starter 不给发布器（nil）：出口在装配期就报错，
// 不让 relay 带着一个发不出事件的出口跑起来。
func TestNewEventPublisherNeedsAProducer(t *testing.T) {
	publisher, err := kafka.NewEventPublisher(nil)
	if publisher != nil {
		t.Error("NewEventPublisher(nil) returned a publisher, want nil")
	}
	if err == nil || !strings.Contains(err.Error(), "the outbox needs a producer") {
		t.Errorf("NewEventPublisher(nil) error = %v, want it to say that the outbox needs a producer", err)
	}
}

// 对真实 Kafka 走一遍适配器的装配路径：starter 按配置建好发布器与订阅器 → 经 outbox.Publisher 端口
// 发一条事件，从挂在 starter 上的订阅里收到同一条。
func TestRoundTripAgainstKafka(t *testing.T) {
	stack := testutil.ComposeStack(t)
	run := time.Now().UnixNano() // 栈是共享的：消费组与消息键都带上本次运行的编号
	runCtx, stopRun := context.WithCancel(context.Background())
	boot, k := testutil.StartKafka(t, runCtx, kafkastarter.Config{
		"order.created": {
			Config:   driver.Config{Brokers: stack.Brokers, ClientID: "orbit-example-clean-arch-it"},
			Topic:    "orders-v1", // 由 docker-compose.yaml 的 init-topics 预建
			Producer: &driver.ProducerConfig{},
			// 新消费组从 earliest 读起，一定读得到本测试刚发的那条。
			Consumer: &kafkastarter.Subscription{
				ConsumerConfig: driver.ConsumerConfig{Group: fmt.Sprintf("it-order-worker-%d", run)},
			},
		},
	})
	publisher, err := kafka.NewEventPublisher(k.Publishers())
	if err != nil {
		t.Fatalf("NewEventPublisher: %v", err)
	}

	key := fmt.Sprintf("it-%d", run)
	// topic 是共享的：别的运行留下的消息也在上面。新消费组从 earliest 读起会先读到它们，直接确认；
	// 这里只认本测试发的那条。
	own := make(chan *messaging.Message, 1)
	if err := k.Subscribe("order.created", func(_ context.Context, m *messaging.Message) error {
		if m.Key == key {
			select {
			case own <- m:
			default:
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	// 消费由 starter 登记的 unit 驱动：挂好 handler 之后 Run。
	done := make(chan error, 1)
	go func() { done <- boot.Run(orbit.WithSignals()) }()
	// t.Cleanup 是 LIFO：这个收尾后登记、先执行——停 unit（由它关闭 Receiver）；
	// 之后才轮到 StartKafka 登记的 starter 收尾（关发布器与集群连接）。
	t.Cleanup(func() {
		stopRun()
		if err := <-done; err != nil {
			t.Errorf("Run returned %v, want nil after its context was cancelled", err)
		}
	})

	want := outbox.Event{Topic: "order.created", Key: key, Payload: []byte(fmt.Sprintf(`{"order_id":%q,"amount":4200}`, key))}
	if err := publisher.Publish(context.Background(), want); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	// 消费组首次加入是异步的，给足时间。
	select {
	case m := <-own:
		if !bytes.Equal(m.Payload, want.Payload) || m.Destination != want.Topic {
			t.Errorf("received key=%q payload=%s destination=%q, want key=%q payload=%s destination=%q",
				m.Key, m.Payload, m.Destination, want.Key, want.Payload, want.Topic)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("the published event was not received within 60s")
	}
}
