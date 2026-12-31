package kafka_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
	"github.com/deeplooplabs/igniti/_examples/production/infrastructure/kafka"
	"github.com/deeplooplabs/igniti/_examples/production/internal/testutil"
	"github.com/deeplooplabs/igniti/contrib/messaging"
	driver "github.com/deeplooplabs/igniti/contrib/messaging/kafka"
	"github.com/deeplooplabs/igniti/ignititest"
)

// outbox 行里的逻辑名没有对应端点时，投递当场报错（事件留在 outbox 里等修复配置），不是发到某个默认 topic。
func TestEventPublisherRejectsUnknownTopic(t *testing.T) {
	pubs, err := messaging.NewPublishers(nil)
	if err != nil {
		t.Fatalf("NewPublishers: %v", err)
	}
	err = kafka.NewEventPublisher(pubs).Publish(context.Background(), outbox.Event{Topic: "order.created"})
	if !errors.Is(err, messaging.ErrUnknownTopic) {
		t.Errorf("Publish error = %v, want it to wrap messaging.ErrUnknownTopic", err)
	}
}

// 对真实 Kafka 走一遍适配器的装配路径：命名端点 → 集群连接 → 发布端 / 接收句柄 →
// 经 outbox.Publisher 端口发一条事件，从订阅里收到同一条。
func TestRoundTripAgainstKafka(t *testing.T) {
	stack := testutil.ComposeStack(t)
	endpoints := kafka.Endpoints{
		"order.created": {
			Config:   driver.Config{Brokers: stack.Brokers, ClientID: "igniti-example-production-it"},
			Topic:    "orders-v1", // 由 docker-compose.yaml 的 init-topics 预建
			Producer: &driver.ProducerConfig{},
			// 每次运行用一个新消费组：新组从 earliest 读起，一定读得到本测试刚发的那条。
			Consumer: &driver.ConsumerConfig{Group: fmt.Sprintf("it-order-worker-%d", time.Now().UnixNano())},
		},
	}
	logger := ignititest.Logger(t)
	bs, cleanup, err := kafka.Open(context.Background(), endpoints, logger)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(cleanup)

	pubs, closePublishers, err := kafka.NewPublishers(bs, logger)
	if err != nil {
		t.Fatalf("NewPublishers: %v", err)
	}
	t.Cleanup(closePublishers)

	receivers, err := kafka.NewReceivers(bs)
	if err != nil {
		t.Fatalf("NewReceivers: %v", err)
	}
	subs, err := messaging.NewSubscriptions(receivers, messaging.WithSubscriberLogger(logger))
	if err != nil {
		t.Fatalf("NewSubscriptions: %v", err)
	}
	// topic 是共享的：别的运行留下的消息也在上面。新消费组从 earliest 读起会先读到它们，直接确认；
	// 这里只认本测试发的那条。
	own := make(chan *messaging.Message, 1)
	if err := subs.Subscribe("order.created", func(_ context.Context, m *messaging.Message) error {
		if m.Key == "it-1" {
			select {
			case own <- m:
			default:
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	upCtx, stopUp := context.WithCancel(context.Background())
	upDone := make(chan error, 1)
	go func() { upDone <- subs.Up(upCtx) }()
	// t.Cleanup 是 LIFO：先停订阅（由它关闭 Receiver），再关 Publishers，最后关集群连接。
	t.Cleanup(func() {
		stopUp()
		if err := <-upDone; err != nil {
			t.Errorf("Up returned %v, want nil after its context was cancelled", err)
		}
	})

	want := outbox.Event{Topic: "order.created", Key: "it-1", Payload: []byte(`{"order_id":"it-1","amount":4200}`)}
	if err := kafka.NewEventPublisher(pubs).Publish(context.Background(), want); err != nil {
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

// 关停时每个 Close 都会被调两次：igniti.Run 的 closers 关一次，Run 返回后 Wire 的 cleanup 链再关一次。
// 两条路径都必须无害。
func TestCloseIsIdempotent(t *testing.T) {
	stack := testutil.ComposeStack(t)
	endpoints := kafka.Endpoints{
		"order.created": {
			Config:   driver.Config{Brokers: stack.Brokers},
			Topic:    "orders-v1",
			Producer: &driver.ProducerConfig{},
		},
	}
	logger := ignititest.Logger(t)
	bs, cleanup, err := kafka.Open(context.Background(), endpoints, logger)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	pubs, closePublishers, err := kafka.NewPublishers(bs, logger)
	if err != nil {
		t.Fatalf("NewPublishers: %v", err)
	}

	ctx := context.Background()
	// Run 的 closers（LIFO）：先 Publishers，后集群连接。
	if err := pubs.Close(ctx); err != nil {
		t.Fatalf("Publishers.Close: %v", err)
	}
	if err := bs.Close(ctx); err != nil {
		t.Fatalf("Brokers.Close: %v", err)
	}
	// Wire 的 cleanup 链（同样 LIFO）：再关一遍。
	closePublishers()
	cleanup()
	if err := pubs.Close(ctx); err != nil {
		t.Errorf("Publishers.Close after it was already closed returned %v, want nil", err)
	}
	if err := bs.Close(ctx); err != nil {
		t.Errorf("Brokers.Close after it was already closed returned %v, want nil", err)
	}
}
