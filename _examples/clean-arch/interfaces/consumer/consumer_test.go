// 本包不碰后端就能测的只有 handler 本身与挂 handler 的装配路径。重试、并发、排空窗口与死信去向
// 是订阅的处理语义，写在 Kafka 端点的 consumer 块里、由 starter 装上——它们对着真实 Kafka 验证，
// 用例在组合根（根目录的 app_test.go），因为被测的正是那里的默认配置。

package consumer_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/orderapp"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/domain/order"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/infrastructure/ordermem"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/interfaces/consumer"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/internal/testutil"
	"github.com/deeplooplabs/orbit/contrib/messaging"
	driver "github.com/deeplooplabs/orbit/contrib/messaging/kafka"
	kafkastarter "github.com/deeplooplabs/orbit/contrib/messaging/kafka/starter"
	"github.com/deeplooplabs/orbit/contrib/start"
	"github.com/deeplooplabs/orbit/orbittest"
)

func TestCreatedEventConfirmsOrder(t *testing.T) {
	ctx := context.Background()
	orders := orderapp.NewService(ordermem.New())
	logs := testutil.NewLogRecorder()
	handle := consumer.OnCreated(orders, logs.Logger())
	o := mustCreate(t, orders, 4200)

	created := order.Created{OrderID: o.ID(), Amount: o.Amount()}
	if err := handle(ctx, &messaging.TypedMessage[order.Created]{Payload: created}); err != nil {
		t.Fatalf("handle order.created: %v", err)
	}
	if got := status(t, orders, o.ID()); got != order.StatusConfirmed {
		t.Errorf("status after handling order.created = %q, want confirmed", got)
	}
	if rec, ok := logs.Find(slog.LevelInfo, "order confirmed"); !ok {
		t.Error("confirming an order was not logged")
	} else if got, _ := testutil.Attr(rec, "order_id"); got.String() != o.ID() {
		t.Errorf("logged order_id = %q, want %q", got, o.ID())
	}

	// 投递语义是 at-least-once：同一事件再来一次，handler 照常处理，订单状态不变。
	if err := handle(ctx, &messaging.TypedMessage[order.Created]{Payload: created}); err != nil {
		t.Fatalf("handle the duplicate order.created: %v", err)
	}
	if got := status(t, orders, o.ID()); got != order.StatusConfirmed {
		t.Errorf("status after a duplicate order.created = %q, want still confirmed", got)
	}

	// 订单不存在：错误原样返回，交给订阅层重试、耗尽后转死信——handler 自己不吞错。
	err := handle(ctx, &messaging.TypedMessage[order.Created]{Payload: order.Created{OrderID: "no-such-order", Amount: 1}})
	if !errors.Is(err, order.ErrNotFound) {
		t.Errorf("handling an event for a missing order returned %v, want it to wrap order.ErrNotFound", err)
	}
}

// 死信巡检只记录：key、来源 topic 与导致它进死信的错误都写进日志；handler 自己永远成功，
// 所以死信不会被再次投进死信 topic。
func TestDeadLetterIsOnlyLogged(t *testing.T) {
	logs := testutil.NewLogRecorder()
	msg := messaging.NewMessage([]byte(`{"order_id":"poison","amount":1}`),
		messaging.WithKey("poison"),
		messaging.WithHeader(messaging.HeaderOriginalDestination, order.CreatedEventName),
		messaging.WithHeader(messaging.HeaderError, `orderapp: confirm order "poison": not found`),
	)

	if err := consumer.OnDeadLetter(logs.Logger())(context.Background(), msg); err != nil {
		t.Fatalf("handle a dead letter: %v, want nil", err)
	}
	rec, ok := logs.Find(slog.LevelWarn, "dead letter received")
	if !ok {
		t.Fatal("the dead letter was not logged")
	}
	for key, want := range map[string]string{"key": "poison", "origin": order.CreatedEventName} {
		if got, _ := testutil.Attr(rec, key); got.String() != want {
			t.Errorf("logged %s = %q, want %q", key, got, want)
		}
	}
	if got, _ := testutil.Attr(rec, "error"); !strings.Contains(got.String(), "not found") {
		t.Errorf("logged error = %q, want the error that sent the message to the dead letter topic", got)
	}
}

// 挂 handler 之前 starter 已经按配置建好：逻辑名没有配置，New 当场报错并点名它——
// 不等到消费 unit 启动才发现少了一个端点。这一步不需要集群：关掉启动期 Ping，starter 不建连接。
func TestNewNamesTheEndpointThatIsNotConfigured(t *testing.T) {
	var cfg struct {
		Orbit struct {
			start.Config
			Messaging struct{ Kafka kafkastarter.Config }
		}
	}
	// 排空预算按 starter 的默认值最多到 40s（inflight 30s + 关 Receiver 10s）：关停预算给足，
	// starter 才不提示预算不足。本测试不 Run，并不真的等它。
	cfg.Orbit.ShutdownTimeout = 45 * time.Second
	cfg.Orbit.Messaging.Kafka = kafkastarter.Config{
		consumer.DeadLetterTopic: { // 只配了死信端点：订单事件的端点漏了
			Config:   driver.Config{Brokers: []string{"127.0.0.1:1"}},
			Topic:    "orders-dlt-v1",
			Producer: &driver.ProducerConfig{},
			Consumer: &kafkastarter.Subscription{ConsumerConfig: driver.ConsumerConfig{Group: "dlq-inspector"}},
		},
	}
	boot, abort, err := start.New(context.Background(), cfg, start.With(kafkastarter.Starter.With(kafkastarter.WithoutPing())))
	if err != nil {
		t.Fatalf("enable the kafka starter: %v", err)
	}
	defer abort()

	handlers, err := consumer.New(kafkastarter.Starter.Get(boot), orderapp.NewService(ordermem.New()), orbittest.Logger(t))
	if handlers != nil {
		t.Error("consumer.New returned handlers although a subscription failed")
	}
	want := `consumer: subscribe order.created: kafkastarter: topic "order.created" is not configured (configured: order.created.DLT)`
	if err == nil || err.Error() != want {
		t.Errorf("consumer.New error = %v\nwant %s", err, want)
	}
}

// mustCreate 经订单服务下一张订单并落库，返回落库后的订单。
func mustCreate(t *testing.T, orders *orderapp.Service, amount int64) *order.Order {
	t.Helper()
	o, err := orders.CreateOrder(context.Background(), amount)
	if err != nil {
		t.Fatalf("CreateOrder: %v", err)
	}
	return o
}

func status(t *testing.T, orders *orderapp.Service, id string) order.Status {
	t.Helper()
	o, err := orders.GetOrder(context.Background(), id)
	if err != nil {
		t.Fatalf("GetOrder(%q): %v", id, err)
	}
	return o.Status()
}
