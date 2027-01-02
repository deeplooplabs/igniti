// Package consumer 是订单上下文的入站适配器（事件消费）：把领域事件接到 Kafka 订阅上。
//
// 它只有 handler 本身。连接、订阅器与消费 unit 归 contrib/messaging/kafka/start（按
// orbit.messaging.kafka 配置代建）；重试、并发、排空窗口与死信去向是订阅的处理语义，
// 写在该端点的 consumer 配置块里。本包的 New 是依赖 *kafkastart.Kafka 的一个动作 provider：
// 容器在 Kafka starter 构造之后、Run 开始之前调用它把 handler 挂上，消费 unit 启动时
// 核对一个不缺。
package consumer

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/orderapp"
	"github.com/deeplooplabs/orbit/_examples/clean-arch/domain/order"
	"github.com/deeplooplabs/orbit/contrib/messaging"
	kafkastart "github.com/deeplooplabs/orbit/contrib/messaging/kafka/start"
)

// DeadLetterTopic 是 order.created 的死信逻辑名：处理失败且重试耗尽的消息发到这里。
// 配置里必须有一个同名、带 producer 的端点：order.created 的 consumer 块用 dead_letter 指向它。
const DeadLetterTopic = order.CreatedEventName + ".DLT"

// New 把本服务的全部 handler 挂到 Kafka starter 的产物上。逻辑名没有配置、那个端点没有 consumer 块
// 都在这里报错。先挂上的不用回滚：订阅器归 starter 所有，装配失败时随集群连接一起回滚。
func New(k *kafkastart.Kafka, orders *orderapp.Service, logger *slog.Logger) error {
	if err := kafkastart.SubscribeTyped(k, order.CreatedEventName, OnCreated(orders, logger)); err != nil {
		return fmt.Errorf("consumer: subscribe %s: %w", order.CreatedEventName, err)
	}
	if err := k.Subscribe(DeadLetterTopic, OnDeadLetter(logger)); err != nil {
		return fmt.Errorf("consumer: subscribe %s: %w", DeadLetterTopic, err)
	}
	return nil
}

// OnCreated 是 order.created 的 handler：确认订单。并发、保序与排空窗口不在这里设——
// 它们是订阅的处理语义，写在端点的 consumer 块里（concurrency / ordering / inflight_timeout）。
func OnCreated(orders *orderapp.Service, logger *slog.Logger) messaging.TypedHandler[order.Created] {
	return func(ctx context.Context, m *messaging.TypedMessage[order.Created]) error {
		err := orders.ConfirmOrder(ctx, m.Payload.OrderID)
		if err != nil {
			return err
		}
		logger.InfoContext(ctx, "order confirmed", "order_id", m.Payload.OrderID)
		return nil
	}
}

// OnDeadLetter 是死信巡检的 handler：只记录，不自动重投——重投是带业务判断的运维动作。
// 它永远返回 nil，所以死信不会被再次投进死信 topic。
func OnDeadLetter(logger *slog.Logger) messaging.HandlerFunc {
	return func(ctx context.Context, m *messaging.Message) error {
		logger.WarnContext(ctx, "dead letter received",
			"key", m.Key,
			"origin", m.Header(messaging.HeaderOriginalDestination),
			"error", m.Header(messaging.HeaderError),
		)
		return nil
	}
}
