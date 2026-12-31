// Package consumer 是订单上下文的入站适配器（事件消费）：把领域事件接到消息订阅上。
//
// 它产出 *messaging.Subscriptions——本身就是一个 igniti.Unit：Up 开始消费，Down 排空在途消息、
// 提交位点并关闭 Receiver。Receiver 的创建在 infrastructure/kafka；消息处理语义（重试、死信、并发）在这里。
package consumer

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/wire"

	"github.com/deeplooplabs/igniti/_examples/production/application/orderapp"
	"github.com/deeplooplabs/igniti/_examples/production/domain/order"
	"github.com/deeplooplabs/igniti/contrib/messaging"
)

// DeadLetterTopic 是 order.created 的死信逻辑名：处理失败且重试耗尽的消息发到这里。
// 配置里必须有一个同名、带 producer 的端点。
const DeadLetterTopic = order.CreatedEventName + ".DLT"

// Config 配置订阅层：重试、并发与排空。它们是消息处理语义，不是 Kafka 驱动参数；
// 零值字段取 messaging 的默认行为。
type Config struct {
	// RetryAttempts 是单条消息处理的最大尝试次数（含首次）；0 表示不重试。
	RetryAttempts int `yaml:"retry_attempts"`
	// RetryDelay 是两次尝试之间的等待；0 表示不等待。
	RetryDelay time.Duration `yaml:"retry_delay"`
	// Concurrency 是 order.created 订阅的并发处理数；0 表示 1（顺序处理）。
	// 不同订单之间并发，同一订单的事件按 key 保序。
	Concurrency int `yaml:"concurrency"`
	// InflightTimeout 是关停时等在途消息处理完的排空窗口；0 表示 messaging 默认（30s）。
	// 服务的 ShutdownTimeout 要盖得住它加上关闭 Receiver、提交位点的时间。
	InflightTimeout time.Duration `yaml:"inflight_timeout"`
}

// ProviderSet 贡献订阅运行时。
var ProviderSet = wire.NewSet(New)

// New 建订阅运行时并注册本服务的全部 handler。
//
// 所有权：调用即接管 receivers 里的全部 Receiver。返回的 cleanup 交给 Wire，
// 在装配中途失败时关闭它们；正常运行时 Down 由 igniti.Run 调用，cleanup 再调是 no-op。
//
// 失败策略：重试耗尽的消息经 DLQErrorHandler 发到 DeadLetterTopic。死信发不出去
// （topic 未注册）时原消息不 Ack——绝不在死信落盘之前悄悄确认。
func New(
	cfg Config,
	receivers map[messaging.TopicMapping]messaging.Receiver,
	pubs *messaging.Publishers,
	orders *orderapp.Service,
	logger *slog.Logger,
) (*messaging.Subscriptions, func(), error) {
	if logger == nil {
		logger = slog.Default()
	}
	subs, err := messaging.NewSubscriptions(receivers,
		messaging.WithSubscriberLogger(logger),
		messaging.WithErrorHandler(messaging.DLQErrorHandler(pubs, DeadLetterTopic)),
		messaging.WithSubscribeMiddleware(messaging.Retry(cfg.RetryAttempts, cfg.RetryDelay)),
	)
	if err != nil {
		return nil, nil, err // NewSubscriptions 失败时已经关闭全部 Receiver
	}
	if err := subscribe(subs, orders, cfg, logger); err != nil {
		// Up 之前调用 Down：关闭已接管的全部 Receiver。
		_ = subs.Down(context.Background())
		return nil, nil, err
	}
	return subs, func() { _ = subs.Down(context.Background()) }, nil
}

// subscribe 注册本服务的 handler。Subscribe 是纯本地的静态注册，只能在 Up 之前调用。
func subscribe(subs *messaging.Subscriptions, orders *orderapp.Service, cfg Config, logger *slog.Logger) error {
	// 订单事件：按 key（订单 ID）保序，不同订单之间并发；关停时给在途处理一个有界的排空窗口。
	// 两个选项的零值都是 messaging 的默认行为，负数在 Subscribe 时报错。
	consume := []messaging.SubscribeOption{messaging.WithOrdering(messaging.OrderByKey)}
	if cfg.Concurrency != 0 {
		consume = append(consume, messaging.WithConcurrency(cfg.Concurrency))
	}
	if cfg.InflightTimeout != 0 {
		consume = append(consume, messaging.WithInflightTimeout(cfg.InflightTimeout))
	}
	if err := messaging.SubscribeTyped(subs, order.CreatedEventName,
		func(ctx context.Context, m *messaging.TypedMessage[order.Created]) error {
			if err := orders.ConfirmOrder(ctx, m.Payload.OrderID); err != nil {
				return err
			}
			logger.InfoContext(ctx, "order confirmed", "order_id", m.Payload.OrderID)
			return nil
		},
		consume...,
	); err != nil {
		return fmt.Errorf("consumer: subscribe %s: %w", order.CreatedEventName, err)
	}

	// 死信巡检：只记录，不自动重投——重投是带业务判断的运维动作。这个 handler 永远返回 nil，
	// 所以死信不会被再次投进死信 topic。
	if err := subs.Subscribe(DeadLetterTopic,
		func(ctx context.Context, m *messaging.Message) error {
			logger.WarnContext(ctx, "dead letter received",
				"key", m.Key,
				"origin", m.Header(messaging.HeaderOriginalDestination),
				"error", m.Header(messaging.HeaderError),
			)
			return nil
		},
	); err != nil {
		return fmt.Errorf("consumer: subscribe %s: %w", DeadLetterTopic, err)
	}
	return nil
}
