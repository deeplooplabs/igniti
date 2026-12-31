package kafka

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/deeplooplabs/igniti/_examples/production/application/outbox"
	"github.com/deeplooplabs/igniti/contrib/messaging"
)

// NewPublishers 为每个带 producer 的端点建一个 Sender，组装成 Publishers。
// 返回的 cleanup 交给 Wire；正常运行时 Publishers 由组合根经 WithClosers 关闭。
func NewPublishers(bs *Brokers, logger *slog.Logger) (*messaging.Publishers, func(), error) {
	senders := make(map[messaging.TopicMapping]messaging.Sender)
	for _, e := range bs.endpoints {
		if e.producer == nil {
			continue // 纯消费端点
		}
		sender, err := e.cluster.broker.NewSender(e.producerConfig())
		if err != nil {
			return nil, nil, fmt.Errorf("kafka.%s: %w", e.mapping.Logical(), err)
		}
		senders[e.mapping] = sender
	}
	pubs, err := messaging.NewPublishers(senders, messaging.WithPublisherLogger(logger))
	if err != nil {
		return nil, nil, err // NewPublishers 失败时已经关闭全部 Sender
	}
	return pubs, func() { _ = pubs.Close(context.Background()) }, nil
}

// EventPublisher 把 Publishers 适配成 outbox.Publisher：outbox 行里存的 topic 就是
// 这里注册的逻辑名。
type EventPublisher struct {
	pubs *messaging.Publishers
}

var _ outbox.Publisher = (*EventPublisher)(nil)

// NewEventPublisher 创建 outbox relay 用的事件出口。
func NewEventPublisher(pubs *messaging.Publishers) *EventPublisher {
	return &EventPublisher{pubs: pubs}
}

// Publish 把一条 outbox 事件发到它的逻辑 topic。
func (p *EventPublisher) Publish(ctx context.Context, ev outbox.Event) error {
	pub, ok := p.pubs.Get(ev.Topic)
	if !ok {
		return fmt.Errorf("kafka: publish outbox event: %w: %q", messaging.ErrUnknownTopic, ev.Topic)
	}
	return pub.Publish(ctx, messaging.NewMessage(ev.Payload, messaging.WithKey(ev.Key)))
}
