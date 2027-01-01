// Package kafka 是本服务连接 Kafka 的出站适配器：实现应用层的 outbox.Publisher 端口。
//
// 连接、发布器、订阅器与它们的所有权不在这里——那部分由 contrib/messaging/kafka/starter 按
// orbit.messaging.kafka 配置代建。本包只做一件事：把 starter 的发布器集合适配成 outbox.Publisher。
// 消息语义（订阅 handler、重试、死信）在 interfaces/consumer；物理 topic 名只出现在配置里，
// 代码各处只用逻辑名。
package kafka

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/wire"

	"github.com/deeplooplabs/orbit/_examples/clean-arch/application/outbox"
	"github.com/deeplooplabs/orbit/contrib/messaging"
)

// ProviderSet 贡献实现 outbox.Publisher 的事件出口。接口绑定写在这里：
// 实现依赖应用层定义的端口，组合根不需要认识具体类型。
var ProviderSet = wire.NewSet(
	NewEventPublisher,
	wire.Bind(new(outbox.Publisher), new(*EventPublisher)),
)

// NewEventPublisher 创建 outbox relay 用的事件出口。pubs 是 Kafka starter 的发布器集合
// （组合根用投影 kafkastarter.Publishers 取得）；一个端点都没配 producer 时它是 nil，
// outbox 的事件无处可发，所以在这里就报错。
func NewEventPublisher(pubs *messaging.Publishers) (*EventPublisher, error) {
	if pubs == nil {
		return nil, errors.New("kafka: the outbox needs a producer: no endpoint in orbit.messaging.kafka has a producer section")
	}
	return &EventPublisher{pubs: pubs}, nil
}

// EventPublisher 把发布器集合适配成 outbox.Publisher：outbox 行里存的 topic 就是
// 这里注册的逻辑名。
type EventPublisher struct {
	pubs *messaging.Publishers
}

var _ outbox.Publisher = (*EventPublisher)(nil)

// Publish 把一条 outbox 事件发到它的逻辑 topic。
func (p *EventPublisher) Publish(ctx context.Context, ev outbox.Event) error {
	pub, ok := p.pubs.Get(ev.Topic)
	if !ok {
		return fmt.Errorf("kafka: publish outbox event: %w: %q", messaging.ErrUnknownTopic, ev.Topic)
	}
	return pub.Publish(ctx, messaging.NewMessage(ev.Payload, messaging.WithKey(ev.Key)))
}
