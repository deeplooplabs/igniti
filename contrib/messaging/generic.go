package messaging

import (
	"context"
	"errors"
	"fmt"
)

// Publish 是泛型发布入口：用 Bus 的 Marshaler 编码 payload 后发布到逻辑 topic，返回消息 ID。
// Bus 作为显式参数传入，绝不从 context 或全局变量中隐式查找。
func Publish[T any](ctx context.Context, b *Bus, topic Topic[T], payload T, opts ...PublishOption) (string, error) {
	if b == nil {
		return "", errors.New("messaging: nil Bus")
	}
	if topic.name == "" {
		return "", ErrInvalidTopic
	}
	if ctx == nil {
		return "", errors.New("messaging: nil context")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	po := publishOptions{}
	for _, fn := range opts {
		if fn != nil {
			fn(&po)
		}
	}
	data, err := b.opts.marshaler.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("messaging: marshal topic %q payload: %w", topic.name, err)
	}
	return b.Publish(ctx, topic.name, &RawEvent{Payload: data, Key: po.key, Headers: po.headers})
}

// Subscribe 是泛型订阅入口：同步建立订阅并把每条字节信封解码为 Event[T] 交给 handler。
// handler 返回 nil 表示成功；返回 error（或 panic）进入统一重投循环（重试仅重跑仍失败的 handler）。
// 解码失败视为普通失败进入重投与超限止损（若配置了 DLQ 会进入死信，不静默丢弃也不永久卡死）。
func Subscribe[T any](ctx context.Context, b *Bus, topic Topic[T], handler func(ctx context.Context, e *Event[T]) error, opts ...SubscribeOption) (Subscription, error) {
	if b == nil {
		return nil, errors.New("messaging: nil Bus")
	}
	if topic.name == "" {
		return nil, ErrInvalidTopic
	}
	if handler == nil {
		return nil, ErrNilHandler
	}
	m := b.opts.marshaler
	rawHandler := func(ctx context.Context, raw *RawEvent) error {
		var v T
		if err := m.Unmarshal(raw.Payload, &v); err != nil {
			return fmt.Errorf("messaging: unmarshal payload for topic %q: %w", topic.name, err)
		}
		return handler(ctx, &Event[T]{
			ID:        raw.ID,
			Topic:     topic.name,
			Key:       raw.Key,
			Headers:   raw.Headers,
			Payload:   v,
			Timestamp: raw.Timestamp,
		})
	}
	return b.Subscribe(ctx, topic.name, rawHandler, opts...)
}

// Publisher 绑定 Bus 与逻辑 topic 的泛型发布器：适合作为业务 struct 字段在构造期注入。
type Publisher[T any] struct {
	bus   *Bus
	topic Topic[T]
	opts  []PublishOption
}

// NewPublisher 创建绑定 b 与 topic 的 Publisher。baseOpts 为该 Publisher 的固定发布选项（如固定 headers）。
func NewPublisher[T any](b *Bus, topic Topic[T], baseOpts ...PublishOption) *Publisher[T] {
	return &Publisher[T]{bus: b, topic: topic, opts: append([]PublishOption(nil), baseOpts...)}
}

// Publish 发布一条消息（调用级 opts 追加在构造 baseOpts 之后生效）。
func (p *Publisher[T]) Publish(ctx context.Context, payload T, opts ...PublishOption) (string, error) {
	if p == nil || p.bus == nil {
		return "", errors.New("messaging: nil Publisher or Bus")
	}
	all := make([]PublishOption, 0, len(p.opts)+len(opts))
	all = append(all, p.opts...)
	all = append(all, opts...)
	return Publish(ctx, p.bus, p.topic, payload, all...)
}
