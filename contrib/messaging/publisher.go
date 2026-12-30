package messaging

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
)

// Publisher 是单个逻辑 topic 的生产端门面。
//
// 负责设置进程内 Destination 为逻辑 topic、执行发布中间件链，最后调用绑定到物理 topic 的 Sender。
// 没有公开构造器也没有 Close：生命周期由 Publishers 管理，框架不自动写入任何消息头。
// 所有方法可并发调用（调用方不要在本条 Publish 尚未返回时并发改写同一个 *Message）。
type Publisher struct {
	topic      TopicMapping
	sender     Sender
	publishMws []PublishMiddleware
	marshaler  Marshaler
	logger     *slog.Logger
	closed     atomic.Bool
}

// Topic 返回 Publisher 绑定的逻辑/物理 topic 配对。
func (p *Publisher) Topic() TopicMapping { return p.topic }

// Publish 发送已构造好的消息（支持单条或 slice... 展开批量，并发安全）。
// msgs 为空时直接返回 nil，不调中间件也不调 Sender。所属 Publishers 关闭后返回包装 ErrClosed 的错误。
func (p *Publisher) Publish(ctx context.Context, msgs ...*Message) error {
	if p.closed.Load() {
		return fmt.Errorf("%w: publisher for %s", ErrClosed, p.topic)
	}
	if len(msgs) == 0 {
		return nil
	}
	if err := p.prepare(msgs); err != nil {
		return err
	}
	final := p.sender.Send
	if err := chainPublish(final, p.publishMws)(ctx, msgs...); err != nil {
		if p.logger != nil {
			p.logger.ErrorContext(ctx, "messaging: publish failed",
				slog.String("topic", p.topic.Logical()),
				slog.String("physical_topic", p.topic.Physical()),
				slog.Int("messages", len(msgs)),
				slog.Any("error", err))
		}
		return err
	}
	return nil
}

// MarshalAndPublish 用 Publisher 的编码器（默认 JSON，可用 WithPublisherMarshaler / WithTopicMarshaler 改）
// 把业务对象编码后发布。框架不自动写 content-type 等任何 header，需要时通过 opts 显式传入。
func (p *Publisher) MarshalAndPublish(ctx context.Context, payload any, opts ...MessageOption) error {
	data, err := marshalPayload(p.marshaler, payload)
	if err != nil {
		return err
	}
	return p.Publish(ctx, NewMessage(data, opts...))
}

func (p *Publisher) prepare(msgs []*Message) error {
	// 先整批校验再修改，避免出现改了一半才因 nil 报错的部分副作用。
	for _, m := range msgs {
		if m == nil {
			return fmt.Errorf("messaging: message must not be nil (topic %s)", p.topic)
		}
	}
	for _, m := range msgs {
		m.Destination = p.topic.Logical()
	}
	return nil
}
