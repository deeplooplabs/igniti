package messaging

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"
)

// Publisher 是单个逻辑 topic 的生产端门面。
//
// 负责补全可选的标准消息头、设置进程内 Destination 为逻辑 topic、执行发布中间件链，
// 最后调用绑定到物理 topic 的 Sender。没有公开构造器也没有 Close：生命周期由 PublisherManager 管理。
// 所有方法可并发调用（调用方不要在本条 Publish 尚未返回时并发改写同一个 *Message）。
type Publisher struct {
	topic           Topic
	sender          Sender
	publishMws      []PublishMiddleware
	marshaler       Marshaler
	newID           func() string
	logger          *slog.Logger
	standardHeaders bool
	closed          atomic.Bool
}

// Topic 返回 Publisher 绑定的逻辑/物理 topic 配对。
func (p *Publisher) Topic() Topic { return p.topic }

// Publish 发送已构造好的消息（批量、并发均安全）。msgs 为空时直接返回 nil，不调中间件也不调 Sender。
// Manager 关闭后返回 ErrPublisherClosed。
func (p *Publisher) Publish(ctx context.Context, msgs ...*Message) error {
	if p.closed.Load() {
		return fmt.Errorf("%w: %s", ErrPublisherClosed, p.topic)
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

// PublishBatch 批量发布，等价于 Publish(ctx, msgs...)。
func (p *Publisher) PublishBatch(ctx context.Context, msgs []*Message) error {
	return p.Publish(ctx, msgs...)
}

// MarshalAndPublish 用 Publisher 的编码器（默认 JSON，可用 WithPublisherMarshaler / WithTopicMarshaler 改）
// 把业务对象编码后发布。只有开启 WithStandardHeaders(true) 时才自动写入 content-type 头；
// 显式传入的 content-type 始终保留。
func (p *Publisher) MarshalAndPublish(ctx context.Context, payload any, opts ...MessageOption) error {
	msg, err := p.Message(payload, opts...)
	if err != nil {
		return err
	}
	return p.Publish(ctx, msg)
}

// Message 只编码并组装消息而不发送（供调用方先编码后自行攒批/排队的场景）。
// 返回的消息归调用方所有，之后可交给 Publish 发送。
func (p *Publisher) Message(payload any, opts ...MessageOption) (*Message, error) {
	if p.closed.Load() {
		return nil, fmt.Errorf("%w: %s", ErrPublisherClosed, p.topic)
	}
	data, err := marshalPayload(p.marshaler, payload)
	if err != nil {
		return nil, err
	}
	msg := NewMessage(data, opts...)
	if p.standardHeaders && msg.Header(HeaderContentType) == "" {
		msg.SetHeader(HeaderContentType, p.marshaler.ContentType())
	}
	if err := p.prepare([]*Message{msg}); err != nil {
		return nil, err
	}
	return msg, nil
}

func (p *Publisher) prepare(msgs []*Message) error {
	// 先整批校验再修改，避免出现改了一半才因 nil 报错的部分副作用。
	for _, m := range msgs {
		if m == nil {
			return ErrNilMessage
		}
	}
	var now string
	if p.standardHeaders {
		now = time.Now().UTC().Format(time.RFC3339Nano)
	}
	for _, m := range msgs {
		if m.Headers == nil {
			m.Headers = make(Headers, 3)
		}
		if p.standardHeaders {
			if _, ok := m.Headers[HeaderID]; !ok {
				m.Headers[HeaderID] = p.newID()
			}
			if _, ok := m.Headers[HeaderTimestamp]; !ok {
				m.Headers[HeaderTimestamp] = now
			}
		}
		m.Destination = p.topic.Logical()
	}
	return nil
}
