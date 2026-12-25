package eventbus

import (
	"context"
	"errors"
	"fmt"
)

// Publish 把 T 编码成 wire 信封后发布到指定 Bus。
//
// Bus 是显式参数：看一眼签名就知道消息发去哪，没有全局查找。
// （Go 不允许方法拥有自己的类型参数，所以用包级泛型函数而不是 bus.Publish[T]。）
func Publish[T any](ctx context.Context, b Bus, topic Topic[T], v T, opts ...PublishOption) (string, error) {
	payload, err := JSONMarshaler{}.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("eventbus: marshal %s: %w", topic.Name(), err)
	}
	return b.Publish(ctx, topic.Name(), &RawEvent{Payload: payload}, opts...)
}

// Subscribe 订阅类型化主题。
//
// 订阅被调用时立即向后端建立订阅并把 handler 绑定好，失败当场同步返回 error。
// handler 是普通闭包，依赖在构造时捕获。
func Subscribe[T any](
	ctx context.Context,
	b Bus,
	topic Topic[T],
	h func(ctx context.Context, e *Event[T]) error,
	opts ...SubscribeOption,
) (Subscription, error) {
	if h == nil {
		return nil, errors.New("eventbus: nil handler")
	}

	var o subscribeOptions
	for _, fn := range opts {
		if fn != nil {
			fn.applySubscribe(&o)
		}
	}
	m := o.marshaler
	if m == nil {
		m = JSONMarshaler{}
	}

	return b.Subscribe(ctx, topic.Name(), func(ctx context.Context, raw *RawEvent) error {
		var payload T
		if err := m.Unmarshal(raw.Payload, &payload); err != nil {
			return fmt.Errorf("eventbus: unmarshal %s: %w", topic.Name(), err)
		}
		return h(ctx, &Event[T]{
			ID:      raw.ID,
			Topic:   raw.Topic,
			Key:     raw.Key,
			Payload: payload,
			Headers: raw.Headers,
			Time:    raw.Time,
		})
	}, opts...)
}

// SubUnit 把订阅包装成满足 ignite.Unit 的运行单元（不 import ignite）。
//
// 订阅本身在装配期就已经建立（先接线），所以 Run 只是保持进程存活到 ctx 取消；
// Shutdown 关闭订阅并等待在途 handler 结束。
type SubUnit struct{ sub Subscription }

// SubscriptionUnit 返回订阅的运行单元。
func SubscriptionUnit(s Subscription) *SubUnit { return &SubUnit{sub: s} }

// Run 阻塞到 ctx 取消。
func (u *SubUnit) Run(ctx context.Context) error {
	if u.sub == nil {
		return errors.New("eventbus: nil subscription")
	}
	<-ctx.Done()
	return nil
}

// Shutdown 关闭订阅并等待在途 handler 结束。
func (u *SubUnit) Shutdown(ctx context.Context) error {
	if u.sub == nil {
		return nil
	}
	return u.sub.Close(ctx)
}
