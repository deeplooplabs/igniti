package messaging

import (
	"context"
	"errors"
)

// TypedMessage 是解码后的强类型消息。
//
// 内嵌 *Message，因此 Key、Headers、Destination、Partition、Metadata 与 Ack/Nack 直接可用；
// Payload 是解码后的业务值，原始线上字节仍可从内嵌字段 m.Message.Payload 读取。
type TypedMessage[T any] struct {
	*Message

	// Payload 是解码后的业务对象。
	Payload T
}

// TypedHandler 是强类型消息处理函数。
type TypedHandler[T any] func(ctx context.Context, msg *TypedMessage[T]) error

// HandleTyped 把强类型处理函数适配为普通 HandlerFunc：先解码消息体为 T 再调用 handler。
//
// 解码失败作为普通错误返回并走统一的 ErrorHandler 流程（默认不 Ack 停订阅，或交 DLQ 后 Ack），
// 不会在框架内对永远解不开的坏格式盲目死循环重试。
// marshaler 为 nil 时使用默认 JSONMarshaler。
func HandleTyped[T any](marshaler Marshaler, handler TypedHandler[T]) HandlerFunc {
	if handler == nil {
		return nil
	}
	return func(ctx context.Context, msg *Message) error {
		var v T
		if err := unmarshalPayload(marshaler, msg.Payload, &v); err != nil {
			return err
		}
		return handler(ctx, &TypedMessage[T]{Message: msg, Payload: v})
	}
}

// SubscribeTyped 以强类型方式订阅逻辑 topic：消息体用 Manager 的默认解码器
// （WithSubscriberMarshaler，默认 JSON）解码为 T 后交给 handler。
//
// 某个 topic 需要用不同的解码器时，直接用 Subscribe 配合 HandleTyped：
//
//	sm.Subscribe("order.created", messaging.HandleTyped(protobufMarshaler, handler), opts...)
func SubscribeTyped[T any](m *SubscriberManager, logical string, handler TypedHandler[T], opts ...SubscribeOption) (*Subscriber, error) {
	if m == nil {
		return nil, errors.New("messaging: subscriber manager must not be nil")
	}
	return m.Subscribe(logical, HandleTyped(m.Marshaler(), handler), opts...)
}
