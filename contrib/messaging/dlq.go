package messaging

import (
	"context"
	"fmt"
)

// 死信消息附加的标准消息头。
const (
	// HeaderOriginalDestination 死信消息原来的逻辑目的地。
	HeaderOriginalDestination = "dlq.original-destination"
	// HeaderError 导致消息进入死信队列的错误信息（精简错误，不含堆栈）。
	HeaderError = "dlq.error"
)

// DLQErrorHandler 返回一个 ErrorHandler：把处理失败的消息投递到死信 topic 后视为已妥善处理（返回 nil，原消息将被 Ack）。
//
//   - dlqDestination 是已注册在 pm 中的逻辑 topic；为空时使用 "<原逻辑目的地>.DLT"；
//   - 死信保留原消息的 Key、Payload 与 Headers（副本），并追加 HeaderOriginalDestination 与 HeaderError；
//   - 死信 topic 必须已注册：未注册或死信投递失败时返回非 nil error——原消息不会被 Ack，订阅按失败退出，
//     绝不在死信没落盘前悄悄确认原消息；
//   - 死信 Publisher 必须使用同步确认语义（ignite 内置 kafka.Sender 默认就是同步确认），确保 Publish 返回 nil
//     代表死信已被 broker 接受。
func DLQErrorHandler(pm *PublisherManager, dlqDestination string) ErrorHandler {
	return func(ctx context.Context, msg *Message, err error) error {
		if pm == nil {
			return fmt.Errorf("messaging: publisher manager for DLQ must not be nil")
		}
		dest := dlqDestination
		if dest == "" {
			dest = msg.Destination + ".DLT"
		}
		publisher, ok := pm.Publisher(dest)
		if !ok {
			return fmt.Errorf("%w: dead letter topic %q is not registered", ErrUnknownTopic, dest)
		}
		dead := NewMessage(append([]byte(nil), msg.Payload...), WithKey(msg.Key), WithHeaders(msg.Headers.Clone()))
		dead.SetHeader(HeaderOriginalDestination, msg.Destination)
		dead.SetHeader(HeaderError, err.Error())
		if sendErr := publisher.Publish(ctx, dead); sendErr != nil {
			return fmt.Errorf("messaging: publish message to dead letter topic %q: %w", dest, sendErr)
		}
		return nil
	}
}
