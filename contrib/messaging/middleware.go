package messaging

import (
	"context"
	"slices"
)

// HandlerFunc 是消费一条消息的处理函数。返回非 nil error 表示处理失败，交给 ErrorHandler 处理。
type HandlerFunc func(ctx context.Context, msg *Message) error

// ErrorHandler 处理 handler 未能成功处理的消息（包括 AckManual 未确认、handler 返回错误或 panic、解码失败）。
//
//   - 返回 nil：表示失败已被妥善处置（例如已投递到死信队列，或业务明确决定跳过）——框架会对原消息 Ack，
//     使后端位点继续推进，不丢也不卡。
//   - 返回非 nil：表示无法处理——框架不 Ack，当前订阅以失败退出（默认 fail-fast 取消全部订阅并上报；
//     隔离模式下仅停止本订阅并调用隔离回调）。对至少一次语义的引擎，未提交位点的消息会在下次消费时重投。
type ErrorHandler func(ctx context.Context, msg *Message, err error) error

// PublishFunc 是发布链末端的发送函数形态。中间件可从 msgs[0].Destination 读取逻辑 topic。
type PublishFunc func(ctx context.Context, msgs ...*Message) error

// PublishMiddleware 包装发布函数（net/http 风格函数链，先声明的在最外层）。
type PublishMiddleware func(next PublishFunc) PublishFunc

// SubscribeMiddleware 包装消费处理函数（net/http 风格函数链，先声明的在最外层）。
//
// 执行顺序自外向内为：
//
//	stamp Destination → Ack/ErrorHandler 协议 → Subscriptions 中间件 → 订阅中间件 → handler
//
// 因此 Retry 等重试中间件应放在 SubscribeMiddleware 位置（Subscriptions 级或单订阅级）：
// 它在 Ack 协议内层重跑后续链，只有最终结果会触发一次 Ack 或一次 ErrorHandler。
type SubscribeMiddleware func(next HandlerFunc) HandlerFunc

func chainSubscribe(h HandlerFunc, mws []SubscribeMiddleware) HandlerFunc {
	for _, mw := range slices.Backward(mws) {
		if mw != nil {
			h = mw(h)
		}
	}
	return h
}

func chainPublish(publish PublishFunc, mws []PublishMiddleware) PublishFunc {
	for _, mw := range slices.Backward(mws) {
		if mw != nil {
			publish = mw(publish)
		}
	}
	return publish
}
