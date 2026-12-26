package messaging

import "errors"

// 公开哨兵错误：只保留调用方有真实 errors.Is 判断价值的少数运行期类别（与 igniti 根包风格一致）。
// 参数非法、重复登记等装配期错误直接返回带具体上下文的 error，不导出成堆的哨兵。
var (
	// ErrClosed 表示 Publisher、Subscriptions 或底层 Sender/Receiver 已关闭。
	ErrClosed = errors.New("messaging: closed")
	// ErrUnknownTopic 表示逻辑 topic 未在 Publishers / Subscriptions 中注册（含 Topic 级选项或 DLQ 引用未注册 topic）。
	ErrUnknownTopic = errors.New("messaging: unknown logical topic")
	// ErrDuplicateSubscription 表示同一逻辑 topic 被重复 Subscribe（一个逻辑 topic 只允许一条订阅）。
	ErrDuplicateSubscription = errors.New("messaging: duplicate subscription for logical topic")
	// ErrNoSubscriptions 表示 Subscriptions.Run 启动时没有任何已登记的订阅。
	ErrNoSubscriptions = errors.New("messaging: no subscriptions registered")
	// ErrNotAcknowledged 表示 AckManual 模式下 handler 返回时未调用 Ack（作为错误交给 ErrorHandler）。
	ErrNotAcknowledged = errors.New("messaging: message not acknowledged in manual ack mode")
	// ErrInflightTimeout 表示停止时在途 handler 超过 InflightTimeout 排空窗口仍未返回，已被取消 ctx。
	ErrInflightTimeout = errors.New("messaging: timed out waiting for in-flight message handlers")
)
