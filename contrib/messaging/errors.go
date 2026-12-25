package messaging

import "errors"

// 公开哨兵错误：调用方用 errors.Is 判断类别，用 errors.As 取 SendError 等结构化错误。
// 不使用一个笼统的 ErrInvalidOptions 混淆所有配置错误。
var (
	// ErrClosed 表示底层 Broker / Client / Sender / Receiver 句柄已关闭。
	ErrClosed         = errors.New("messaging: closed")
	ErrNilSender      = errors.New("messaging: sender must not be nil")
	ErrNilReceiver    = errors.New("messaging: receiver must not be nil")
	ErrNilMessage     = errors.New("messaging: message must not be nil")
	ErrNilHandler     = errors.New("messaging: handler must not be nil")
	ErrInvalidTopic   = errors.New("messaging: invalid topic")
	ErrDuplicateTopic = errors.New("messaging: duplicate logical topic")
	// ErrDuplicateHandle 表示同一个 Sender/Receiver 实例被绑定到多个 Topic，会导致重复关闭。
	ErrDuplicateHandle = errors.New("messaging: handle instance registered for multiple topics")
	// ErrUnknownTopic 表示逻辑 topic 未在对应 Manager 中注册（也用于 Topic 级选项或 DLQ 引用未注册 topic）。
	ErrUnknownTopic          = errors.New("messaging: unknown logical topic")
	ErrDuplicateSubscription = errors.New("messaging: duplicate subscription for logical topic")

	ErrPublisherClosed = errors.New("messaging: publisher manager is closed")
	// ErrSubscriberRunning 表示在 SubscriberManager 运行期间调用了 Subscribe。
	ErrSubscriberRunning        = errors.New("messaging: cannot subscribe while subscribers are running")
	ErrSubscriberClosed         = errors.New("messaging: subscriber manager is closed")
	ErrAlreadyStarted           = errors.New("messaging: subscribers already started")
	ErrNoSubscriptions          = errors.New("messaging: no subscriptions registered")
	ErrIsolationHandlerRequired = errors.New("messaging: error isolation requires a non-nil subscription error handler")

	// ErrNacked 表示 handler 在确认协议内对消息调用了 Nack。
	ErrNacked = errors.New("messaging: message nacked")
	// ErrNotAcknowledged 表示 AckManual 模式下 handler 返回时既未 Ack 也未 Nack。
	ErrNotAcknowledged = errors.New("messaging: message neither acknowledged nor nacked in manual ack mode")
	// ErrSubscriptionStopped 表示 Receiver 消息流在未要求停止时自行关闭或结束。
	ErrSubscriptionStopped = errors.New("messaging: subscription stopped unexpectedly")
	// ErrDrainTimeout 表示停止时在途 handler 超过 DrainTimeout 仍未返回，已被取消 ctx。
	ErrDrainTimeout = errors.New("messaging: timed out waiting for in-flight message handlers")
	// ErrInvalidReceiverStream 表示 Receiver 未返回 error 却交出了 nil 消息或错误通道。
	ErrInvalidReceiverStream = errors.New("messaging: receiver returned a nil message or error channel")

	ErrPartitionOrderingUnsupported = errors.New("messaging: ordering by partition requires a partitioned receiver")
	ErrInvalidOrderingMode          = errors.New("messaging: invalid ordering mode")
	ErrInvalidConcurrency           = errors.New("messaging: concurrency must be greater than zero")
	ErrInvalidDrainTimeout          = errors.New("messaging: drain timeout must not be negative")
	ErrInvalidBuffer                = errors.New("messaging: buffer size must not be negative")
	ErrInvalidOverflow              = errors.New("messaging: invalid overflow policy")
	ErrOverflowDropRequiresBuffer   = errors.New("messaging: overflow drop requires WithBuffer > 0")
	ErrInvalidAckMode               = errors.New("messaging: invalid ack mode")
)
