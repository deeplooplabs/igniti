package messaging

// subscriber 是内部订阅实体，由 Subscriptions 持有与驱动，生命周期统一归 Subscriptions。
type subscriber struct {
	topic   TopicMapping
	handle  *receiverHandle
	handler HandlerFunc // 已包装：stamp Destination → Ack/ErrorHandler → Subscriptions mws → 订阅 mws → safeHandler
	sub     subscribeOptions
}
