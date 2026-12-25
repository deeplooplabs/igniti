package messaging

// subscriber 是内部订阅实体，由 SubscriberManager 持有与驱动，生命周期统一归 Manager。
type subscriber struct {
	topic   Topic
	handle  *receiverHandle
	handler HandlerFunc // 已包装：stamp Destination → Ack/ErrorHandler → Manager mws → 订阅 mws → safeHandler
	sub     subscribeOptions
}
