package messaging

import "sync/atomic"

// Subscriber 是单个逻辑 topic 的订阅句柄，由 SubscriberManager.Subscribe 返回。
// 只承载只读元信息与运行计数，没有 Start / Stop / Close——生命周期统一归 SubscriberManager。
type Subscriber struct {
	topic   Topic
	handle  *receiverHandle
	handler HandlerFunc // 已包装：stamp Destination → Ack/ErrorHandler → Manager mws → 订阅 mws → safeHandler
	sub     subscribeOptions

	received atomic.Int64
	dropped  atomic.Int64
}

// Topic 返回订阅绑定的逻辑/物理 topic 配对。
func (s *Subscriber) Topic() Topic { return s.topic }

// AckMode 返回该订阅的确认模式。
func (s *Subscriber) AckMode() AckMode { return s.sub.ackMode }

// SubscriberStats 是订阅自启动以来的运行计数。
type SubscriberStats struct {
	// Received 是核心从 Receiver 取出并派发的消息数（进入处理、进入缓冲、或因溢出被丢弃）。
	Received int64
	// Dropped 是因缓冲满按 OverflowDrop 被丢弃的消息数。
	Dropped int64
}

// Stats 返回当前计数（原子读取，并发安全）。
func (s *Subscriber) Stats() SubscriberStats {
	return SubscriberStats{
		Received: s.received.Load(),
		Dropped:  s.dropped.Load(),
	}
}
