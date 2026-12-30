package messaging

import (
	"fmt"
	"log/slog"
	"time"
)

// DefaultInflightTimeout 是不传 WithInflightTimeout 时的默认排空窗口（30s）。
const DefaultInflightTimeout = 30 * time.Second

// OrderingMode 决定核心把 Receiver 消息流分发给各 worker 时以什么为顺序单元。
// 同一 slot 内严格串行，不同 slot 并行；顺序保证的范围是单个 Receiver 内。
type OrderingMode int

const (
	// OrderAuto（默认）：有 Key 按 Key 哈希落槽；无 Key 但有分区/分片按分区号取模落槽；两者都没有则轮询。
	// 代价：无 Key 且带分区的流量，有效并行度不超过分区数（需要满 N 吞吐请显式用 OrderByKey）。
	OrderAuto OrderingMode = iota
	// OrderByKey：只按 Key 哈希落槽；无 Key 消息一律轮询，忽略分区。
	OrderByKey
	// OrderByPartition：只按分区/分片落槽，忽略 Key。只能用于实现 PartitionedReceiver 且 Partitioned()
	// 返回 true 的驱动，否则 Subscribe 装配期立即报错。
	OrderByPartition
)

// String 返回顺序模式名称。
func (m OrderingMode) String() string {
	switch m {
	case OrderAuto:
		return "auto"
	case OrderByKey:
		return "key"
	case OrderByPartition:
		return "partition"
	default:
		return "unknown"
	}
}

// ---------------------------------------------------------------------------
// Publishers 选项
// ---------------------------------------------------------------------------

type publisherOptions struct {
	logger          *slog.Logger
	marshaler       Marshaler
	topicMarshalers map[string]Marshaler
	publishMws      []PublishMiddleware
	topicPublishMws map[string][]PublishMiddleware
}

// PublishersOption 配置 Publishers。内部参数结构未导出，误传其他类型选项编译期报错。
type PublishersOption func(*publisherOptions)

func newPublisherOptions(opts []PublishersOption) publisherOptions {
	s := publisherOptions{
		marshaler: JSONMarshaler{},
		logger:    slog.Default(),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&s)
		}
	}
	if s.logger == nil {
		s.logger = slog.Default() // WithPublisherLogger(nil) 视为未注入
	}
	if s.marshaler == nil {
		s.marshaler = JSONMarshaler{}
	}
	return s
}

// WithPublisherLogger 设置发送侧日志记录器。未注入（不传或传 nil）时读 slog.Default()，从不修改它。
func WithPublisherLogger(l *slog.Logger) PublishersOption {
	return func(s *publisherOptions) { s.logger = l }
}

// WithPublisherMarshaler 设置 Publishers 级默认编码器（默认 JSONMarshaler）。m 为 nil 时忽略。
func WithPublisherMarshaler(m Marshaler) PublishersOption {
	return func(s *publisherOptions) {
		if m != nil {
			s.marshaler = m
		}
	}
}

// WithTopicMarshaler 为单个已注册的逻辑 topic 设置编码器（覆盖 Publishers 级默认）。
// logical 未在 Publishers 注册时，NewPublishers 返回包装 ErrUnknownTopic 的错误。m 为 nil 时忽略。
func WithTopicMarshaler(logical string, m Marshaler) PublishersOption {
	return func(s *publisherOptions) {
		if m == nil {
			return
		}
		if s.topicMarshalers == nil {
			s.topicMarshalers = make(map[string]Marshaler)
		}
		s.topicMarshalers[logical] = m
	}
}

// WithPublishMiddleware 追加 Publishers 级发布中间件，按声明顺序执行（最先生效的在最外层）。
func WithPublishMiddleware(mws ...PublishMiddleware) PublishersOption {
	return func(s *publisherOptions) { s.publishMws = append(s.publishMws, mws...) }
}

// WithTopicPublishMiddleware 为单个已注册的逻辑 topic 追加发布中间件。
// 链顺序：Publishers 级中间件 → topic 级中间件 → Sender.Send。
// logical 未在 Publishers 注册时，NewPublishers 返回包装 ErrUnknownTopic 的错误。
func WithTopicPublishMiddleware(logical string, mws ...PublishMiddleware) PublishersOption {
	return func(s *publisherOptions) {
		if s.topicPublishMws == nil {
			s.topicPublishMws = make(map[string][]PublishMiddleware)
		}
		s.topicPublishMws[logical] = append(s.topicPublishMws[logical], mws...)
	}
}

// ---------------------------------------------------------------------------
// Subscriptions 选项
// ---------------------------------------------------------------------------

// SubscriptionErrorHandler 在隔离模式下接收一条订阅的失败。topic 是逻辑 topic 名。
// 它可能在多个订阅上并发调用，必须并发安全。
type SubscriptionErrorHandler func(topic string, err error)

type subscriberOptions struct {
	logger       *slog.Logger
	marshaler    Marshaler
	subscribeMws []SubscribeMiddleware
	errorHandler ErrorHandler
	isolation    SubscriptionErrorHandler
	isolationSet bool
	closeTimeout time.Duration
}

// SubscriptionsOption 配置 Subscriptions。
type SubscriptionsOption func(*subscriberOptions)

func newSubscriberOptions(opts []SubscriptionsOption) subscriberOptions {
	s := subscriberOptions{
		marshaler:    JSONMarshaler{},
		logger:       slog.Default(),
		closeTimeout: DefaultReceiverCloseTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&s)
		}
	}
	if s.logger == nil {
		s.logger = slog.Default() // WithSubscriberLogger(nil) 视为未注入
	}
	if s.marshaler == nil {
		s.marshaler = JSONMarshaler{}
	}
	return s
}

// WithReceiverCloseTimeout 设置单条订阅在排空结束后关闭 Receiver（停止会话、最后一次提交位点、关闭 Reader）
// 的最长等待预算，未传时默认 DefaultReceiverCloseTimeout（10s）。显式传 0 表示零预算（立即到期）；
// 负数在 NewSubscriptions 时返回错误。驱动关闭期间实际使用的 ctx 若带更早的预算，以更早者为准。
func WithReceiverCloseTimeout(d time.Duration) SubscriptionsOption {
	return func(s *subscriberOptions) { s.closeTimeout = d }
}

// WithSubscriberLogger 设置消费侧日志记录器。未注入（不传或传 nil）时读 slog.Default()，从不修改它。
func WithSubscriberLogger(l *slog.Logger) SubscriptionsOption {
	return func(s *subscriberOptions) { s.logger = l }
}

// WithSubscriberMarshaler 设置消费侧默认解码器（供 SubscribeTyped 使用，默认 JSONMarshaler）。
// 普通 Subscribe 不在框架层解码；某个订阅需要别的解码器时用 Subscribe 配合 HandleTyped 显式指定。
func WithSubscriberMarshaler(m Marshaler) SubscriptionsOption {
	return func(s *subscriberOptions) {
		if m != nil {
			s.marshaler = m
		}
	}
}

// WithSubscribeMiddleware 追加 Subscriptions 级消费中间件，对该集合的所有订阅生效。
func WithSubscribeMiddleware(mws ...SubscribeMiddleware) SubscriptionsOption {
	return func(s *subscriberOptions) { s.subscribeMws = append(s.subscribeMws, mws...) }
}

// WithErrorHandler 设置统一的失败处理函数。
// 默认行为是原样返回错误：不 Ack、停止订阅，由 Up 的监督循环统一记录 Error 日志并触发 fail-fast（保证至少一次、不静默丢消息）。
// 传入 nil 恢复默认行为。
func WithErrorHandler(eh ErrorHandler) SubscriptionsOption {
	return func(s *subscriberOptions) { s.errorHandler = eh }
}

// WithErrorIsolation 开启订阅错误隔离：某条订阅失败时调用 handler（并写 Error 日志），其他订阅继续运行。
// 失败的订阅不会自动重启。handler 必须非 nil——传 nil 会在 NewSubscriptions 返回错误，不允许静默吞掉订阅失败。
// 不传该选项时默认 fail-fast。
func WithErrorIsolation(handler SubscriptionErrorHandler) SubscriptionsOption {
	return func(s *subscriberOptions) {
		s.isolation = handler
		s.isolationSet = true
	}
}

// ---------------------------------------------------------------------------
// 单次订阅选项
// ---------------------------------------------------------------------------

type subscribeOptions struct {
	ackMode         AckMode
	middlewares     []SubscribeMiddleware
	ordering        OrderingMode
	concurrency     int
	inflightTimeout time.Duration
	buffer          int
	partitioned     bool
}

// SubscribeOption 配置一次 Subscribe。默认值在应用选项前填好，因此"未传"与"显式传 0"可精确区分。
type SubscribeOption func(*subscribeOptions)

// WithAckMode 设置确认模式（默认 AckAuto）。非法枚举值在 Subscribe 时报错。
func WithAckMode(mode AckMode) SubscribeOption {
	return func(s *subscribeOptions) { s.ackMode = mode }
}

// WithMiddleware 为单个订阅追加消费中间件（在 Subscriptions 级中间件内层执行）。
func WithMiddleware(mws ...SubscribeMiddleware) SubscribeOption {
	return func(s *subscribeOptions) { s.middlewares = append(s.middlewares, mws...) }
}

// WithOrdering 设置顺序模式（默认 OrderAuto）。
func WithOrdering(mode OrderingMode) SubscribeOption {
	return func(s *subscribeOptions) { s.ordering = mode }
}

// WithConcurrency 设置并发 worker 数（未传时默认 1）。显式传 <= 0 在 Subscribe 时报错。
func WithConcurrency(n int) SubscribeOption {
	return func(s *subscribeOptions) { s.concurrency = n }
}

// WithInflightTimeout 设置停止时等待在途 handler 的排空窗口（未传时默认 DefaultInflightTimeout = 30s）。
// 显式传 0 表示零预算：停止时立即取消未完成的在途 handler 的 ctx；负数在 Subscribe 时报错。
func WithInflightTimeout(d time.Duration) SubscribeOption {
	return func(s *subscribeOptions) { s.inflightTimeout = d }
}

// WithBuffer 设置每个 worker 的额外排队缓冲条数（默认 0：worker 忙时直接背压到驱动，不预取积压在核心）。
// 满了以后停止向驱动拉取（纯背压，绝不丢弃消息）。停止时缓冲里尚未开始的消息一律不处理、不确认。
// 负数在 Subscribe 时报错。
func WithBuffer(n int) SubscribeOption {
	return func(s *subscribeOptions) { s.buffer = n }
}

func (s *subscribeOptions) validate(topic TopicMapping, recv Receiver) error {
	switch s.ackMode {
	case AckAuto, AckManual:
	default:
		return fmt.Errorf("messaging: invalid ack mode %d for topic %s", s.ackMode, topic)
	}
	switch s.ordering {
	case OrderAuto, OrderByKey, OrderByPartition:
	default:
		return fmt.Errorf("messaging: invalid ordering mode %d for topic %s", s.ordering, topic)
	}
	if s.concurrency <= 0 {
		return fmt.Errorf("messaging: concurrency must be greater than zero for topic %s, got %d", topic, s.concurrency)
	}
	if s.inflightTimeout < 0 {
		return fmt.Errorf("messaging: inflight timeout must not be negative for topic %s, got %s", topic, s.inflightTimeout)
	}
	if s.buffer < 0 {
		return fmt.Errorf("messaging: buffer size must not be negative for topic %s, got %d", topic, s.buffer)
	}
	if p, ok := recv.(PartitionedReceiver); ok {
		s.partitioned = p.Partitioned()
	}
	if s.ordering == OrderByPartition && !s.partitioned {
		return fmt.Errorf("messaging: ordering by partition requires a partitioned receiver (topic %s)", topic)
	}
	return nil
}
