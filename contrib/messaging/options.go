package messaging

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// DefaultDrainTimeout 是不传 WithDrainTimeout 时的默认排空窗口（30s）。
const DefaultDrainTimeout = 30 * time.Second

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
	// 返回 true 的引擎，否则 Subscribe 装配期立即返回 ErrPartitionOrderingUnsupported。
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

// OverflowPolicy 决定 worker 槽位缓冲也满了之后，核心如何处理新到的消息（见 WithBuffer / WithOverflow）。
type OverflowPolicy int

const (
	// OverflowBlock（默认）：核心停止从 Receiver 接收新消息，由引擎背压（不丢消息）。
	OverflowBlock OverflowPolicy = iota
	// OverflowDrop：丢弃新到的那条消息并按"已处理"确认（推进位点，不卡分区），计入 Stats.Dropped 并回调
	// WithOverflowHandler。必须配合 WithBuffer(n>0) 使用。
	OverflowDrop
)

// String 返回溢出策略名称。
func (p OverflowPolicy) String() string {
	switch p {
	case OverflowBlock:
		return "block"
	case OverflowDrop:
		return "drop"
	default:
		return "unknown"
	}
}

// ---------------------------------------------------------------------------
// 发送侧选项
// ---------------------------------------------------------------------------

type publisherOptions struct {
	logger          *slog.Logger
	marshaler       Marshaler
	topicMarshalers map[string]Marshaler
	publishMws      []PublishMiddleware
	topicPublishMws map[string][]PublishMiddleware
	newID           func() string
	standardHeaders bool
}

// PublisherManagerOption 配置 PublisherManager。内部参数结构未导出，误传其他类型选项编译期报错。
type PublisherManagerOption func(*publisherOptions)

func newPublisherOptions(opts []PublisherManagerOption) publisherOptions {
	s := publisherOptions{
		marshaler:       JSONMarshaler{},
		newID:           newMessageID,
		standardHeaders: false, // 默认不自动写入任何标准消息头（守 ignite 显式原则）
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&s)
		}
	}
	if s.marshaler == nil {
		s.marshaler = JSONMarshaler{}
	}
	if s.newID == nil {
		s.newID = newMessageID
	}
	return s
}

// WithPublisherLogger 设置发送侧日志记录器。不传或传 nil 时框架不写日志（绝不读取或修改 slog.Default）。
func WithPublisherLogger(l *slog.Logger) PublisherManagerOption {
	return func(s *publisherOptions) { s.logger = l }
}

// WithPublisherMarshaler 设置 Manager 级默认编码器（默认 JSONMarshaler）。m 为 nil 时忽略。
func WithPublisherMarshaler(m Marshaler) PublisherManagerOption {
	return func(s *publisherOptions) {
		if m != nil {
			s.marshaler = m
		}
	}
}

// WithTopicMarshaler 为单个已注册的逻辑 topic 设置编码器（覆盖 Manager 级默认）。
// logical 未在 Manager 注册时，NewPublisherManager 返回 ErrUnknownTopic。m 为 nil 时忽略。
func WithTopicMarshaler(logical string, m Marshaler) PublisherManagerOption {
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

// WithPublishMiddleware 追加 Manager 级发布中间件，按声明顺序执行（最先生效的在最外层）。
func WithPublishMiddleware(mws ...PublishMiddleware) PublisherManagerOption {
	return func(s *publisherOptions) { s.publishMws = append(s.publishMws, mws...) }
}

// WithTopicPublishMiddleware 为单个已注册的逻辑 topic 追加发布中间件。
// 链顺序：Manager 级中间件 → Topic 级中间件 → Sender.Send。
// logical 未在 Manager 注册时，NewPublisherManager 返回 ErrUnknownTopic。
func WithTopicPublishMiddleware(logical string, mws ...PublishMiddleware) PublisherManagerOption {
	return func(s *publisherOptions) {
		if s.topicPublishMws == nil {
			s.topicPublishMws = make(map[string][]PublishMiddleware)
		}
		s.topicPublishMws[logical] = append(s.topicPublishMws[logical], mws...)
	}
}

// WithIDGenerator 自定义消息 ID 生成器（仅在 WithStandardHeaders(true) 开启时用于补全 id 头）。
func WithIDGenerator(fn func() string) PublisherManagerOption {
	return func(s *publisherOptions) {
		if fn != nil {
			s.newID = fn
		}
	}
}

// WithStandardHeaders 控制是否自动补全标准消息头，默认 false（完全不自动写任何 header）。
// 开启后：Publisher 在发送前补全缺失的 id、timestamp，MarshalAndPublish 补全缺失的 content-type；
// 调用方显式设置的同名 header 永不覆盖。
func WithStandardHeaders(enabled bool) PublisherManagerOption {
	return func(s *publisherOptions) { s.standardHeaders = enabled }
}

// ---------------------------------------------------------------------------
// 消费管理器选项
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

// SubscriberManagerOption 配置 SubscriberManager。
type SubscriberManagerOption func(*subscriberOptions)

func newSubscriberOptions(opts []SubscriberManagerOption) subscriberOptions {
	s := subscriberOptions{
		marshaler:    JSONMarshaler{},
		closeTimeout: DefaultReceiverCloseTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&s)
		}
	}
	if s.marshaler == nil {
		s.marshaler = JSONMarshaler{}
	}
	if s.closeTimeout <= 0 {
		s.closeTimeout = DefaultReceiverCloseTimeout
	}
	return s
}

// WithReceiverCloseTimeout 设置单条订阅在排空结束后关闭 Receiver（停止会话、最后一次提交位点、关闭 Reader）
// 的最长等待预算，默认 DefaultReceiverCloseTimeout（10s）。引擎关闭期间实际使用的 ctx 若带更早的预算，
// 以更早者为准。d <= 0 时忽略（保持默认）。
func WithReceiverCloseTimeout(d time.Duration) SubscriberManagerOption {
	return func(s *subscriberOptions) {
		if d > 0 {
			s.closeTimeout = d
		}
	}
}

// WithSubscriberLogger 设置消费侧日志记录器。不传或传 nil 时框架不写日志（绝不读取或修改 slog.Default）。
func WithSubscriberLogger(l *slog.Logger) SubscriberManagerOption {
	return func(s *subscriberOptions) { s.logger = l }
}

// WithSubscriberMarshaler 设置消费侧默认解码器（供 SubscribeTyped 使用，默认 JSONMarshaler）。
// 普通 Subscribe 不在框架层解码；某个订阅需要别的解码器时用 SubscribeTyped 或 HandleTyped 显式指定。
func WithSubscriberMarshaler(m Marshaler) SubscriberManagerOption {
	return func(s *subscriberOptions) {
		if m != nil {
			s.marshaler = m
		}
	}
}

// WithSubscribeMiddleware 追加 Manager 级消费中间件，对 Manager 的所有订阅生效。
func WithSubscribeMiddleware(mws ...SubscribeMiddleware) SubscriberManagerOption {
	return func(s *subscriberOptions) { s.subscribeMws = append(s.subscribeMws, mws...) }
}

// WithErrorHandler 设置统一的失败处理函数。
// 默认行为是原样返回错误：不 Ack、停止订阅，由 Run 的监督循环统一记录 Error 日志并触发 fail-fast（保证至少一次、不静默丢消息）。
// 传入 nil 恢复默认行为。
func WithErrorHandler(eh ErrorHandler) SubscriberManagerOption {
	return func(s *subscriberOptions) { s.errorHandler = eh }
}

// WithErrorIsolation 开启订阅错误隔离：某条订阅失败时调用 handler（并写 Error 日志），其他订阅继续运行。
// 失败的订阅不会自动重启。handler 必须非 nil——传 nil 会在 NewSubscriberManager 返回
// ErrIsolationHandlerRequired，不允许静默吞掉订阅失败。不传该选项时默认 fail-fast。
func WithErrorIsolation(handler SubscriptionErrorHandler) SubscriberManagerOption {
	return func(s *subscriberOptions) {
		s.isolation = handler
		s.isolationSet = true
	}
}

// ---------------------------------------------------------------------------
// 单次订阅选项
// ---------------------------------------------------------------------------

type subscribeOptions struct {
	ackMode      AckMode
	middlewares  []SubscribeMiddleware
	ordering     OrderingMode
	concurrency  int
	drainTimeout time.Duration
	buffer       int
	overflow     OverflowPolicy
	onOverflow   func(ctx context.Context, msg *Message)
	partitioned  bool
}

// SubscribeOption 配置一次 Subscribe。默认值在应用选项前填好，因此"未传"与"显式传 0"可精确区分。
type SubscribeOption func(*subscribeOptions)

// WithAckMode 设置确认模式（默认 AckAuto）。非法枚举值在 Subscribe 时报 ErrInvalidAckMode。
func WithAckMode(mode AckMode) SubscribeOption {
	return func(s *subscribeOptions) { s.ackMode = mode }
}

// WithMiddleware 为单个订阅追加消费中间件（在 Manager 级中间件内层执行）。
func WithMiddleware(mws ...SubscribeMiddleware) SubscribeOption {
	return func(s *subscribeOptions) { s.middlewares = append(s.middlewares, mws...) }
}

// WithOrdering 设置顺序模式（默认 OrderAuto）。
func WithOrdering(mode OrderingMode) SubscribeOption {
	return func(s *subscribeOptions) { s.ordering = mode }
}

// WithConcurrency 设置并发 worker 数（未传时默认 1）。显式传 <= 0 在 Subscribe 时报 ErrInvalidConcurrency。
func WithConcurrency(n int) SubscribeOption {
	return func(s *subscribeOptions) { s.concurrency = n }
}

// WithDrainTimeout 设置停止时的排空窗口（未传时默认 DefaultDrainTimeout = 30s）。
// 显式传 0 表示零等待：停止时立即取消在途 handler 的 ctx；负数在 Subscribe 时报 ErrInvalidDrainTimeout。
func WithDrainTimeout(d time.Duration) SubscribeOption {
	return func(s *subscribeOptions) { s.drainTimeout = d }
}

// WithBuffer 设置每个 worker 的排队缓冲条数（默认 0：worker 忙时直接背压到引擎，不预取积压在核心）。
// 停止时缓冲里尚未开始的消息一律不处理、不确认（至少一次引擎在重启后重投）。负数报错。
func WithBuffer(n int) SubscribeOption {
	return func(s *subscribeOptions) { s.buffer = n }
}

// WithOverflow 设置缓冲满时的策略（默认 OverflowBlock 背压）。OverflowDrop 必须配合 WithBuffer(n>0)。
func WithOverflow(policy OverflowPolicy) SubscribeOption {
	return func(s *subscribeOptions) { s.overflow = policy }
}

// WithOverflowHandler 设置因缓冲满丢弃消息时的同步回调（用于指标、计数等）。
// 回调在核心派发 goroutine 上同步执行，必须短暂、不得阻塞；回调 panic 会被核心捕获并记日志，不影响派发。
func WithOverflowHandler(fn func(ctx context.Context, msg *Message)) SubscribeOption {
	return func(s *subscribeOptions) { s.onOverflow = fn }
}

func (s *subscribeOptions) validate(topic Topic, recv Receiver) error {
	switch s.ackMode {
	case AckAuto, AckManual:
	default:
		return fmt.Errorf("%w: %d", ErrInvalidAckMode, s.ackMode)
	}
	switch s.ordering {
	case OrderAuto, OrderByKey, OrderByPartition:
	default:
		return fmt.Errorf("%w: %d", ErrInvalidOrderingMode, s.ordering)
	}
	if s.concurrency <= 0 {
		return fmt.Errorf("%w: topic %s got %d", ErrInvalidConcurrency, topic, s.concurrency)
	}
	if s.drainTimeout < 0 {
		return fmt.Errorf("%w: topic %s got %s", ErrInvalidDrainTimeout, topic, s.drainTimeout)
	}
	if s.buffer < 0 {
		return fmt.Errorf("%w: topic %s got %d", ErrInvalidBuffer, topic, s.buffer)
	}
	switch s.overflow {
	case OverflowBlock, OverflowDrop:
	default:
		return fmt.Errorf("%w: %d", ErrInvalidOverflow, s.overflow)
	}
	if s.overflow == OverflowDrop && s.buffer == 0 {
		return fmt.Errorf("%w: topic %s", ErrOverflowDropRequiresBuffer, topic)
	}
	if p, ok := recv.(PartitionedReceiver); ok {
		s.partitioned = p.Partitioned()
	}
	if s.ordering == OrderByPartition && !s.partitioned {
		return fmt.Errorf("%w: topic %s", ErrPartitionOrderingUnsupported, topic)
	}
	return nil
}
