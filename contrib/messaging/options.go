package messaging

import (
	"context"
	"log/slog"
	"time"
)

// DeadLetterFunc 是毒消息超限后的死信处理钩子。
// 实现通常调用 b.Publish 把事件（或 msg）发到约定的死信 topic。
// 返回 nil 表示死信已妥善落盘（原消息可确认跳过）；返回 error 表示死信未成功，
// 框架会尝试重试死信发送；若在关停/超时前仍发不出去，将不确认原消息（宁可下次重投也不丢死信）。
type DeadLetterFunc func(ctx context.Context, msg *RawEvent, cause error) error

type busOptions struct {
	logger       *slog.Logger
	marshaler    Marshaler
	topicMapping map[string]string
	middlewares  []Middleware
	deadLetter   DeadLetterFunc
	ownsDriver   bool
}

func defaultBusOptions() busOptions {
	return busOptions{
		logger:     slog.Default(),
		marshaler:  JSONMarshaler{},
		ownsDriver: true,
	}
}

// Option 配置 Bus 实例。
type Option func(*busOptions)

// WithLogger 设置事件总线内部日志（默认 slog.Default()；框架从不调用 slog.SetDefault）。
func WithLogger(l *slog.Logger) Option {
	return func(o *busOptions) {
		if l != nil {
			o.logger = l
		}
	}
}

// WithMarshaler 设置 Bus 级编解码器（默认 JSONMarshaler）。
func WithMarshaler(m Marshaler) Option {
	return func(o *busOptions) {
		if m != nil {
			o.marshaler = m
		}
	}
}

// WithTopicMapping 设置逻辑 topic → 物理 topic 的显式映射。
// 未出现在 map 中的逻辑 topic 物理名与逻辑名相同（零配置直接可用）。
func WithTopicMapping(mapping map[string]string) Option {
	return func(o *busOptions) {
		if mapping == nil {
			return
		}
		if o.topicMapping == nil {
			o.topicMapping = make(map[string]string, len(mapping))
		}
		for k, v := range mapping {
			if k != "" && v != "" {
				o.topicMapping[k] = v
			}
		}
	}
}

// WithMiddleware 添加 Bus 级中间件，包裹所有订阅的所有 handler 调用（按传入顺序由外向内执行）。
func WithMiddleware(mws ...Middleware) Option {
	return func(o *busOptions) { o.middlewares = append(o.middlewares, mws...) }
}

// WithDLQ 设置 Bus 级死信钩子（nil 表示不启用：超限时记录 Error 并确认跳过）。
func WithDLQ(fn DeadLetterFunc) Option {
	return func(o *busOptions) { o.deadLetter = fn }
}

// WithoutDriverOwnership 声明底层 Driver 由调用方管理：Bus.Close 不会关闭它。
// 适用于多个 Bus 共享同一个 Driver、或 Driver 由上层统一关闭（例如自己实现 ignite.Closer）的场景。
// 默认（不传此选项）Bus 拥有 Driver，Close(bus) 会连带关闭它。
func WithoutDriverOwnership() Option {
	return func(o *busOptions) { o.ownsDriver = false }
}

// PublishOption 单次发布参数。
type PublishOption func(*publishOptions)

type publishOptions struct {
	key     string
	headers map[string]string
}

// WithKey 设置消息分区键（Kafka 下同 key 进入同一分区以保持顺序）。
func WithKey(key string) PublishOption {
	return func(p *publishOptions) { p.key = key }
}

// WithHeader 设置单个消息 header。
func WithHeader(key, value string) PublishOption {
	return func(p *publishOptions) {
		if p.headers == nil {
			p.headers = make(map[string]string)
		}
		p.headers[key] = value
	}
}

// WithHeaders 批量合并消息 headers。
func WithHeaders(h map[string]string) PublishOption {
	return func(p *publishOptions) {
		if len(h) == 0 {
			return
		}
		if p.headers == nil {
			p.headers = make(map[string]string, len(h))
		}
		for k, v := range h {
			p.headers[k] = v
		}
	}
}

// SubscribeOption 订阅参数，分为流级（同 topic+group 共享流必须一致）与 handler 级（仅本 handler 生效）。
type SubscribeOption func(*subscribeOptions)

type handlerOpts struct {
	timeout     time.Duration
	middlewares []Middleware
}

type subscribeOptions struct {
	group           string
	members         int
	maxRedeliveries int
	backoffMin      time.Duration
	backoffMax      time.Duration
	h               handlerOpts
}

func defaultSubscribeOptions() subscribeOptions {
	return subscribeOptions{
		group:           DefaultGroup,
		members:         1,
		maxRedeliveries: 5,
		backoffMin:      100 * time.Millisecond,
		backoffMax:      5 * time.Second,
	}
}

func (s subscribeOptions) spec() streamSpec {
	return streamSpec{
		members:         s.members,
		maxRedeliveries: s.maxRedeliveries,
		backoffMin:      s.backoffMin,
		backoffMax:      s.backoffMax,
	}
}

// WithGroup 设置消费组名（默认 DefaultGroup = "default"；空字符串视为未设置）。
// 跨服务或不同业务域要各自收到全量消息时，显式传入不同的 Group。
func WithGroup(group string) SubscribeOption {
	return func(s *subscribeOptions) {
		if group != "" {
			s.group = group
		}
	}
}

// WithMembers 设置消费并行成员数（默认 1，即严格按序逐条处理）。
// Kafka 下为消费组内的 Reader 成员数（实际并行度还受 topic 分区数约束）；内存驱动下为读取队列的 worker 数。
func WithMembers(n int) SubscribeOption {
	return func(s *subscribeOptions) {
		if n >= 1 {
			s.members = n
		}
	}
}

// WithMaxRedeliveries 设置单条消息的**额外重投次数**（默认 5；负数表示不限，直到成功或关停取消）。
// N 表示原始投递之外最多再重投 N 轮，即单个 handler 最多被调用 N+1 次；0 表示只跑原始一次不重投。
// handler 返回 nil 即从本轮待处理集合中移除，后续重投不再执行它。
func WithMaxRedeliveries(n int) SubscribeOption {
	return func(s *subscribeOptions) { s.maxRedeliveries = n }
}

// WithRedeliveryBackoff 设置重投退避的最小与最大间隔（默认 100ms ~ 5s，指数退避带抖动）。
// 最小值必须 > 0（否则忽略）；max 小于 min 时按 max = min 处理（绝不静默保留旧默认值）。
func WithRedeliveryBackoff(minD, maxD time.Duration) SubscribeOption {
	return func(s *subscribeOptions) {
		if minD > 0 {
			s.backoffMin = minD
		}
		if maxD > 0 {
			s.backoffMax = maxD
		}
		if s.backoffMax < s.backoffMin {
			s.backoffMax = s.backoffMin
		}
	}
}

// WithHandlerTimeout 为**单次** handler 调用派生带 deadline 的 ctx（默认 0 = 不限时）。
// handler 应尊重 ctx 并返回错误（返回错误即进入统一重投循环）。
//
// 框架不会为了"超时"遗弃 handler goroutine：那会造成 goroutine 泄漏、同一条消息被并发重入，
// 以及 Subscription.Close 在 handler 仍在运行时提前返回。因此超时只负责取消 ctx，
// 调用会一直等到 handler 真正返回 —— 忽略 ctx 的 handler 会阻塞该流（关闭预算由调用方 ctx 决定）。
func WithHandlerTimeout(d time.Duration) SubscribeOption {
	return func(s *subscribeOptions) {
		if d >= 0 {
			s.h.timeout = d
		}
	}
}

// WithSubscribeMiddleware 只给当前这个 handler 追加中间件（在 Bus 级中间件之后执行，更靠近业务 handler）。
func WithSubscribeMiddleware(mws ...Middleware) SubscribeOption {
	return func(s *subscribeOptions) { s.h.middlewares = append(s.h.middlewares, mws...) }
}
