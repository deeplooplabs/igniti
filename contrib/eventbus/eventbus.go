// Package eventbus 是消息与投递模型：逻辑 Topic 与物理后端键解耦、
// 类型安全的 Topic[T]、业务信封与 wire 信封分离、Bus / Transport 分层、
// 投递语义收敛在唯一执行点 Invoke。
//
// 与 lynx 的三处关键差异：
//   - Bus 显式传递：Publish(ctx, bus, topic, v)，没有 WithBus → ctx → Default() 三级查找。
//   - Subscribe 同步建立订阅并原子挂载 handler，返回 Subscription；
//     没有 Bus 提前 Start、没有 pending/rollbackStart 状态机。
//   - 不 import OpenTelemetry：trace 续链走显式 middleware。
//
// 不 import ignite：SubscriptionUnit 返回的具体类型只要有 Run/Shutdown 就满足 Unit。
package eventbus

import (
	"context"
	"encoding/json"
	"time"
)

// Topic 是逻辑主题的类型安全锚点，不含 Bus 引用。
// 逻辑名与物理后端键解耦，路由由配置决定。
type Topic[T any] struct{ name string }

// NewTopic 声明一个类型化主题。
func NewTopic[T any](name string) Topic[T] { return Topic[T]{name: name} }

// Name 返回逻辑主题名。
func (t Topic[T]) Name() string { return t.name }

// Event 是业务信封（泛型层）。
type Event[T any] struct {
	ID      string
	Topic   string
	Key     string
	Payload T
	Headers map[string]string
	Time    time.Time
}

// RawEvent 是 wire 信封（Transport 层）。
type RawEvent struct {
	ID      string
	Topic   string
	Key     string
	Payload []byte
	Headers map[string]string
	Time    time.Time
}

// Marshaler 是可插拔编解码。
type Marshaler interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
}

// JSONMarshaler 是默认编解码。
type JSONMarshaler struct{}

// Marshal 实现 Marshaler。
func (JSONMarshaler) Marshal(v any) ([]byte, error) { return json.Marshal(v) }

// Unmarshal 实现 Marshaler。
func (JSONMarshaler) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }

// HandlerFunc 是 wire 层 handler。
type HandlerFunc func(ctx context.Context, e *RawEvent) error

// Subscription 是订阅句柄：Close 停止拉取新消息并等待在途 handler 结束。幂等。
type Subscription interface {
	Close(ctx context.Context) error
}

// Transport 负责与具体 broker 收发。
type Transport interface {
	Publish(ctx context.Context, raw *RawEvent) error
	Subscribe(ctx context.Context, topic string, h HandlerFunc) (Subscription, error)
	Close(ctx context.Context) error
}

// Bus 负责业务投递模型：路由、扇出、投递策略。
//
// 底层接口只收明确的 wire 结构，序列化只在泛型层发生 —— 没有
// "payload 是 []byte 就跳过序列化"这种类型分支魔法。
type Bus interface {
	Publish(ctx context.Context, topic string, raw *RawEvent, opts ...PublishOption) (string, error)
	Subscribe(ctx context.Context, topic string, h HandlerFunc, opts ...SubscribeOption) (Subscription, error)
	Close(ctx context.Context) error
}

// Retry 描述重试策略：最多重试 MaxRetries 次，每次间隔 Backoff。
type Retry struct {
	MaxRetries int
	Backoff    time.Duration
}

type publishOptions struct {
	key     string
	headers map[string]string
}

// PublishOption 配置单次发布。
type PublishOption interface{ applyPublish(*publishOptions) }

type publishOptionFunc func(*publishOptions)

func (f publishOptionFunc) applyPublish(o *publishOptions) { f(o) }

// WithKey 设置消息 key（分区键 / 去重键）。
func WithKey(key string) PublishOption {
	return publishOptionFunc(func(o *publishOptions) { o.key = key })
}

// WithHeaders 追加消息头。
func WithHeaders(h map[string]string) PublishOption {
	return publishOptionFunc(func(o *publishOptions) { o.headers = h })
}

type subscribeOptions struct {
	retry          Retry
	handlerTimeout time.Duration
	maxInFlight    int
	autoAck        bool
	marshaler      Marshaler
}

// SubscribeOption 配置订阅。
type SubscribeOption interface{ applySubscribe(*subscribeOptions) }

type subscribeOptionFunc func(*subscribeOptions)

func (f subscribeOptionFunc) applySubscribe(o *subscribeOptions) { f(o) }

// WithRetry 设置 handler 失败后的重试策略。
func WithRetry(r Retry) SubscribeOption {
	return subscribeOptionFunc(func(o *subscribeOptions) { o.retry = r })
}

// WithHandlerTimeout 设置单次 handler 调用的超时。
func WithHandlerTimeout(d time.Duration) SubscribeOption {
	return subscribeOptionFunc(func(o *subscribeOptions) { o.handlerTimeout = d })
}

// WithMaxInFlight 限制该 handler 的并发在途上限（订阅层背压）。
func WithMaxInFlight(n int) SubscribeOption {
	return subscribeOptionFunc(func(o *subscribeOptions) { o.maxInFlight = n })
}

// WithAutoAck 表示 handler 失败也视为已确认（不触发重投）。
func WithAutoAck() SubscribeOption {
	return subscribeOptionFunc(func(o *subscribeOptions) { o.autoAck = true })
}

// WithMarshaler 覆盖泛型层的编解码（默认 JSONMarshaler）。
func WithMarshaler(m Marshaler) SubscribeOption {
	return subscribeOptionFunc(func(o *subscribeOptions) { o.marshaler = m })
}
