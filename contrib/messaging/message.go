package messaging

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

// Headers 是随消息跨引擎传递的消息头（string → string）。
// 实现了 Get / Set / Keys，可直接作为 OpenTelemetry TextMapCarrier 使用，核心本身不依赖 OTel。
type Headers map[string]string

// Get 返回消息头的值，不存在时返回空串。
func (h Headers) Get(key string) string { return h[key] }

// Set 设置消息头（h 必须非 nil；需要自动初始化时请用 msg.SetHeader）。
func (h Headers) Set(key, value string) { h[key] = value }

// Keys 返回全部消息头的键。
func (h Headers) Keys() []string {
	keys := make([]string, 0, len(h))
	for k := range h {
		keys = append(keys, k)
	}
	return keys
}

// Clone 返回消息头的独立副本（nil 返回非 nil 的空 Headers）。
func (h Headers) Clone() Headers {
	out := make(Headers, len(h))
	for k, v := range h {
		out[k] = v
	}
	return out
}

// 标准消息头名。框架默认不自动写入（见 WithStandardHeaders），显式传入时原样保留。
const (
	HeaderID          = "id"
	HeaderContentType = "content-type"
	HeaderTimestamp   = "timestamp"
)

// NoPartition 表示消息没有分区/分片编号。
// 注意：分区号 0 是合法分区，判断"有没有分区"必须与 NoPartition 比较，不能看零值。
const NoPartition int32 = -1

// Message 是与引擎无关的统一消息信封（所有传递均通过 *Message，不复制本体）。
//
// 线上字段：Key、Payload、Headers（由引擎收发）。
// 进程内字段：Destination（逻辑 topic，Publisher 与 SubscriberManager 填写，不上线）、
// Partition（消费端顺序分片编号）、Metadata（引擎只读元数据，如物理 topic 与 offset）。
type Message struct {
	Key         string
	Payload     []byte
	Headers     Headers
	Destination string
	Partition   int32
	Metadata    map[string]any

	ackMu    sync.Mutex
	ack      Acknowledger
	ackState ackState
}

type ackState int8

const (
	ackPending ackState = iota
	ackDone
	ackNacked
)

// Ack 确认消息已处理成功。
//
// AckAuto 模式下由框架在 handler 成功且 ErrorHandler 无需介入时自动调用；
// AckManual 模式下必须由 handler 在返回前显式调用。重复调用或对无确认句柄的消息调用是 no-op。
// 引擎确认失败时返回错误且消息保持待确认状态，可再次调用 Ack 重试。
func (m *Message) Ack(ctx context.Context) error {
	m.ackMu.Lock()
	defer m.ackMu.Unlock()
	if m.ack == nil || m.ackState != ackPending {
		return nil
	}
	if err := m.ack.Ack(ctx); err != nil {
		return err
	}
	m.ackState = ackDone
	return nil
}

// Nack 表示消息处理失败、需要重新投递。
//
// 对 Kafka 这类基于消费组位移的拉取引擎，并不存在单条"否定确认"：Nack 的实际效果由核心确认协议
// 决定——默认交给 ErrorHandler；若 ErrorHandler 返回非 nil 则不提交该条位点并结束当前订阅会话，
// 消息在下次消费（重启或重平衡）时由后端重新投递。
func (m *Message) Nack(ctx context.Context) error {
	m.ackMu.Lock()
	defer m.ackMu.Unlock()
	if m.ack == nil || m.ackState != ackPending {
		return nil
	}
	if err := m.ack.Nack(ctx); err != nil {
		return err
	}
	m.ackState = ackNacked
	return nil
}

// SetAcknowledger 绑定确认实现，供引擎的 Receiver 在投递前调用，或用于测试构造入站消息。
func (m *Message) SetAcknowledger(a Acknowledger) {
	m.ackMu.Lock()
	defer m.ackMu.Unlock()
	m.ack = a
	m.ackState = ackPending
}

func (m *Message) currentAckState() ackState {
	m.ackMu.Lock()
	defer m.ackMu.Unlock()
	return m.ackState
}

// resetNackForAck 用于 ErrorHandler 已妥善处置失败（例如已发 DLQ）后，把 Nack 状态复位为待确认，
// 使随后的 Ack 真正推进后端位点（否则 Kafka 位移会永远卡在这条已入死信的消息上）。
func (m *Message) resetNackForAck() {
	m.ackMu.Lock()
	defer m.ackMu.Unlock()
	if m.ackState == ackNacked {
		m.ackState = ackPending
	}
}

// Header 返回指定消息头的值（不存在返回空串）。
func (m *Message) Header(key string) string {
	if m == nil {
		return ""
	}
	return m.Headers[key]
}

// SetHeader 设置消息头（按需初始化 Headers）。
func (m *Message) SetHeader(key, value string) {
	if m.Headers == nil {
		m.Headers = make(Headers, 1)
	}
	m.Headers[key] = value
}

// Clone 深拷贝消息的数据字段（Key / Payload / Headers / Destination / Partition / Metadata 浅拷贝）。
// 确认句柄属于单次投递上下文，不随 Clone 复制。
func (m *Message) Clone() *Message {
	if m == nil {
		return nil
	}
	out := &Message{
		Key:         m.Key,
		Payload:     append([]byte(nil), m.Payload...),
		Headers:     m.Headers.Clone(),
		Destination: m.Destination,
		Partition:   m.Partition,
	}
	if m.Metadata != nil {
		out.Metadata = make(map[string]any, len(m.Metadata))
		for k, v := range m.Metadata {
			out.Metadata[k] = v
		}
	}
	return out
}

// Acknowledger 由引擎实现，用于向引擎确认一条已消费的消息。
// 业务代码应使用 Message.Ack / Message.Nack，而不是直接调用本接口。
type Acknowledger interface {
	Ack(ctx context.Context) error
	// Nack 不支持否定确认的引擎可实现为 no-op 返回 nil（重投由核心失败协议与"不提交位点"表达）。
	Nack(ctx context.Context) error
}

// AcknowledgerFunc 把提交函数适配为 Acknowledger，Nack 为 no-op。适用于 Kafka 位移提交。
type AcknowledgerFunc func(ctx context.Context) error

// Ack 调用被包装的函数（nil 函数视为 no-op）。
func (f AcknowledgerFunc) Ack(ctx context.Context) error {
	if f == nil {
		return nil
	}
	return f(ctx)
}

// Nack 为 no-op。
func (AcknowledgerFunc) Nack(context.Context) error { return nil }

// NopAcknowledger 返回什么都不做的确认句柄，供没有确认语义的引擎绑定，
// 以保持 AckManual 模式在各引擎下的判定行为一致。
func NopAcknowledger() Acknowledger { return AcknowledgerFunc(nil) }

// MessageOption 用于构造出站消息时补充 Key 与 Headers。
type MessageOption func(*Message)

// WithKey 设置路由键（例如 Kafka 分区键，相同 Key 路由到同一分区）。
func WithKey(key string) MessageOption {
	return func(m *Message) { m.Key = key }
}

// WithHeader 设置单个消息头。
func WithHeader(key, value string) MessageOption {
	return func(m *Message) { m.SetHeader(key, value) }
}

// WithHeaders 批量合并消息头，同名键后者覆盖前者。
func WithHeaders(h Headers) MessageOption {
	return func(m *Message) {
		for k, v := range h {
			m.SetHeader(k, v)
		}
	}
}

// NewMessage 创建一条出站消息（Headers 已初始化，Partition 默认为 NoPartition）。
func NewMessage(payload []byte, opts ...MessageOption) *Message {
	m := &Message{
		Payload:   payload,
		Headers:   make(Headers, 0),
		Partition: NoPartition,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	return m
}

// newMessageID 生成 UUID v4 格式的 ID（仅在显式开启 WithStandardHeaders 时使用，不引入第三方依赖）。
func newMessageID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("msg-%x", time.Now().UnixNano())
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s", hex.EncodeToString(b[0:4]), hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]), hex.EncodeToString(b[8:10]), hex.EncodeToString(b[10:16]))
}
