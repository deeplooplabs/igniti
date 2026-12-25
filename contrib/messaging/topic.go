package messaging

import "time"

// Topic 是逻辑 topic 的泛型类型锚点：只描述名字与载荷类型，不绑定任何 Bus 实例。
// 通过包级变量声明后可在任意位置安全共享（值不可变）。
type Topic[T any] struct {
	name string
}

// NewTopic 创建一个逻辑 topic 描述符。name 为空时在使用（Publish/Subscribe）处报错。
func NewTopic[T any](name string) Topic[T] {
	return Topic[T]{name: name}
}

// Name 返回逻辑 topic 名。
func (t Topic[T]) Name() string { return t.name }

// Event 是解码后的业务事件信封。
// Topic 为逻辑 topic 名（非物理 topic），Headers 为该事件独立的副本，可安全读取。
type Event[T any] struct {
	ID        string
	Topic     string
	Key       string
	Headers   map[string]string
	Payload   T
	Timestamp time.Time
}

// Header 返回指定 header 的值（不存在时返回空字符串）。
func (e *Event[T]) Header(key string) string {
	if e == nil || e.Headers == nil {
		return ""
	}
	return e.Headers[key]
}
