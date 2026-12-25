package eventbus

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// 公共错误（支持 errors.Is 判断）。
var (
	// ErrClosed 表示 Bus 或 Driver 已关闭。
	ErrClosed = errors.New("eventbus: closed")
	// ErrInvalidTopic 表示逻辑 topic 名为空。
	ErrInvalidTopic = errors.New("eventbus: topic name is required")
	// ErrNilHandler 表示订阅 handler 为 nil。
	ErrNilHandler = errors.New("eventbus: handler must not be nil")
	// ErrStreamConfigConflict 表示同一 (topic, group) 共享流被不同流级参数重复订阅。
	ErrStreamConfigConflict = errors.New("eventbus: stream config conflict for same topic and group")
)

// DefaultGroup 是未显式指定 Group 时使用的默认消费组名。
// 框架绝不自动拼接 handler 名或应用名，broker 中看到的组名与配置完全一致。
const DefaultGroup = "default"

// ConsumeRequest 描述一条底层消费流。
type ConsumeRequest struct {
	// Topic 物理 topic 名。
	Topic string
	// Group 消费组名（非空）。
	Group string
	// Members 消费并行成员数（>=1）。每个成员内部串行拉取并调用 deliver。
	Members int
	// Ready 非 nil 时，驱动在内部初始化完成后向其非阻塞发送一次信号（Bus 传入容量为 1 的 channel）。
	// 该信号用于让 Subscribe 同步返回时就具备接收消息的条件（对内存驱动意味着队列已注册，
	// 对 Kafka 这类持久日志意味着 Reader 已建好；真正的消费组分配由驱动自行完成）。
	Ready chan<- struct{}
}

// DeliverFunc 处理一条从底层拉到的事件。
// 返回 true 表示可以确认（提交位移 / 从队列移除）；返回 false 表示不确认
// （通常因为订阅流正在关停取消），驱动不得提交该消息的位移。
//
// 契约：驱动在同一消费成员内必须串行调用 deliver —— 上一条 deliver 返回后才拉取/交付下一条。
// 因此同一成员任意时刻最多只有 1 条在途消息，ack=true 时提交该条位移天然连续，无需 offset 区间追踪器。
type DeliverFunc func(ctx context.Context, ev RawEvent) (ack bool)

// Driver 是消息后端驱动（内存、Kafka 等）的最小接口：只负责拉取、发布、提交位移与底层连接恢复。
//
// 驱动层禁止实现业务重试、退避重投或确认聚合——这些机制唯一归属于 Bus 的投递循环，
// 以保证内存与跨进程后端行为完全一致。
//
// Consume 生命周期契约：
//   - 阻塞直到 ctx 被取消或遇到无法自动恢复的致命错误。
//   - ctx 取消导致的退出返回 nil（正常关停）。
//   - 其余返回（含意外返回 nil）会被 Bus 视为底层流异常终止：关闭流并通过 Subscription.Err 暴露。
//   - Consume 返回前必须确保其内部所有 deliver 调用均已退出（Bus 据此安全释放 handler）。
type Driver interface {
	Publish(ctx context.Context, topic string, events ...RawEvent) error
	Consume(ctx context.Context, req ConsumeRequest, deliver DeliverFunc) error
	Close(ctx context.Context) error
}

// signalReady 非阻塞地发送一次就绪信号。
func signalReady(ch chan<- struct{}) {
	if ch == nil {
		return
	}
	select {
	case ch <- struct{}{}:
	default:
	}
}

// streamSpec 是一条共享流的流级参数：同一 (逻辑topic, group) 的所有订阅必须完全一致。
type streamSpec struct {
	members         int
	maxRedeliveries int // 负数表示不限重投轮数
	backoffMin      time.Duration
	backoffMax      time.Duration
}

func (s streamSpec) diff(o streamSpec) string {
	switch {
	case s.members != o.members:
		return fmt.Sprintf("members: existing %d vs new %d", s.members, o.members)
	case s.maxRedeliveries != o.maxRedeliveries:
		return fmt.Sprintf("max_redeliveries: existing %d vs new %d", s.maxRedeliveries, o.maxRedeliveries)
	case s.backoffMin != o.backoffMin || s.backoffMax != o.backoffMax:
		return fmt.Sprintf("redelivery_backoff: existing (%s, %s) vs new (%s, %s)",
			s.backoffMin, s.backoffMax, o.backoffMin, o.backoffMax)
	default:
		return "unknown difference"
	}
}
