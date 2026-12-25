package messaging

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// 公共错误（支持 errors.Is 判断）。
var (
	// ErrClosed 表示 Bus 或 Driver 已关闭。
	ErrClosed = errors.New("messaging: closed")
	// ErrInvalidTopic 表示逻辑 topic 名为空。
	ErrInvalidTopic = errors.New("messaging: topic name is required")
	// ErrNilHandler 表示订阅 handler 为 nil。
	ErrNilHandler = errors.New("messaging: handler must not be nil")
	// ErrStreamConfigConflict 表示同一 (物理topic, group) 共享流被不同流级参数重复订阅。
	ErrStreamConfigConflict = errors.New("messaging: stream config conflict for same topic and group")
	// ErrTopicMappingConflict 表示两个不同逻辑 topic 被映射到同一物理 topic 且使用同一消费组。
	// 此时它们会争抢同一个消费组，语义无法自洽（消息被随机分流、topic 归属错乱），因此 Subscribe 直接报错。
	ErrTopicMappingConflict = errors.New("messaging: two logical topics map to the same physical topic and group")
	// ErrUnacknowledged 表示某条消息在流仍存活时无法被确认（毒消息死信发送失败、没有任何 handler 愿意处理等）。
	// 驱动必须停止该消费成员并让 Consume 返回包裹此错误的非 nil 错误；Bus 会经 Subscription.Err() 暴露，
	// 触发应用异常关停。该消息在下次启动时由后端重投（内存驱动无持久化，进程退出即丢失）。
	ErrUnacknowledged = errors.New("messaging: message left unacknowledged")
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
	// Ready 非 nil 时，驱动在真正具备消费条件后向其非阻塞发送一次信号
	// （Bus 传入容量为 1 的 channel，用于让 Subscribe 同步返回时消息立即可达）。
	// 初始化失败时**不发** Ready：Consume 返回错误本身就是"未就绪"的信号，调用方应同时 select ctx.Done()。
	Ready chan<- struct{}
}

// DeliverFunc 处理一条从底层拉到的事件，返回是否确认该消息。
//
// 契约（驱动必须遵守）：
//   - ack == true：驱动可以提交该消息位移 / 从队列移除。
//   - ack == false 且 ctx 已取消：正常关停，成员停止拉取，Consume 返回 nil。
//   - ack == false 且 ctx 仍存活：消息不可确认。驱动必须**停止该成员继续推进**
//     （不再拉取下一条、不提交任何后续位移），并让本次 Consume 返回包裹 ErrUnacknowledged 的错误。
//     绝不能在未确认某条消息后继续提交后续消息 —— 消费组每个分区只记录最高位移，
//     后续提交会连带把未确认的那条一起提交，造成静默丢消息。
//   - 同一成员内必须串行调用 deliver（上一条 deliver 返回后才拉取/交付下一条）。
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

// streamSpec 是一条共享流的流级参数：同一 (物理topic, group) 的所有订阅必须完全一致。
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
