package messaging

import "context"

// Sender 由具体引擎实现，绑定一个固定的物理 topic，负责把消息写入该 topic。
//
// 契约：
//   - msgs 为空时必须直接返回 nil，不产生任何发送动作；
//   - Send 返回 nil 表示消息已被引擎按自身确认级别接受（如 Kafka acks=all 已收到 broker 确认）；
//   - Send 必须支持并发调用；异步发送模式若存在，"返回 nil"与"落盘"的差异必须在引擎文档写明，
//     但作为 DLQ 等需要可靠交接的链路必须使用同步确认的发送端；
//   - Close 关闭发送句柄并释放其独占资源（不关闭外部显式共享的 Client/Transport），
//     尊重 ctx 预算，可重复调用。
type Sender interface {
	Send(ctx context.Context, msgs ...*Message) error
	Close(ctx context.Context) error
}

// Receiver 由具体引擎实现，绑定一个固定的物理 topic 与引擎消费配置（如 group、start offset）。
//
// Receiver 只做"泵"：拉取、会话/重平衡、确认绑定、位移簿记与投递，不认识业务 handler、
// 并发 worker 数、顺序模式、AckMode、中间件、逻辑 topic 或排空超时。
//
// 契约（实现者必须逐条满足）：
//
//  1. 单次启动与有界启动：同一实例只允许调用一次 Receive（由 SubscriberManager 保证）。
//     Receive 只做有界启动动作（创建本地 Reader、有界等待 topic 物理可见等），不做无界重试，
//     也不等待"加入消费组"这类可能无限等待的过程（放进泵 goroutine）。启动阶段即可确定的失败
//     （配置非法、鉴权失败、topic 在预算内未就绪等）经返回值 error 立即报错（此时两个通道为 nil），
//     且已释放本次调用获取的资源。启动动作被 ctx 取消或 Close 打断时，返回两个已关闭的空通道与 nil error。
//  2. 通道归属：启动成功后两个通道非 nil，只由泵 goroutine 在自己的退出路径上关闭（先关消息通道，
//     再关错误通道）；Close 只发停止信号，不直接 close 通道。核心不会关闭也不会写入它们。
//     消息通道必须无缓冲（由核心派发器控制背压），错误通道缓冲为 1。
//  3. 错误上报：运行期不可恢复错误，先非阻塞向 errCh 写入一个非 nil 值，再关 msgCh，最后关 errCh。
//     每个 Receiver 最多上报一个错误。不得把 ctx 取消或 Close 导致的正常停止当作错误上报。
//     可恢复错误（如 broker 暂时不可达、重平衡中）由引擎内部退避重试并打 WARN，订阅不退出。
//  4. 可取消发送：向 msgCh 发送时必须同时 select ctx.Done()（或内部停止信号），绝不无限阻塞。
//  5. 确认随消息：每条消息写入 msgCh 前通过 Message.SetAcknowledger 绑定确认句柄；无确认语义的引擎
//     绑定 NopAcknowledger。确认实现有效到 Close 第一步（置 closing）为止，之后 Ack/Nack 是 no-op 且返回 nil。
//     Close 与 Ack/Nack 必须并发安全。
//  6. 分区元数据与原始顺序：投递前设置 Message.Partition——实现 PartitionedReceiver 且返回 true 的引擎
//     填实际分区/分片编号，其余引擎填 NoPartition。同一分区/分片内的记录必须按引擎原始顺序
//     （Kafka 为 offset 递增顺序）写入 msgCh；不同分区之间的交错顺序不要求。
//  7. Close 语义：停止会话、停止拉取、冲刷位移、释放独占资源；返回时泵 goroutine 已退出、两个通道已关闭，
//     或在 ctx 预算耗尽时返回 ctx.Err()。Close 幂等且并发安全（后到者等先到者完成，返回 nil）。
//     可在 Receive 之前、之中或之后调用；即使从未调用 Receive 也必须释放构造时获取的资源。
//     Close 不等待业务 handler：核心保证在排空窗口结束（或全部在途 handler 返回）之后才调用 Close，
//     因此排空窗口内完成的 Ack 一定先于最终位移冲刷生效。
type Receiver interface {
	Receive(ctx context.Context) (<-chan *Message, <-chan error, error)
	Close(ctx context.Context) error
}

// PartitionedReceiver 是可选能力接口：声明 Message.Partition 对该引擎产出的每条消息都有意义。
// 核心在 Subscribe（装配期）据此校验 OrderByPartition，并据此决定派发前是否采信 msg.Partition
// （未声明该能力的 Receiver 的消息一律按 NoPartition 处理，防止零值 0 被误当成 0 号分区）。
type PartitionedReceiver interface {
	Partitioned() bool
}

// AckMode 决定消费确认的触发方式，由订阅选项 WithAckMode 设置。
type AckMode int

const (
	// AckAuto（默认）：handler 返回 nil（且未被 Nack）或 ErrorHandler 妥善处理返回 nil 后，由框架自动 Ack。
	AckAuto AckMode = iota
	// AckManual：必须由 handler 在返回前显式调用 Message.Ack 或 Message.Nack；
	// 两者都未调用就返回被视为失败（ErrNotAcknowledged）并进入 ErrorHandler 流程。
	AckManual
)

// String 返回确认模式名称。
func (m AckMode) String() string {
	switch m {
	case AckAuto:
		return "auto"
	case AckManual:
		return "manual"
	default:
		return "unknown"
	}
}
