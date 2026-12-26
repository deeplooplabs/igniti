// Package memory 提供进程内消息驱动，用于业务单元测试与验证核心层跨驱动行为一致。
//
// 它与 Kafka 的消费组与位点模型同构（而不是绑 NopAcknowledger 的伪队列）：
//   - 每个物理 topic 是一条有容量上界的追加日志；不同 Group 各自维护独立消费进度、各自收到全量消息；
//     同一 Group 的多个 Receiver 会话竞争同一批消息（一条消息同一时刻只交给组内一个会话）；
//   - 确认（Ack）记录该 offset 已完成，组级"已提交位点"只推进连续已确认的前缀——后面的消息先完成
//     不会导致前面未确认的消息被跳过（与 Kafka 分区位点提交规则一致）；
//   - 会话关闭/取消时，该会话尚未 Ack 的消息自动回到可投递状态，由组内其他存活会话或下次同组订阅重投；
//     最后一个消费者退出不会销毁组进度或未消费积压；
//   - 新 Group 首次创建时按 ConsumerConfig.StartFromLatest 选择初始位点（false = 从头读保留日志，true = 从最新开始），
//     之后该 Group 的进度一直保留到 Broker 关闭；
//   - 无消费者时 Send 正常写入 topic 日志并返回 nil（不报"无消费者"错误）；topic 保留日志达到容量上限时
//     Send 按 ctx 阻塞背压（只有全部现存 Group 的已提交位点都推进后，日志头部才会被回收腾出空间）；
//   - 无分区概念：投递的消息 Partition 一律为 messaging.NoPartition，不实现 PartitionedReceiver
//     （因此在内存订阅上配置 OrderByPartition 会在 Subscribe 装配期直接报错）；
//     同 Key 顺序在单个 Receiver 内由核心顺序模式保证，跨同组多个竞争 Receiver 不承诺全局顺序；
//   - 驱动不修改 Message.Destination（逻辑 topic 由核心 Subscriptions 统一设置）。
package memory

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/deeplooplabs/ignite/contrib/messaging"
)

// MetadataOffset 是 memory 写入 Message.Metadata 的日志位点键（int64）。
const MetadataOffset = "memory.offset"

// Offset 返回内存消息的日志位点（不存在或类型不符返回 -1）。
func Offset(msg *messaging.Message) int64 {
	if msg == nil || msg.Metadata == nil {
		return -1
	}
	v, ok := msg.Metadata[MetadataOffset].(int64)
	if !ok {
		return -1
	}
	return v
}

// Option 配置 Broker。
type Option func(*Broker)

// WithCapacity 设置每个物理 topic 保留日志的最大条数，未传时默认 1024。n <= 0 非法，在 NewBroker 返回错误（不忽略、不钳制）。
// 当最慢消费组的提交进度落后使日志达到容量上限时，Send 会阻塞背压直到腾出空间或 ctx 取消。
func WithCapacity(n int) Option {
	return func(b *Broker) {
		b.capacity = n
	}
}

// ConsumerConfig 是 memory Receiver 的消费配置。
type ConsumerConfig struct {
	// Group 是消费组名。同一 group 内的多个会话竞争消费；不同 group 各自收到全量消息。
	// memory 允许空字符串作为组名（注意：Kafka 要求非空 Group，跨驱动代码应始终显式给出非空 Group）。
	Group string
	// StartFromLatest 决定该 Group 首次创建时的起始位置：
	// false（默认，对齐 ignite Kafka 配置默认 earliest）从最早保留的日志开始读；true 从最新位置开始读。
	// 只对首次创建的 Group 生效，已存在 Group 总是从上次提交的进度继续。
	StartFromLatest bool
}

// Broker 是进程内消息驱动本体。
type Broker struct {
	mu       sync.Mutex
	capacity int
	closed   bool

	closeCh    chan struct{} // Broker.Close 时关闭，唤醒所有阻塞中的 Send 与泵
	changed    chan struct{} // 状态变化广播（每次变化 close 后重建），供泵与阻塞 Send 等待
	notifySub  chan struct{} // 新消费组注册通知（供 WaitSubscribed 使用）
	topics     map[string]*topicLog
	groups     map[groupKey]*groupState
	activePump int
}

type groupKey struct {
	topic string
	group string
}

type topicLog struct {
	base  int64 // items[0] 对应的日志位点
	items []*messaging.Message
}

func (l *topicLog) tail() int64 { return l.base + int64(len(l.items)) }

func (l *topicLog) at(offset int64) *messaging.Message {
	if offset < l.base || offset >= l.tail() {
		return nil
	}
	return l.items[offset-l.base]
}

func (l *topicLog) trimBelow(offset int64) {
	if offset <= l.base {
		return
	}
	n := offset - l.base
	if n > int64(len(l.items)) {
		n = int64(len(l.items))
	}
	for i := int64(0); i < n; i++ {
		l.items[i] = nil
	}
	l.items = l.items[n:]
	l.base += n
}

type groupState struct {
	key groupKey

	// committed 是下一个待提交的连续位点（即所有 < committed 的消息都已被本组确认）。
	committed int64
	// acked 记录已确认但暂时还不能推进 committed 的乱序位点（前面还有未完成的位点）。
	acked map[int64]bool
	// inflight 记录当前已投递给某个会话、尚未被该会话确认的位点 → 会话。
	inflight map[int64]*session
	// nextHint 是下一个开始扫描可投递位点的下标提示：
	// 单调向前推进；只有当会话退出释放未确认 inflight 时才回退到最小释放位点（物理上只有这一处会让已派发
	// 的位点重新变为可投递）。
	nextHint int64
}

type session struct {
	group    *groupState
	ctx      context.Context
	cancel   context.CancelFunc
	pumpDone chan struct{}
	closed   bool // 受 Broker.mu 保护：置位后该会话的 Ack 一律变为 no-op（确认的失效边界）
}

// NewBroker 创建进程内消息驱动。选项非法（如 WithCapacity(n) 的 n <= 0）时返回错误。
func NewBroker(opts ...Option) (*Broker, error) {
	b := &Broker{
		capacity:  1024,
		closeCh:   make(chan struct{}),
		changed:   make(chan struct{}),
		notifySub: make(chan struct{}, 1),
		topics:    make(map[string]*topicLog),
		groups:    make(map[groupKey]*groupState),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(b)
		}
	}
	if b.capacity <= 0 {
		return nil, fmt.Errorf("memory: capacity must be > 0, got %d", b.capacity)
	}
	return b, nil
}

// NewSender 创建一个绑定到物理 topic 的发送句柄。句柄本身无独占资源，Close 为 no-op。
func (b *Broker) NewSender(topic string) messaging.Sender {
	return &senderHandle{broker: b, topic: topic}
}

// NewReceiver 创建一个绑定到物理 topic 与消费组配置的接收句柄。
// 句柄在 Receive 时才向 Broker 注册会话（与 Kafka 创建 Reader 后才加入消费组一致）。
func (b *Broker) NewReceiver(topic string, cfg ConsumerConfig) messaging.Receiver {
	return &receiverHandle{broker: b, topic: topic, cfg: cfg}
}

// WaitSubscribed 阻塞直到物理 topic 上已有至少 n 个不同的消费组完成注册，或 ctx 取消。
// 常用于测试中先确保消费组就绪再发消息（避免新组 StartFromLatest=true 跳过发送窗口）。
func (b *Broker) WaitSubscribed(ctx context.Context, topic string, n int) error {
	for {
		b.mu.Lock()
		count := 0
		for k := range b.groups {
			if k.topic == topic {
				count++
			}
		}
		b.mu.Unlock()
		if count >= n {
			return nil
		}
		select {
		case <-b.notifySub:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// Close 关闭 Broker：之后 Send / Receive 返回 ErrClosed，所有活跃会话的泵停止并释放未确认消息。
// 在 ctx 预算内等待活跃泵退出；幂等且并发安全。
func (b *Broker) Close(ctx context.Context) error {
	if ctx == nil {
		return errors.New("memory: nil context")
	}
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.closeCh)
		// Broker 关闭即全部会话到达确认失效边界。
		for _, g := range b.groups {
			for _, s := range g.inflight {
				s.closed = true
			}
		}
		b.signalLocked()
	}
	b.mu.Unlock()

	for {
		b.mu.Lock()
		remaining := b.activePump
		ch := b.changed
		b.mu.Unlock()
		if remaining == 0 {
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func (b *Broker) signalLocked() {
	close(b.changed)
	b.changed = make(chan struct{})
}

// ---------------------------------------------------------------------------
// Sender
// ---------------------------------------------------------------------------

type senderHandle struct {
	broker *Broker
	topic  string
}

func (s *senderHandle) Send(ctx context.Context, msgs ...*messaging.Message) error {
	if len(msgs) == 0 {
		return nil
	}
	if ctx == nil {
		return errors.New("memory: nil context")
	}
	if s.topic == "" {
		return errors.New("memory: physical topic must not be empty")
	}
	b := s.broker
	for _, raw := range msgs {
		if raw == nil {
			return errors.New("memory: message must not be nil")
		}
		for {
			b.mu.Lock()
			if b.closed {
				b.mu.Unlock()
				return messaging.ErrClosed
			}
			if err := ctx.Err(); err != nil {
				b.mu.Unlock()
				return err
			}
			t := b.topics[s.topic]
			if t == nil {
				t = &topicLog{}
				b.topics[s.topic] = t
			}
			b.trimLogLocked(s.topic, t)
			if len(t.items) < b.capacity {
				stored := &messaging.Message{
					Key:       raw.Key,
					Payload:   append([]byte(nil), raw.Payload...),
					Headers:   raw.Headers.Clone(),
					Partition: messaging.NoPartition,
				}
				t.items = append(t.items, stored)
				b.signalLocked()
				b.mu.Unlock()
				break
			}
			ch := b.changed
			b.mu.Unlock()

			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-b.closeCh:
				return messaging.ErrClosed
			case <-ch:
			}
		}
	}
	return nil
}

// Close 关闭发送句柄：内存句柄无独占资源，返回 nil（Broker 由 Broker.Close 统一关闭）。
func (s *senderHandle) Close(context.Context) error { return nil }

// trimLogLocked 只回收所有现存 Group 都已经提交越过（或本 topic 还没有 Group 时也不回收）的日志前缀。
func (b *Broker) trimLogLocked(topic string, t *topicLog) {
	found := false
	var minCommitted int64
	for k, g := range b.groups {
		if k.topic != topic {
			continue
		}
		if !found || g.committed < minCommitted {
			minCommitted = g.committed
			found = true
		}
	}
	if found {
		t.trimBelow(minCommitted)
	}
}

// ---------------------------------------------------------------------------
// Receiver
// ---------------------------------------------------------------------------

type receiverHandle struct {
	broker *Broker
	topic  string
	cfg    ConsumerConfig

	mu       sync.Mutex
	started  bool
	closed   bool
	sess     *session
	pumpDone chan struct{}
}

var _ messaging.Receiver = (*receiverHandle)(nil)

func (r *receiverHandle) Receive(ctx context.Context) (<-chan *messaging.Message, <-chan error, error) {
	if ctx == nil {
		return nil, nil, errors.New("memory: nil context")
	}
	r.mu.Lock()
	if r.closed || ctx.Err() != nil {
		r.mu.Unlock()
		mc, ec := closedChannels()
		return mc, ec, nil
	}
	if r.started {
		r.mu.Unlock()
		return nil, nil, errors.New("memory: Receive can only be called once per Receiver")
	}
	if r.topic == "" {
		r.mu.Unlock()
		return nil, nil, errors.New("memory: physical topic must not be empty")
	}
	r.started = true
	pumpCtx, cancel := context.WithCancel(ctx)
	msgCh := make(chan *messaging.Message)
	errCh := make(chan error, 1)
	pumpDone := make(chan struct{})
	sess := &session{ctx: pumpCtx, cancel: cancel, pumpDone: pumpDone}
	r.sess = sess
	r.pumpDone = pumpDone
	r.mu.Unlock()

	// 向 Broker 注册会话（建组 / 接管组游标）。
	b := r.broker
	b.mu.Lock()
	if b.closed {
		sess.closed = true
		b.mu.Unlock()
		cancel()
		close(msgCh)
		close(errCh)
		close(pumpDone)
		return nil, nil, messaging.ErrClosed
	}
	key := groupKey{topic: r.topic, group: r.cfg.Group}
	t := b.topics[r.topic]
	if t == nil {
		t = &topicLog{}
		b.topics[r.topic] = t
	}
	g := b.groups[key]
	if g == nil {
		start := t.base
		if r.cfg.StartFromLatest {
			start = t.tail()
		}
		g = &groupState{
			key:       key,
			committed: start,
			acked:     make(map[int64]bool),
			inflight:  make(map[int64]*session),
			nextHint:  start,
		}
		b.groups[key] = g
		select {
		case b.notifySub <- struct{}{}:
		default:
		}
	}
	sess.group = g
	b.activePump++
	b.signalLocked()
	b.mu.Unlock()

	go r.pump(sess, msgCh, errCh)
	return msgCh, errCh, nil
}

func (r *receiverHandle) pump(sess *session, msgCh chan<- *messaging.Message, errCh chan<- error) {
	b := r.broker
	defer func() {
		b.leaveSession(sess)
		// 契约顺序：先关消息通道，再关错误通道，最后标记 pumpDone。
		close(msgCh)
		close(errCh)
		close(sess.pumpDone)
	}()

	for {
		msg, waitCh := b.nextDelivery(sess)
		if msg == nil {
			// waitCh 为 nil 表示会话已被关闭或取消，直接退出。
			if waitCh == nil {
				return
			}
			select {
			case <-sess.ctx.Done():
				return
			case <-b.closeCh:
				return
			case <-waitCh:
				continue
			}
		}
		select {
		case msgCh <- msg:
		case <-sess.ctx.Done():
			// 尚未交给核心的这条消息保持未 Ack，pump 退出时由 leaveSession 释放回组队列。
			return
		case <-b.closeCh:
			return
		}
	}
}

func (r *receiverHandle) Close(ctx context.Context) error {
	if ctx == nil {
		return errors.New("memory: nil context")
	}
	r.mu.Lock()
	r.closed = true
	sess := r.sess
	pumpDone := r.pumpDone
	r.mu.Unlock()

	if sess != nil {
		// 第一步置 closed：从此刻起该会话的 Ack 一律 no-op（与取消在途 drain 后的确认失效边界一致）。
		r.broker.mu.Lock()
		sess.closed = true
		r.broker.mu.Unlock()
		sess.cancel()
	}
	if pumpDone == nil {
		return nil
	}
	select {
	case <-pumpDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// nextDelivery 在锁内为会话寻找下一个可投递位点。
// 返回 (nil, ch) 表示当前无可投递消息，调用方应等待 ch 变化；返回 (nil, nil) 表示会话应退出。
func (b *Broker) nextDelivery(sess *session) (*messaging.Message, <-chan struct{}) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || sess.closed || sess.ctx.Err() != nil {
		return nil, nil
	}
	g := sess.group
	t := b.topics[g.key.topic]
	if t == nil {
		return nil, b.changed
	}
	tail := t.tail()
	off := g.nextHint
	for ; off < tail; off++ {
		if off < g.committed {
			continue
		}
		if g.acked[off] {
			continue
		}
		if _, busy := g.inflight[off]; busy {
			continue
		}
		raw := t.at(off)
		if raw == nil {
			continue
		}
		// 找到可投递记录：登记在途并推进 nextHint（跳过的忙碌位点由会话退出回退 nextHint 保证不丢）。
		g.inflight[off] = sess
		g.nextHint = off + 1
		msg := &messaging.Message{
			Key:       raw.Key,
			Payload:   append([]byte(nil), raw.Payload...),
			Headers:   raw.Headers.Clone(),
			Partition: messaging.NoPartition,
			Metadata:  map[string]any{MetadataOffset: off},
		}
		msg.SetAcknowledger(messaging.AcknowledgerFunc(func(context.Context) error {
			return b.ack(sess, off)
		}))
		return msg, nil
	}
	g.nextHint = tail
	return nil, b.changed
}

func (b *Broker) ack(sess *session, offset int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || sess.closed {
		return nil // closing 之后 Ack 为 no-op
	}
	g := sess.group
	owner, ok := g.inflight[offset]
	if !ok || owner != sess {
		return nil // 已被确认或不属于本会话的在途消息：幂等 no-op
	}
	delete(g.inflight, offset)
	g.acked[offset] = true

	for g.acked[g.committed] {
		delete(g.acked, g.committed)
		g.committed++
	}
	if t := b.topics[g.key.topic]; t != nil {
		b.trimLogLocked(g.key.topic, t)
	}
	b.signalLocked()
	return nil
}

func (b *Broker) leaveSession(sess *session) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g := sess.group
	// 释放该会话尚未确认的全部在途消息：将 nextHint 回退到最小被释放位点即可让它们立即可再投递。
	for off, owner := range g.inflight {
		if owner == sess {
			delete(g.inflight, off)
			if off < g.nextHint {
				g.nextHint = off
			}
		}
	}
	b.activePump--
	b.signalLocked()
}

func closedChannels() (<-chan *messaging.Message, <-chan error) {
	msgCh := make(chan *messaging.Message)
	errCh := make(chan error)
	close(msgCh)
	close(errCh)
	return msgCh, errCh
}
