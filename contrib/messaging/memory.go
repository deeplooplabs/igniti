package messaging

import (
	"context"
	"fmt"
	"sync"
)

// DefaultMemoryCapacity 是内存驱动每个消费组队列的默认缓冲容量。
const DefaultMemoryCapacity = 1024

// MemoryOption 配置内置内存驱动。
type MemoryOption func(*MemoryDriver)

// WithMemoryBuffer 设置每个 (topic, group) 队列的缓冲容量（默认 1024）。
// 队列满时 Publish 阻塞直到有消费者腾出空间或 ctx 取消（天然背压，绝不静默丢弃）。
func WithMemoryBuffer(n int) MemoryOption {
	return func(d *MemoryDriver) {
		if n > 0 {
			d.capacity = n
		}
	}
}

// groupQueue 是一个 (topic, group) 的有界队列 + 活跃 Consume 引用计数。
type groupQueue struct {
	ch   chan RawEvent
	refs int
}

// MemoryDriver 是内置的进程内驱动，实现 Driver 接口。
//
// 队列语义与 Kafka 消费组模型同构：
//   - 每个 (topic, group) 对应一条有界队列：不同 group 各自收到全部消息（消费组间广播）；
//   - 同一 group 内多个成员/Consume 从同一队列取消息（竞争消费，一条消息只被一个成员拿到）；
//   - 队列随活跃 Consume 引用计数创建与回收：最后一个 Consume 退出即删除，
//     避免"孤儿队列"让后续 Publish 永久阻塞、内存永不释放。
//
// 与持久化后端的两处固有差异（内存驱动没有持久化，无法消除）：
//   - 没有活跃消费者时 Publish 的消息不会积压（直接返回 nil，消息不进队列）；
//   - 未确认（ack=false）且流仍存活时，Consume 按契约返回 ErrUnacknowledged 并停止推进，
//     该消息随进程退出丢失（Kafka 下会在下次启动时由 broker 重投）。
//
// 安全性：内部队列 channel 从不 close，避免并发 Publish 触发 send-on-closed panic；
// 退出统一通过 close 广播信号与各 worker 的 ctx 控制。
type MemoryDriver struct {
	capacity int

	mu     sync.Mutex
	queues map[string]map[string]*groupQueue
	closed bool
	close  chan struct{}

	closeOnce sync.Once
	closeDone chan struct{}
	wg        sync.WaitGroup // 跟踪所有活动的 Consume 调用
}

// NewMemoryDriver 创建内置内存驱动。
func NewMemoryDriver(opts ...MemoryOption) *MemoryDriver {
	d := &MemoryDriver{
		capacity:  DefaultMemoryCapacity,
		queues:    make(map[string]map[string]*groupQueue),
		close:     make(chan struct{}),
		closeDone: make(chan struct{}),
	}
	for _, fn := range opts {
		if fn != nil {
			fn(d)
		}
	}
	return d
}

// acquireLocked 取得（或创建）group 队列并把引用计数 +1。必须在持有 d.mu 时调用。
func (d *MemoryDriver) acquireLocked(topic, group string) *groupQueue {
	byGroup, ok := d.queues[topic]
	if !ok {
		byGroup = make(map[string]*groupQueue)
		d.queues[topic] = byGroup
	}
	q, ok := byGroup[group]
	if !ok {
		q = &groupQueue{ch: make(chan RawEvent, d.capacity)}
		byGroup[group] = q
	}
	q.refs++
	return q
}

// releaseLocked 把引用计数 -1，归零即回收队列。必须在持有 d.mu 时调用。
func (d *MemoryDriver) releaseLocked(topic, group string, q *groupQueue) {
	byGroup, ok := d.queues[topic]
	if !ok {
		return
	}
	cur, ok := byGroup[group]
	if !ok || cur != q {
		return
	}
	cur.refs--
	if cur.refs <= 0 {
		delete(byGroup, group)
		if len(byGroup) == 0 {
			delete(d.queues, topic)
		}
	}
}

func (d *MemoryDriver) Publish(ctx context.Context, topic string, events ...RawEvent) error {
	if topic == "" {
		return ErrInvalidTopic
	}
	if len(events) == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	// 锁内取快照，锁外阻塞发送，避免慢消费者卡住其他新订阅的注册
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	byGroup := d.queues[topic]
	queues := make([]chan RawEvent, 0, len(byGroup))
	for _, q := range byGroup {
		queues = append(queues, q.ch)
	}
	d.mu.Unlock()

	for _, ev := range events {
		for _, q := range queues {
			evCopy := *ev.Clone()
			select {
			case q <- evCopy:
			case <-ctx.Done():
				return ctx.Err()
			case <-d.close:
				return ErrClosed
			}
		}
	}
	return nil
}

func (d *MemoryDriver) Consume(ctx context.Context, req ConsumeRequest, deliver DeliverFunc) error {
	if req.Topic == "" {
		return ErrInvalidTopic
	}
	if deliver == nil {
		return ErrNilHandler
	}
	group := req.Group
	if group == "" {
		group = DefaultGroup
	}
	members := req.Members
	if members < 1 {
		members = 1
	}

	// 同步注册 group 队列（引用计数 +1）后再发 ready，保证 ready 之后 Publish 的消息立即可被消费
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return ErrClosed
	}
	q := d.acquireLocked(req.Topic, group)
	d.wg.Add(1)
	d.mu.Unlock()

	defer func() {
		d.mu.Lock()
		d.releaseLocked(req.Topic, group, q)
		d.mu.Unlock()
		d.wg.Done()
	}()

	signalReady(req.Ready)

	// wctx：某成员遇到"不可确认消息"时停掉本次 Consume 的其余成员（不再推进）
	wctx, cancelWorkers := context.WithCancel(ctx)
	defer cancelWorkers()

	var nackMu sync.Mutex
	var nackErr error

	var workers sync.WaitGroup
	for i := 0; i < members; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				var ev RawEvent
				select {
				case ev = <-q.ch:
				case <-wctx.Done():
					return
				case <-d.close:
					return
				}
				// 取出后若已处于关停状态，不再投递新消息
				if wctx.Err() != nil {
					return
				}
				if !deliver(wctx, ev) {
					if ctx.Err() != nil {
						return // 正常关停
					}
					select {
					case <-d.close:
						return
					default:
					}
					nackMu.Lock()
					if nackErr == nil {
						nackErr = fmt.Errorf("%w: topic %q group %q message %q", ErrUnacknowledged, req.Topic, group, ev.ID)
					}
					nackMu.Unlock()
					cancelWorkers() // 停止其余成员，绝不在未确认消息后继续推进
					return
				}
			}
		}()
	}
	workers.Wait()

	if ctx.Err() != nil {
		return nil
	}
	select {
	case <-d.close:
		return ErrClosed
	default:
	}
	nackMu.Lock()
	err := nackErr
	nackMu.Unlock()
	return err
}

func (d *MemoryDriver) Close(ctx context.Context) error {
	d.closeOnce.Do(func() {
		d.mu.Lock()
		d.closed = true
		d.mu.Unlock()
		close(d.close)
		// 只起一次等待 goroutine（避免每次 Close 调用都泄漏一个等待者）
		go func() {
			d.wg.Wait()
			close(d.closeDone)
		}()
	})
	select {
	case <-d.closeDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
