package eventbus

import (
	"context"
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

// MemoryDriver 是内置的进程内驱动，实现 Driver 接口。
//
// 队列语义与 Kafka 消费组模型完全同构：
//   - 每个 (topic, group) 对应一条有界队列：不同 group 各自收到全部消息（消费组间广播）；
//   - 同一 group 内多个成员/Consume 从同一队列取消息（竞争消费，一条消息只被一个成员拿到）；
//   - 只为已建立消费组的 topic 投递消息（未订阅的 topic 不积压历史消息，对应 Kafka newest 默认）。
//
// 安全性：内部队列 channel 从不 close，避免并发 Publish 触发 send-on-closed panic；
// 退出统一通过 closeCh 广播信号与各 worker 的 ctx 控制。
type MemoryDriver struct {
	capacity int

	mu     sync.Mutex
	queues map[string]map[string]chan RawEvent
	closed bool
	close  chan struct{}

	closeOnce sync.Once
	wg        sync.WaitGroup // 跟踪所有活动的 Consume 调用
}

// NewMemoryDriver 创建内置内存驱动。
func NewMemoryDriver(opts ...MemoryOption) *MemoryDriver {
	d := &MemoryDriver{
		capacity: DefaultMemoryCapacity,
		queues:   make(map[string]map[string]chan RawEvent),
		close:    make(chan struct{}),
	}
	for _, fn := range opts {
		if fn != nil {
			fn(d)
		}
	}
	return d
}

func (d *MemoryDriver) groupQueue(topic, group string) chan RawEvent {
	d.mu.Lock()
	defer d.mu.Unlock()
	byGroup, ok := d.queues[topic]
	if !ok {
		byGroup = make(map[string]chan RawEvent)
		d.queues[topic] = byGroup
	}
	q, ok := byGroup[group]
	if !ok {
		q = make(chan RawEvent, d.capacity)
		byGroup[group] = q
	}
	return q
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
		queues = append(queues, q)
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
		signalReady(req.Ready)
		return ErrInvalidTopic
	}
	if deliver == nil {
		signalReady(req.Ready)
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

	// 同步注册 group 队列后再发出 ready，保证 Subscribe 返回后 Publish 的消息立即可被消费
	q := d.groupQueue(req.Topic, group)

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		signalReady(req.Ready)
		return ErrClosed
	}
	d.wg.Add(1)
	d.mu.Unlock()

	signalReady(req.Ready)

	defer d.wg.Done()
	var workers sync.WaitGroup
	for i := 0; i < members; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				var ev RawEvent
				select {
				case ev = <-q:
				case <-ctx.Done():
					return
				case <-d.close:
					return
				}
				// 取出后若已处于关停状态，不再投递新消息
				if ctx.Err() != nil {
					return
				}
				select {
				case <-d.close:
					return
				default:
				}
				deliver(ctx, ev)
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
		return nil
	}
}

func (d *MemoryDriver) Close(ctx context.Context) error {
	d.closeOnce.Do(func() {
		d.mu.Lock()
		d.closed = true
		d.mu.Unlock()
		close(d.close)
	})
	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
