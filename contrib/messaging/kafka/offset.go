package kafka

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"sync"
	"time"
)

// offsetTracker 按分区记录已投递记录的确认情况，并计算"连续已处理前缀"对应的待提交位点。
//
// 为什么必须算连续前缀：Kafka 每个分区只记录一个最高提交位点，提交 offset = N 意味着 N 之前的
// 所有消息都被视为已消费。核心有 N 个并发 worker，记录可能乱序完成——若在 offset 3 还没完成时提交
// offset 5，offset 3 就永久丢了。只有队首连续完成的那一段才允许推进提交位点。
type offsetTracker struct {
	mu      sync.Mutex
	queues  map[int32][]*trackEntry // partition -> 按派发顺序排列的 FIFO
	pending map[int32]int64         // partition -> 待提交 Next（最后一条连续已完成记录的 offset + 1）
}

type trackEntry struct {
	partition int32
	offset    int64
	done      bool
}

func newOffsetTracker() *offsetTracker {
	return &offsetTracker{queues: make(map[int32][]*trackEntry)}
}

// Dispatch 登记一条新派发的记录并返回占位（必须由拉取 goroutine 按分区原始拉取顺序调用）。
func (t *offsetTracker) Dispatch(partition int, offset int64) *trackEntry {
	p := int32(partition)
	e := &trackEntry{partition: p, offset: offset}
	t.mu.Lock()
	t.queues[p] = append(t.queues[p], e)
	t.mu.Unlock()
	return e
}

// Done 标记一条记录已确认并推进所在分区的连续前缀。返回是否推进了可提交位点。
func (t *offsetTracker) Done(e *trackEntry) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	e.done = true

	queue := t.queues[e.partition]
	drained := 0
	for drained < len(queue) && queue[drained].done {
		drained++
	}
	if drained == 0 {
		return false
	}
	last := queue[drained-1]
	if t.pending == nil {
		t.pending = make(map[int32]int64)
	}
	if cur, ok := t.pending[e.partition]; !ok || last.offset+1 > cur {
		t.pending[e.partition] = last.offset + 1
	}
	remaining := queue[drained:]
	clear(queue[:drained])
	if len(remaining) == 0 {
		delete(t.queues, e.partition)
	} else {
		t.queues[e.partition] = remaining
	}
	return true
}

// TakePending 取走并清空当前待提交位点。
func (t *offsetTracker) TakePending() map[int32]int64 {
	t.mu.Lock()
	defer t.mu.Unlock()
	p := t.pending
	t.pending = nil
	return p
}

func mergePartitionOffsets(dst, src map[int32]int64) map[int32]int64 {
	if len(src) == 0 {
		return dst
	}
	if dst == nil {
		dst = make(map[int32]int64, len(src))
	}
	for p, next := range src {
		if cur, ok := dst[p]; !ok || next > cur {
			dst[p] = next
		}
	}
	return dst
}

// offsetCommitter 在独立 goroutine 中串行调用同步提交函数。
//
// 串行提交保证同一分区的提交位点只增不减（防止并发提交让旧位点覆盖新位点），并让一次 broker 往返不阻塞 worker。
// 提交失败不丢位点：失败的 offsets 并入 c.pending，随下次唤醒/周期/退避重试一起重发。
// c.pending 只由 Run 所在 goroutine 与 Stop 之后的 Flush 访问，无需加锁。
type offsetCommitter struct {
	tracker *offsetTracker
	commit  func(ctx context.Context, nextByPartition map[int32]int64) error
	timeout time.Duration
	logger  *slog.Logger

	interval time.Duration // 0 = 收到 Notify 即提交；>0 = 按周期提交
	wake     chan struct{}
	stopCh   chan struct{}
	stopOnce sync.Once
	done     chan struct{}

	pending map[int32]int64
}

func newOffsetCommitter(tr *offsetTracker, commit func(context.Context, map[int32]int64) error,
	interval, timeout time.Duration, logger *slog.Logger) *offsetCommitter {
	return &offsetCommitter{
		tracker:  tr,
		commit:   commit,
		timeout:  timeout,
		logger:   logger,
		interval: interval,
		wake:     make(chan struct{}, 1),
		stopCh:   make(chan struct{}),
		done:     make(chan struct{}),
	}
}

func (c *offsetCommitter) Notify() {
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *offsetCommitter) Run(ctx context.Context) {
	defer close(c.done)
	defer func() {
		// 提交路径上的 panic 不打崩进程：记带堆栈的 Error 并结束周期提交循环。
		// c.pending 里未提交成功的位点保留，Close 时的最后一次 Flush 仍会把它们提交出去。
		if p := recover(); p != nil {
			if c.logger != nil {
				c.logger.Error("kafka: commit loop panicked, periodic commits stop until close",
					"panic", p, "stack", string(debug.Stack()))
			}
		}
	}()
	var ticker *time.Ticker
	var tickC <-chan time.Time
	if c.interval > 0 {
		ticker = time.NewTicker(c.interval)
		tickC = ticker.C
		defer ticker.Stop()
	}
	// 失败后重试定时器（非周期，失败后启用一次）
	var retryTimer *time.Timer
	var retryC <-chan time.Time
	stopRetry := func() {
		if retryTimer != nil {
			if !retryTimer.Stop() {
				select {
				case <-retryTimer.C:
				default:
				}
			}
			retryC = nil
		}
	}
	scheduleRetry := func() {
		if retryTimer == nil {
			retryTimer = time.NewTimer(200 * time.Millisecond)
		} else {
			retryTimer.Reset(200 * time.Millisecond)
		}
		retryC = retryTimer.C
	}
	defer func() {
		if retryTimer != nil {
			retryTimer.Stop()
		}
	}()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stopCh:
			return
		case <-c.wake:
			if c.interval != 0 || ctx.Err() != nil {
				continue
			}
			if c.commitPending(ctx) {
				stopRetry()
			} else if ctx.Err() == nil {
				scheduleRetry()
			}
		case <-tickC:
			if ctx.Err() != nil {
				continue
			}
			if c.commitPending(ctx) {
				stopRetry()
			} else if ctx.Err() == nil {
				scheduleRetry()
			}
		case <-retryC:
			retryC = nil
			if ctx.Err() != nil {
				continue
			}
			if !c.commitPending(ctx) && ctx.Err() == nil {
				scheduleRetry()
			}
		}
	}
}

// Stop 停止后台提交循环并等待 Run 退出，幂等。
func (c *offsetCommitter) Stop() {
	c.stopOnce.Do(func() { close(c.stopCh) })
	<-c.done
}

// Flush 在 Stop 之后把剩余所有连续前缀位点提交出去（带有限退避重试，直到成功或 ctx 预算耗尽）。
// 预算耗尽仍未提交成功时返回错误（对应消息会在下次消费时重投，符合至少一次，但必须让调用方看见）。
func (c *offsetCommitter) Flush(ctx context.Context) error {
	c.pending = mergePartitionOffsets(c.pending, c.tracker.TakePending())
	var lastErr error
	for len(c.pending) > 0 {
		if err := ctx.Err(); err != nil {
			if lastErr != nil {
				return errors.Join(lastErr, err)
			}
			return err
		}
		callCtx, cancel := context.WithTimeout(ctx, c.timeout)
		err := c.commit(callCtx, c.pending)
		cancel()
		if err == nil {
			c.pending = nil
			return nil
		}
		lastErr = err
		// 提交失败退避 100ms 后重试（若 ctx 将到期立即返回）。
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return errors.Join(lastErr, ctx.Err())
		case <-timer.C:
		}
		c.pending = mergePartitionOffsets(c.pending, c.tracker.TakePending())
	}
	return nil
}

func (c *offsetCommitter) commitPending(ctx context.Context) bool {
	c.pending = mergePartitionOffsets(c.pending, c.tracker.TakePending())
	if len(c.pending) == 0 {
		return true
	}
	callCtx, cancel := context.WithTimeout(ctx, c.timeout)
	err := c.commit(callCtx, c.pending)
	cancel()
	if err != nil {
		if c.logger != nil && ctx.Err() == nil {
			c.logger.Warn("kafka: commit offsets failed, will retry", "topic_partitions", c.pending, "err", err)
		}
		return false
	}
	c.pending = nil
	return true
}
