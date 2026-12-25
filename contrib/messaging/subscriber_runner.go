package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// workerExitGrace 是排空窗口结束（或强制取消）之后，额外等待忽略 ctx 的 handler 返回的宽限。
// 超过宽限仍不返回的 handler 不再阻塞订阅退出（其消息未 Ack，会由后端重投），避免单个死循环 handler
// 把整个进程关停拖死。声明为变量仅供包内测试缩短。
var workerExitGrace = 5 * time.Second

// run 运行一条订阅：把 Receiver 的单条消息流按顺序模式分发到 N 个 worker slot，执行已包装好的 handler。
//
// 所有退出路径共享同一个停止顺序（物理约束：后端最终位点冲刷必须晚于窗口内的全部 Ack）：
//  1. 取消 subCtx：Receiver 停止拉取，核心停止向 slot 投递新消息；
//  2. worker 跳过一切尚未开始的排队消息（不处理、不 Ack，留给后端重启后重投）；
//  3. 已开始执行的 handler 使用不含取消信号的 handlerCtx 继续运行，最长等 DrainTimeout
//     （或外部 Shutdown 预算耗尽触发的 forceCtx）——超时则取消 handlerCtx；
//  4. 之后才关闭 Receiver（内部：置 closing 使后续 Ack 失效 → 停泵 → 停周期提交 → 最终 Flush 连续前缀 → 关会话）；
//  5. 有界等待 worker 与错误读取循环退出（防御忽略 ctx 的 handler 无限期拖住关停）。
func (m *SubscriberManager) run(s *Subscriber, runCtx, forceCtx context.Context) error {
	subCtx, subCancel := context.WithCancel(runCtx)
	defer subCancel()

	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(subCtx))
	defer cancelHandlers()
	stopForce := context.AfterFunc(forceCtx, cancelHandlers)
	defer stopForce()

	// 启动竞态：还没调用 Receive 就已收到停止信号，直接关闭句柄退出，不启动引擎。
	if subCtx.Err() != nil || forceCtx.Err() != nil {
		return m.closeHandleBounded(s.handle)
	}

	recv := s.handle.recv
	msgCh, errCh, err := recv.Receive(subCtx)
	if err != nil {
		closeErr := m.closeHandleBounded(s.handle)
		if subCtx.Err() != nil {
			// 启动过程被停止信号打断：按正常停止处理，只上报关闭本身的错误。
			return closeErr
		}
		return errors.Join(fmt.Errorf("messaging: start subscription for %s: %w", s.topic, err), closeErr)
	}
	if msgCh == nil || errCh == nil {
		closeErr := m.closeHandleBounded(s.handle)
		return errors.Join(ErrInvalidReceiverStream, closeErr)
	}

	var (
		mu       sync.Mutex
		firstErr error
	)
	fail := func(err error) {
		mu.Lock()
		if firstErr == nil {
			firstErr = err
		}
		mu.Unlock()
		subCancel()
	}

	// Receiver 契约按"写 errCh → 关 msgCh → 关 errCh"上报：独立 goroutine 持续排空 errCh，
	// 一旦收到不可恢复错误立即触发本订阅失败停止（fail 内 subCancel 也会推动泵退出）。
	errDone := make(chan struct{})
	go func() {
		defer close(errDone)
		for e := range errCh {
			if e != nil {
				fail(e)
			}
		}
	}()

	dropOverflowed := func(msg *Message) {
		s.received.Add(1)
		s.dropped.Add(1)
		if s.sub.onOverflow != nil {
			safeOverflowCallback(m.logger, s.sub.onOverflow, handlerCtx, msg)
		}
		// 溢出丢弃的消息必须确认——否则至少一次引擎的连续前缀会永远卡在这条被丢弃的消息上。
		if err := msg.Ack(handlerCtx); err != nil && m.logger != nil {
			m.logger.WarnContext(handlerCtx, "messaging: acknowledging overflow-dropped message failed",
				slog.String("topic", s.topic.Logical()),
				slog.String("key", msg.Key),
				slog.Any("error", err))
		}
	}

	var wg sync.WaitGroup
	slots := make([]chan *Message, s.sub.concurrency)
	for i := range slots {
		slots[i] = make(chan *Message, 1+s.sub.buffer)
		wg.Add(1)
		go func(slot chan *Message) {
			defer wg.Done()
			for msg := range slot {
				if subCtx.Err() != nil {
					return // 尚未开始的消息：停止时不处理、不确认
				}
				if err := callProtectedWorker(s.handler, handlerCtx, msg, m.logger); err != nil {
					fail(fmt.Errorf("messaging: handle message from %s (key %q): %w", s.topic.Logical(), msg.Key, err))
					return
				}
			}
		}(slots[i])
	}

	ids := slotter{ordering: s.sub.ordering, n: len(slots)}
	usage := newPartitionUsage(s.sub.ordering, len(slots))
	sampled := 0

	dispatch := func() (closedByEngine bool) {
		for {
			select {
			case <-subCtx.Done():
				return false
			case msg, ok := <-msgCh:
				if !ok {
					return true
				}
				if msg == nil {
					fail(fmt.Errorf("%w: receiver for %s delivered a nil message", ErrNilMessage, s.topic))
					return false
				}
				// 顺序派发以引擎能力声明为准，不信任未声明分区能力的 Receiver 的零值 Partition。
				if !s.sub.partitioned {
					msg.Partition = NoPartition
				}
				slot, err := ids.slot(msg)
				if err != nil {
					fail(fmt.Errorf("%w: %s", err, s.topic))
					return false
				}
				if s.sub.overflow == OverflowDrop {
					// 丢弃的永远是新到的这条；缓冲里已有的保持先进先出。
					select {
					case slots[slot] <- msg:
					default:
						dropOverflowed(msg)
						continue
					}
				} else {
					select {
					case slots[slot] <- msg:
					case <-subCtx.Done():
						return false
					}
				}
				s.received.Add(1)
				if m.logger != nil {
					usage.observe(msg)
					if sampled++; sampled >= idleWorkerSampleEvery {
						sampled = 0
						if observed, idle, warn := usage.sample(time.Now()); warn {
							m.logger.Warn("messaging: idle workers (fewer partitions than workers)",
								slog.String("topic", s.topic.Logical()),
								slog.String("ordering", s.sub.ordering.String()),
								slog.Int("concurrency", len(slots)),
								slog.Int("partitions", observed),
								slog.Int("idle_workers", idle))
						}
					}
				}
			}
		}
	}

	msgChClosed := dispatch()
	subCancel()
	for _, slot := range slots {
		close(slot)
	}

	drained := make(chan struct{})
	go func() {
		wg.Wait()
		close(drained)
	}()

	// —— 排空窗口：在途 handler 不被普通停止信号打断，超过 DrainTimeout 或 forceCtx 才取消 handlerCtx ——
	var drainErr error
	if s.sub.drainTimeout == 0 {
		// 显式零预算：若已全部完成则不报错；未完成则立即取消在途 handler。
		select {
		case <-drained:
		default:
			cancelHandlers()
			if forceCtx.Err() == nil {
				drainErr = fmt.Errorf("%w (drain timeout is 0)", ErrDrainTimeout)
			}
		}
	} else {
		timer := time.NewTimer(s.sub.drainTimeout)
		select {
		case <-drained:
			timer.Stop()
		case <-timer.C:
			cancelHandlers()
			drainErr = fmt.Errorf("%w after %s", ErrDrainTimeout, s.sub.drainTimeout)
		case <-forceCtx.Done():
			timer.Stop()
			cancelHandlers()
			// 外层 Shutdown 已因自身预算到期返回 ctx.Err()，这里不再重复报 drain timeout。
		}
	}

	// —— 关键时序：先完成排空（或排空窗口结束），再关闭 Receiver 做最终位点提交 ——
	closeErr := m.closeHandleBounded(s.handle)

	// 有界等待 worker 真正退出与错误通道读完（防御 handler 忽略 ctx 或引擎违反通道关闭契约）。
	select {
	case <-drained:
	case <-time.After(workerExitGrace):
		if m.logger != nil {
			m.logger.Error("messaging: handlers did not exit after cancellation grace; proceeding to close subscription",
				slog.String("topic", s.topic.Logical()))
		}
	}
	select {
	case <-errDone:
	case <-time.After(time.Second):
	}

	mu.Lock()
	err = firstErr
	mu.Unlock()
	if err == nil && msgChClosed && runCtx.Err() == nil && !m.shutdownRequested() {
		err = fmt.Errorf("%w: %s", ErrSubscriptionStopped, s.topic)
	}
	return errors.Join(err, drainErr, closeErr)
}

func (m *SubscriberManager) closeHandleBounded(h *receiverHandle) error {
	ctx, cancel := context.WithTimeout(context.Background(), m.closeTimeout)
	defer cancel()
	return h.close(ctx)
}

func safeOverflowCallback(logger *slog.Logger, fn func(context.Context, *Message), ctx context.Context, msg *Message) {
	defer func() {
		if r := recover(); r != nil {
			logPanic(logger, ctx, "overflow handler", r)
		}
	}()
	fn(ctx, msg)
}

func callProtectedWorker(fn HandlerFunc, ctx context.Context, msg *Message, logger *slog.Logger) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logPanic(logger, ctx, "subscription handler chain", r)
			err = panicToError("subscription handler chain", r)
		}
	}()
	return fn(ctx, msg)
}

// ---------------------------------------------------------------------------
// 顺序落槽
// ---------------------------------------------------------------------------

type slotter struct {
	ordering OrderingMode
	n        int
	rr       int
}

func (d *slotter) slot(msg *Message) (int, error) {
	switch d.ordering {
	case OrderByPartition:
		if msg.Partition < 0 {
			return 0, ErrPartitionOrderingUnsupported
		}
		return int(msg.Partition) % d.n, nil
	case OrderByKey:
		if msg.Key == "" {
			return d.roundRobin(), nil
		}
		return int(fnv32a(msg.Key) % uint32(d.n)), nil
	default: // OrderAuto：先看 Key，再看分区/分片，都没有才轮询。
		if msg.Key != "" {
			return int(fnv32a(msg.Key) % uint32(d.n)), nil
		}
		if msg.Partition >= 0 {
			return int(msg.Partition) % d.n, nil
		}
		return d.roundRobin(), nil
	}
}

func (d *slotter) roundRobin() int {
	slot := d.rr % d.n
	d.rr++
	return slot
}

func fnv32a(s string) uint32 {
	const (
		offset32 = 2166136261
		prime32  = 16777619
	)
	h := uint32(offset32)
	for i := 0; i < len(s); i++ {
		h ^= uint32(s[i])
		h *= prime32
	}
	return h
}

// ---------------------------------------------------------------------------
// 空闲 worker 观测（仅配置 logger 时统计）
// ---------------------------------------------------------------------------

const idleWorkerSampleEvery = 64

var (
	idleWorkerCheckInterval = time.Minute
	idleWorkerWarnInterval  = 10 * time.Minute
)

type partitionUsage struct {
	ordering  OrderingMode
	workers   int
	seen      map[int32]struct{}
	full      bool
	evaluated time.Time
	warned    time.Time
}

func newPartitionUsage(ordering OrderingMode, workers int) *partitionUsage {
	return &partitionUsage{ordering: ordering, workers: workers, evaluated: time.Now()}
}

func (u *partitionUsage) observe(msg *Message) {
	if u.full || !u.counts(msg) {
		return
	}
	if _, ok := u.seen[msg.Partition]; ok {
		return
	}
	if u.seen == nil {
		u.seen = make(map[int32]struct{}, u.workers)
	}
	u.seen[msg.Partition] = struct{}{}
	if len(u.seen) >= u.workers {
		u.full = true
		u.seen = nil
	}
}

func (u *partitionUsage) counts(msg *Message) bool {
	switch u.ordering {
	case OrderByPartition:
		return msg.Partition >= 0
	case OrderAuto:
		return msg.Key == "" && msg.Partition >= 0
	default:
		return false
	}
}

func (u *partitionUsage) sample(now time.Time) (observed, idle int, warn bool) {
	if now.Sub(u.evaluated) < idleWorkerCheckInterval {
		return 0, 0, false
	}
	u.evaluated = now
	if u.full || len(u.seen) == 0 || now.Sub(u.warned) < idleWorkerWarnInterval {
		return 0, 0, false
	}
	u.warned = now
	return len(u.seen), u.workers - len(u.seen), true
}
