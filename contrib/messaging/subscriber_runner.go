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
//  3. 已开始执行的 handler 使用不含取消信号的 handlerCtx 继续运行，最长等 InflightTimeout
//     （或外部 Shutdown 预算耗尽触发的 forceCtx）——超时则取消 handlerCtx；
//  4. 之后才关闭 Receiver（内部：置 closing 使后续 Ack 失效 → 停泵 → 停周期提交 → 最终 Flush 连续前缀 → 关会话）；
//  5. 有界等待 worker 与错误读取循环退出（防御忽略 ctx 的 handler 无限期拖住关停）。
func (m *Subscriptions) run(s *subscriber, runCtx, forceCtx context.Context) error {
	subCtx, subCancel := context.WithCancel(runCtx)
	defer subCancel()

	handlerCtx, cancelHandlers := context.WithCancel(context.WithoutCancel(subCtx))
	defer cancelHandlers()
	stopForce := context.AfterFunc(forceCtx, cancelHandlers)
	defer stopForce()

	// 启动竞态：还没调用 Receive 就已收到停止信号，直接关闭句柄退出，不启动驱动。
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
		return errors.Join(errors.New("messaging: receiver returned nil message or error channel"), closeErr)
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

	msgChClosed := false
dispatch:
	for {
		select {
		case <-subCtx.Done():
			break dispatch
		case msg, ok := <-msgCh:
			if !ok {
				msgChClosed = true
				break dispatch
			}
			if msg == nil {
				fail(fmt.Errorf("messaging: receiver for %s delivered a nil message", s.topic))
				break dispatch
			}
			// 顺序派发以驱动能力声明为准，不信任未声明分区能力的 Receiver 的零值 Partition。
			if !s.sub.partitioned {
				msg.Partition = NoPartition
			}
			slot, err := ids.slot(msg)
			if err != nil {
				fail(fmt.Errorf("messaging: order by partition on non-partitioned message for %s: %w", s.topic, err))
				break dispatch
			}
			// 纯背压投递：槽位缓冲满时阻塞等待 worker 腾出空间或停止信号，绝不丢弃或提前确认消息。
			select {
			case slots[slot] <- msg:
			case <-subCtx.Done():
				break dispatch
			}
		}
	}
	subCancel()
	for _, slot := range slots {
		close(slot)
	}

	inflightDone := make(chan struct{})
	go func() {
		wg.Wait()
		close(inflightDone)
	}()

	// —— 排空窗口：在途 handler 不被普通停止信号打断，超过 InflightTimeout 或 forceCtx 才取消 handlerCtx ——
	var inflightErr error
	if s.sub.inflightTimeout == 0 {
		// 显式零预算：若已全部完成则不报错；未完成则立即取消在途 handler。
		select {
		case <-inflightDone:
		default:
			cancelHandlers()
			if forceCtx.Err() == nil {
				inflightErr = fmt.Errorf("%w (inflight timeout is 0)", ErrInflightTimeout)
			}
		}
	} else {
		timer := time.NewTimer(s.sub.inflightTimeout)
		select {
		case <-inflightDone:
			timer.Stop()
		case <-timer.C:
			cancelHandlers()
			inflightErr = fmt.Errorf("%w after %s", ErrInflightTimeout, s.sub.inflightTimeout)
		case <-forceCtx.Done():
			timer.Stop()
			cancelHandlers()
			// 外层 Shutdown 已因自身预算到期返回 ctx.Err()，这里不再重复报 inflight timeout。
		}
	}

	// —— 关键时序：先完成排空（或排空窗口结束），再关闭 Receiver 做最终位点提交 ——
	closeErr := m.closeHandleBounded(s.handle)

	// 有界等待 worker 真正退出与错误通道读完（防御 handler 忽略 ctx 或驱动违反通道关闭契约）。
	select {
	case <-inflightDone:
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
		err = fmt.Errorf("messaging: subscription stopped unexpectedly: %s", s.topic)
	}
	return errors.Join(err, inflightErr, closeErr)
}

func (m *Subscriptions) closeHandleBounded(h *receiverHandle) error {
	ctx, cancel := context.WithTimeout(context.Background(), m.closeTimeout)
	defer cancel()
	return h.close(ctx)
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
			return 0, errors.New("messaging: negative partition number")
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
