package messaging

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"
)

// streamKey 唯一标识一条共享流：物理 topic + 消费组。
//
// 逻辑 topic 不参与 key：两个逻辑 topic 映射到同一物理 topic 且同组时会争抢同一个消费组，
// 因此它们必须共享一条流 —— 而这在语义上无法自洽，Subscribe 会直接返回 ErrTopicMappingConflict。
type streamKey struct {
	physical string
	group    string
}

type handlerEntry struct {
	id   uint64
	fn   HandlerFunc // 已包好 Bus 级与本订阅级中间件
	opts handlerOpts

	// closed 标记该 handler 是否已注销；只在 stream.mu 保护下读写。
	closed bool

	// wg 记录正在执行的 handler 调用次数（callOnce 同步返回，因此 wg 覆盖 handler 的真实执行期）。
	// 严格规则：wg.Add(1) 与 closed 检查必须在持有 stream.mu 时完成；
	// Close 注销 closed=true 也在持有 stream.mu 时完成 —— 此后绝不会再有 Add(1)，Wait 绝对安全。
	wg sync.WaitGroup
}

func (e *handlerEntry) call(ctx context.Context, ev *RawEvent) error {
	return callOnce(ctx, e.opts.timeout, e.fn, ev)
}

// errStreamClosing 是内部哨兵：流正在退出，无法再注册 handler（Subscribe 据此重建新流）。
var errStreamClosing = errors.New("messaging: stream is closing")

// sharedStream 是同一 (物理topic, group) 下所有订阅共享的一条底层消费流。
type sharedStream struct {
	bus     *Bus
	key     streamKey
	logical string // 本流唯一服务的逻辑 topic
	spec    streamSpec

	ctx    context.Context
	cancel context.CancelFunc

	ready   chan struct{} // 传给 Driver 的就绪信号（容量 1）
	done    chan struct{} // Consume 返回且内部清理完成后关闭
	exitCtx context.Context
	exitFn  context.CancelFunc // done 关闭后调用，配合 context.AfterFunc 让各订阅零 goroutine 监听流退出

	mu       sync.Mutex
	handlers map[uint64]*handlerEntry
	closing  bool

	exitErr error // done 关闭前写入；close(done) 的 happens-before 保证所有读者安全读取
}

func newSharedStream(b *Bus, key streamKey, spec streamSpec, logical string) *sharedStream {
	ctx, cancel := context.WithCancel(context.WithoutCancel(b.ctx))
	exitCtx, exitFn := context.WithCancel(context.Background())
	return &sharedStream{
		bus:      b,
		key:      key,
		logical:  logical,
		spec:     spec,
		ctx:      ctx,
		cancel:   cancel,
		ready:    make(chan struct{}, 1),
		done:     make(chan struct{}),
		exitCtx:  exitCtx,
		exitFn:   exitFn,
		handlers: make(map[uint64]*handlerEntry),
	}
}

// run 在独立 goroutine 中运行底层 Consume 并在结束时完成清理（全程只执行一次）。
func (sh *sharedStream) run() {
	req := ConsumeRequest{
		Topic:   sh.key.physical,
		Group:   sh.key.group,
		Members: sh.spec.members,
		Ready:   sh.ready,
	}

	err := sh.bus.driver.Consume(sh.ctx, req, sh.deliver)
	if sh.ctx.Err() == nil {
		if err == nil {
			err = errors.New("messaging: driver consumer exited unexpectedly without error")
		}
	} else {
		// 上层主动关闭流：底层在关停期间报的连接关闭类错误不作为业务失败暴露
		err = nil
	}

	// 标记所有 handler 注销，阻止任何后续 wg.Add(1)
	sh.mu.Lock()
	for id, e := range sh.handlers {
		e.closed = true
		delete(sh.handlers, id)
	}
	sh.closing = true
	sh.mu.Unlock()

	sh.exitErr = err
	close(sh.done)
	sh.exitFn()

	// 从 Bus 流表中移除自己（若 map 里仍是本实例）
	sh.bus.removeStream(sh.key, sh)
}

// logicalTopicOf 还原 handler 视角的逻辑 topic：优先用消息自带的头（外部生产者也会写），
// 否则回退到本流服务的逻辑 topic。
func (sh *sharedStream) logicalTopicOf(ev *RawEvent) string {
	if t := ev.Header(HeaderLogicalTopic); t != "" {
		return t
	}
	return sh.logical
}

// snapshotHandlers 返回当前活跃 handler 的快照。
func (sh *sharedStream) snapshotHandlers() []*handlerEntry {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	out := make([]*handlerEntry, 0, len(sh.handlers))
	for _, e := range sh.handlers {
		if !e.closed {
			out = append(out, e)
		}
	}
	return out
}

// deliver 是共享流交给 Driver 的统一投递函数：内存与 Kafka 后端运行的是完全相同的代码。
//
// 单层重投循环：
//  1. 并发调用本轮 pending 中的 handler（统一 recover panic / 可选超时 ctx），返回 nil 的从 pending 移除；
//  2. pending 清空 → 返回 true（确认/提交位移）；
//  3. 没有任何 handler 可处理（快照为空 / 剩余失败的 handler 全部注销）→ 返回 false（不确认，绝不静默丢消息）；
//  4. 流已取消 → 返回 false（不确认，未完成的留给下次启动重投）；
//  5. 达到 MaxRedeliveries → 记录 Error 并（可选）发送 DLQ；DLQ 成功或未配置 DLQ 返回 true 跳过，DLQ 失败返回 false 不确认；
//  6. 否则指数退避（带抖动、可被取消打断）后进入下一轮，只重跑仍失败的 pending。
//
// 返回 false 且流仍存活时，按 Driver 契约驱动必须停止该成员并让 Consume 返回 ErrUnacknowledged 类错误。
func (sh *sharedStream) deliver(ctx context.Context, ev RawEvent) bool {
	pending := sh.snapshotHandlers()
	if len(pending) == 0 {
		return false
	}

	lastErrs := make(map[*handlerEntry]error, len(pending))
	attempt := 0 // 已执行的投递尝试次数（第 1 次为原始投递，之后每次 +1 为重投）

	for {
		attempt++

		// 在锁内检查活跃状态并 wg.Add(1)：保证与 Close 互斥，杜绝 Close 返回后 handler 被再次调起
		sh.mu.Lock()
		batch := make([]*handlerEntry, 0, len(pending))
		for _, e := range pending {
			if !e.closed {
				e.wg.Add(1)
				batch = append(batch, e)
			}
		}
		sh.mu.Unlock()

		if len(batch) == 0 {
			// 剩余未成功的 handler 均已注销：无人能完成这条消息，不确认（下次启动由后端重投）
			return false
		}

		errs := make([]error, len(batch))
		for i := range errs {
			// 预置兜底错误：若某个 goroutine 没能写回结果（handler 调用了 runtime.Goexit），按失败处理
			errs[i] = errAbnormalHandlerExit
		}
		var wg sync.WaitGroup
		for i, e := range batch {
			wg.Add(1)
			go func(i int, e *handlerEntry) {
				defer wg.Done()
				defer e.wg.Done()
				evCopy := ev.Clone()
				evCopy.Topic = sh.logicalTopicOf(&ev) // handler 视角统一为逻辑 topic
				errs[i] = e.call(ctx, evCopy)
			}(i, e)
		}
		wg.Wait()

		failed := make([]*handlerEntry, 0, len(batch))
		for i, e := range batch {
			if errs[i] != nil {
				lastErrs[e] = errs[i]
				failed = append(failed, e)
			} else {
				delete(lastErrs, e)
			}
		}
		pending = failed
		if len(pending) == 0 {
			return true
		}

		// 仍有 handler 失败：若流已关停取消则不再重投，不确认原消息
		if ctx.Err() != nil || sh.ctx.Err() != nil {
			return false
		}

		// attempt=1 刚跑完原始投递，已做重投次数为 (attempt-1)
		redelivered := attempt - 1
		if maxR := sh.spec.maxRedeliveries; maxR >= 0 && redelivered >= maxR {
			return sh.onExhausted(ctx, ev, pending, lastErrs)
		}

		// 第 (redelivered+1) 次重投前的退避
		delay := sh.backoffDelay(redelivered + 1)
		if !sleepContext(ctx, delay) {
			return false
		}
	}
}

func (sh *sharedStream) onExhausted(ctx context.Context, ev RawEvent, pending []*handlerEntry, lastErrs map[*handlerEntry]error) bool {
	causes := make([]error, 0, len(pending))
	for _, e := range pending {
		if err := lastErrs[e]; err != nil {
			causes = append(causes, err)
		}
	}
	cause := fmt.Errorf("messaging: exhausted %d redeliveries for topic %q (message %s): %w",
		sh.spec.maxRedeliveries, sh.logical, ev.ID, errors.Join(causes...))

	sh.bus.logger.Error("messaging: message exhausted max redeliveries",
		"topic", sh.logical, "msg_id", ev.ID, "key", ev.Key, "failed_handlers", len(pending))

	if dlq := sh.bus.dlq; dlq != nil {
		dlqEv := ev.Clone()
		dlqEv.Topic = sh.logical // 传逻辑 topic 给 DLQ 钩子，方便直接 b.Publish 转发
		if err := sh.bus.publishDLQ(dlq, dlqEv, cause, sh.ctx); err != nil {
			sh.bus.logger.Error("messaging: dead letter delivery failed, message left unacknowledged",
				"topic", sh.logical, "msg_id", ev.ID, "err", err)
			return false // 不确认原消息：驱动必须停止推进并报错，防止死信也丢失
		}
	}
	return true
}

func (sh *sharedStream) backoffDelay(redeliverNum int) time.Duration {
	d := sh.spec.backoffMin
	// 左移指数上限保护，防溢出为 0 或负数
	if redeliverNum > 20 {
		d = sh.spec.backoffMax
	} else {
		shifted := d << uint(redeliverNum-1)
		if shifted <= 0 || shifted > sh.spec.backoffMax {
			shifted = sh.spec.backoffMax
		}
		d = shifted
	}
	// ±20% 抖动防多实例同步重投雪崩
	jitter := 0.8 + 0.4*rand.Float64()
	return time.Duration(float64(d) * jitter)
}

// addHandler 注册 handler。流正在退出时返回 errStreamClosing；
// 逻辑 topic 与本流已服务的逻辑 topic 不一致时返回 ErrTopicMappingConflict。
func (sh *sharedStream) addHandler(id uint64, logical string, fn HandlerFunc, opts handlerOpts) (*handlerEntry, error) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if sh.closing {
		return nil, errStreamClosing
	}
	if sh.logical != logical {
		return nil, fmt.Errorf("%w: stream (physical %q, group %q) already serves logical topic %q, cannot also serve %q",
			ErrTopicMappingConflict, sh.key.physical, sh.key.group, sh.logical, logical)
	}
	e := &handlerEntry{id: id, fn: fn, opts: opts}
	sh.handlers[id] = e
	return e, nil
}

// removeHandler 从流中注销指定 handler（若注销后 handler 集合为空则返回 true 表示该关停底层流）。
func (sh *sharedStream) removeHandler(id uint64) (lastOne bool, found bool) {
	sh.mu.Lock()
	defer sh.mu.Unlock()
	e, ok := sh.handlers[id]
	if !ok {
		return false, false
	}
	e.closed = true
	delete(sh.handlers, id)
	if len(sh.handlers) == 0 && !sh.closing {
		sh.closing = true
		return true, true
	}
	return false, true
}

// beginClose 关闭流（标记全部 handler 注销并取消底层消费 ctx）。幂等，非阻塞。
func (sh *sharedStream) beginClose() {
	sh.mu.Lock()
	if sh.closing {
		sh.mu.Unlock()
		sh.cancel() // cancel 本身幂等，确保已 closing 但尚未 cancel 的边界也覆盖
		return
	}
	sh.closing = true
	for id, e := range sh.handlers {
		e.closed = true
		delete(sh.handlers, id)
	}
	sh.mu.Unlock()
	sh.cancel()
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
