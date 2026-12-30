package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"
)

// DefaultReceiverCloseTimeout 是单条订阅在排空结束后关闭 Receiver（停会话、最后一次提交位点、释放句柄）
// 的默认预算。它独立于 InflightTimeout，且实际执行受 Down(ctx) 更早的预算约束。
const DefaultReceiverCloseTimeout = 10 * time.Second

type subscriberState int8

const (
	subscriberIdle subscriberState = iota
	subscriberRunning
	subscriberClosed
)

// Subscriptions 管理一组按逻辑 topic 注册的订阅，本身实现 igniti.Unit（Up / Down 结构化满足，
// 本包不需要 import 根包 igniti）。
//
// 职责与边界：
//   - 持有 map[TopicMapping]Receiver（构造即转移 Receiver 句柄所有权；Subscriptions 负责在关停时恰好关闭每个句柄一次）；
//   - 每个逻辑 topic 只允许一条 Subscribe（重复报 ErrDuplicateSubscription）；Group 在 Receiver 构造配置中固定，
//     需要多份独立消费/广播时用不同 Group 的 Receiver 注册；
//   - Subscribe 只能在 Up 之前调用（注册表运行期不可变）；
//   - 核心负责并发 worker、顺序落槽、排空窗口、Ack 协议、中间件、ErrorHandler/DLQ 与 fail-fast / 隔离策略；
//     Receiver 只负责拉取、确认句柄与位点提交。
//
// 错误报告归属（与 igniti.Run 的 runErrs / shutdownErrs 对齐、不重复上报）：
//   - 订阅启动失败、handler/ErrorHandler 失败、驱动不可恢复错误、排空超时、位点冲刷与句柄关闭失败，
//     统一通过 Up 的返回值报告；
//   - Down(ctx) 只发停止信号并在预算内等待：正常等到全部退出时返回 nil；预算先耗尽时立即取消在途
//     handler 的 ctx 并返回 ctx.Err()（后台继续把句柄关闭完）。
type Subscriptions struct {
	logger       *slog.Logger
	marshaler    Marshaler
	middlewares  []SubscribeMiddleware
	errorHandler ErrorHandler
	isolation    SubscriptionErrorHandler // nil 表示默认 fail-fast
	closeTimeout time.Duration

	handles        map[string]*receiverHandle // logical -> 句柄关闭包装
	topics         map[string]TopicMapping
	receiverTopics []TopicMapping // 按 logical/physical 排序，保证日志与关闭顺序稳定
	subs           []*subscriber

	mu          sync.Mutex
	state       subscriberState
	stopping    bool // Down 已被请求（用于隔离模式下停机时 Up 返回 nil）
	runCancel   context.CancelFunc
	forceCancel context.CancelFunc
	stopCh      chan struct{} // Down 首次调用时关闭
	runDone     chan struct{} // Up 的全部收尾（含无订阅句柄关闭）完成时关闭
}

type subscriberEntry struct {
	topic TopicMapping
	recv  Receiver
}

type subscriptionResult struct {
	sub *subscriber
	err error
}

// NewSubscriptions 基于 map[TopicMapping]Receiver 创建多 topic 订阅集合与运行时 Subscriptions（允许空 map；但 Up 时无订阅会报 ErrNoSubscriptions）。
//
// 所有权：调用即接管 map 中全部非 nil Receiver。成功时由 Subscriptions 在关停流程关闭；校验失败时 Subscriptions 立即在
// 有界预算内关闭全部非 nil Receiver 并把关闭错误 join 到返回错误里，调用方失败后不得再关闭它们。
// 同一 Receiver 实例不能被登记到多个 TopicMapping（报错并做清理）。
func NewSubscriptions(receivers map[TopicMapping]Receiver, opts ...SubscriptionsOption) (*Subscriptions, error) {
	options := newSubscriberOptions(opts)

	entries := make([]subscriberEntry, 0, len(receivers))
	for topic, recv := range receivers {
		entries = append(entries, subscriberEntry{topic: topic, recv: recv})
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].topic.logical != entries[j].topic.logical {
			return entries[i].topic.logical < entries[j].topic.logical
		}
		return entries[i].topic.physical < entries[j].topic.physical
	})

	var errs []error
	if options.isolationSet && options.isolation == nil {
		errs = append(errs, errors.New("messaging: error isolation requires a non-nil subscription error handler"))
	}
	if options.closeTimeout < 0 {
		errs = append(errs, fmt.Errorf("messaging: receiver close timeout must not be negative, got %s", options.closeTimeout))
	}
	seen := make(map[string]TopicMapping, len(entries))
	seenHandles := make(map[uintptr]TopicMapping, len(entries))
	for _, e := range entries {
		if err := validateTopic(e.topic); err != nil {
			errs = append(errs, err)
			continue
		}
		if prev, ok := seen[e.topic.logical]; ok {
			errs = append(errs, fmt.Errorf("messaging: duplicate logical topic %q registered for both %s and %s",
				e.topic.logical, prev, e.topic))
			continue
		}
		seen[e.topic.logical] = e.topic
		if isTypedNil(e.recv) {
			errs = append(errs, fmt.Errorf("messaging: receiver must not be nil for topic %s", e.topic))
			continue
		}
		if id := instanceID(e.recv); id != 0 {
			if prev, dup := seenHandles[id]; dup {
				errs = append(errs, fmt.Errorf("messaging: receiver instance used for multiple topics (%s and %s)", prev, e.topic))
			} else {
				seenHandles[id] = e.topic
			}
		}
	}
	if len(errs) > 0 {
		cctx, cancel := context.WithTimeout(context.Background(), defaultConstructorCleanupTimeout)
		defer cancel()
		errs = append(errs, closeReceiverEntries(cctx, entries))
		return nil, joinErrors(errs)
	}

	m := &Subscriptions{
		logger:         options.logger,
		marshaler:      options.marshaler,
		middlewares:    options.subscribeMws,
		errorHandler:   options.errorHandler,
		isolation:      options.isolation,
		closeTimeout:   options.closeTimeout,
		handles:        make(map[string]*receiverHandle, len(entries)),
		topics:         make(map[string]TopicMapping, len(entries)),
		receiverTopics: make([]TopicMapping, 0, len(entries)),
	}
	for _, e := range entries {
		m.handles[e.topic.logical] = newReceiverHandle(e.recv)
		m.topics[e.topic.logical] = e.topic
		m.receiverTopics = append(m.receiverTopics, e.topic)
	}
	return m, nil
}

// Subscribe 注册一条订阅并返回错误（成功返回 nil）。只能在 Up 之前调用；每个逻辑 topic 只允许注册一次。
//
// 处理链自外向内为：
//
//	stamp Destination → Ack/ErrorHandler 协议 → Subscriptions 级中间件 → 订阅中间件 → handler（内建 panic 兜底）
func (m *Subscriptions) Subscribe(logical string, handler HandlerFunc, opts ...SubscribeOption) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	switch m.state {
	case subscriberRunning:
		return fmt.Errorf("messaging: cannot subscribe topic %q while subscribers are running", logical)
	case subscriberClosed:
		return fmt.Errorf("%w: subscriptions (subscribe %q)", ErrClosed, logical)
	}
	if handler == nil {
		return fmt.Errorf("messaging: handler must not be nil for topic %q", logical)
	}
	topic, ok := m.topics[logical]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownTopic, logical)
	}
	for _, s := range m.subs {
		if s.topic.logical == logical {
			return fmt.Errorf("%w: %q", ErrDuplicateSubscription, logical)
		}
	}

	sub := subscribeOptions{
		ackMode:         AckAuto,
		ordering:        OrderAuto,
		concurrency:     1,
		inflightTimeout: DefaultInflightTimeout,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&sub)
		}
	}
	handle := m.handles[logical]
	if err := sub.validate(topic, handle.recv); err != nil {
		return err
	}

	chain := safeHandler(m.logger, handler)
	chain = chainSubscribe(chain, sub.middlewares)
	chain = chainSubscribe(chain, m.middlewares)
	chain = m.withAckProtocol(chain, sub.ackMode)
	chain = stampDestination(topic.Logical(), chain)

	m.subs = append(m.subs, &subscriber{
		topic:   topic,
		handle:  handle,
		handler: chain,
		sub:     sub,
	})
	return nil
}

// Up 启动全部已登记订阅并阻塞监督，满足 igniti.Unit 的 Up 契约：
//   - 外部/框架取消 ctx 或调用 Down：走优雅序列（丢弃未开始消息 → 在途排空 → 关 Receiver 并最后 Flush），
//     正常完成返回 nil（若关停中仍有真实错误如 Flush 失败，则聚合返回）；
//   - 默认 fail-fast：任一订阅出错立即取消其余订阅并等待它们退出，返回聚合非 nil error（触发 igniti 异常关停）；
//   - WithErrorIsolation 模式：单条订阅失败只取消它自己，调用隔离回调并记日志，其他订阅继续；
//     全部订阅自行失败退出时返回聚合 error；若由停止信号触发退出则返回 nil（历史失败已通过回调实时上报）。
func (m *Subscriptions) Up(ctx context.Context) (retErr error) {
	if ctx == nil {
		return errors.New("messaging: nil context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	switch m.state {
	case subscriberRunning:
		m.mu.Unlock()
		return errors.New("messaging: subscribers already started")
	case subscriberClosed:
		m.mu.Unlock()
		return fmt.Errorf("%w: subscriptions", ErrClosed)
	}
	if len(m.subs) == 0 {
		m.state = subscriberClosed
		m.runDone = make(chan struct{})
		done := m.runDone
		m.mu.Unlock()
		closeErr := m.closeAllReceivers()
		close(done)
		return joinErrors([]error{ErrNoSubscriptions, closeErr})
	}

	m.state = subscriberRunning
	runCtx, runCancel := context.WithCancel(ctx)
	forceCtx, forceCancel := context.WithCancel(context.WithoutCancel(runCtx))
	stopCh := make(chan struct{})
	runDone := make(chan struct{})
	m.runCancel = runCancel
	m.forceCancel = forceCancel
	m.stopCh = stopCh
	m.runDone = runDone
	subs := make([]*subscriber, len(m.subs))
	copy(subs, m.subs)
	m.mu.Unlock()

	defer func() {
		runCancel()
		forceCancel()
		retErr = errors.Join(retErr, m.closeAllReceivers())
		m.mu.Lock()
		m.state = subscriberClosed
		m.mu.Unlock()
		close(runDone)
	}()

	results := make(chan subscriptionResult, len(subs))
	var wg sync.WaitGroup
	for _, s := range subs {
		wg.Add(1)
		go func(s *subscriber) {
			defer wg.Done()
			err := m.runProtected(s, runCtx, forceCtx)
			results <- subscriptionResult{sub: s, err: err}
		}(s)
	}
	go func() {
		wg.Wait()
		close(results)
	}()

	return m.supervise(ctx, runCancel, stopCh, results)
}

// supervise 收集订阅结果，处理 fail-fast / 隔离与外部停止信号。
func (m *Subscriptions) supervise(ctx context.Context, runCancel context.CancelFunc,
	stopCh <-chan struct{}, results <-chan subscriptionResult) error {
	n := cap(results)
	ctxCh := ctx.Done()
	stopC := stopCh

	var (
		received        int
		stoppedBySignal bool // 外部 ctx 取消或 Down 请求停止
		failFastFired   bool
		errs            []error
	)

	for received < n {
		select {
		case <-ctxCh:
			stoppedBySignal = true
			ctxCh = nil
			runCancel()
		case <-stopC:
			stoppedBySignal = true
			stopC = nil
			runCancel()
		case r, ok := <-results:
			if !ok {
				received = n
				break
			}
			received++
			if r.err == nil {
				continue
			}
			if m.isolation != nil {
				// 隔离模式：停机信号触发的收尾不重复汇总历史失败（已通过隔离回调实时上报）。
				if stoppedBySignal {
					continue
				}
				errs = append(errs, r.err)
				m.reportFailure(r.sub.topic, r.err)
				safeIsolationCallback(m.logger, m.isolation, r.sub.topic.Logical(), r.err)
				continue
			}
			// fail-fast：任何订阅非 nil 失败都收集进 errs；首次非停止期失败触发全部取消。
			errs = append(errs, r.err)
			if !failFastFired && !stoppedBySignal {
				failFastFired = true
				m.reportFailure(r.sub.topic, r.err)
				runCancel()
			}
		}
	}
	if m.isolation != nil && stoppedBySignal {
		// 隔离模式：停机信号触发的退出返回 nil，历史失败已在发生时通过必填回调与 Error 日志实时上报。
		return nil
	}
	return joinErrors(errs)
}

// Down 请求停止全部订阅并在 ctx 预算内等待全部清理完成。结构化满足 igniti.Unit 的 Down 契约。
//
//   - 订阅运行/排空/位点冲刷错误统一由 Up 的返回值报告；Down 在正常等到全部退出时返回 nil；
//   - ctx 预算先耗尽时：立即取消所有在途 handler 的 ctx（触发后端消息留待重投）并返回 ctx.Err()，
//     后台仍会把 Receiver 关闭与位点冲刷收尾完成；可再次用新预算调用 Down 继续等待；
//   - Up 之前调用 Down：状态直接置为 closed 并关闭全部 Receiver，之后不能再 Up / Subscribe。
func (m *Subscriptions) Down(ctx context.Context) error {
	if m == nil {
		return nil
	}
	if ctx == nil {
		return errors.New("messaging: nil context")
	}

	m.mu.Lock()
	switch m.state {
	case subscriberClosed:
		finished := m.runDone
		m.mu.Unlock()
		if finished == nil {
			return nil
		}
		select {
		case <-finished:
			return nil
		case <-ctx.Done():
			return fmt.Errorf("messaging: timed out waiting for subscribers to stop: %w", ctx.Err())
		}

	case subscriberIdle:
		m.state = subscriberClosed
		finished := make(chan struct{})
		m.runDone = finished
		m.mu.Unlock()

		err := m.closeAllReceiversBounded(ctx)
		close(finished)
		return err

	case subscriberRunning:
		runCancel := m.runCancel
		runDone := m.runDone
		if !m.stopping {
			m.stopping = true
			close(m.stopCh)
		}
		m.mu.Unlock()

		runCancel()
		select {
		case <-runDone:
			return nil
		case <-ctx.Done():
			// 预算耗尽：取消 forceCtx → 立即取消全部在途 handlerCtx，让 runner 尽快进入关 Receiver 流程。
			m.mu.Lock()
			fc := m.forceCancel
			m.mu.Unlock()
			if fc != nil {
				fc()
			}
			return fmt.Errorf("messaging: timed out waiting for subscribers to stop: %w", ctx.Err())
		}
	}
	return nil
}

// runProtected 防止 runner 内部意外 panic 变成未捕获 panic 崩进程。
func (m *Subscriptions) runProtected(s *subscriber, runCtx, forceCtx context.Context) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logPanic(m.logger, context.Background(), "subscription runner", r)
			err = panicToError("subscription runner", r)
		}
	}()
	return m.run(s, runCtx, forceCtx)
}

func (m *Subscriptions) withAckProtocol(next HandlerFunc, mode AckMode) HandlerFunc {
	eh := m.errorHandler
	if eh == nil {
		eh = m.defaultErrorHandler()
	}
	return func(ctx context.Context, msg *Message) error {
		err := callProtectedChain(ctx, m.logger, next, msg)
		if ctx.Err() != nil {
			// 排空超时或强制关停已取消 handlerCtx：消息未确认即可，不再用已取消的 ctx 跑 ErrorHandler/DLQ。
			return nil
		}
		if err == nil && mode == AckManual && !msg.isAcked() {
			err = ErrNotAcknowledged
		}
		if err != nil {
			if err = callProtectedErrorHandler(ctx, m.logger, eh, msg, err); err != nil {
				return err
			}
		}
		// 若 Ack 前一刻 ctx 刚好到期，给 Ack 一个极短的独立预算，避免"死信已发但位点未提交"导致重复死信。
		ackCtx := ctx
		var cancel context.CancelFunc
		if ctx.Err() != nil {
			ackCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
			defer cancel()
		}
		return msg.Ack(ackCtx)
	}
}

func (m *Subscriptions) shutdownRequested() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.stopping
}

func (m *Subscriptions) defaultErrorHandler() ErrorHandler {
	// 日志由 Up 的 reportFailure 统一记录一次（错误链已由 runner 包装逻辑 topic 与消息 Key），避免重复打日志。
	return func(_ context.Context, _ *Message, err error) error {
		return err
	}
}

func (m *Subscriptions) reportFailure(topic TopicMapping, err error) {
	if m.logger != nil {
		m.logger.Error("messaging: subscription failed",
			slog.String("topic", topic.Logical()),
			slog.String("physical_topic", topic.Physical()),
			slog.Any("error", err))
	}
}

// closeAllReceivers 用独立有界预算并发关闭全部 Receiver（未关闭过的才实际执行 Close）。
func (m *Subscriptions) closeAllReceivers() error {
	cctx, cancel := context.WithTimeout(context.Background(), m.closeTimeout)
	defer cancel()
	return m.closeAllReceiversBounded(cctx)
}

func (m *Subscriptions) closeAllReceiversBounded(ctx context.Context) error {
	m.mu.Lock()
	queue := make([]struct {
		topic  TopicMapping
		handle *receiverHandle
	}, 0, len(m.receiverTopics))
	for _, t := range m.receiverTopics {
		if h, ok := m.handles[t.logical]; ok {
			queue = append(queue, struct {
				topic  TopicMapping
				handle *receiverHandle
			}{topic: t, handle: h})
		}
	}
	m.mu.Unlock()

	errs := make([]error, len(queue))
	var wg sync.WaitGroup
	for i := range queue {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := queue[i].handle.close(ctx); err != nil {
				errs[i] = fmt.Errorf("messaging: close receiver for %s: %w", queue[i].topic, err)
			}
		}(i)
	}
	wg.Wait()
	return joinErrors(errs)
}

func stampDestination(logical string, next HandlerFunc) HandlerFunc {
	return func(ctx context.Context, msg *Message) error {
		if msg != nil {
			msg.Destination = logical
		}
		return next(ctx, msg)
	}
}

func callProtectedChain(ctx context.Context, logger *slog.Logger, next HandlerFunc, msg *Message) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logPanic(logger, ctx, "subscribe middleware", r)
			err = panicToError("subscribe middleware", r)
		}
	}()
	return next(ctx, msg)
}

func callProtectedErrorHandler(ctx context.Context, logger *slog.Logger, eh ErrorHandler, msg *Message, cause error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			logPanic(logger, ctx, "error handler", r)
			err = panicToError("error handler", r)
		}
	}()
	return eh(ctx, msg, cause)
}

func safeIsolationCallback(logger *slog.Logger, cb SubscriptionErrorHandler, topic string, err error) {
	defer func() {
		if r := recover(); r != nil {
			logPanic(logger, context.Background(), "subscription isolation callback", r)
		}
	}()
	cb(topic, err)
}

func closeReceiverEntries(ctx context.Context, entries []subscriberEntry) error {
	var errs []error
	seen := make(map[uintptr]struct{}, len(entries))
	for _, e := range entries {
		if isTypedNil(e.recv) {
			continue
		}
		if id := instanceID(e.recv); id != 0 {
			if _, dup := seen[id]; dup {
				continue // 重复登记的同一实例只关闭一次
			}
			seen[id] = struct{}{}
		}
		if err := safeCloseReceiver(ctx, e.recv); err != nil {
			errs = append(errs, fmt.Errorf("messaging: close receiver for %s after construction failure: %w", e.topic, err))
		}
	}
	return joinErrors(errs)
}
