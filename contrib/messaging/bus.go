package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"
)

// subscribeCleanupTimeout 是 Subscribe 失败路径清理订阅句柄、以及父 ctx 取消时自动收尾的预算
// （避免在途 handler 卡住时永久阻塞）。
const subscribeCleanupTimeout = 5 * time.Second

// Bus 是消息总线：管理底层 Driver、共享消费流表与统一投递语义。
//
// Bus 一经 New 创建即可用，没有 Init / Start / 批量 pending 订阅阶段：
// Subscribe 同步建立订阅并返回 Subscription，Publish 同步交给 Driver 发送。
type Bus struct {
	driver Driver
	logger *slog.Logger
	opts   busOptions
	dlq    DeadLetterFunc

	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	streams   map[streamKey]*sharedStream
	nextID    uint64
	closed    bool
	closeOnce sync.Once
	closeDone chan struct{}
	closeErr  error
}

// New 用指定的底层驱动创建 Bus。driver 不可为 nil（nil 属于编程错误，直接 panic 提示尽早发现）。
// 内存总线请用 NewMemory() 或 New(NewMemoryDriver())。
//
// 默认 Bus **拥有** driver：Close(bus) 会连带关闭它。driver 由外部管理（多 Bus 共享、
// 或由上层 Closer 统一关闭）时，显式传 WithoutDriverOwnership()。
func New(driver Driver, opts ...Option) *Bus {
	if driver == nil {
		panic("messaging: New called with nil Driver (use NewMemory() for in-process bus)")
	}
	o := defaultBusOptions()
	for _, fn := range opts {
		if fn != nil {
			fn(&o)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Bus{
		driver:    driver,
		logger:    o.logger,
		opts:      o,
		dlq:       o.deadLetter,
		ctx:       ctx,
		cancel:    cancel,
		streams:   make(map[streamKey]*sharedStream),
		closeDone: make(chan struct{}),
	}
}

// NewMemory 创建一个使用内置内存驱动的进程内总线（便于本地开发与测试，语义与跨进程后端一致）。
func NewMemory(opts ...Option) *Bus {
	return New(NewMemoryDriver(), opts...)
}

func (b *Bus) resolveTopic(logical string) string {
	if p, ok := b.opts.topicMapping[logical]; ok && p != "" {
		return p
	}
	return logical
}

func (b *Bus) isClosed() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.closed
}

// Publish 将原始字节事件发布到逻辑 topic（物理 topic 由 Bus 的 topicMapping 解析，未配置则同名）。
// ev.ID 为空时自动生成 UUID v4 并写入 HeaderID；返回最终消息 ID。不会修改传入的 ev。
func (b *Bus) Publish(ctx context.Context, topic string, ev *RawEvent, opts ...PublishOption) (string, error) {
	if ctx == nil {
		return "", errors.New("messaging: nil context")
	}
	if topic == "" {
		return "", ErrInvalidTopic
	}
	if ev == nil {
		return "", errors.New("messaging: nil RawEvent")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if b.isClosed() {
		return "", ErrClosed
	}

	po := publishOptions{}
	for _, fn := range opts {
		if fn != nil {
			fn(&po)
		}
	}

	c := ev.Clone()
	if po.key != "" {
		c.Key = po.key
	}
	if len(po.headers) > 0 {
		if c.Headers == nil {
			c.Headers = make(map[string]string, len(po.headers))
		}
		for k, v := range po.headers {
			c.Headers[k] = v
		}
	}
	if c.ID == "" {
		if id := c.Header(HeaderID); id != "" {
			c.ID = id
		} else {
			c.ID = newID()
		}
	}
	if c.Headers == nil {
		c.Headers = make(map[string]string, 2)
	}
	c.Headers[HeaderID] = c.ID
	if _, exists := c.Headers[HeaderLogicalTopic]; !exists {
		c.Headers[HeaderLogicalTopic] = topic
	}
	if c.Timestamp.IsZero() {
		c.Timestamp = time.Now()
	}
	c.Topic = b.resolveTopic(topic) // 逻辑名参数为准，物理名写入线上信封

	if err := b.driver.Publish(ctx, c.Topic, *c); err != nil {
		return "", fmt.Errorf("messaging: publish topic %q: %w", topic, err)
	}
	return c.ID, nil
}

// Subscribe 订阅逻辑 topic 并同步返回 Subscription。
//
// 生命周期与共享规则：
//   - (物理 topic, Group) 相同的多个 Subscribe 共享底层一条消费流并在进程内扇出；流级参数
//     （Members / MaxRedeliveries / RedeliveryBackoff）必须一致，不一致当场返回 ErrStreamConfigConflict。
//   - 两个不同逻辑 topic 映射到同一物理 topic 且同 Group 时返回 ErrTopicMappingConflict
//     （它们会争抢同一个消费组，语义无法自洽）。
//   - 不同 Group 各自拥有独立底层流（消费组间广播，同组内跨进程竞争消费由 Driver 保证）。
//   - 传入 ctx 取消时自动关闭该订阅句柄；也可显式调用返回的 Subscription.Close(ctx)。
//   - Bus 层绝不自动拼接消费组名：Group 就是传给 broker 的原样字符串。
func (b *Bus) Subscribe(ctx context.Context, topic string, h HandlerFunc, opts ...SubscribeOption) (Subscription, error) {
	if ctx == nil {
		return nil, errors.New("messaging: nil context")
	}
	if topic == "" {
		return nil, ErrInvalidTopic
	}
	if h == nil {
		return nil, ErrNilHandler
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	so := defaultSubscribeOptions()
	for _, fn := range opts {
		if fn != nil {
			fn(&so)
		}
	}
	group := so.group
	if group == "" {
		group = DefaultGroup
	}
	spec := so.spec()
	physical := b.resolveTopic(topic)
	key := streamKey{physical: physical, group: group}

	// handler 视角拿到的是逻辑 topic 的 RawEvent（由 deliver 负责设置 Topic）
	finalFn := chainMiddleware(h, append(append([]Middleware{}, b.opts.middlewares...), so.h.middlewares...))

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrClosed
	}
	b.nextID++
	id := b.nextID

	sh, exists := b.streams[key]
	if exists {
		if sh.spec != spec {
			existing := sh.spec
			b.mu.Unlock()
			return nil, fmt.Errorf("%w (topic %q, group %q): %s", ErrStreamConfigConflict, topic, group, existing.diff(spec))
		}
		entry, err := sh.addHandler(id, topic, finalFn, so.h)
		switch {
		case err == nil:
			sub := newSubscription(b, sh, entry, ctx)
			b.mu.Unlock()
			return sub, nil
		case errors.Is(err, errStreamClosing):
			// 极端并发：流恰好正在退出，从 map 移除后按新流重建
			delete(b.streams, key)
			sh = nil
		default:
			b.mu.Unlock()
			return nil, err
		}
	}

	sh = newSharedStream(b, key, spec, topic)
	entry, err := sh.addHandler(id, topic, finalFn, so.h)
	if err != nil {
		b.mu.Unlock()
		return nil, err
	}
	b.streams[key] = sh
	b.mu.Unlock()

	// 在 Bus 锁外启动底层 Consume，并等待驱动完成内部初始化（ready 信号）或流异常退出。
	go sh.run()

	sub := newSubscription(b, sh, entry, ctx)

	select {
	case <-sh.ready:
		// ready 之后仍要确认流没有在同一瞬间异常退出，避免返回已死流上的订阅
		select {
		case <-sh.done:
			return nil, b.subscribeFailed(sub, sh, topic)
		default:
		}
		return sub, nil
	case <-sh.done:
		// 流在初始化阶段就退出了
		return nil, b.subscribeFailed(sub, sh, topic)
	case <-ctx.Done():
		closeQuietly(sub)
		return nil, ctx.Err()
	case <-b.ctx.Done():
		closeQuietly(sub)
		return nil, ErrClosed
	}
}

// subscribeFailed 清理初始化阶段就失败的订阅并构造错误。
func (b *Bus) subscribeFailed(sub Subscription, sh *sharedStream, topic string) error {
	closeQuietly(sub)
	err := sh.exitErr
	if err == nil {
		err = errors.New("messaging: stream closed during subscribe")
	}
	return fmt.Errorf("messaging: subscribe topic %q failed to start: %w", topic, err)
}

// closeQuietly 在有界预算内关闭订阅句柄（失败路径清理，绝不永久阻塞）。
func closeQuietly(sub Subscription) {
	cctx, cancel := context.WithTimeout(context.Background(), subscribeCleanupTimeout)
	defer cancel()
	_ = sub.Close(cctx)
}

func (b *Bus) removeStream(key streamKey, sh *sharedStream) {
	b.mu.Lock()
	if cur, ok := b.streams[key]; ok && cur == sh {
		delete(b.streams, key)
	}
	b.mu.Unlock()
}

// Close 关闭 Bus：先停止所有共享流（取消拉取并等在途退出），再关闭它拥有的底层 Driver。
// 幂等；并发调用只有一个执行关闭。若构造时传了 WithoutDriverOwnership()，Driver 不会被关闭。
func (b *Bus) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	b.closeOnce.Do(func() {
		go func() {
			defer close(b.closeDone)
			b.closeErr = b.closeAll(ctx)
		}()
	})
	select {
	case <-b.closeDone:
		return b.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *Bus) closeAll(waitCtx context.Context) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		// closeOnce 保证只进一次；这里只是防御
		return nil
	}
	b.closed = true
	streams := make([]*sharedStream, 0, len(b.streams))
	for _, sh := range b.streams {
		streams = append(streams, sh)
	}
	b.mu.Unlock()

	// 取消 Bus 根 ctx：Subscribe 的等待路径据此感知 Bus 已关闭（流的 ctx 是 WithoutCancel(b.ctx) 派生，
	// 不会被它取消，流关闭由下面的 beginClose 负责）。
	b.cancel()
	for _, sh := range streams {
		sh.beginClose()
	}

	// 在预算内等待所有流退出（close(waitCtx) 的 done 全部关闭）
	var errs []error
	if len(streams) > 0 {
		allDone := make(chan struct{})
		go func() {
			for _, sh := range streams {
				<-sh.done
			}
			close(allDone)
		}()
		select {
		case <-allDone:
		case <-waitCtx.Done():
			errs = append(errs, fmt.Errorf("messaging: close timed out waiting for streams: %w", waitCtx.Err()))
		}
	}

	if !b.opts.ownsDriver {
		return errors.Join(errs...)
	}

	// 关闭底层 Driver：即使 waitCtx 超时也要尽力释放网络连接（给 3s 兜底预算）
	dctx := waitCtx
	if dctx.Err() != nil {
		var cancel context.CancelFunc
		dctx, cancel = context.WithTimeout(context.WithoutCancel(waitCtx), 3*time.Second)
		defer cancel()
	}
	if err := b.driver.Close(dctx); err != nil && !errors.Is(err, ErrClosed) {
		errs = append(errs, fmt.Errorf("messaging: close driver: %w", err))
	}
	return errors.Join(errs...)
}

// publishDLQ 执行死信发送：最多尝试 3 次，使用独立短预算（不受单次投递 ctx 取消影响）。
// 若 Bus 已关闭（driver.Close 已执行）则返回 ErrClosed。
func (b *Bus) publishDLQ(fn DeadLetterFunc, msg *RawEvent, cause error, streamCtx context.Context) error {
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		if streamCtx.Err() != nil {
			return streamCtx.Err()
		}
		if b.isClosed() {
			return ErrClosed
		}
		dctx, cancel := context.WithTimeout(context.WithoutCancel(streamCtx), 3*time.Second)
		lastErr = safeDLQ(dctx, fn, msg, cause)
		cancel()
		if lastErr == nil {
			return nil
		}
		if attempt < 2 && !sleepContext(streamCtx, 200*time.Millisecond) {
			return streamCtx.Err()
		}
	}
	return lastErr
}

func safeDLQ(ctx context.Context, fn DeadLetterFunc, msg *RawEvent, cause error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("messaging: DLQ func panicked: %v", r)
		}
	}()
	return fn(ctx, msg.Clone(), cause)
}

// Subscription 是一次 Subscribe 返回的订阅句柄。
type Subscription interface {
	// Close 停止向本 handler 投递新消息并等待当前在途 handler 返回（预算由 ctx 决定）。
	// 幂等；若第一次因 ctx 超时返回，可用新的 ctx 再次调用以继续等待在途收尾。
	// 若该句柄是共享流的最后一个订阅者，底层消费流也会随之关闭。
	Close(ctx context.Context) error
	// Done 在本句柄关闭（Close 完成）或所属底层流终止时关闭。
	Done() <-chan struct{}
	// Err 返回导致本订阅终止的意外错误：
	// 底层流异常退出先于本句柄关闭完成时为非 nil；本句柄先正常 Close 完成则为 nil
	// （此后流再异常退出也不改写本值）。
	Err() error
}

type subscription struct {
	stream *sharedStream
	entry  *handlerEntry

	done     chan struct{}
	doneOnce sync.Once

	mu  sync.Mutex
	err error

	closeOnce sync.Once
	waitOnce  sync.Once
	waitDone  chan struct{}
	stopCtx   func() bool
}

func newSubscription(b *Bus, sh *sharedStream, entry *handlerEntry, parentCtx context.Context) *subscription {
	s := &subscription{
		stream: sh,
		entry:  entry,
		done:   make(chan struct{}),
	}

	// 底层流退出时关闭句柄 Done（零常驻 goroutine：context.AfterFunc）。
	// 故意**不**在 beginClose 里注销它：若流已异常退出而本句柄恰好同时被关闭，
	// 注销会让错误丢失（随后被 markDone(nil) 覆盖），应用将不会异常关停。
	// markDone 由 doneOnce 保护（先到者生效）；流退出时 exitCtx 一定会被取消，因此不会泄漏。
	context.AfterFunc(sh.exitCtx, func() {
		s.markDone(sh.exitErr)
	})
	// 调用方传入的 ctx 取消时自动关闭本订阅句柄（给在途收尾最多 subscribeCleanupTimeout）
	s.stopCtx = context.AfterFunc(parentCtx, func() {
		cctx, cancel := context.WithTimeout(context.Background(), subscribeCleanupTimeout)
		defer cancel()
		_ = s.Close(cctx)
	})
	return s
}

func (s *subscription) markDone(err error) {
	s.doneOnce.Do(func() {
		s.mu.Lock()
		s.err = err
		s.mu.Unlock()
		close(s.done)
	})
}

func (s *subscription) beginClose() {
	if s.stopCtx != nil {
		s.stopCtx()
	}
	lastOne, _ := s.stream.removeHandler(s.entry.id)
	if lastOne {
		// 本句柄是共享流最后一个订阅者：触发底层流关闭（流退出时会统一等待并 close(sh.done)）。
		// 注意：beginClose 不等待共享流其他部分，仅取消 ctx 让 driver 停止拉取。
		s.stream.beginClose()
	}
}

func (s *subscription) waitInFlight(ctx context.Context) error {
	s.waitOnce.Do(func() {
		s.waitDone = make(chan struct{})
		go func() {
			s.entry.wg.Wait()
			close(s.waitDone)
			s.markDone(nil)
		}()
	})
	select {
	case <-s.waitDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *subscription) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.closeOnce.Do(s.beginClose)
	return s.waitInFlight(ctx)
}

func (s *subscription) Done() <-chan struct{} { return s.done }

func (s *subscription) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// SubUnit 将 Subscription 适配为具有 Run/Shutdown 的结构（结构化满足 ignite.Unit，不 import 核心）。
type SubUnit struct {
	sub Subscription
}

// SubscriptionUnit 包装 Subscription 供框架监督：
// Run 阻塞直到订阅关闭或 ctx 取消（若底层流因错误意外终止，返回该错误触发应用异常关停）；
// Shutdown 在预算内 Close 订阅（停止拉新并等在途 handler）。
func SubscriptionUnit(sub Subscription) *SubUnit {
	return &SubUnit{sub: sub}
}

func (u *SubUnit) Run(ctx context.Context) error {
	if u == nil || u.sub == nil {
		return errors.New("messaging: SubscriptionUnit with nil Subscription")
	}
	select {
	case <-u.sub.Done():
		if err := u.sub.Err(); err != nil && ctx.Err() == nil {
			return err
		}
		return nil
	case <-ctx.Done():
		return nil
	}
}

func (u *SubUnit) Shutdown(ctx context.Context) error {
	if u == nil || u.sub == nil {
		return nil
	}
	return u.sub.Close(ctx)
}
