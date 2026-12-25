package eventbus

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// NewBus 返回一个基于给定 transport 的 Bus。
// transport 的所有权归调用方：Bus.Close 只关闭它自己建立的订阅，不关 transport。
func NewBus(tr Transport) Bus { return newBus(tr, false) }

// NewMemoryBus 返回一个进程内 Bus，自带内存 transport（Close 会一并关闭它）。
func NewMemoryBus() Bus { return newBus(newMemoryTransport(), true) }

type bus struct {
	tr   Transport
	owns bool

	mu     sync.Mutex
	topics map[string]*topicState
	closed bool
}

type topicState struct {
	sub     Subscription
	entries []*entry
}

type entry struct {
	h       HandlerFunc
	opts    subscribeOptions
	sem     chan struct{}
	wg      sync.WaitGroup
	removed atomic.Bool
}

func newBus(tr Transport, owns bool) *bus {
	return &bus{tr: tr, owns: owns, topics: make(map[string]*topicState)}
}

func (b *bus) Publish(ctx context.Context, topic string, raw *RawEvent, opts ...PublishOption) (string, error) {
	if raw == nil {
		return "", errors.New("eventbus: nil event")
	}

	var o publishOptions
	for _, fn := range opts {
		if fn != nil {
			fn.applyPublish(&o)
		}
	}

	ev := *raw // 拷贝：不改调用方传入的对象
	ev.Topic = topic
	if o.key != "" {
		ev.Key = o.key
	}
	if len(o.headers) > 0 {
		merged := make(map[string]string, len(ev.Headers)+len(o.headers))
		for k, v := range ev.Headers {
			merged[k] = v
		}
		for k, v := range o.headers {
			merged[k] = v
		}
		ev.Headers = merged
	}
	if ev.ID == "" {
		ev.ID = newID()
	}
	if ev.Time.IsZero() {
		ev.Time = time.Now()
	}

	if err := b.tr.Publish(ctx, &ev); err != nil {
		return "", err
	}
	return ev.ID, nil
}

func (b *bus) Subscribe(ctx context.Context, topic string, h HandlerFunc, opts ...SubscribeOption) (Subscription, error) {
	if h == nil {
		return nil, errors.New("eventbus: nil handler")
	}

	var o subscribeOptions
	for _, fn := range opts {
		if fn != nil {
			fn.applySubscribe(&o)
		}
	}

	e := &entry{h: h, opts: o}
	if o.maxInFlight > 0 {
		e.sem = make(chan struct{}, o.maxInFlight)
	}

	// 骨架实现：同一 topic 的多个 handler 共享一条 transport 订阅，进程内扇出。
	// transport.Subscribe 在持有 b.mu 时调用 —— 保证并发 Subscribe 不会重复建订阅；
	// 代价是订阅建立期间 Subscribe/Close 串行化（真实 broker 上可接受，正式实现可换 per-topic 创建锁）。
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.closed {
		return nil, errors.New("eventbus: bus closed")
	}

	ts := b.topics[topic]
	if ts == nil {
		ts = &topicState{}
		b.topics[topic] = ts
	}
	ts.entries = append(ts.entries, e)

	if ts.sub == nil {
		sub, err := b.tr.Subscribe(ctx, topic, b.dispatch(topic))
		if err != nil {
			ts.entries = removeEntry(ts.entries, e)
			if len(ts.entries) == 0 {
				delete(b.topics, topic)
			}
			return nil, fmt.Errorf("eventbus: subscribe %s: %w", topic, err)
		}
		ts.sub = sub
	}

	return &subscription{bus: b, topic: topic, entry: e}, nil
}

// dispatch 是交给 transport 的 handler：把一条消息扇出给该 topic 的全部 handler。
// 扇出是并发的 —— 一个 handler 失败不影响其他 handler 执行；
// 是否把失败当作"未确认"由 AutoAck 决定。
func (b *bus) dispatch(topic string) HandlerFunc {
	return func(ctx context.Context, raw *RawEvent) error {
		b.mu.Lock()
		var entries []*entry
		if ts := b.topics[topic]; ts != nil {
			entries = append(entries, ts.entries...)
		}
		b.mu.Unlock()

		var (
			mu   sync.Mutex
			errs []error
			wg   sync.WaitGroup
		)
		for _, e := range entries {
			if e.removed.Load() {
				continue
			}
			wg.Add(1)
			go func(e *entry) {
				defer wg.Done()
				if err := e.invoke(ctx, raw); err != nil {
					mu.Lock()
					errs = append(errs, err)
					mu.Unlock()
				}
			}(e)
		}
		wg.Wait()

		if len(errs) == 0 {
			return nil
		}
		return errors.Join(errs...)
	}
}

func (e *entry) invoke(ctx context.Context, raw *RawEvent) error {
	e.wg.Add(1)
	defer e.wg.Done()

	if e.sem != nil {
		select {
		case e.sem <- struct{}{}:
			defer func() { <-e.sem }()
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	err := Invoke(ctx, e.h, raw, InvokeOptions{
		Retry:          e.opts.retry,
		HandlerTimeout: e.opts.handlerTimeout,
	})
	if err != nil && e.opts.autoAck {
		return nil // AutoAck：失败也视为已确认
	}
	return err
}

func (b *bus) Close(ctx context.Context) error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true

	var subs []Subscription
	for _, ts := range b.topics {
		for _, e := range ts.entries {
			e.removed.Store(true)
		}
		if ts.sub != nil {
			subs = append(subs, ts.sub)
		}
	}
	b.topics = make(map[string]*topicState)
	b.mu.Unlock()

	var errs []error
	for _, sub := range subs {
		if err := sub.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	if b.owns {
		if err := b.tr.Close(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

type subscription struct {
	bus   *bus
	topic string
	entry *entry

	once sync.Once
	err  error
}

// Close 停止拉取新消息并等待该 handler 的在途调用结束（上界由 ctx 决定）。幂等。
func (s *subscription) Close(ctx context.Context) error {
	s.once.Do(func() {
		s.entry.removed.Store(true)

		s.bus.mu.Lock()
		var transportSub Subscription
		if ts := s.bus.topics[s.topic]; ts != nil {
			ts.entries = removeEntry(ts.entries, s.entry)
			if len(ts.entries) == 0 {
				transportSub = ts.sub
				ts.sub = nil
				delete(s.bus.topics, s.topic)
			}
		}
		s.bus.mu.Unlock()

		if transportSub != nil {
			if err := transportSub.Close(ctx); err != nil {
				s.err = err
			}
		}

		done := make(chan struct{})
		go func() {
			s.entry.wg.Wait()
			close(done)
		}()

		select {
		case <-done:
		case <-ctx.Done():
			if s.err == nil {
				s.err = fmt.Errorf("eventbus: waiting for in-flight handlers: %w", ctx.Err())
			}
		}
	})
	return s.err
}

func removeEntry(entries []*entry, target *entry) []*entry {
	out := entries[:0]
	for _, e := range entries {
		if e != target {
			out = append(out, e)
		}
	}
	return out
}

var idCounter atomic.Uint64

func newID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("%d-%d", time.Now().UnixNano(), idCounter.Add(1))
	}
	return hex.EncodeToString(b[:])
}
