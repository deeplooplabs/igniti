package eventbus

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

// defaultQueueSize 是每个内存订阅的缓冲队列长度。
const defaultQueueSize = 64

// NewMemoryTransport 返回一个进程内 transport。
//
// 内存 transport 没有 ack 语义：handler 错误不会重投（重试已经在 Invoke 里做过）。
// 需要"失败重投"请用真实 broker 的 transport。
func NewMemoryTransport() Transport { return newMemoryTransport() }

type memoryTransport struct {
	mu     sync.Mutex
	subs   map[string][]*memSub
	closed bool
}

func newMemoryTransport() *memoryTransport {
	return &memoryTransport{subs: make(map[string][]*memSub)}
}

func (t *memoryTransport) Publish(ctx context.Context, raw *RawEvent) error {
	if raw == nil {
		return errors.New("eventbus: nil event")
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return errors.New("eventbus: transport closed")
	}
	subs := append([]*memSub(nil), t.subs[raw.Topic]...)
	t.mu.Unlock()

	for _, s := range subs {
		select {
		case s.queue <- raw:
		case <-s.done:
			// 订阅已关闭，跳过
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (t *memoryTransport) Subscribe(ctx context.Context, topic string, h HandlerFunc) (Subscription, error) {
	if h == nil {
		return nil, errors.New("eventbus: nil handler")
	}

	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil, errors.New("eventbus: transport closed")
	}
	s := &memSub{
		topic: topic,
		h:     h,
		tr:    t,
		queue: make(chan *RawEvent, defaultQueueSize),
		done:  make(chan struct{}),
	}
	t.subs[topic] = append(t.subs[topic], s)
	t.mu.Unlock()

	s.wg.Add(1)
	go s.loop()
	return s, nil
}

func (t *memoryTransport) Close(ctx context.Context) error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	var subs []*memSub
	for _, list := range t.subs {
		subs = append(subs, list...)
	}
	t.subs = make(map[string][]*memSub)
	t.mu.Unlock()

	for _, s := range subs {
		s.stop()
	}

	done := make(chan struct{})
	go func() {
		for _, s := range subs {
			s.wg.Wait()
		}
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (t *memoryTransport) remove(target *memSub) {
	t.mu.Lock()
	defer t.mu.Unlock()

	list := t.subs[target.topic]
	for i, s := range list {
		if s == target {
			t.subs[target.topic] = append(list[:i], list[i+1:]...)
			break
		}
	}
	if len(t.subs[target.topic]) == 0 {
		delete(t.subs, target.topic)
	}
}

type memSub struct {
	topic  string
	h      HandlerFunc
	tr     *memoryTransport
	queue  chan *RawEvent
	done   chan struct{}
	closed atomic.Bool
	wg     sync.WaitGroup
}

func (s *memSub) loop() {
	defer s.wg.Done()
	for {
		select {
		case <-s.done:
			return
		case e := <-s.queue:
			// 内存 transport 没有 ack：dispatch 的错误由 Bus 层的 Invoke 已经处理过。
			_ = s.h(context.Background(), e)
		}
	}
}

func (s *memSub) Close(ctx context.Context) error {
	s.stop()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *memSub) stop() {
	if s.closed.CompareAndSwap(false, true) {
		close(s.done)
		s.tr.remove(s)
	}
}
