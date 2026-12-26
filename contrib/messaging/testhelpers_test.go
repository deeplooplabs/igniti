package messaging_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"time"

	"github.com/deeplooplabs/igniti/contrib/messaging"
)

// quietLogger 返回静默日志器：默认 logger 已改为 slog.Default()，触发失败路径的测试需要静默时显式注入。
func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

type unitLike interface {
	Run(ctx context.Context) error
	Shutdown(ctx context.Context) error
}

type closerLike interface {
	Close(ctx context.Context) error
}

var (
	_ unitLike   = (*messaging.Subscriptions)(nil)
	_ closerLike = (*messaging.Publishers)(nil)
)

// fakeSender 实现 messaging.Sender。
type fakeSender struct {
	mu       sync.Mutex
	sent     []*messaging.Message
	sendFn   func(ctx context.Context, msgs ...*messaging.Message) error
	closes   int
	closeFn  func(ctx context.Context) error
	closeErr error
}

func (s *fakeSender) Send(ctx context.Context, msgs ...*messaging.Message) error {
	if s.sendFn != nil {
		if err := s.sendFn(ctx, msgs...); err != nil {
			return err
		}
	}
	s.mu.Lock()
	for _, m := range msgs {
		s.sent = append(s.sent, m.Clone())
	}
	s.mu.Unlock()
	return nil
}

func (s *fakeSender) Close(ctx context.Context) error {
	s.mu.Lock()
	s.closes++
	s.mu.Unlock()
	if s.closeFn != nil {
		return s.closeFn(ctx)
	}
	return s.closeErr
}

func (s *fakeSender) allSent() []*messaging.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*messaging.Message, len(s.sent))
	copy(out, s.sent)
	return out
}

func (s *fakeSender) closeCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closes
}

// fakeReceiver 严格符合 Receiver 契约的测试泵：
//   - Receive 返回无缓冲 msgCh 与缓冲 1 的 errCh，只由泵 goroutine 在退出路径先关 msgCh 再关 errCh；
//   - Close 先置 closing（之后 Ack 交给测试回调自行判断或 no-op）、取消泵 ctx 并在预算内等泵退出；
//   - 测试通过 pumpFn 定制投递（return 即模拟通道被意外关闭，也可向 errCh 写错误模拟驱动致命错误）。
type fakeReceiver struct {
	partitioned bool
	startErr    error
	nilStream   bool
	closeErr    error
	closeFn     func(ctx context.Context) error
	pumpFn      func(ctx context.Context, msgCh chan<- *messaging.Message, errCh chan<- error)

	mu      sync.Mutex
	started bool
	closed  bool
	closes  int
	events  []string
	msgCh   chan *messaging.Message
	cancel  context.CancelFunc
	done    chan struct{}
}

func newFakeReceiver(partitioned bool) *fakeReceiver {
	return &fakeReceiver{partitioned: partitioned}
}

func (r *fakeReceiver) Partitioned() bool { return r.partitioned }

func (r *fakeReceiver) Receive(ctx context.Context) (<-chan *messaging.Message, <-chan error, error) {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		mc, ec := newClosedPair()
		return mc, ec, nil
	}
	if r.startErr != nil {
		r.mu.Unlock()
		return nil, nil, r.startErr
	}
	r.started = true
	pumpCtx, cancel := context.WithCancel(ctx)
	r.cancel = cancel
	msgCh := make(chan *messaging.Message)
	errCh := make(chan error, 1)
	done := make(chan struct{})
	r.msgCh = msgCh
	r.done = done
	r.mu.Unlock()

	go func() {
		defer close(done)
		defer close(errCh)
		defer close(msgCh) // defer LIFO：先 close(msgCh)，再 close(errCh)，最后关 done
		if r.pumpFn != nil {
			r.pumpFn(pumpCtx, msgCh, errCh)
			return
		}
		<-pumpCtx.Done()
	}()

	if r.nilStream {
		// 模拟违反契约的驱动（正常驱动不会这么干；这里取消泵避免泄漏测试 goroutine）
		cancel()
		<-done
		return nil, nil, nil
	}
	return msgCh, errCh, nil
}

func (r *fakeReceiver) Close(ctx context.Context) error {
	r.mu.Lock()
	r.closes++
	r.closed = true
	r.events = append(r.events, "close")
	cancel := r.cancel
	done := r.done
	started := r.started
	r.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if r.closeFn != nil {
		return r.closeFn(ctx)
	}
	if !started || done == nil {
		return r.closeErr
	}
	select {
	case <-done:
		return r.closeErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *fakeReceiver) recordEvent(e string) {
	r.mu.Lock()
	r.events = append(r.events, e)
	r.mu.Unlock()
}

func (r *fakeReceiver) eventLog() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, len(r.events))
	copy(out, r.events)
	return out
}

func (r *fakeReceiver) push(ctx context.Context, m *messaging.Message) error {
	r.mu.Lock()
	ch := r.msgCh
	r.mu.Unlock()
	if ch == nil {
		return errors.New("receiver not started")
	}
	select {
	case ch <- m:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *fakeReceiver) closeCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.closes
}

func newClosedPair() (<-chan *messaging.Message, <-chan error) {
	mc := make(chan *messaging.Message)
	ec := make(chan error)
	close(mc)
	close(ec)
	return mc, ec
}

func mustSubscribe(t interface {
	Helper()
	Fatalf(string, ...any)
}, sm *messaging.Subscriptions, logical string, h messaging.HandlerFunc, opts ...messaging.SubscribeOption) {
	t.Helper()
	if err := sm.Subscribe(logical, h, opts...); err != nil {
		t.Fatalf("Subscribe(%q) failed: %v", logical, err)
	}
}

// startManager 在后台启动 sm.Run，返回结果通道（带缓冲 1，绝不泄漏）。
func startManager(ctx context.Context, sm *messaging.Subscriptions) <-chan error {
	ch := make(chan error, 1)
	go func() { ch <- sm.Run(ctx) }()
	return ch
}

func recvWithTimeout[T any](t interface {
	Fatalf(string, ...any)
	Helper()
}, ch <-chan T, timeout time.Duration, what string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(timeout):
		t.Fatalf("timed out waiting for %s after %s", what, timeout)
		var zero T
		return zero
	}
}
