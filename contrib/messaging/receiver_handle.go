package messaging

import (
	"context"
	"sync"
)

// receiverHandle 包装一个 Receiver 的关闭，保证全路径恰好调用一次 Receiver.Close，错误只返回一次：
//   - 第一个调用者真正执行 Receiver.Close(ctx) 并拿到其错误（含 panic 转 error）；
//   - 后续调用者等待关闭完成（或自己的 ctx 到期）后返回 nil——错误由第一个调用者的返回通道上报一次，
//     避免 runner 与 Subscriptions 同时返回同一个关闭错误造成重复；
//   - 若第一个调用者一直未完成（如驱动违反 ctx 契约），后续调用者不会被无限期拖住，自己的 ctx 到期即返回。
type receiverHandle struct {
	recv Receiver

	mu      sync.Mutex
	closing bool
	started chan struct{} // 首个关闭发起时关闭
	done    chan struct{} // Receiver.Close 返回时关闭
	err     error         // 仅首个关闭者写入，close(done) 后对其他读者可见
}

func newReceiverHandle(recv Receiver) *receiverHandle {
	return &receiverHandle{
		recv:    recv,
		started: make(chan struct{}),
		done:    make(chan struct{}),
	}
}

func (h *receiverHandle) close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	h.mu.Lock()
	if h.closing {
		h.mu.Unlock()
		select {
		case <-h.done:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	h.closing = true
	close(h.started)
	h.mu.Unlock()

	err := safeCloseReceiver(ctx, h.recv)

	h.mu.Lock()
	h.err = err
	h.mu.Unlock()
	close(h.done)
	return err
}

func safeCloseReceiver(ctx context.Context, recv Receiver) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = panicToError("close receiver", r)
		}
	}()
	return recv.Close(ctx)
}
