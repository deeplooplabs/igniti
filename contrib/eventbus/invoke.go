package eventbus

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"
)

// InvokeOptions 是投递语义参数。
type InvokeOptions struct {
	Retry          Retry
	HandlerTimeout time.Duration
}

type panicError struct {
	value any
	stack []byte
}

func (p *panicError) Error() string {
	return fmt.Sprintf("handler panicked: %v\n%s", p.value, p.stack)
}

// Invoke 是投递语义的唯一执行点：重试退避、handler 超时、panic 终态。
// 内存 Bus 与 Kafka Bus 共享同一套语义 —— 行为确定且唯一归属。
//
// panic 是终态失败，不重试；普通错误按 Retry 重试。
func Invoke(ctx context.Context, h HandlerFunc, e *RawEvent, o InvokeOptions) error {
	attempts := o.Retry.MaxRetries + 1
	if attempts < 1 {
		attempts = 1
	}

	var last error
	for i := 0; i < attempts; i++ {
		if err := ctx.Err(); err != nil {
			return err
		}

		err, terminal := callHandler(ctx, h, e, o.HandlerTimeout)
		if err == nil {
			return nil
		}
		last = err
		if terminal {
			return err // panic 不重试
		}
		if i == attempts-1 {
			break
		}

		if o.Retry.Backoff > 0 {
			timer := time.NewTimer(o.Retry.Backoff)
			select {
			case <-timer.C:
			case <-ctx.Done():
				timer.Stop()
				return ctx.Err()
			}
			timer.Stop()
		}
	}
	return last
}

func callHandler(ctx context.Context, h HandlerFunc, e *RawEvent, timeout time.Duration) (error, bool) {
	if timeout <= 0 {
		err := safeHandle(h, ctx, e)
		return err, isPanic(err)
	}

	hctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	done := make(chan error, 1)
	go func() { done <- safeHandle(h, hctx, e) }()

	select {
	case err := <-done:
		return err, isPanic(err)
	case <-hctx.Done():
		// 超时的 handler goroutine 会继续跑完（无法强杀），这是超时语义的固有代价。
		return fmt.Errorf("handler timeout after %s: %w", timeout, hctx.Err()), false
	}
}

func safeHandle(h HandlerFunc, ctx context.Context, e *RawEvent) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &panicError{value: r, stack: debug.Stack()}
		}
	}()
	return h(ctx, e)
}

func isPanic(err error) bool {
	var p *panicError
	return errors.As(err, &p)
}
