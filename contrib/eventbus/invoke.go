package eventbus

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"
)

// HandlerFunc 是原始字节级的事件处理函数：返回 nil 表示本条处理成功，非 nil 表示失败。
// 没有 AutoAck/ContinueOnError 等隐式开关 —— 想忽略某类错误请在 handler 内显式判断并返回 nil。
type HandlerFunc func(ctx context.Context, e *RawEvent) error

// Middleware 包装 HandlerFunc（如日志、tracing、metrics），只作用于单次 handler 调用，不改变确认与重投规则。
// 约定实现里如需 recover panic 直接交给外层统一执行器即可，内层 panic 会被执行器统一捕获。
type Middleware func(next HandlerFunc) HandlerFunc

func chainMiddleware(h HandlerFunc, mws []Middleware) HandlerFunc {
	for i := len(mws) - 1; i >= 0; i-- {
		if mws[i] != nil {
			h = mws[i](h)
		}
	}
	return h
}

// errPanic 包装一次 handler panic（带堆栈）。
type panicFailure struct {
	val   any
	stack []byte
}

func (p *panicFailure) Error() string {
	return fmt.Sprintf("eventbus: handler panicked: %v\n%s", p.val, p.stack)
}

// callOnce 执行单次 handler 调用：
//   - 统一 recover panic（包括 timeout>0 时独立 goroutine 内的 panic）为 *panicFailure 错误；
//   - timeout > 0 时在独立 goroutine 执行并受 ctx 超时约束；超时返回 context.DeadlineExceeded（包裹说明）；
//   - timeout <= 0 时直接在当前 goroutine 调用（但仍 recover panic），不产生额外 goroutine。
func callOnce(ctx context.Context, timeout time.Duration, h HandlerFunc, ev *RawEvent) (err error) {
	if timeout <= 0 {
		defer func() {
			if r := recover(); r != nil {
				err = &panicFailure{val: r, stack: debug.Stack()}
			}
		}()
		return h(ctx, ev)
	}

	type result struct{ err error }
	done := make(chan result, 1)
	go func() {
		var r result
		defer func() {
			if p := recover(); p != nil {
				r.err = &panicFailure{val: p, stack: debug.Stack()}
			}
			done <- r
		}()
		r.err = h(ctx, ev)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case res := <-done:
		return res.err
	case <-timer.C:
		return fmt.Errorf("eventbus: handler timed out after %s: %w", timeout, context.DeadlineExceeded)
	case <-ctx.Done():
		return ctx.Err()
	}
}

// IsPanic 报告 err 是否由 handler panic 产生。
func IsPanic(err error) bool {
	var pf *panicFailure
	return errors.As(err, &pf)
}
