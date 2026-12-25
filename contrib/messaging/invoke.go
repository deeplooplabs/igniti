package messaging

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

// panicFailure 包装一次 handler panic（带堆栈）。
type panicFailure struct {
	val   any
	stack []byte
}

func (p *panicFailure) Error() string {
	return fmt.Sprintf("messaging: handler panicked: %v\n%s", p.val, p.stack)
}

// errAbnormalHandlerExit 是投递循环预置的兜底错误：若某个 handler goroutine 没有把结果写回
// （唯一可能是 handler 调用了 runtime.Goexit —— 它不是 panic，recover 抓不到），按失败处理，
// 绝不把"没写回"误当成成功而确认消息。
var errAbnormalHandlerExit = errors.New("messaging: handler terminated without returning (runtime.Goexit)")

// callOnce 在当前 goroutine 同步执行一次 handler：
//   - 统一 recover panic 为 *panicFailure 错误；
//   - timeout > 0 时为本次调用派生带 deadline 的 ctx（handler 应尊重 ctx 并返回错误）。
//
// 框架**绝不**为了"超时"遗弃 handler goroutine：那会造成 goroutine 泄漏、同一条消息被并发重入，
// 以及 Subscription.Close 在 handler 仍在运行时提前返回。因此超时只负责取消 ctx，
// 调用方会一直等到 handler 真正返回；忽略 ctx 的 handler 会阻塞该流（关闭预算由调用方 ctx 决定）。
func callOnce(ctx context.Context, timeout time.Duration, h HandlerFunc, ev *RawEvent) (err error) {
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	defer func() {
		if r := recover(); r != nil {
			err = &panicFailure{val: r, stack: debug.Stack()}
		}
	}()
	return h(ctx, ev)
}

// IsPanic 报告 err 是否由 handler panic 产生。
func IsPanic(err error) bool {
	var pf *panicFailure
	return errors.As(err, &pf)
}
