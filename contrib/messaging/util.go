package messaging

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"runtime/debug"
	"time"
)

const (
	// defaultConstructorCleanupTimeout 是构造函数校验失败、代为清理已接管句柄时的有界预算。
	defaultConstructorCleanupTimeout = 10 * time.Second
)

func joinErrors(errs []error) error {
	switch len(errs) {
	case 0:
		return nil
	case 1:
		return errs[0]
	default:
		return errors.Join(errs...)
	}
}

// instanceID 返回句柄底层指针的标识，用于检测"同一实例被登记到多个 TopicMapping"。
// 非指针形态的实现返回 0（不参与去重检查）。
func instanceID(v any) uintptr {
	if v == nil {
		return 0
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Chan, reflect.Map, reflect.Func, reflect.UnsafePointer:
		if rv.IsNil() {
			return 0
		}
		return rv.Pointer()
	default:
		return 0
	}
}

// isTypedNil 检查接口值是否为"非 nil 接口包裹 nil 指针"，避免构造期放过运行期空指针崩溃。
func isTypedNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Chan, reflect.Map, reflect.Func, reflect.Interface, reflect.Slice:
		return rv.IsNil()
	default:
		return false
	}
}

// panicToError 把 panic 值转为精简错误（不带堆栈，避免 DLQ 把几 KB 堆栈写进 header）。
func panicToError(where string, r any) error {
	return fmt.Errorf("messaging: panic in %s: %v", where, r)
}

func logPanic(logger *slog.Logger, ctx context.Context, where string, r any) {
	if logger == nil {
		return
	}
	logger.ErrorContext(ctx, "messaging: recovered panic",
		slog.String("where", where),
		slog.Any("panic", r),
		slog.String("stack", string(debug.Stack())))
}

// safeHandler 在最内层包裹用户业务 handler：panic 转为普通 error 返回，
// 使内层外的 Retry 中间件能像对待普通瞬时错误一样重试它；同时保证不遗漏栈日志。
func safeHandler(logger *slog.Logger, h HandlerFunc) HandlerFunc {
	return func(ctx context.Context, msg *Message) (err error) {
		defer func() {
			if r := recover(); r != nil {
				logPanic(logger, ctx, "message handler", r)
				err = panicToError("message handler", r)
			}
		}()
		return h(ctx, msg)
	}
}
