package client

import (
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type retrySafeKey struct{}

func retryInterceptor(policy RetryPolicy) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
		if ctx.Value(retrySafeKey{}) != true || policy.MaxAttempts <= 1 {
			return invoker(ctx, method, req, reply, cc, callOpts...)
		}
		for attempt := 1; ; attempt++ {
			err := invoker(ctx, method, req, reply, cc, callOpts...)
			if ctx.Err() != nil {
				// 调用方已取消/超时：无论 invoker 返回什么形状，统一为
				// Canceled/DeadlineExceeded status（与原生 gRPC 同形），并保留
				// errors.Is(err, context.Canceled/DeadlineExceeded) 判定。
				return ctxError{ctx.Err()}
			}
			if attempt >= policy.MaxAttempts || !retryableCode(err, policy.RetryableCodes) {
				return err
			}
			if !wait(ctx, backoff(policy, attempt)) || ctx.Err() != nil {
				return ctxError{ctx.Err()}
			}
		}
	}
}

// ctxError 同时满足 gRPC 的 GRPCStatus（status.Code 得到 Canceled/DeadlineExceeded）
// 与 errors.Is 的 Unwrap 链（得到底层 context 错误）。
type ctxError struct{ err error }

func (e ctxError) Error() string              { return e.err.Error() }
func (e ctxError) Unwrap() error              { return e.err }
func (e ctxError) GRPCStatus() *status.Status { return status.FromContextError(e.err) }

func retryableCode(err error, retryable []codes.Code) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	return slices.Contains(retryable, status.Code(err))
}

func backoff(policy RetryPolicy, retryNumber int) time.Duration {
	delay := policy.InitialBackoff
	for i := 1; i < retryNumber && delay < policy.MaxBackoff; i++ {
		next := float64(delay) * policy.Multiplier
		if next >= float64(policy.MaxBackoff) {
			return policy.MaxBackoff
		}
		delay = time.Duration(next)
	}
	if delay > policy.MaxBackoff {
		return policy.MaxBackoff
	}
	return delay
}

func wait(ctx context.Context, delay time.Duration) bool {
	if delay <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
