package client

import (
	"context"
	"errors"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRetryRequiresPolicyAndRequestMarker(t *testing.T) {
	interceptor, err := NewUnaryInterceptor(Config{Retry: &RetryPolicy{
		MaxAttempts:    3,
		InitialBackoff: time.Nanosecond,
		MaxBackoff:     time.Nanosecond,
		Multiplier:     1,
	}})
	if err != nil {
		t.Fatal(err)
	}

	attempts := 0
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		attempts++
		if attempts == 1 {
			return status.Error(codes.Unavailable, "temporary")
		}
		return nil
	}
	err = interceptor(context.Background(), "/example.Service/Call", nil, nil, nil, invoker)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("unmarked RPC error = %v, want Unavailable", err)
	}
	if attempts != 1 {
		t.Fatalf("unmarked RPC attempts = %d, want 1", attempts)
	}

	attempts = 0
	if err := interceptor(RetrySafe(context.Background()), "/example.Service/Call", nil, nil, nil, invoker); err != nil {
		t.Fatal(err)
	}
	if attempts != 2 {
		t.Fatalf("marked RPC attempts = %d, want 2", attempts)
	}
}

func TestRetryStopsAtMaxAttemptsAndContextCancellation(t *testing.T) {
	interceptor, err := NewUnaryInterceptor(Config{Retry: &RetryPolicy{
		MaxAttempts:    2,
		InitialBackoff: time.Nanosecond,
		MaxBackoff:     time.Nanosecond,
		Multiplier:     1,
	}})
	if err != nil {
		t.Fatal(err)
	}
	attempts := 0
	invoker := func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		attempts++
		if err := ctx.Err(); err != nil {
			return err
		}
		return status.Error(codes.Unavailable, "temporary")
	}
	err = interceptor(RetrySafe(context.Background()), "/example.Service/Call", nil, nil, nil, invoker)
	if status.Code(err) != codes.Unavailable || attempts != 2 {
		t.Fatalf("result = %v, attempts = %d; want Unavailable after 2 attempts", err, attempts)
	}

	ctx, cancel := context.WithCancel(RetrySafe(context.Background()))
	cancel()
	attempts = 0
	err = interceptor(ctx, "/example.Service/Call", nil, nil, nil, invoker)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled RPC error = %v, want context.Canceled", err)
	}
	if status.Code(err) != codes.Canceled {
		t.Fatalf("canceled RPC status = %v, want codes.Canceled", status.Code(err))
	}
	if attempts != 1 {
		t.Fatalf("canceled RPC attempts = %d, want 1", attempts)
	}
}

func TestBreakerOpensAfterLogicalCall(t *testing.T) {
	interceptor, err := NewUnaryInterceptor(Config{
		Retry:          &RetryPolicy{MaxAttempts: 2, InitialBackoff: time.Nanosecond, MaxBackoff: time.Nanosecond, Multiplier: 1},
		CircuitBreaker: &CircuitBreakerPolicy{FailureThreshold: 1, OpenDuration: time.Hour},
	})
	if err != nil {
		t.Fatal(err)
	}
	attempts := 0
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		attempts++
		if attempts == 1 {
			return status.Error(codes.Unavailable, "temporary")
		}
		return nil
	}
	if err := interceptor(RetrySafe(context.Background()), "/example.Service/Call", nil, nil, nil, invoker); err != nil {
		t.Fatalf("first logical RPC = %v, want retry success", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts after successful retry = %d, want 2", attempts)
	}
	if err := interceptor(context.Background(), "/example.Service/Call", nil, nil, nil, invoker); err != nil {
		t.Fatalf("breaker counted an intermediate retry failure: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("attempts after second logical RPC = %d, want 3", attempts)
	}
}

func TestBreakerOpenErrorIsDetectable(t *testing.T) {
	interceptor, err := NewUnaryInterceptor(Config{CircuitBreaker: &CircuitBreakerPolicy{
		FailureThreshold: 1,
		OpenDuration:     time.Hour,
	}})
	if err != nil {
		t.Fatal(err)
	}
	attempts := 0
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
		attempts++
		return status.Error(codes.Unavailable, "down")
	}
	_ = interceptor(context.Background(), "/example.Service/Call", nil, nil, nil, invoker)
	err = interceptor(context.Background(), "/example.Service/Call", nil, nil, nil, invoker)
	if !errors.Is(err, ErrCircuitOpen) || status.Code(err) != codes.Unavailable {
		t.Fatalf("open breaker error = %v; want ErrCircuitOpen and Unavailable", err)
	}
	if attempts != 1 {
		t.Fatalf("invoker attempts = %d, want 1", attempts)
	}
}

func TestHalfOpenAllowsOneProbeAndClosesOnSuccess(t *testing.T) {
	breaker := newCircuitBreaker(CircuitBreakerPolicy{FailureThreshold: 1, OpenDuration: time.Second})
	now := time.Unix(100, 0)
	permit, ok := breaker.allow(now)
	if !ok {
		t.Fatal("closed breaker rejected a call")
	}
	breaker.complete(permit, true, now)
	if _, ok := breaker.allow(now.Add(time.Second - time.Nanosecond)); ok {
		t.Fatal("open breaker allowed a call before timeout")
	}
	probe, ok := breaker.allow(now.Add(time.Second))
	if !ok || !probe.halfOpen {
		t.Fatal("breaker did not allow a half-open probe")
	}
	if _, ok := breaker.allow(now.Add(time.Second)); ok {
		t.Fatal("breaker allowed more than one half-open probe")
	}
	breaker.complete(probe, false, now.Add(time.Second))
	after, ok := breaker.allow(now.Add(time.Second))
	if !ok {
		t.Fatal("successful probe did not close breaker")
	}
	if after.halfOpen {
		t.Fatal("breaker still half-open after successful probe")
	}
}

func TestNewUnaryInterceptorRejectsInvalidConfig(t *testing.T) {
	if _, err := NewUnaryInterceptor(Config{}); err == nil {
		t.Fatal("empty config error = nil")
	}
	if _, err := NewUnaryInterceptor(Config{Retry: &RetryPolicy{MaxAttempts: 0}}); err == nil {
		t.Fatal("zero attempts error = nil")
	}
	if _, err := NewUnaryInterceptor(Config{CircuitBreaker: &CircuitBreakerPolicy{FailureThreshold: 1}}); err == nil {
		t.Fatal("zero open duration error = nil")
	}
}
