package client

import (
	"context"
	"errors"
	"math"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

// ErrCircuitOpen is returned as an Unavailable gRPC error when the breaker
// rejects an RPC.
var ErrCircuitOpen = errors.New("grpc/client: circuit breaker is open")

// RetryPolicy controls bounded retries for unary RPCs marked with RetrySafe.
// MaxAttempts includes the initial attempt. A nil RetryableCodes slice selects
// codes.Unavailable; a non-nil slice replaces that default.
type RetryPolicy struct {
	MaxAttempts    int
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	Multiplier     float64
	RetryableCodes []codes.Code
}

// CircuitBreakerPolicy configures an opt-in breaker for an interceptor. The
// breaker is local to that interceptor and permits one half-open probe.
type CircuitBreakerPolicy struct {
	FailureThreshold int
	OpenDuration     time.Duration
}

// Config configures a unary interceptor. Nil policies disable their behavior.
type Config struct {
	Retry          *RetryPolicy
	CircuitBreaker *CircuitBreakerPolicy
}

// RetrySafe returns a child context declaring that this unary RPC can be
// replayed. The caller must ensure duplicate execution is safe, for example by
// using a server-side idempotency key. This marker does not affect stream RPCs.
func RetrySafe(ctx context.Context) context.Context {
	return context.WithValue(ctx, retrySafeKey{}, true)
}

// NewUnaryInterceptor validates cfg and returns a single interceptor with a
// fixed order: the breaker surrounds the retry loop, so it observes one logical
// RPC result rather than each attempt. A nil policy leaves that behavior off.
func NewUnaryInterceptor(cfg Config) (grpc.UnaryClientInterceptor, error) {
	var retry *RetryPolicy
	if cfg.Retry != nil {
		normalized, err := normalizeRetryPolicy(*cfg.Retry)
		if err != nil {
			return nil, err
		}
		retry = &normalized
	}

	var breaker *CircuitBreakerPolicy
	if cfg.CircuitBreaker != nil {
		if cfg.CircuitBreaker.FailureThreshold < 1 {
			return nil, errors.New("grpc/client: circuit breaker FailureThreshold must be at least 1")
		}
		if cfg.CircuitBreaker.OpenDuration <= 0 {
			return nil, errors.New("grpc/client: circuit breaker OpenDuration must be positive")
		}
		copy := *cfg.CircuitBreaker
		breaker = &copy
	}
	if retry == nil && breaker == nil {
		return nil, errors.New("grpc/client: configure retry, circuit breaker, or both")
	}

	var invoke grpc.UnaryClientInterceptor
	if retry != nil {
		invoke = retryInterceptor(*retry)
	}
	if breaker != nil {
		state := newCircuitBreaker(*breaker)
		inner := invoke
		invoke = func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
			permit, ok := state.allow(time.Now())
			if !ok {
				return circuitOpenError{}
			}
			call := invoker
			if inner != nil {
				call = func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, callOpts ...grpc.CallOption) error {
					return inner(ctx, method, req, reply, cc, invoker, callOpts...)
				}
			}
			err := call(ctx, method, req, reply, cc, callOpts...)
			state.complete(permit, isBreakerFailure(ctx, err), time.Now())
			return err
		}
	}
	return invoke, nil
}

func normalizeRetryPolicy(policy RetryPolicy) (RetryPolicy, error) {
	if policy.MaxAttempts < 1 {
		return RetryPolicy{}, errors.New("grpc/client: retry MaxAttempts must be at least 1")
	}
	if policy.InitialBackoff == 0 {
		policy.InitialBackoff = 100 * time.Millisecond
	}
	if policy.MaxBackoff == 0 {
		policy.MaxBackoff = 2 * time.Second
	}
	if policy.Multiplier == 0 {
		policy.Multiplier = 2
	}
	if policy.InitialBackoff < 0 || policy.MaxBackoff < policy.InitialBackoff {
		return RetryPolicy{}, errors.New("grpc/client: retry backoffs must be non-negative and MaxBackoff must be >= InitialBackoff")
	}
	if math.IsNaN(policy.Multiplier) || math.IsInf(policy.Multiplier, 0) || policy.Multiplier < 1 {
		return RetryPolicy{}, errors.New("grpc/client: retry Multiplier must be finite and >= 1")
	}
	if policy.RetryableCodes == nil {
		policy.RetryableCodes = []codes.Code{codes.Unavailable}
	} else {
		policy.RetryableCodes = append([]codes.Code{}, policy.RetryableCodes...)
	}
	for _, code := range policy.RetryableCodes {
		if code < codes.OK || code > codes.Unauthenticated {
			return RetryPolicy{}, errors.New("grpc/client: retry status codes are invalid")
		}
	}
	return policy, nil
}
