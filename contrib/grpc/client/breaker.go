package client

import (
	"context"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type breakerState uint8

const (
	breakerClosed breakerState = iota
	breakerOpen
	breakerHalfOpen
)

type breakerPermit struct {
	generation uint64
	halfOpen   bool
}

type circuitBreaker struct {
	mu               sync.Mutex
	state            breakerState
	failures         int
	openUntil        time.Time
	openDuration     time.Duration
	failureThreshold int
	halfOpenInFlight bool
	generation       uint64
}

func newCircuitBreaker(policy CircuitBreakerPolicy) *circuitBreaker {
	return &circuitBreaker{openDuration: policy.OpenDuration, failureThreshold: policy.FailureThreshold}
}

func (b *circuitBreaker) allow(now time.Time) (breakerPermit, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.state == breakerOpen {
		if now.Before(b.openUntil) {
			return breakerPermit{}, false
		}
		b.state = breakerHalfOpen
		b.halfOpenInFlight = false
		b.generation++
	}
	if b.state == breakerHalfOpen {
		if b.halfOpenInFlight {
			return breakerPermit{}, false
		}
		b.halfOpenInFlight = true
		return breakerPermit{generation: b.generation, halfOpen: true}, true
	}
	return breakerPermit{generation: b.generation}, true
}

func (b *circuitBreaker) complete(permit breakerPermit, failed bool, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if permit.generation != b.generation {
		return
	}
	if permit.halfOpen {
		if b.state != breakerHalfOpen {
			return
		}
		b.halfOpenInFlight = false
		if failed {
			b.open(now)
			return
		}
		b.state = breakerClosed
		b.failures = 0
		b.generation++
		return
	}
	if b.state != breakerClosed {
		return
	}
	if !failed {
		b.failures = 0
		return
	}
	b.failures++
	if b.failures >= b.failureThreshold {
		b.open(now)
	}
}

func (b *circuitBreaker) open(now time.Time) {
	b.state = breakerOpen
	b.openUntil = now.Add(b.openDuration)
	b.halfOpenInFlight = false
	b.generation++
}

func isBreakerFailure(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	return status.Code(err) == codes.Unavailable
}

type circuitOpenError struct{}

func (circuitOpenError) Error() string        { return ErrCircuitOpen.Error() }
func (circuitOpenError) Is(target error) bool { return target == ErrCircuitOpen }
func (circuitOpenError) GRPCStatus() *status.Status {
	return status.New(codes.Unavailable, ErrCircuitOpen.Error())
}
