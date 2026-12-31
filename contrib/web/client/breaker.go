package client

import (
	"context"
	"errors"
	"net/http"
	"sync"
	"time"
)

// ErrCircuitOpen is returned when a request is rejected by an open breaker.
var ErrCircuitOpen = errors.New("web/client: circuit breaker is open")

// CircuitBreakerPolicy configures an opt-in, per-client circuit breaker.
type CircuitBreakerPolicy struct {
	FailureThreshold int
	OpenDuration     time.Duration
}

// WithCircuitBreaker enables a circuit breaker for this client. The breaker
// opens after FailureThreshold consecutive downstream failures, rejects calls
// for OpenDuration, then permits one half-open probe.
func WithCircuitBreaker(policy CircuitBreakerPolicy) Option {
	return func(opts *clientOptions) error {
		if opts.breaker != nil {
			return errors.New("web/client: circuit breaker option specified more than once")
		}
		if policy.FailureThreshold < 1 {
			return errors.New("web/client: circuit breaker FailureThreshold must be at least 1")
		}
		if policy.OpenDuration <= 0 {
			return errors.New("web/client: circuit breaker OpenDuration must be positive")
		}
		copy := policy
		opts.breaker = &copy
		return nil
	}
}

type breakerTransport struct {
	next    http.RoundTripper
	breaker *circuitBreaker
}

func (t breakerTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	permit, ok := t.breaker.allow(time.Now())
	if !ok {
		return nil, ErrCircuitOpen
	}
	resp, err := t.next.RoundTrip(req)
	ctxCanceled := req != nil && req.Context().Err() != nil
	t.breaker.complete(permit, isDownstreamFailure(resp, err, ctxCanceled), time.Now())
	return resp, err
}

func (t breakerTransport) CloseIdleConnections() {
	closeIdleConnections(t.next)
}

func isDownstreamFailure(resp *http.Response, err error, ctxCanceled bool) bool {
	if ctxCanceled || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	if err != nil {
		return true
	}
	return resp != nil && resp.StatusCode >= http.StatusInternalServerError
}

func closeIdleConnections(next http.RoundTripper) {
	if closer, ok := next.(interface{ CloseIdleConnections() }); ok {
		closer.CloseIdleConnections()
	}
}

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
	return &circuitBreaker{
		openDuration:     policy.OpenDuration,
		failureThreshold: policy.FailureThreshold,
	}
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
