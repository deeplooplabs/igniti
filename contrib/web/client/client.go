package client

import (
	"context"
	"errors"
	"net/http"
)

// Option configures a client returned by New.
type Option func(*clientOptions) error

type clientOptions struct {
	retry   *RetryPolicy
	breaker *CircuitBreakerPolicy
}

// New clones base, preserving its timeout, cookie jar, redirect policy, and
// other standard fields. A nil base is equivalent to &http.Client{}. Options
// wrap the selected transport without mutating base or http.DefaultTransport.
func New(base *http.Client, opts ...Option) (*http.Client, error) {
	var cloned http.Client
	if base != nil {
		cloned = *base
	}

	var configured clientOptions
	for _, opt := range opts {
		if opt == nil {
			return nil, errors.New("web/client: nil option")
		}
		if err := opt(&configured); err != nil {
			return nil, err
		}
	}

	if configured.retry == nil && configured.breaker == nil {
		return &cloned, nil
	}

	transport := cloned.Transport
	if transport == nil {
		transport = http.DefaultTransport
	}
	if configured.retry != nil {
		transport = retryTransport{next: transport, policy: *configured.retry}
	}
	if configured.breaker != nil {
		transport = breakerTransport{next: transport, breaker: newCircuitBreaker(*configured.breaker)}
	}
	cloned.Transport = transport
	return &cloned, nil
}

// RetrySafe returns a child context declaring that the operation represented
// by a request may be replayed. It does not make an unsafe operation safe; the
// caller must ensure the server supports idempotency or deduplication.
func RetrySafe(ctx context.Context) context.Context {
	return context.WithValue(ctx, retrySafeKey{}, true)
}
