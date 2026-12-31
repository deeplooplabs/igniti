package client

import (
	"context"
	"errors"
	"io"
	"math"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
)

const (
	defaultMaxBackoff = 2 * time.Second
	defaultFirstWait  = 100 * time.Millisecond
	maxDrainBytes     = 64 << 10
)

type retrySafeKey struct{}

// RetryPolicy controls bounded retries for requests marked with RetrySafe.
// MaxAttempts includes the initial attempt. A nil RetryableStatusCodes slice
// selects 502, 503, and 504; a non-nil slice replaces those defaults.
type RetryPolicy struct {
	MaxAttempts          int
	InitialBackoff       time.Duration
	MaxBackoff           time.Duration
	Multiplier           float64
	RetryableStatusCodes []int
}

// WithRetry enables retries according to policy. Invalid policies are rejected
// by New. A request must additionally use a context returned by RetrySafe.
func WithRetry(policy RetryPolicy) Option {
	return func(opts *clientOptions) error {
		if opts.retry != nil {
			return errors.New("web/client: retry option specified more than once")
		}
		normalized, err := normalizeRetryPolicy(policy)
		if err != nil {
			return err
		}
		opts.retry = &normalized
		return nil
	}
}

func normalizeRetryPolicy(policy RetryPolicy) (RetryPolicy, error) {
	if policy.MaxAttempts < 1 {
		return RetryPolicy{}, errors.New("web/client: retry MaxAttempts must be at least 1")
	}
	if policy.InitialBackoff == 0 {
		policy.InitialBackoff = defaultFirstWait
	}
	if policy.MaxBackoff == 0 {
		policy.MaxBackoff = defaultMaxBackoff
	}
	if policy.Multiplier == 0 {
		policy.Multiplier = 2
	}
	if policy.InitialBackoff < 0 || policy.MaxBackoff < policy.InitialBackoff {
		return RetryPolicy{}, errors.New("web/client: retry backoffs must be non-negative and MaxBackoff must be >= InitialBackoff")
	}
	if math.IsNaN(policy.Multiplier) || math.IsInf(policy.Multiplier, 0) || policy.Multiplier < 1 {
		return RetryPolicy{}, errors.New("web/client: retry Multiplier must be finite and >= 1")
	}
	if policy.RetryableStatusCodes == nil {
		policy.RetryableStatusCodes = []int{http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout}
	} else {
		policy.RetryableStatusCodes = append([]int{}, policy.RetryableStatusCodes...)
	}
	for _, code := range policy.RetryableStatusCodes {
		if code < 100 || code > 599 {
			return RetryPolicy{}, errors.New("web/client: retry status codes must be between 100 and 599")
		}
	}
	return policy, nil
}

func retrySafe(ctx context.Context) bool {
	return ctx != nil && ctx.Value(retrySafeKey{}) == true
}

type retryTransport struct {
	next   http.RoundTripper
	policy RetryPolicy
}

func (t retryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil || !retrySafe(req.Context()) || !replayable(req) || t.policy.MaxAttempts <= 1 {
		return t.next.RoundTrip(req)
	}

	ctx := req.Context()
	current := req
	for attempt := 1; ; attempt++ {
		resp, err := t.next.RoundTrip(current)
		if attempt >= t.policy.MaxAttempts || ctx.Err() != nil || !isRetryable(resp, err, t.policy) {
			return resp, err
		}

		var nextBody io.ReadCloser
		if req.Body != nil && req.Body != http.NoBody {
			body, bodyErr := req.GetBody()
			if bodyErr != nil {
				return resp, err
			}
			nextBody = body
		}

		delay := retryDelay(t.policy, attempt, resp)
		closeRetryResponse(resp)
		if !wait(ctx, delay) || ctx.Err() != nil {
			if nextBody != nil {
				_ = nextBody.Close()
			}
			return nil, ctx.Err()
		}

		current = req.Clone(ctx)
		if nextBody != nil {
			current.Body = nextBody
		}
	}
}

func replayable(req *http.Request) bool {
	return req.Body == nil || req.Body == http.NoBody || req.GetBody != nil
}

func isRetryable(resp *http.Response, err error, policy RetryPolicy) bool {
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return false
		}
		var networkErr net.Error
		return errors.As(err, &networkErr) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
	}
	if resp == nil {
		return false
	}
	return slices.Contains(policy.RetryableStatusCodes, resp.StatusCode)
}

func retryDelay(policy RetryPolicy, retryNumber int, resp *http.Response) time.Duration {
	delay := policy.InitialBackoff
	for i := 1; i < retryNumber && delay < policy.MaxBackoff; i++ {
		next := float64(delay) * policy.Multiplier
		if next >= float64(policy.MaxBackoff) {
			delay = policy.MaxBackoff
			break
		}
		delay = time.Duration(next)
	}
	if resp != nil {
		if retryAfter, ok := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()); ok && retryAfter > delay {
			delay = retryAfter
		}
	}
	if delay > policy.MaxBackoff {
		return policy.MaxBackoff
	}
	return delay
}

func parseRetryAfter(value string, now time.Time) (time.Duration, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return 0, false
	}
	if seconds, err := strconv.ParseInt(value, 10, 64); err == nil {
		if seconds < 0 || seconds > int64(math.MaxInt64/int64(time.Second)) {
			return 0, false
		}
		return time.Duration(seconds) * time.Second, true
	}
	when, err := http.ParseTime(value)
	if err != nil {
		return 0, false
	}
	if !when.After(now) {
		return 0, true
	}
	return when.Sub(now), true
}

func closeRetryResponse(resp *http.Response) {
	if resp == nil || resp.Body == nil {
		return
	}
	_, _ = io.CopyN(io.Discard, resp.Body, maxDrainBytes)
	_ = resp.Body.Close()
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

func (t retryTransport) CloseIdleConnections() {
	closeIdleConnections(t.next)
}
