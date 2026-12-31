package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/cookiejar"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestNewClonesStandardClient(t *testing.T) {
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	baseTransport := http.DefaultTransport
	checkRedirect := func(*http.Request, []*http.Request) error { return nil }
	base := &http.Client{
		Transport:     baseTransport,
		Jar:           jar,
		Timeout:       3 * time.Second,
		CheckRedirect: checkRedirect,
	}

	got, err := New(base)
	if err != nil {
		t.Fatal(err)
	}
	if got == base {
		t.Fatal("New returned the original client")
	}
	if got.Transport != base.Transport || got.Jar != base.Jar || got.Timeout != base.Timeout {
		t.Fatalf("clone did not preserve standard fields: %#v", got)
	}
	if got.CheckRedirect == nil {
		t.Fatal("clone lost CheckRedirect")
	}
	if base.Transport != baseTransport {
		t.Fatal("New modified the original client")
	}
}

func TestRetryRequiresPolicyAndRequestMarker(t *testing.T) {
	var attempts atomic.Int32
	transport := roundTripperFunc(func(*http.Request) (*http.Response, error) {
		if attempts.Add(1) == 1 {
			return response(http.StatusServiceUnavailable, "retry"), nil
		}
		return response(http.StatusNoContent, "ok"), nil
	})
	client, err := New(&http.Client{Transport: transport}, WithRetry(RetryPolicy{
		MaxAttempts:    2,
		InitialBackoff: time.Nanosecond,
		MaxBackoff:     time.Nanosecond,
		Multiplier:     1,
	}))
	if err != nil {
		t.Fatal(err)
	}

	request, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
	if _, err := client.Do(request); err != nil {
		t.Fatal(err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("unmarked request attempts = %d, want 1", got)
	}

	attempts.Store(0)
	request, _ = http.NewRequestWithContext(RetrySafe(context.Background()), http.MethodGet, "http://example.test/", nil)
	if _, err := client.Do(request); err != nil {
		t.Fatal(err)
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("marked request attempts = %d, want 2", got)
	}
}

func TestRetryReplaysGetBodyAndClosesIntermediateResponse(t *testing.T) {
	var attempts atomic.Int32
	var bodyReads []string
	var closed atomic.Int32
	transport := roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			return nil, err
		}
		bodyReads = append(bodyReads, string(body))
		if attempts.Add(1) == 1 {
			return &http.Response{StatusCode: http.StatusBadGateway, Header: make(http.Header), Body: trackingBody{Reader: strings.NewReader("retry"), closed: &closed}}, nil
		}
		return response(http.StatusCreated, "done"), nil
	})
	client, err := New(&http.Client{Transport: transport}, WithRetry(RetryPolicy{
		MaxAttempts:    2,
		InitialBackoff: time.Nanosecond,
		MaxBackoff:     time.Nanosecond,
		Multiplier:     1,
	}))
	if err != nil {
		t.Fatal(err)
	}

	request, err := http.NewRequestWithContext(RetrySafe(context.Background()), http.MethodPost, "http://example.test/orders", strings.NewReader("payload"))
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if attempts.Load() != 2 || len(bodyReads) != 2 || bodyReads[0] != "payload" || bodyReads[1] != "payload" {
		t.Fatalf("attempts=%d bodies=%v, want two identical bodies", attempts.Load(), bodyReads)
	}
	if closed.Load() != 1 {
		t.Fatalf("intermediate response close calls = %d, want 1", closed.Load())
	}
}

func TestRetryDoesNotReplayBodyWithoutGetBody(t *testing.T) {
	var attempts atomic.Int32
	client, err := New(&http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
		attempts.Add(1)
		return response(http.StatusServiceUnavailable, "no replay"), nil
	})}, WithRetry(RetryPolicy{MaxAttempts: 3}))
	if err != nil {
		t.Fatal(err)
	}
	request, _ := http.NewRequest(http.MethodPost, "http://example.test/", io.NopCloser(strings.NewReader("one shot")))
	request.GetBody = nil
	request = request.WithContext(RetrySafe(request.Context()))
	resp, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempts = %d, want 1 for non-replayable body", got)
	}
}

func TestRetryStopsOnContextCancellation(t *testing.T) {
	var attempts atomic.Int32
	client, err := New(&http.Client{Transport: roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		attempts.Add(1)
		<-req.Context().Done()
		return nil, req.Context().Err()
	})}, WithRetry(RetryPolicy{MaxAttempts: 3, InitialBackoff: time.Second, MaxBackoff: time.Second}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(RetrySafe(context.Background()))
	cancel()
	request, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://example.test/", nil)
	_, err = client.Do(request)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("client.Do() error = %v, want context.Canceled", err)
	}
	if got := attempts.Load(); got != 1 {
		t.Fatalf("attempts = %d, want 1", got)
	}
}

func TestCircuitBreakerOpensAndIsPerClient(t *testing.T) {
	var attempts atomic.Int32
	base := &http.Client{Transport: roundTripperFunc(func(*http.Request) (*http.Response, error) {
		attempts.Add(1)
		return response(http.StatusInternalServerError, "down"), nil
	})}
	first, err := New(base, WithCircuitBreaker(CircuitBreakerPolicy{FailureThreshold: 1, OpenDuration: time.Hour}))
	if err != nil {
		t.Fatal(err)
	}
	second, err := New(base, WithCircuitBreaker(CircuitBreakerPolicy{FailureThreshold: 1, OpenDuration: time.Hour}))
	if err != nil {
		t.Fatal(err)
	}

	request, _ := http.NewRequest(http.MethodGet, "http://example.test/", nil)
	resp, err := first.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	request, _ = http.NewRequest(http.MethodGet, "http://example.test/", nil)
	_, err = first.Do(request)
	if !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("second first-client request error = %v, want ErrCircuitOpen", err)
	}
	request, _ = http.NewRequest(http.MethodGet, "http://example.test/", nil)
	resp, err = second.Do(request)
	if err != nil {
		t.Fatalf("separate client breaker leaked state: %v", err)
	}
	_ = resp.Body.Close()
	if got := attempts.Load(); got != 2 {
		t.Fatalf("transport attempts = %d, want 2", got)
	}
}

func TestCircuitBreakerHalfOpenProbe(t *testing.T) {
	breaker := newCircuitBreaker(CircuitBreakerPolicy{FailureThreshold: 1, OpenDuration: time.Second})
	now := time.Unix(100, 0)
	permit, ok := breaker.allow(now)
	if !ok {
		t.Fatal("closed breaker rejected a request")
	}
	breaker.complete(permit, true, now)
	if _, ok := breaker.allow(now.Add(time.Second - time.Nanosecond)); ok {
		t.Fatal("open breaker allowed a request before timeout")
	}
	probe, ok := breaker.allow(now.Add(time.Second))
	if !ok || !probe.halfOpen {
		t.Fatal("breaker did not allow a half-open probe")
	}
	if _, ok := breaker.allow(now.Add(time.Second)); ok {
		t.Fatal("breaker allowed multiple half-open probes")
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

func TestHalfOpenProbeFailureReopens(t *testing.T) {
	breaker := newCircuitBreaker(CircuitBreakerPolicy{FailureThreshold: 1, OpenDuration: time.Second})
	now := time.Unix(100, 0)
	permit, _ := breaker.allow(now)
	breaker.complete(permit, true, now)
	probe, ok := breaker.allow(now.Add(time.Second))
	if !ok || !probe.halfOpen {
		t.Fatal("breaker did not allow a half-open probe")
	}
	breaker.complete(probe, true, now.Add(time.Second))
	if _, ok := breaker.allow(now.Add(2*time.Second - time.Nanosecond)); ok {
		t.Fatal("failed probe did not re-open breaker")
	}
	// 重新 open 后到点应再次放行一个探测。
	next, ok := breaker.allow(now.Add(2 * time.Second))
	if !ok || !next.halfOpen {
		t.Fatal("breaker did not allow a new half-open probe after re-opening")
	}
}

func TestNewRejectsInvalidPolicies(t *testing.T) {
	cases := []struct {
		name string
		opt  Option
	}{
		{"zero attempts", WithRetry(RetryPolicy{})},
		{"negative wait", WithRetry(RetryPolicy{MaxAttempts: 2, InitialBackoff: -time.Second})},
		{"negative threshold", WithCircuitBreaker(CircuitBreakerPolicy{FailureThreshold: 0, OpenDuration: time.Second})},
		{"zero open duration", WithCircuitBreaker(CircuitBreakerPolicy{FailureThreshold: 1})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(nil, tc.opt); err == nil {
				t.Fatal("New() error = nil, want invalid policy error")
			}
		})
	}
}

func response(code int, body string) *http.Response {
	return &http.Response{StatusCode: code, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

type trackingBody struct {
	io.Reader
	closed *atomic.Int32
}

func (b trackingBody) Close() error {
	b.closed.Add(1)
	return nil
}

func TestCloseIdleConnectionsPropagatesThroughWrappers(t *testing.T) {
	base := &closeCountingTransport{}
	client, err := New(&http.Client{Transport: base},
		WithRetry(RetryPolicy{MaxAttempts: 2}),
		WithCircuitBreaker(CircuitBreakerPolicy{FailureThreshold: 1, OpenDuration: time.Second}),
	)
	if err != nil {
		t.Fatal(err)
	}
	client.CloseIdleConnections()
	if base.closeCalls != 1 {
		t.Fatalf("base CloseIdleConnections calls = %d, want 1", base.closeCalls)
	}
}

type closeCountingTransport struct{ closeCalls int }

func (c *closeCountingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("unused")
}

func (c *closeCountingTransport) CloseIdleConnections() { c.closeCalls++ }

func TestBreakerIgnoresStaleGenerationCompletions(t *testing.T) {
	breaker := newCircuitBreaker(CircuitBreakerPolicy{FailureThreshold: 1, OpenDuration: time.Second})
	now := time.Unix(100, 0)
	stale, _ := breaker.allow(now)
	// 在 stale permit 完成前熔断已打开并进入新一代。
	fresh, _ := breaker.allow(now)
	breaker.complete(fresh, true, now)
	breaker.complete(stale, false, now) // 旧一代的成功不得把 open 状态改回 closed
	if _, ok := breaker.allow(now.Add(time.Second - time.Nanosecond)); ok {
		t.Fatal("stale-generation completion flipped the breaker state")
	}
}

func TestRetryDelayHonorsRetryAfterCappedByMaxBackoff(t *testing.T) {
	policy := RetryPolicy{
		MaxAttempts:    3,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
		Multiplier:     2,
	}
	now := time.Now()

	resp := func(header string) *http.Response {
		h := make(http.Header)
		if header != "" {
			h.Set("Retry-After", header)
		}
		return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: h}
	}

	if got := retryDelay(policy, 1, resp("")); got != 10*time.Millisecond {
		t.Errorf("retryDelay(no header) = %v, want 10ms", got)
	}
	if got := retryDelay(policy, 2, resp("")); got != 20*time.Millisecond {
		t.Errorf("retryDelay(second backoff) = %v, want 20ms", got)
	}
	// Retry-After 秒数大于退避时取较大者，但仍受 MaxBackoff 封顶。
	if got := retryDelay(policy, 1, resp("30")); got != 50*time.Millisecond {
		t.Errorf("retryDelay(Retry-After 30s) = %v, want 50ms (capped)", got)
	}
	// 过期 HTTP-date 解析为 0（不额外等待）。
	if got := retryDelay(policy, 1, resp(now.Add(-time.Hour).UTC().Format(http.TimeFormat))); got != 10*time.Millisecond {
		t.Errorf("retryDelay(past date) = %v, want 10ms", got)
	}
	// 非法值忽略。
	if got := retryDelay(policy, 1, resp("not-a-date")); got != 10*time.Millisecond {
		t.Errorf("retryDelay(invalid) = %v, want 10ms", got)
	}
	if got := retryDelay(policy, 1, resp("-5")); got != 10*time.Millisecond {
		t.Errorf("retryDelay(negative) = %v, want 10ms", got)
	}
}
