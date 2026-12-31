# HTTP client (`contrib/web/client`)

`client.New(base, opts...)` clones a standard `*http.Client` and optionally
installs retry and circuit breaking on the transport chain. The return value is
still a plain standard-library client: `Timeout`, `Jar`, `CheckRedirect` and
other fields are preserved, the caller's client and `http.DefaultTransport` are
never modified, and connection lifecycle stays with the caller (call
`CloseIdleConnections` when done; it propagates through every wrapper, including
the `web/otel` transport).

All resilience is strictly opt-in; with no options this is native standard
library behavior:

- `WithRetry(RetryPolicy{...})` enables bounded retries (`MaxAttempts` includes
  the first attempt, exponential backoff, `Retry-After` is honored but capped by
  `MaxBackoff`, and the whole loop stays under the request context's
  deadline/cancel). Retries additionally require a **second switch**: the
  request context must be marked with `client.RetrySafe(ctx)`, asserting that
  the caller has confirmed this operation is safe to replay (read-only, or the
  server provides idempotency keys / deduplication). Requests with a body are
  replayed only when `GetBody` can rebuild it. By default only network errors
  and 502/503/504 are retried (override with `RetryableStatusCodes`);
  intermediate responses are drained (bounded) and closed so connections are
  not leaked.
- `WithCircuitBreaker(CircuitBreakerPolicy{...})` enables a breaker
  (closed/open/half-open; half-open admits exactly one probe). Network errors
  and 5xx responses count as downstream failures, and the breaker counts one
  logical call (the final result after retries). State belongs to the returned
  client instance — no package-level globals. Build one client per downstream;
  do not share a breaker across targets. Caller cancellation/deadline is never
  counted as a downstream failure.

Give retried calls a timeout (client `Timeout` or a per-request context
deadline). Without any deadline a hanging half-open probe would keep the
breaker rejecting requests indefinitely.

Compose with `contrib/web/otel` by installing `otel.NewTransport(cfg,
baseTransport)` as the base client's transport first, then wrapping with
`client.New` (breaker outermost, retry next, OTel innermost so it instruments
every actual attempt).

Invalid policies (for example `MaxAttempts < 1`) fail in `New` at construction
time; values are never clamped or silently ignored.
