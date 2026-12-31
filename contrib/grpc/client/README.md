# gRPC client resilience

The package keeps the official gRPC API. Create a `*grpc.ClientConn` with
`grpc.NewClient`, add `client.NewUnaryInterceptor` through
`grpc.WithChainUnaryInterceptor`, and close the connection with `Close`.

Retries and the circuit breaker are disabled unless their policies are provided.
A retry policy also requires each replay-safe unary call to use
`client.RetrySafe(ctx)`. The default retryable status is `codes.Unavailable`;
streaming RPCs are never retried. Do not combine this retry interceptor with a
gRPC service-config retry policy for the same calls, or attempts may multiply.
The breaker counts only `codes.Unavailable` failures — the one code that
unambiguously indicates a downstream transport problem — regardless of the
configurable `RetryableCodes`.

Caller cancellation and deadline return errors shaped like native gRPC:
`status.Code` is `Canceled`/`DeadlineExceeded` and
`errors.Is(err, context.Canceled)` still works. Give retried calls a context
deadline; without one, a hanging half-open probe would keep the breaker
rejecting RPCs indefinitely.

The existing `contrib/grpc/otel` dial option remains independent and can be
passed alongside the interceptor option. Credentials, target/resolver settings,
connection lifetime, and deadlines remain application-owned.
