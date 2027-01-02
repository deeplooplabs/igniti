# Using orbit in a Go service

This guide is for application developers integrating `orbit` into a service. It covers the core lifecycle model, a minimal worker, HTTP and health wiring, resource cleanup, shutdown budgets, events, and tests. For every runnable detail in one place, start with the [`web` example](../_examples/web/README.md); the [core design](DESIGN.md) is the authoritative reference for exact contracts.

## 1. Install only what the application uses

The root module contains the lifecycle supervisor and has no third-party dependencies:

```bash
go get github.com/deeplooplabs/orbit@latest
```

For an HTTP service using the provided server adapter and web helpers, add those modules separately:

```bash
go get github.com/deeplooplabs/orbit/contrib/builtin@latest
go get github.com/deeplooplabs/orbit/contrib/web@latest
```

Other integrations are optional modules. Each nested module is released independently; pin it using its own version. See the [module overview](../README.md#modules) and each package's API reference on [pkg.go.dev](https://pkg.go.dev/github.com/deeplooplabs/orbit).

```bash
go get github.com/deeplooplabs/orbit/contrib/start@latest        # assembly layer: Bootstrap and the provider container
go get github.com/deeplooplabs/orbit/contrib/web/start@latest  # HTTP server, probes, and middleware from server.http
go get github.com/deeplooplabs/orbit/contrib/sql/start@latest  # named database pools from data.database
go get github.com/deeplooplabs/orbit/contrib/messaging/kafka/start@latest  # Kafka producers and consumers from messaging.kafka
```

## 2. Choose the lifecycle role for each component

| Component | Use | Examples |
|---|---|---|
| Active, long-running work | `orbit.Unit` | HTTP server, message subscriptions, scheduler |
| A one-shot task or loop that cleans up with `defer` | `orbit.UnitFunc` | Migration, polling loop, background worker |
| Passive resource that must remain available until all units stop | `orbit.Closer` registered with `orbit.WithClosers` | Publisher, shared transport, database pool |
| A resource whose lifetime does not depend on running units | Ordinary Go `defer` | Temporary file or setup-only handle |

A `Unit` has `Up(ctx) error` and `Down(ctx) error`. `Up` blocks while the component runs. The framework calls `Down` once per unit entry during shutdown; `Down` may overlap `Up`, so make that interaction safe and put each resource's cleanup in one place. Do not pass the same unit instance more than once.

Use `orbit.UnitFunc` when cleanup belongs in `Up` and can happen immediately on cancellation. Use `orbit.NewUnit` or a type with explicit `Up`/`Down` methods when shutdown must stop accepting work and wait for in-flight work under the `Down` context. Wrap top-level units with `orbit.Named` to make lifecycle logs and events easier to read.

## 3. Run a minimal worker

This program runs until it receives the default termination signal. `Run` handles `SIGINT` and `SIGTERM` unless signal handling is disabled explicitly.

```go
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/deeplooplabs/orbit"
)

func main() {
	worker := orbit.Named("heartbeat", orbit.UnitFunc(func(ctx context.Context) error {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
				slog.InfoContext(ctx, "heartbeat")
			}
		}
	}))

	if err := orbit.Run(context.Background(), []orbit.Unit{worker}); err != nil {
		slog.Error("service stopped with an error", "err", err)
		os.Exit(1)
	}
}
```

A unit returning `nil` means that unit completed normally; it does not stop other units. If every unit returns `nil`, the application completes naturally. A non-nil error or panic from `Up` triggers failure shutdown. For a one-shot operation that should finish before the service continues, complete it during application construction instead of relying on unit ordering; use [`contrib/builtin/ordered`](../contrib/builtin/ordered/) only when a runtime start dependency is truly required.

## 4. Assemble an HTTP service

Bind listeners before calling `orbit.Run`. This makes address conflicts synchronous startup errors and lets the application know the actual address (including when using `:0`). Use the `contrib/builtin/http` adapter to make a pre-bound standard-library server a `Unit`.

The following is an assembly fragment; `logger`, `db`, and `deregister` are dependencies created by the application's composition root. `db` is an already-open `*sql.DB`; `deregister` removes the instance from service discovery.

```go
func run(
	ctx context.Context,
	addr string,
	logger *slog.Logger,
	db *sql.DB,
	deregister func(context.Context) error,
) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", addr, err)
	}
	defer func() { _ = ln.Close() }() // fallback for returns before Run takes over

	health := orbit.NewHealth()
	if err := health.Register("database", db.PingContext); err != nil {
		return err
	}

	mux := http.NewServeMux()
	web.MountHealth(mux, health)
	mux.HandleFunc("GET /hello", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("hello from orbit"))
	})

	handler := web.Chain(mux,
		web.RequestID(),
		web.AccessLog(logger),
		web.Recover(logger),
		web.MaxBody(1<<20),
		web.Timeout(10*time.Second),
	)
	server, err := web.NewServer(handler)
	if err != nil {
		return err
	}

	return orbit.Run(ctx,
		[]orbit.Unit{
			orbit.Named("http", orbithttp.New(server, ln)),
		},
		orbit.WithLogger(logger),
		orbit.WithHealth(health),
		orbit.WithDrain(deregister),
		orbit.WithDrainTimeout(5*time.Second),
		orbit.WithClosers(orbit.CloseFunc(func(context.Context) error {
			return db.Close()
		})),
	)
}
```

`web.Chain` applies the first middleware as the outermost layer. Do not wrap streaming, SSE, or WebSocket handlers with `web.Timeout`; that helper buffers the response. The `defer` on the listener is only a fallback for early returns; during normal operation the HTTP unit shuts the server down.

This fragment is the composition point of a small service. As a service grows, keep business rules and use cases in packages that import neither `orbit` nor the drivers, implement the ports they declare in adapters, and leave all wiring to one composition root. The [`clean-arch` example](../_examples/clean-arch/README.md) shows that layout end to end: the provider container in `contrib/start` wires the dependency graph — the logger, the checks, the units, and the shutdown hooks all come from the configuration, and adapters declare only ordinary constructors — so the composition point only registers providers and runs.

### Health and probes

Register checks explicitly with `Health.Register`, then pass the same registry through `orbit.WithHealth`. `Run` advances the registry from `Starting` to `Running`, then to `Draining` during shutdown. `web.MountHealth` exposes:

- `GET /healthz/live`: liveness only; it does not run dependency checks.
- `GET /healthz/ready`: ready only while running and all checks pass; returns `503` during startup, draining, check failure, or timeout.

Keep liveness independent of downstream dependencies so a dependency outage does not cause a restart loop. If not using `net/http`, call `Health.State`, `Health.Check`, or `Health.Report` from the transport-specific probe.

### Let the container assemble the service

The fragment above stays the canonical composition point. When the same skeleton — building the logger and the health registry from configuration, choosing kernel options, ordering closers — repeats in every service, the optional assembly layer in `contrib/start` can take it over. It is opt-in: nothing is constructed or enabled unless the application asks for it. Its core is a **runtime provider container**: the application registers ordinary constructors with `start.Provide`, and `New` validates the whole dependency graph, then calls the providers in dependency order, injecting every parameter by type.

```go
boot, abort, err := start.New(ctx, cfg, start.Provide( // cfg is the whole application config
    ops.New,                                                 // a business component: its own provider
    sqlstart.New,                                            // a starter: also an ordinary provider
    start.Value([]sqlstart.Option{sqlstart.WithLogging()}), // options are a provider too
    kv.New,                                                  // depends on *sqlstart.Databases
    api.NewHandler,                                          // produces http.Handler: the root of the service
    webstart.New,                                            // depends on http.Handler
))
if err != nil {
    return err // a taken port or an unreachable database fails here; what was built is rolled back
}
defer abort() // rolls back what was built when Run is never reached

boot.Logger().Info("service starting", "http_addr", start.Resolve[*webstart.Server](boot).Addr())
return boot.Run(opts...)
```

- `start.New` takes the whole application config plus the providers registered with `start.Provide`. The graph is validated **before anything is constructed**: duplicate products, missing dependencies, ambiguous interfaces, missing config sections, cycles — all reported up front, with the provider and the parameter in the error. Then the providers are called in dependency order; providers with nothing between them run in registration order.
- Each parameter resolves by type, in order: another provider's product → a builtin (`context.Context`, `*start.Bootstrap`, `*slog.Logger`, `*slog.LevelVar`, `*orbit.Health`, `*orbit.Emitter`, `start.Config`) → an interface with exactly one implementer in the graph → a config section found by type. Variadic `...T` is injected when a `[]T` provider exists, else passed empty — that is how starter options arrive (`start.Value` wraps a value into a provider).
- Validation, listening, and startup pings happen inside `start.New`, so a taken port or an unreachable database fails at that line — and whatever was built before it is rolled back there, in reverse order, the error prefixed with the provider name (`start: sql/start.New: sqlstart: database "main": ping: ...`).
- Business components are providers too, declared as ordinary constructors; what they depend on is a parameter, and the container wires it. A constructor returning `(P, func(), error)` hands its cleanup to the container, which registers it in the same table as the starters' resources — both run in reverse registration order during the kernel's close stage, before the log flush.
- Take a product by type with `start.Resolve[T](boot)` (it panics if nothing provides T — a wiring typo); `start.Lookup[T]` returns false instead. Registration happens only inside `New`; after it returns, the registration methods return `ErrSealed`.
- `kafkastart` subscriptions hang off an action function that depends on `*Kafka` (registered with `Provide`, the container calls it after the starter), or off calling `Subscribe`/`SubscribeTyped` yourself between `New` and `Run`. Every endpoint with a `consumer` block needs a handler before `Run`: the consumer unit fails at startup and names what is missing.

For a single-unit worker or an unusual composition, plain `orbit.Run` is smaller. The contracts, the close order, and the container rules are specified in [core design](DESIGN.md) §16; [`_examples/start`](../_examples/start/README.md) assembles the same service on the container, side by side with the manual composition in the [web example](../_examples/web/README.md).
## 5. Call downstream services with standard clients

The client packages keep standard library shapes: `contrib/web/client` returns a plain `*http.Client`, and `contrib/grpc/client` provides a unary interceptor for `grpc.NewClient`. Neither owns connection lifecycles — close idle HTTP connections or the `*grpc.ClientConn` yourself (a unit-owned client can `defer` inside `Up`; long-lived handles can be registered with `orbit.WithClosers`).

Resilience is opt-in and needs two switches: a configured policy and a per-call `RetrySafe` marker in which the caller asserts that replaying this operation is safe.

```go
import webclient "github.com/deeplooplabs/orbit/contrib/web/client"

// The base client is left untouched; only the returned clone gets the wrapped transport.
httpClient, err := webclient.New(baseClient,
	webclient.WithRetry(webclient.RetryPolicy{MaxAttempts: 3}),
	webclient.WithCircuitBreaker(webclient.CircuitBreakerPolicy{
		FailureThreshold: 5,
		OpenDuration:     30 * time.Second,
	}),
)

// Retry applies only to requests marked retry-safe: read-only calls, or writes
// whose server side provides idempotency keys or deduplication.
req = req.WithContext(webclient.RetrySafe(req.Context()))
```

Defaults: no retry, no circuit breaker. HTTP retries cover network errors and 502/503/504 (override with `RetryableStatusCodes`), replay request bodies only when `GetBody` can rebuild them, honor `Retry-After`, and never outlive the request context's deadline. gRPC retries cover `codes.Unavailable` for unary calls only — streams are never retried, and the interceptor should not be combined with a gRPC service-config retry policy for the same calls. Invalid policies fail at construction time instead of being clamped. See `contrib/web/client/README.md` and `contrib/grpc/client/README.md`; runnable wiring lives in the [grpc example](../_examples/grpc/README.md).

## 6. Coordinate graceful shutdown and resource cleanup

Shutdown has separate drain, stop, and close stages:

1. On a signal or parent-context cancellation, health becomes `Draining`. Configured drain actions run (for example, deregistration); `WithDrainTimeout` optionally gives load balancers or discovery caches time to observe the change. These run in parallel, not one after the other.
2. The work context is canceled and each `Down` runs concurrently under the shared `ShutdownTimeout` budget (default `10s`).
3. After the units stop or the waiting budget expires, `Closer`s run serially in reverse registration order under the shared `CloseTimeout` budget (default `5s`).

`WithDrain` functions also run on natural completion, but failure-triggered shutdown skips draining. A drain-function error or timeout is logged and does not change `Run`'s return value. The load-balancer propagation window is only waited on for graceful shutdown; its default is zero. The drain function budget defaults to `3s` and can be set with `WithDrainFuncTimeout`.

Register closers in dependency order because they are closed LIFO. For example, `orbit.WithClosers(database, publishers)` closes publishers first and the database last. Use `defer` instead when a resource can safely outlive `Run` or does not need to be available to units during shutdown.

The `Up` context carries parent values but is detached from the parent's cancellation and deadline; orbit cancels it when the stop stage begins. `context.Cause(ctx)` can tell a worker why it is stopping. A `Down` context is not canceled, but has the stage deadline. Timeouts bound how long the framework waits; they cannot kill a goroutine that ignores its context.

`Run` returns `nil` after clean signal or ordinary parent cancellation. Unit failures and errors from `Down` or `Close` are aggregated. If the application owns signal handling, pass `orbit.WithSignals()` with no arguments to disable orbit's signal listener.

## 7. Add observability only when needed

Lifecycle events are logged through the configured logger by default. To subscribe to lifecycle events or add typed application events, create an `orbit.Emitter`, subscribe before `Run`, and pass it with `orbit.WithEmitter`. An emitter belongs to one `Run` and can be adopted only once.

For OpenTelemetry, install `contrib/telemetry` and only the adapters the service uses. Configure providers explicitly, connect them to instrumentation, and close the providers after `Run` returns so lifecycle event handlers have finished before provider shutdown. See the [telemetry guide](../contrib/telemetry/README.md) and [observability example](../_examples/observability/README.md).

## 8. Test a service without real signals or sleeps

Use `orbittest.Run` to run a service in a test and automatically cancel its parent context and wait for it during cleanup. Disable OS signal handling in tests with `orbit.WithSignals()`.

```go
package app_test

import (
	"context"
	"testing"

	"github.com/deeplooplabs/orbit"
	"github.com/deeplooplabs/orbit/orbittest"
)

func TestService(t *testing.T) {
	units := []orbit.Unit{
		orbit.UnitFunc(func(ctx context.Context) error {
			<-ctx.Done()
			return nil
		}),
	}
	orbittest.Run(t, func(ctx context.Context) error {
		return orbit.Run(ctx, units, orbit.WithSignals())
	})
}
```

Use `orbittest.Logger(t)` for test-scoped logs and `orbittest.RecordLifecycle(em)` or `orbittest.Record` to assert event order and payloads. For time-dependent code, inject the `contrib/builtin/clock` clock and use `clock.NewFake(t)` rather than waiting with `time.Sleep`. The [`testing` example](../_examples/testing/README.md) shows these helpers in context.

## Next steps

- Explore the [runnable examples](../_examples/README.md).
- Read [core design](DESIGN.md) for precise lifecycle and cancellation contracts.
- Read [configuration](CONFIG.md) for `contrib/config`.
- Read [messaging](MESSAGING.md) for publisher, subscription, retry, and Kafka patterns.
- See the [clean-arch example](../_examples/clean-arch/README.md) for a golden-path service that layers HTTP, PostgreSQL, and Kafka on the assembly layer, with the container wiring the whole dependency graph.
- See the [start example](../_examples/start/README.md) for the same service assembled by hand and on the container.
- Read [contributing and development](../CONTRIBUTING.md) before changing this repository.
