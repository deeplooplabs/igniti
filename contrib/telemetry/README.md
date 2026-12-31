# Telemetry

`github.com/deeplooplabs/igniti/contrib/telemetry` is an optional module that
owns explicitly configured OpenTelemetry trace, metric, and log providers plus
OTLP/HTTP exporters. It does not modify OTel globals, inspect environment
variables, or enable baggage propagation by default.

```go
providers, err := telemetry.New(ctx, telemetry.Config{
    ServiceName:           "checkout",
    ServiceVersion:        "1.2.3",
    DeploymentEnvironment: "production",
    EndpointURL:            "https://otel.example.test",
    Headers:                map[string]string{"Authorization": "Bearer …"},
})
if err != nil {
    return err
}

emitter := igniti.NewEmitter()
if err := providers.ObserveLifecycle(emitter); err != nil {
    return err
}
// Pass providers.TracerProvider(), MeterProvider(), Propagator(), and
// LoggerProvider() explicitly to the adapters used by this application.
runErr := igniti.Run(ctx, units,
    igniti.WithLogger(logger),
    igniti.WithEmitter(emitter),
)
// Close after Run so lifecycle deliveries are drained before providers shut down.
closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
return errors.Join(runErr, providers.Close(closeCtx))
```

`ObserveLifecycle` records an `igniti.app.active` span and
`igniti.app.active.duration` from `app.starting` through `app.closing`. This
excludes registered closers and does not report the final `Run` error; handle
`runErr` at the call site.

`EndpointURL` is a required `http` or `https` base URL without user info,
query, or fragment. Exporter paths are selected by the OTLP exporters. Headers,
resource attributes, timeouts, metric interval, and sampler are explicit
configuration; no environment-based exporter settings are read.

## Optional adapters

| Module | Instrumentation |
|---|---|
| `contrib/web/otel` | HTTP server middleware and query-redacting client transport |
| `contrib/grpc/otel` | gRPC server and client stats handlers |
| `contrib/sql/otel` | SQL driver hooks without recording query text or arguments |
| `contrib/messaging/otel` | Producer/consumer spans and W3C trace propagation |
| `contrib/telemetry/slog` | Standard `slog` correlation and OTel Logs bridge |

See the [runnable example](../../_examples/observability/README.md) for a
working HTTP service and adapter wiring notes. Each adapter is an independent
Go module so services can install only the integrations they need.
