# observability：Orbit + OpenTelemetry

This runnable example starts an HTTP service with explicit OpenTelemetry
providers, lifecycle instrumentation, and `slog` correlation. It has no Go
`replace` directives; the repository workspace supplies local module versions.

## Run

Start an OTLP/HTTP collector that accepts traces, metrics, and logs on port 4318,
then run from this directory:

```bash
go run . -otlp-endpoint http://localhost:4318 -http 127.0.0.1:18080
```

In another terminal, call the example endpoint:

```bash
curl http://127.0.0.1:18080/hello
```

Press Ctrl+C to stop. The program waits for `orbit.Run` to finish before calling
`Telemetry.Close`, so lifecycle deliveries have drained before the providers shut
down. The endpoint is an explicit OTLP/HTTP base URL; the program does not read exporter
configuration from environment variables. If the collector is unreachable,
shutdown reports the export error rather than silently discarding it.

## Integrations

The example's `main.go` shows HTTP server middleware, lifecycle observation,
and trace-correlated `slog`. The other optional adapters use the same explicit
providers and propagator:

- **HTTP client:** pass `telemetry.Telemetry.TracerProvider()`,
  `telemetry.Telemetry.MeterProvider()`, and `telemetry.Telemetry.Propagator()` to
  `webotel.NewTransport`, then install the returned transport on an `http.Client`.
  Query values are restored only before the network transport and are not
  written to client span attributes.
- **gRPC:** build a `grpcotel.Config` from those three accessors; pass
  `NewServerOption` to `grpc.NewServer` and `NewDialOption` to `grpc.NewClient`.
- **SQL:** create a hook with
  `sqlotel.NewHook(telemetry.Telemetry.TracerProvider())` and pass it to
  `orbitsql.Open` via `orbitsql.WithHook`.
- **Messaging:** create the instrumentation with
  `messagingotel.New(telemetry.Telemetry.TracerProvider(), telemetry.Telemetry.Propagator())`;
  attach its publish and subscribe middleware with
  `messaging.WithPublishMiddleware` and `messaging.WithSubscribeMiddleware`.
- **Logging:** `telemetry/slog.NewHandler` keeps the supplied standard-library
  handler, adds `trace_id` and `span_id` to correlated records, and also exports
  them through OTel Logs.

All adapters are separate nested modules. Applications only need to depend on
the adapters they use; none of them installs OTel globals.

## Privacy defaults

The default propagator is W3C TraceContext only—baggage is not propagated.
Instrumentation does not record SQL text or arguments, message payloads or
keys, or raw error text as telemetry attributes. Keep credentials and sensitive
values out of custom resource attributes and explicit exporter headers.

Run the smoke test with:

```bash
go test -race ./...
```
