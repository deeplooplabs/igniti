# orbit

**Explicit, bounded lifecycle supervision for Go services.**

[![Go Reference](https://pkg.go.dev/badge/github.com/deeplooplabs/orbit.svg)](https://pkg.go.dev/github.com/deeplooplabs/orbit)
[![Go Version](https://img.shields.io/badge/Go-1.25%2B-00ADD8?logo=go)](https://go.dev/dl/)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**English** | [简体中文](README_ZH.md)

`orbit` is a Go library for running concurrent service components and shutting them down predictably. Compose dependencies with ordinary Go code, pass the resulting `[]orbit.Unit` to `orbit.Run`, and get explicit lifecycle supervision without a DI container, global application state, or hidden wiring.

> **Status:** pre-v1 (`v0.x`). The root module and each nested module are versioned independently. The core requires Go 1.25 or later.

## Why orbit?

- **Plain Go composition:** your `main` or `run` function owns construction and control flow.
- **Small structural contracts:** a `Unit` runs and stops; a `Closer` releases a passive resource. Adapters need not import the root package to satisfy those contracts.
- **Bounded shutdown:** drain, stop, and close are distinct stages with configurable time budgets. Errors are joined instead of silently discarded.
- **Explicit health and events:** health state is monotonic, and lifecycle events can be observed through typed topics.
- **Modular integrations:** the root module has no third-party dependencies. Add optional modules only for the capabilities your service uses.

## Install

Install the core module:

```bash
go get github.com/deeplooplabs/orbit@latest
```

Install optional modules separately as needed, for example:

```bash
go get github.com/deeplooplabs/orbit/contrib/web@latest
go get github.com/deeplooplabs/orbit/contrib/builtin@latest
```

Every nested Go module has its own version tags. When pinning an older release, use that module's version rather than assuming it shares the root module's tag. See [Contributing](CONTRIBUTING.md#multi-module-repository) for the workspace rules used in this repository.

## Quick start

A `Unit` provides `Up` and `Down` methods. `Run` starts units concurrently, handles termination signals by default, and coordinates shutdown.

```go
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/deeplooplabs/orbit"
)

type service struct{}

func (service) Up(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func (service) Down(context.Context) error { return nil }

func main() {
	if err := orbit.Run(context.Background(), []orbit.Unit{service{}}); err != nil {
		slog.Error("service stopped with an error", "err", err)
		os.Exit(1)
	}
}
```

For an HTTP service with health probes, middleware, and graceful draining, see the [`web` example](_examples/web/README.md). To let starters build the logger, probes, HTTP server, and database pools from an `orbit:` config section instead of wiring each by hand, see the [`start` example](_examples/start/README.md).

## Lifecycle at a glance

1. `orbit.Run` starts each `Unit.Up` concurrently.
2. A non-nil `Up` error or panic triggers shutdown. One unit returning `nil` does not stop its peers; shutdown starts naturally after every `Up` has returned `nil`.
3. On graceful shutdown and natural completion, configured drain actions run before work is canceled; failure-triggered shutdown skips drain. A health registry connected with `WithHealth` moves to `Draining`.
4. `Run` cancels the work context and calls each unit's `Down` concurrently within the shared shutdown budget.
5. Registered `Closer`s run serially in reverse registration order (LIFO) within the close budget.
6. Unit failures and errors from stop and close are aggregated with `errors.Join`. Drain function failures are logged and do not change the `Run` result.

Time budgets bound how long `Run` waits; they cannot forcibly stop a goroutine whose component ignores its context. Implementations should make `Up` and `Down` safe to overlap and should put each resource's cleanup in one place. See the [core design](docs/DESIGN.md) for the full contract.

## Modules

Each directory with a `go.mod` is an independent module. The root module stays dependency-free; optional modules keep integrations out of applications that do not use them.

| Area | Modules and packages |
|---|---|
| Core | `orbit`, `orbittest` |
| Standard-library-oriented extensions | `contrib/builtin`, `contrib/web` (+ `web/client` HTTP clients with opt-in retry/circuit breaking), `contrib/messaging`, `contrib/registry`, `contrib/cluster`, `contrib/sql` |
| Optional integrations | `contrib/config`, `contrib/grpc` (+ `grpc/client` opt-in unary retry/circuit-breaking interceptors), `contrib/messaging/kafka`, `contrib/messaging/topicbridge`, `contrib/registry/redis`, `contrib/schedule`, `contrib/log/zap`, `contrib/log/zerolog` |
| Assembly layer | `contrib/start` (`Bootstrap` and the provider container), `contrib/web/start`, `contrib/sql/start`, `contrib/messaging/kafka/start`; the application registers ordinary constructors, and nothing is ever enabled implicitly |
| OpenTelemetry | `contrib/telemetry`, `contrib/web/otel`, `contrib/grpc/otel`, `contrib/sql/otel`, `contrib/messaging/otel`; `contrib/telemetry/slog` is a package in the telemetry module |

The assembly layer is an alternative to writing the composition by hand, not a framework above `orbit.Run`: the application registers ordinary constructors with `start.Provide` — its own components and the starters alike — and the runtime container validates the whole dependency graph, calls the providers in dependency order, and injects every parameter by type; the `Bootstrap` hands the units, checks, and closers to `orbit.Run`.

The telemetry module configures trace, metric, and log providers explicitly; it does not install OpenTelemetry globals or read exporter settings from the environment. See the [observability example](_examples/observability/README.md) and [telemetry package guide](contrib/telemetry/README.md).

Client resilience is strictly opt-in: retries and circuit breakers are off unless a policy is configured, and HTTP requests or unary RPCs must additionally be marked retry-safe by the caller (`client.RetrySafe`). Both packages return or wrap standard library types (`*http.Client`, `grpc.NewClient` with interceptors) without owning connection lifecycles.

## Examples

The [`_examples/`](_examples/) directory contains eleven standalone, runnable Go modules:

| Example | What it covers |
|---|---|
| [`web`](_examples/web/) | HTTP service, probes, middleware, configuration, and graceful draining |
| [`lifecycle`](_examples/lifecycle/) | Unit completion, failure handling, and shutdown behavior |
| [`messaging`](_examples/messaging/) | In-memory messaging, retries, dead-letter handling, and ordering |
| [`messaging-kafka`](_examples/messaging-kafka/) | Kafka producer/consumer integration and offset handling |
| [`clean-arch`](_examples/clean-arch/) | Golden-path service: DDD/Clean layering with the whole dependency graph — starters, repositories, handlers, background units — wired by the provider container; HTTP API, PostgreSQL transactional outbox, Kafka consumption |
| [`start`](_examples/start/) | Assembly layer: a runtime provider container — logging, probes, HTTP, and named database pools as ordinary providers next to the application's own constructors |
| [`schedule`](_examples/schedule/) | Scheduled work and deterministic clock-based tests |
| [`ha`](_examples/ha/) | Service registration and leader-election patterns |
| [`grpc`](_examples/grpc/) | gRPC server lifecycle, graceful stop, and opt-in client resilience |
| [`observability`](_examples/observability/) | OpenTelemetry providers, lifecycle events, and instrumentation adapters |
| [`testing`](_examples/testing/) | Lifecycle test helpers and testing patterns |

See the [examples index](_examples/README.md) for run instructions.

## Documentation

- [Application usage guide](docs/USAGE.md) — service composition, HTTP and health wiring, starters, shutdown, observability, and testing; [中文](docs/USAGE_ZH.md).
- [Core design](docs/DESIGN.md) — lifecycle contracts, shutdown model, and package boundaries.
- [Configuration](docs/CONFIG.md) — static loading and dynamic configuration.
- [Messaging](docs/MESSAGING.md) — messaging contracts, acknowledgements, retries, and drivers.
- [Migration from lynx](docs/MIGRATION.md) — API mapping and migration patterns.
- [API reference](https://pkg.go.dev/github.com/deeplooplabs/orbit) — generated Go package documentation.
- [Contributing and development](CONTRIBUTING.md) / [贡献与开发](CONTRIBUTING_ZH.md).

Some in-depth design documents are currently maintained in Chinese.

## Test

This is a multi-module repository. A root-level `go test ./...` does not cover nested modules or the examples. The `mise.toml` pins Go 1.25.0 and provides these root-level tasks:

```bash
mise install
mise run test
mise run test-race
```

For the Docker-backed Kafka integration tests, see [`CONTRIBUTING.md`](CONTRIBUTING.md#kafka-integration-tests). Windows users can run these Bash scripts through Git Bash or WSL.

## Contributing

Bug reports, documentation improvements, and pull requests are welcome. Read the [contribution guide](CONTRIBUTING.md) before changing code or adding a module. The guide documents the repository's test commands, module boundaries, and review checklist.

## License

Copyright © 2026 The orbit Authors.

Licensed under the [Apache License, Version 2.0](LICENSE). Unless required by applicable law or agreed to in writing, software distributed under this license is provided on an "AS IS" BASIS, without warranties or conditions of any kind. See the license text for the permissions and limitations that apply.
