# igniti

**Explicit, bounded lifecycle supervision for Go services.**

[![Go Reference](https://pkg.go.dev/badge/github.com/deeplooplabs/igniti.svg)](https://pkg.go.dev/github.com/deeplooplabs/igniti)
[![Go Version](https://img.shields.io/badge/Go-1.25%2B-00ADD8?logo=go)](https://go.dev/dl/)
[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

**English** | [简体中文](README_ZH.md)

`igniti` is a small, standard-library-only Go library for running concurrent components and shutting them down safely. Assemble dependencies in plain Go, pass `[]igniti.Unit` to `igniti.Run`, and get ordered draining, bounded shutdown, LIFO resource cleanup, health state, and lifecycle events — without a container, global state, or hidden wiring.

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Lifecycle](#lifecycle)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Core Concepts and Options](#core-concepts)
- [Modules and Packages](#modules)
- [Examples](#examples)
- [Development and Testing](#development)
- [Design Principles and Non-Goals](#design)
- [Documentation](#documentation)
- [Contributing](#contributing)
- [License](#license)

<a id="overview"></a>
## Overview

The core idea is **construct first, run second**: things that run are `Unit`s, passive resources are `Closer`s, probe state is `Health`, and lifecycle occurrences are `Event`s. `igniti.Run` only supervises, tracks health state, and orchestrates shutdown; it does not run business logic, assemble objects, or take ownership of `main`.

The supervision loop is deliberately in the spirit of [`oklog/run`](https://github.com/oklog/run): run concurrently, react to termination, shut down the rest. `igniti` extends that model with `context` cancellation causes, bounded drain/stop/close phases, a three-state `Health` registry, LIFO `Closer`s, and `errors.Join` error aggregation — while deliberately not inheriting two `oklog/run` behaviors: unbounded waiting, and stopping everything when the first actor returns `nil`. It also avoids the DI-container model of `App` objects and service locators (Google Wire can still construct dependencies; see `contrib/builtin/wire`).

> **Project status:** The core, built-in extensions, standalone `contrib` modules, and eight runnable examples are implemented and tested together by `scripts/test.sh`. Releases are currently pre-v1 (`v0.x`), and each module is versioned independently. `igniti` is the successor to `lynx`; see the [migration guide](docs/MIGRATION.md) for a field-by-field mapping and gradual migration patterns.

<a id="features"></a>
## Features

- **Plain Go composition.** No `App`, `Plan`, builder graph, or service locator. Assembly is ordinary Go code in `main` or `run()`, and dependencies are passed as parameters or captured by closures.
- **Structural interfaces, flat dependencies.** Any type with `Up(ctx) error` and `Down(ctx) error` is a `Unit`; any type with `Close(ctx) error` is a `Closer`. Adapters do not need to import the root package, and the core imports none of them.
- **Bounded, predictable shutdown.** Shutdown is split into drain, stop, and close stages with independent budgets. Hanging components cannot block the process forever, and failures, shutdown errors, and close errors are joined rather than dropped.
- **Safe cancellation semantics.** `workCtx` keeps parent values without inheriting parent cancellation or deadline, so in-flight requests survive the drain window. `context.Cause(workCtx)` tells workers why they are stopping, including failure causes.
- **Explicit health and observability.** `Health` tracks a monotonic `Starting → Running → Draining` state and runs checks concurrently under the caller's deadline. Nine lifecycle events are emitted to non-blocking sinks and logged through `log/slog` by default.
- **Modular by dependency boundary.** The root module has zero third-party dependencies and does not import `net`, `net/http`, or `encoding/json`. Pure-stdlib helpers ship in `contrib/builtin`; integrations with external dependencies live in separate modules so you only pull what you import.

<a id="lifecycle"></a>
## Lifecycle

### State and stage flow

```text
main / run(): construct dependencies -> net.Listen -> build logger/config -> register checks, drain fns, closers
                                      |
                                      v
                         igniti.Run(ctx, units, opts...)
                         health: StateStarting -> StateRunning
                         emit app.starting + unit.up_invoking (slice order)
                         start every Unit.Up(workCtx) concurrently
                                      |
            +-------------------------+-------------------------+
            |                         |                         |
      graceful trigger          natural completion          failure
 SIGINT/SIGTERM or parent ctx     all Unit.Up -> nil      any Unit.Up error / panic
            |                         |                         |
            v                         v                         v
   +-----------------------------------------------------------------+
   | Drain: health -> StateDraining (readiness now returns 503)      |
   |        workCtx stays alive so in-flight work continues          |
   |        WithDrain funcs: graceful + completed (not failure)      |
   |        DrainTimeout LB window: graceful only, parallel w/ fns   |
   +-----------------------------------------------------------------+
                                      |
                                      v
   Stop: cancel workCtx(cause); emit unit.down_invoking events in slice order
         call every Unit.Down(stopCtx) concurrently
         shared stop budget = ShutdownTimeout (default 10s)
                                      |
                                      v
   Close: close WithClosers sequentially in LIFO order
          shared close budget = CloseTimeout (default 5s)
                                      |
                                      v
   Stopped: publish `app.stopped` last, seal the emitter and drain callbacks -> return errors.Join(...) or nil
```

### Shutdown triggers

| Trigger | `WithDrain` functions | `DrainTimeout` LB window | `context.Cause(workCtx)` | `igniti.Run` result (clean teardown) |
|---|---|---|---|---|
| OS signal (`SIGINT` / `SIGTERM` by default) or plain parent `cancel()` | Run concurrently | Waits (up to `DrainTimeout`) | `context.Canceled` | `nil` |
| Parent canceled with a custom `WithCancelCause` cause or deadline exceeded | Run concurrently | Waits (up to `DrainTimeout`) | The custom cause / `context.DeadlineExceeded` | Includes the cause via `errors.Join` |
| Every `Unit.Up` returns `nil` (natural completion) | Run concurrently | Does not wait | `context.Canceled` (cleanup after completion) | `nil` |
| Any `Unit.Up` returns a non-nil error or panics | Skipped | Skipped | Triggering error (wrapped with the unit label; panics carry a stack trace) | Non-nil; wrapped non-panic errors match `errors.Is` |

Key guarantees to rely on when writing components:

- **One `nil` return does not stop the application.** If a migration, warm-up, or producer unit finishes early and returns `nil`, other units keep running. Shutdown is only triggered once *all* `Up` calls have returned `nil` (or by a signal, parent cancellation, or failure). Its `Down` is still called once when application shutdown eventually begins.
- **`Down` is called exactly once per slice element.** It does not need to be idempotent for the framework's sake, but it must be safe to run concurrently with `Up`, or after `Up` has already returned. Do not pass the same `Unit` instance twice in `units`. Put teardown logic in one place — either `Down` (for two-method units) or `defer` inside `Up` (for `UnitFunc`, whose `Down` is a no-op).
- **Contexts carry values, not app singletons.** `workCtx`, `stopCtx`, and close contexts inherit values from the parent `ctx` via `context.WithoutCancel`, so trace or request-scoped metadata survives while deadlines are controlled by stage budgets.
- **Budgets bound waiting, not goroutine lifetime.** `Down` and `Closer` contexts are detached from parent cancellation and bounded by their stage deadline. When a stage budget expires, `igniti.Run` stops waiting and moves on; a component that ignores its context may still be running in the background.
- **Shutdown time is bounded.** With `W` = `DrainTimeout` and `F` = `DrainFuncTimeout` (only counted when at least one non-nil drain function is registered), the upper bounds measured from the shutdown trigger are:

```text
Graceful shutdown:    max(W, F) + ShutdownTimeout + CloseTimeout
Natural completion:   F + ShutdownTimeout + CloseTimeout
Failure:              ShutdownTimeout + CloseTimeout

Defaults: W = 0, F = 3s, ShutdownTimeout = 10s, CloseTimeout = 5s.
W and F run in parallel (never summed). The bounds do not grow with the number of units.
```

Drain function errors or timeouts are logged through the configured logger and do not change the `Run` return value. Close budget exhaustion and individual `Close` errors are returned.

<a id="installation"></a>
## Installation

`igniti` requires **Go 1.25 or later**.

To build an HTTP service like the quick start below, fetch the core module and the `contrib/builtin` and `contrib/web` modules:

```bash
go get github.com/deeplooplabs/igniti@latest
go get github.com/deeplooplabs/igniti/contrib/builtin@latest
go get github.com/deeplooplabs/igniti/contrib/web@latest
```

Fetch additional integrations only when you need them:

```bash
go get github.com/deeplooplabs/igniti/contrib/config@latest
go get github.com/deeplooplabs/igniti/contrib/messaging@latest
go get github.com/deeplooplabs/igniti/contrib/messaging-kafka@latest
go get github.com/deeplooplabs/igniti/contrib/grpc@latest
go get github.com/deeplooplabs/igniti/contrib/sql@latest
```

**Multi-module versioning rules — read this before pinning versions:**

- **Every module is tagged independently.** This repository is a multi-module workspace: each directory containing a `go.mod` is its own Go module. Tags follow Go's submodule convention — for example, root `v0.2.0` and submodule `contrib/config/v0.2.0` are different tags. Do not pass the root module's tag when requesting an older version of a submodule; use `@latest`, a version specific to that module, or inspect available versions with `go list -m -versions <module-path>`.
- **Packages are grouped into modules.** `ignititest` belongs to the root module. All packages under `contrib/builtin/...` belong to the single module `github.com/deeplooplabs/igniti/contrib/builtin`. `contrib/messaging/memory` belongs to the module `github.com/deeplooplabs/igniti/contrib/messaging`. Other `contrib/<name>` directories listed in the [module tables](#modules) are standalone modules.
- **No `replace` directives in `go.mod`.** Module paths strictly equal directory paths. None of the repository's `go.mod` files contains a `replace` directive. The root `go.work` (with versioned `replace` directives) exists only for local multi-module development and has no effect on downstream users running `go get`.

<a id="quick-start"></a>
## Quick Start

The following complete program starts an HTTP server with JSON logging, an up-front bound listener (so port conflicts fail before `igniti.Run`), health probes, a standard middleware chain, a 5-second graceful drain window, and log flushing during the close phase.

Save as `main.go` in a module that has the three modules from [Installation](#installation), then run it:

```go
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"syscall"
	"time"

	"github.com/deeplooplabs/igniti"
	ignitihttp "github.com/deeplooplabs/igniti/contrib/builtin/http"
	ignitilog "github.com/deeplooplabs/igniti/contrib/builtin/log"
	"github.com/deeplooplabs/igniti/contrib/web"
)

const listenAddr = "127.0.0.1:8080"

func main() {
	if err := run(context.Background()); err != nil {
		slog.Error("application exited", "err", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	logger, flush, err := newLogger()
	if err != nil {
		return err
	}

	// Bind the port up front: conflicts fail synchronously and ln.Addr() is known now.
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", listenAddr, err)
	}
	// Down closes the listener via http.Server.Shutdown; this defer covers early returns before Run finishes setup.
	defer func() { _ = ln.Close() }()

	// Register checks explicitly; igniti.Run advances the state (Starting -> Running -> Draining).
	h := igniti.NewHealth()
	if err := h.Add("self", func(context.Context) error { return nil }); err != nil {
		return err
	}

	mux := http.NewServeMux()
	web.MountHealth(mux, h) // GET /healthz/live and GET /healthz/ready
	mux.HandleFunc("GET /hello/{name}", func(w http.ResponseWriter, r *http.Request) {
		logger.InfoContext(r.Context(), "request", "name", r.PathValue("name"))
		_ = web.JSON(w, http.StatusOK, map[string]string{"hello": r.PathValue("name")})
	})
	handler := web.Chain(mux, // first middleware is outermost and runs first
		web.RequestID(),
		web.AccessLog(logger),
		web.Recover(logger),
		web.MaxBody(1<<20),
		web.Timeout(10*time.Second),
	)
	srv, err := web.NewServer(handler)
	if err != nil {
		return err
	}

	return igniti.Run(ctx,
		[]igniti.Unit{igniti.Named("http", ignitihttp.New(srv, ln))},
		igniti.WithLogger(logger),
		igniti.WithHealth(h),
		igniti.WithDrainTimeout(5*time.Second),         // graceful LB propagation window
		igniti.WithClosers(ignitilog.Closer{F: flush}), // flush logs after the stop stage
		igniti.WithSignals(os.Interrupt, syscall.SIGTERM),
	)
}

func newLogger() (*slog.Logger, ignitilog.Flushable, error) {
	h, flush, err := ignitilog.NewHandler(ignitilog.StdlibJSON, ignitilog.Config{
		Level:  "info",
		Writer: os.Stderr,
	})
	if err != nil {
		return nil, nil, err
	}
	return slog.New(ignitilog.NewAttrsHandler(h)), flush, nil
}
```

Run and probe it:

```bash
go run .

# In another terminal:
curl http://127.0.0.1:8080/hello/Ada
curl http://127.0.0.1:8080/healthz/ready
curl http://127.0.0.1:8080/healthz/live

# Stop with Ctrl+C or SIGTERM. During the 5s drain window, readiness returns 503 while
# /hello and liveness keep serving in-flight traffic. Shutdown then completes cleanly.
```

While running, `/healthz/ready` returns `{"status":"ok","checks":{"self":"ok"}}`. Once draining starts it returns HTTP `503` with `{"status":"draining"}`, whereas `/healthz/live` always returns `200` as long as the process is alive and serving HTTP.

**Swapping the logging backend:** `ignitizap.JSON` from [`contrib/log-zap`](contrib/log-zap/) or `ignitizerolog.JSON` from [`contrib/log-zerolog`](contrib/log-zerolog/) can be passed directly as the first argument to `ignitilog.NewHandler` in place of `ignitilog.StdlibJSON` (or use their `Console` variants). `Config.LevelVar` and `Flushable` handling stay the same.

For a fuller service, see [`_examples/web`](_examples/web/), which adds `config.Load` (defaults < YAML < env), strict JSON decoding with RFC 9457 `Problem` responses on `POST /echo`, and a separate operations listener exposing `/loglevel`, `/version`, and `pprof` on a private mux.

<a id="core-concepts"></a>
## Core Concepts and Options

### Core contracts

| Concept | Public API | Contract |
|---|---|---|
| `Unit` | `Up(ctx) error`, `Down(ctx) error`; helpers `UnitFunc`, `NewUnit`, `Named` | `Up` blocks and its `ctx` is canceled by the framework at the stop stage. `Up` returning `nil` means natural completion (does not affect other units); non-nil error or panic triggers application shutdown. Every element's `Down` is called once with a budgeted context that is isolated from parent cancellation. Wrap the outermost unit passed to `igniti.Run` with `Named` to label logs and events. |
| `Closer` | `Close(ctx) error`; helper `CloseFunc` | Passive resource closed after the stop stage, sequentially in reverse registration order (LIFO), sharing `CloseTimeout`. Use `defer` for ordinary resources; register a `Closer` when a resource must stay open while units run and drain (for example `Publishers`, shared transports, or DB pools). If the close budget runs out, remaining closers are skipped and reported in the returned error. |
| `Health` | `NewHealth`, `Add(name, check)`, `State`, `Check(ctx)`, `Report(ctx)` | Monotonic state machine: `StateStarting → StateRunning → StateDraining` (moves to `Running` when `igniti.Run` starts and `Draining` on shutdown if passed via `WithHealth`). `Add` rejects empty names, `nil` checks, and duplicates. `Check` and `Report` run checks concurrently, recover panics, and return on caller context cancellation or deadline. HTTP rendering is in `contrib/builtin/health` or `web.MountHealth`. |
| `Emitter` / `Topic[T]` | `NewEmitter`, `NewTopic[T](em, kind)`, `Topic.Subscribe(func(context.Context, T))`, `Topic.Publish(ctx, ev)`, `WithEmitter(em)` | Each emitter owns nine typed lifecycle topics and may host any number of custom topics. A topic binds to its emitter once; callbacks receive the exact publish context. Events share one FIFO, serial dispatcher; idle publishes finish callbacks before returning, while publishes during a callback enqueue and return. `AppStoppedEvent` seals the emitter and `Run` waits for queued callbacks to drain. Lifecycle records with `igniti.event`, `unit`, and `err` are logged even when no topic is subscribed. |
| `igniti.Run` | `Run(ctx, units, opts...) error` | The only entry point. Runs units concurrently and supervises until drain, stop, close, and result aggregation finish. Aggregates failures, shutdown errors, close errors, and timeouts with `errors.Join`; returns `nil` on clean signal or plain cancellation. Fails fast with `ErrNoUnits` for empty `units`, returns an error for a `nil` `ctx` or `nil` unit, and returns `ctx.Err()` immediately without starting units if `ctx` is already canceled. |

### `igniti.Run` options

Defaults apply only when an option is omitted. For all four core duration options below, any `d >= 0` takes effect — passing `0` explicitly means zero budget or zero wait, and negative values are ignored.

| Option | Behavior (default) |
|---|---|
| `WithLogger(l)` | Logger for framework lifecycle records (`slog.Default()`). Never writes `slog.SetDefault`. |
| `WithHealth(h)` | Connects `*Health` state transitions to `igniti.Run` (`nil` by default: no health state is touched). |
| `WithDrain(fns...)` | Drain actions such as service deregistration, run concurrently on graceful and natural-completion paths (`none`). |
| `WithDrainTimeout(d)` | Load-balancer / discovery propagation window on graceful shutdown only (`0`). Runs in parallel with drain functions. |
| `WithDrainFuncTimeout(d)` | Execution budget for `WithDrain` functions (`3s`). |
| `WithShutdownTimeout(d)` | Shared budget for canceling `workCtx`, concurrent `Down` calls, and waiting for `Up` exits (`10s`). |
| `WithCloseTimeout(d)` | Shared budget for sequential LIFO `Close` calls (`5s`). |
| `WithClosers(cs...)` | Registers passive resources to close after the stop stage (`none`; `nil` entries are skipped). |
| `WithEmitter(em)` | Connects a pre-created emitter and its bound Topics to this `Run` (`nil` by default creates a fresh emitter; each emitter can be adopted by `Run` once). |
| `WithSignals(sigs...)` | OS signals to listen for (`os.Interrupt`, `syscall.SIGTERM`). Explicitly passing no arguments, `WithSignals()`, disables built-in signal handling (useful in tests, embedded services, or multiple `Run` instances in one process). |

<a id="modules"></a>
## Modules and Packages

`igniti` separates modules by dependency boundary rather than by packaging everything into one binary. Only seven standalone modules introduce non-`igniti`, non-standard-library dependencies (`config`, `messaging-kafka`, `grpc`, `schedule`, `registry-redis`, `log-zap`, `log-zerolog`); the core, `contrib/builtin`, `web`, `messaging`, `registry`, `cluster`, and `sql` use only the standard library plus other `igniti` modules.

In the tables below, **all package and module paths are relative to `github.com/deeplooplabs/igniti`** (for example, `contrib/web` is `github.com/deeplooplabs/igniti/contrib/web`, and `.` is `github.com/deeplooplabs/igniti`).

### Core and `contrib/builtin` packages

All seven `contrib/builtin/*` packages below are delivered by a single module (`contrib/builtin`) and have no third-party dependencies.

| Package path | Owning module | Package name (suggested alias) | What it provides |
|---|---|---|---|
| `.` | `.` | `igniti` | Core contracts (`Unit`, `Closer`, `Health`, typed lifecycle events, `Emitter`, `Topic[T]`, `State`), `igniti.Run`, options, `UnitFunc`, `NewUnit`, `Named`, `CloseFunc`, `ErrNoUnits`. |
| `ignititest` | `.` | `ignititest` | Core testing helpers (like `httptest` for lifecycle): `ignititest.Run` (cleanup cancels and joins `fn`), `ignititest.Logger` (logs via `testing.TB`), `RecordLifecycle(em)` and generic `Record`/`Of` helpers for typed Topics. |
| `contrib/builtin/http` | `contrib/builtin` | `http` (`ignitihttp`) | `ignitihttp.New(srv, ln)` adapts a standard `*http.Server` and an already-bound `net.Listener` into a `Unit`. `Down` calls `http.Server.Shutdown` and forces `Close` if the budget is exhausted. Does not import the root package. |
| `contrib/builtin/health` | `contrib/builtin` | `health` | HTTP JSON probes for `*Health`: `LivenessHandler` (always `200`, never calls business checks) and `ReadinessHandler` (`200` only in `StateRunning` with passing checks; `503` otherwise, with per-check `checks` details and a default `2s` check budget). |
| `contrib/builtin/log` | `contrib/builtin` | `log` (`ignitilog`) | Explicit `slog` wiring: `Config`, `ignitilog.NewHandler`, `ignitilog.StdlibJSON` / `ignitilog.StdlibText`, `ignitilog.ParseLevel`, `Flushable`, `ignitilog.Closer{F}`, and request-scoped attribute helpers (`WithAttrs`, `AttrsFrom`, `NewAttrsHandler`). Flush on `*os.File` only calls `fsync` for regular files, so pipes and terminals (such as container stderr) do not fail cleanly on shutdown. |
| `contrib/builtin/clock` | `contrib/builtin` | `clock` | Time seam: `Clock` interface, `clock.Real()` for production, and public `clock.NewFake(t)` (`Advance`, `Set`) for deterministic tests without `time.Sleep`. |
| `contrib/builtin/debug` | `contrib/builtin` | `debug` | `debug.New` returns an `http.Handler` on its own **private** mux with `pprof`, `GET`/`PUT`/`POST /loglevel` (operates directly on an injected `*slog.LevelVar`), and `GET /version`. Mount it on a separate operations listener and do not expose `http.DefaultServeMux` publicly (`net/http/pprof` registers handlers on it during `init`). |
| `contrib/builtin/ordered` | `contrib/builtin` | `ordered` | `ordered.New(name, units...)` combines units into one unit that starts them sequentially (waiting for an optional `Ready() <-chan struct{}` channel) and shuts them down in reverse order. Prefer `net.Listen` up front and synchronous dependency checks in constructors for most services. |
| `contrib/builtin/wire` | `contrib/builtin` | `wire` | `wire.NewCleanup(fn)` adapts a `func()` into an idempotent (`sync.Once`) `Closer`, so the same cleanup can safely be both `defer`red and registered with `WithClosers`. Wire only builds dependencies; lifecycle stays in plain Go. |

### Standalone modules

| Module (`go get`) | Package name / suggested alias | Third-party deps | Highlights |
|---|---|---|---|
| `contrib/config` | `config` | `gopkg.in/yaml.v3` | Static `config.Load[T]` with precedence `defaults < YAML/JSON file < env` (full-name `env:"APP_X"` tags plus YAML `${VAR}` / `${VAR:-default}` placeholders; unknown file keys rejected; `WithoutEnv` disables both env entry points). Dynamic `Store[T]` atomic snapshots with `OnChange`, plus `FileSource` and `WatchUnit` as a reload `Unit`. Never searches the working directory or parses `os.Args`. |
| `contrib/web` | `web` | none | Standard-library-shaped HTTP helpers: `Chain` and middleware (`RequestID`, `AccessLog`, `Recover`, `MaxBody`, `Timeout`), strict `Decode`, `JSON`, RFC 9457 `Problem`, `Handle` with `ErrorMapper`, `NewServer` with safe defaults (`ReadHeaderTimeout` 10s, `IdleTimeout` 120s), and `MountHealth`. Zero third-party dependencies; compatible with any `net/http` router or middleware. |
| `contrib/grpc` | `grpc` (`ignitigrpc`) | `google.golang.org/grpc` | `ignitigrpc.New(srv, ln)` adapts `*grpc.Server` and a pre-bound listener into a `Unit`: `Serve`, `GracefulStop`, and forced `Stop` when the shutdown budget expires. Does not import the root package. |
| `contrib/messaging` (includes `contrib/messaging/memory`) | `messaging` / `memory` | none | Driver-agnostic messaging with zero third-party and no root-package import. Fixed logical/physical `Topic` pairs, `Publishers` (`Closer`) and `Subscriptions` (`Unit`), single-stream `Sender`/`Receiver` pump SPI, Ack protocol, `Retry`, `ErrorHandler`, `DLQErrorHandler`, typed helpers (`SubscribeTyped`, `HandleTyped`), key/partition ordering and concurrency, and `WithInflightTimeout`. `memory` is an in-memory broker with Kafka-like group/offset semantics for tests and local runs. |
| `contrib/messaging-kafka` | `kafka` | `segmentio/kafka-go` | Kafka driver on an explicit `NewBroker(Config)` that owns a shared `Transport` (`Ping`, `Close`, `NewSender`, `NewReceiver`). Commits contiguous acknowledged offset prefixes synchronously and flushes offsets on close. Consumers never auto-create topics (`Metadata`-based readiness checks); producer auto-creation defaults to false. Supports TLS and SASL. |
| `contrib/schedule` | `schedule` | `robfig/cron/v3` | `Scheduler` is itself a `Unit`. Register `Cron` or `Every` tasks with `WithExclusive` (skip overlapping runs in-process), `WithImmediate`, `WithTaskTimeout`, and `WithLock` (explicit cross-instance lock seam). Task contexts derive from `Up` and are canceled on shutdown. Uses `clock.Clock` for deterministic tests. |
| `contrib/registry` | `registry` | none (depends on `contrib/builtin`) | `NewRegistrar` is a `Unit` whose idempotent `Deregister(ctx)` also serves as a `WithDrain` action (`Registrar` coordinates `Deregister` and `Down` so it runs once). Also includes a client-side `Resolver` (watch-backed cache, stale-while-revalidate max age, polling fallback, `Subscribe`) and `Picker`s (`RandomPicker`, `RoundRobinPicker`, `RendezvousPicker`). `NewMemory` provides an in-memory backend. |
| `contrib/registry-redis` | `registryredis` | `redis/go-redis/v9` (plus `miniredis` in tests) | `New(rdb, opts...)` returns a `Client` implementing both `registry.Backend` and `registry.Discovery` on Redis: upsert registration, Lua conditional TTL renewal on heartbeat, idempotent deregistration, and Pub/Sub invalidation with fallback polling (covers silent key expiry). `Close` stops its watchers and never closes the caller's injected Redis client. |
| `contrib/cluster` | `cluster` | none (depends on `contrib/builtin`) | `NewSingleton(name, elector, term)` is a `Unit` for leader-elected single-active workloads. Each lease acquisition calls `term(termCtx)` as a fresh function invocation with fresh local state; losing the lease cancels `termCtx` **and joins `term` before campaigning again**, structurally preventing overlapping terms. `Elector`/`Lease` interfaces plus `NewMemoryElector` (with TTL and fencing) are included. |
| `contrib/log-zap` | `zap` (`ignitizap`) | `go.uber.org/zap` (`zap/exp` official slog handler) | `ignitizap.JSON` and `ignitizap.Console` match `ignitilog.NewHandler`'s build function signature and are interchangeable with `StdlibJSON` / `StdlibText`. Field keys follow Zap presets while values keep `slog` encoding (durations in ns, `RFC3339Nano` time); `LevelVar` gates levels, default Error-stacktrace output is disabled, and writer writes are synchronized. |
| `contrib/log-zerolog` | `zerolog` (`ignitizerolog`) | `rs/zerolog` | `ignitizerolog.JSON` and `ignitizerolog.Console` plug into `ignitilog.NewHandler` via Zerolog's official slog handler. Output follows Zerolog conventions (`level`/`time`/`message` keys, durations in ms, dot-joined groups), with `LevelVar` gating and proper `slog` group semantics enforced by the adapter; never maps to fatal/panic exit levels. |
| `contrib/sql` | `sql` (`ignitisql`) | none (standard library `database/sql` only) | Common `database/sql` wiring: `ignitisql.Config` (driver + DSN + pool; zero values mean unset, negatives rejected by `Validate`), `ignitisql.Open(cfg, opts...)` returning a standard `*sql.DB` without establishing a connection, `ignitisql.OpenConnector(cfg, opts...)` exposing the underlying connector for manual assembly (e.g. stacking an outer instrumentation wrapper such as otelsql), plus driver-level middleware with the same shape as web / messaging — `WithHook` routes every data-plane call (query / exec / prepare / transaction) through `func(next) next` chains (`QueryMiddleware`, `ExecMiddleware`, `PrepareMiddleware`, `BeginTxMiddleware`, `CommitMiddleware`, `RollbackMiddleware`; the hook passed first runs outermost), so rewriting arguments, rejecting a call, retrying, and wrapping `driver.Rows` are plain function calls. Pool-management calls (`Ping`, `IsValid`, `ResetSession`) pass through untouched so readiness probes never flood middleware, and the driver's optional interfaces (`NamedValueChecker`, `ColumnConverter`, …) keep working (`DriverConn` unwraps the connection `(*sql.Conn).Raw` hands out, so assertions on driver-specific types such as `*pgx.Conn` still work). Ships `Logging`: a slog middleware (success at Debug, slow calls at Warn via `WithSlowThreshold`, failures at Error; args stay off by default because they may contain sensitive data). Legacy-only drivers are fully supported with the standard library's own fallback semantics (`WrapConnector` for callers holding their own connector) |

Cross-cutting conventions:

- **Read-only default logger.** When a logger is not injected (or passed as `nil`), components read `slog.Default()` at construction time. No package ever calls `slog.SetDefault`; inject a logger writing to `io.Discard` if you want silence.
- **Fail-fast validation.** Constructors that accept validated options return `(T, error)` and reject invalid durations or counts at assembly time (for example `web.NewServer`, `schedule.New`, `config.NewFileSource`, `memory.NewBroker`, `registry.NewRegistrar`, `cluster.NewSingleton`). Core timeout options (`0` valid, negative ignored), `web.Timeout` (`d <= 0` passes through), `web.MaxBody` (`n < 0` unlimited), and `http.New` / `grpc.New` / `ordered.New` (validate on `Up`) are documented exceptions.
- **Explicit package aliases.** Packages named after their technology (`http`, `grpc`, `log`, `zap`, `zerolog`, `sql`) intentionally keep the technology's name rather than an `x` or `unit` suffix; alias them at the import site as shown above.

<a id="examples"></a>
## Examples

Eight runnable, independently testable examples live in [`_examples/`](_examples/). Each is its own module declaring only the dependencies it uses.

Clone the repository and run examples inside it so the root `go.work` resolves all modules to the local source tree:

```bash
git clone https://github.com/deeplooplabs/igniti.git
cd igniti

# From the repository root (uses go.work):
go run ./_examples/web
go run ./_examples/messaging
go run ./_examples/lifecycle -fail

# Or from an individual example directory:
cd _examples/schedule
go run .
```

| Example | Scenario | External services | What it demonstrates |
|---|---|---|---|
| [`web`](_examples/web/) | HTTP microservice | None | `config.Load` precedence and YAML placeholders, `net.Listen` up front, `contrib/web` middleware and `Problem` responses, probes, separate operations port (`debug` `/loglevel` + `pprof`), drain propagation window, LIFO closers with log flush last. |
| [`lifecycle`](_examples/lifecycle/) | Custom `Unit` lifecycles | None | Early `nil` completion not stopping peers, `-fail` fail-fast skipping drain, `context.Cause(workCtx)`, `Down` and `Closer` still running on failure, `ignititest` event assertions. |
| [`messaging`](_examples/messaging/) | Produce/consume, retry, DLQ | None (in-memory driver) | `Publishers` as `Closer` vs `Subscriptions` as `Unit`, `messaging.Retry` + `messaging.DLQErrorHandler` to `<logical>.DLT`, `messaging.OrderByKey` concurrency, explicit headers only, coordinated shutdown budgets. |
| [`messaging-kafka`](_examples/messaging-kafka/) | Real Kafka messaging | Docker (`docker compose up -d` pre-creates topics) | Explicit Kafka `Broker`, shared transport and `Ping`, `WithClosers(broker, pubs)` LIFO order, topic pre-creation (no consumer auto-creation), offset flush before close. |
| [`schedule`](_examples/schedule/) | Scheduled jobs | None | `Every` and `Cron` schedules, `WithExclusive`, `WithTaskTimeout`, `WithLock` seam, and `clock.Fake` for deterministic testing without sleeps. |
| [`ha`](_examples/ha/) | High availability and leader election | None (in-memory backends) | Service registration + `WithDrain` deregistration, `Singleton` failover without overlapping terms, constructing a fresh scheduler per term, and coordinating multiple `igniti.Run` calls in one process with `WithSignals()`. |
| [`grpc`](_examples/grpc/) | gRPC server lifecycle | None | `ignitigrpc.New`, handwritten `ServiceDesc` demo (no `protoc` codegen step required), listener pre-binding and service registration before `Serve`, `GracefulStop` and forced `Stop` on budget expiry. |
| [`testing`](_examples/testing/) | Testing patterns | None | `ignititest` boundaries, `clock.Fake` timer tests without sleeps, `httptest` probe tests, and `t.Parallel` safety without global state. |

Every example ships with tests runnable inside its directory via `go test -race ./...` (real-broker Kafka integration tests are skipped unless explicitly enabled; see [Development and Testing](#development)).

<a id="development"></a>
## Development and Testing

Because this is a multi-module repository, running `go test ./...` at the root **silently skips** every nested `go.mod` under `contrib/`, and Go also ignores the `_examples` directory because of its leading underscore.

Use `scripts/test.sh`, which discovers all `go.mod` files with Bash `globstar`, verifies every module directory is listed in `go.work`'s `use` list, runs tests inside each module even if an earlier module fails (and summarizes failures at the end), and runs `GOWORK=off go build` checks on modules that do not require locally unpublished modules. Scripts below use Bash (Git Bash or WSL on Windows).

```bash
bash scripts/test.sh                           # test all modules (default -timeout=120s) + standalone builds
bash scripts/test.sh -race                     # same, with the race detector enabled
bash scripts/doc-check.sh "$PWD/README_ZH.md"  # check symbol references in default docs + README_ZH.md

# Real Kafka integration tests against a Docker-managed Apache Kafka 3.8.1 (KRaft) container:
# starts the container, waits for readiness, runs -run Integration tests, and removes the container on exit.
bash scripts/kafka-it.sh -race
```

For `kafka-it.sh`, set `KAFKA_IT_PORT` to change the host port (default `19092`) or `KAFKA_IT_KEEP=1` to keep the broker container after testing.

<a id="design"></a>
## Design Principles and Non-Goals

### Principles

1. **Local reasoning over fewer keystrokes.** Health checks, drain actions, closers, and event sinks are registered by explicit function calls. Nothing is auto-discovered by interface assertions or silently attached behind your back.
2. **Names are promises.** Types and events only claim what the framework knows: `unit.up_invoking` means `Up` is about to be called, and `unit.up_invoked` means only that `Up` has returned (check `Err`), not that a port is listening or a dependency is ready. Port readiness comes from pre-binding `net.Listen`; application readiness is expressed by `Health`.
3. **Construction dependencies go in parameters or closures; per-call data goes in `context.Context`.** `Publisher`, database pools, config structs, and loggers do not belong in `ctx`.
4. **The framework is a library, not a container.** The entry point is a plain function call (`igniti.Run(ctx, units, opts...)`). Control flow stays in `main` / `run()`, and there are no global instances.
5. **Zero implicit environment reads in core and wiring packages.** The core never reads `os.Args`, searches the working directory for config files, calls `slog.SetDefault`, or sets a global OpenTelemetry provider. Configuration is loaded explicitly by `contrib/config` or by your own code.

### Non-goals

- **No DI container, service locator, or `App`/`Plan` assembler.** Wire structs in Go. For code-generated dependency construction, use Google Wire plus ordinary `defer` or `contrib/builtin/wire`.
- **No global slots.** No global config registry, global logger mutation, global OTel provider mutation, or framework singleton accessor.
- **No logger-in-ctx or dependency-in-ctx.** Only request-scoped data (trace IDs, deadlines, explicit log attributes) belongs in `context.Context`.
- **No automatic supervision restarts or actor/mailbox system.** Failed units shut down the application by default so an external supervisor (Kubernetes, systemd, etc.) or explicit policy can decide what to do next.
- **No web framework or logging kitchen sink.** `contrib/web` builds on `net/http` and does not invent a router, reflection binding, auth, or rate limiting. `contrib/builtin/log` wires `slog` handlers and flushing, and intentionally leaves multi-output, redaction, buffering, and sampling to composable handlers you choose. Messaging uses explicit `Retry` + `ErrorHandler` / DLQ rather than hidden infinite redelivery loops.

<a id="documentation"></a>
## Documentation

API reference is published on `pkg.go.dev`, starting from the [core package](https://pkg.go.dev/github.com/deeplooplabs/igniti); each standalone module's packages are also published at their full import URLs (for example, [`contrib/config`](https://pkg.go.dev/github.com/deeplooplabs/igniti/contrib/config)).

> Note: the in-depth design documents under `docs/` and the runnable example guides are currently written in Chinese.

| Document | Contents |
|---|---|
| [docs/DESIGN.md](docs/DESIGN.md) | Authoritative core model and design decisions: `Unit` (`Up`/`Down`) / `Closer` / `Health` / `Event` / `igniti.Run` contracts, shutdown state machine, error normalization, lifecycle events, module boundaries, and cross-repository conventions (§15). |
| [docs/CONFIG.md](docs/CONFIG.md) | Configuration contract: static `config.Load`, environment variable rules and placeholders, dynamic `config.Store` snapshots and `OnChange`. |
| [docs/MESSAGING.md](docs/MESSAGING.md) | Messaging model: logical vs physical topics, publisher/subscription layering, Ack/Retry/DLQ chain, contiguous-prefix offset commits, Kafka driver and in-memory driver contracts. |
| [docs/MIGRATION.md](docs/MIGRATION.md) | Migration from `lynx`: complete examples, API-by-API mapping, Google Wire integration, and gradual bridge patterns. |
| [docs/COVERAGE.md](docs/COVERAGE.md) | Feature coverage review against `lynx` and confirmed scope reductions. |
| [docs/MESSAGING-REDESIGN.md](docs/MESSAGING-REDESIGN.md) | Historical design record of the messaging model redesign and naming decisions. |
| [_examples/README.md](_examples/README.md) | Overview and run instructions for all eight runnable examples. |

<a id="contributing"></a>
## Contributing

Issues and pull requests are welcome on [GitHub](https://github.com/deeplooplabs/igniti/issues). To keep the architecture coherent and downstream builds reproducible, please follow these repository rules:

1. **Respect module boundaries.** A module's path must equal its directory path, and no `go.mod` may contain a `replace` directive. If you add a module, add it to the root `go.work` `use` list (with versioned `replace` entries there if needed for local unreleased versions) so `scripts/test.sh` can verify it.
2. **Keep dependencies minimal and explicit.** Keep the root module standard-library-only and free of `net`, `net/http`, and `encoding/json` imports. Put integrations with external dependencies in separate `contrib` modules, and avoid importing the root package when structural `Unit` / `Closer` compatibility suffices.
3. **Prefer explicit wiring over cleverness.** Do not add global mutable state, `slog.SetDefault` calls, interface-sniffing auto-registration, or implicit environment/flag reads. Follow the constructor, timeout, error-prefix, and panic-recovery conventions in `docs/DESIGN.md` §15.
4. **Write one-place cleanup logic.** Components implementing `Unit` must tolerate concurrent `Down` and `Up` execution and must not double-close resources in both `Up` cancellation handling and `Down`.
5. **Run the full verification before submitting.** Run `bash scripts/test.sh -race` (and `bash scripts/kafka-it.sh -race` for Kafka changes), plus `bash scripts/doc-check.sh "$PWD/README_ZH.md"` if you touch Markdown documentation. Keep `README.md` and `README_ZH.md` in sync when changing user-facing features or setup steps.

<a id="license"></a>
## License

Copyright © 2026 The igniti Authors.

Licensed under the Apache License, Version 2.0 (the "License"); you may not use this project except in compliance with the License. You may obtain a copy of the License in the [LICENSE](LICENSE) file or at <https://www.apache.org/licenses/LICENSE-2.0>.

Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.
