# Contributing to orbit

Thank you for considering a contribution. Bug reports, code, tests, and documentation improvements are welcome. This guide describes the repository's local development and review expectations; it does not create a separate CLA or contribution process.

- [Development setup](#development-setup)
- [Repository layout](#repository-layout)
- [Build and test](#build-and-test)
- [Documentation](#documentation)
- [Design and module boundaries](#design-and-module-boundaries)
- [Starters and the assembly layer](#starters-and-the-assembly-layer)
- [Wire-generated code](#wire-generated-code)
- [Submitting a change](#submitting-a-change)
- [License](#license)

## Development setup

Prerequisites:

- mise, which installs the Go version pinned in `mise.toml` and provides common project tasks.
- Bash. On Windows, use Git Bash or WSL.
- Docker only when running the real Kafka integration tests.

Clone the repository and work from its root or from an individual module directory:

```bash
git clone https://github.com/deeplooplabs/orbit.git
cd orbit
mise install
```

`mise install` installs Go 1.25.0 for this repository. The root `go.work` connects the repository's modules for local development. It does not change module requirements for downstream users.

## Repository layout

| Path | Purpose |
|---|---|
| `*.go`, `go.mod` | Dependency-free core module |
| `contrib/` | Optional and independently versioned modules and adapters |
| `_examples/` | Runnable examples; each example is a separate Go module |
| `docs/` | Application usage guides, design references, and feature documentation |
| `scripts/test.sh` | Discovers and tests every Go module, then performs eligible standalone build checks |
| `scripts/doc-check.sh` | Checks documented references to exported project symbols |
| `scripts/kafka-it.sh` | Runs Kafka integration tests against a Docker-managed broker |

## Build and test

Run the repository test task from the root:

```bash
mise run test
```

The task invokes `scripts/test.sh`, which discovers directories containing `go.mod`, verifies that each is listed in the root workspace, runs `go test ./...` in every module, and runs `GOWORK=off go build` for modules that can be built independently of local unpublished modules. It continues after a module failure and reports a summary at the end.

Run the same suite with the race detector when practical, especially for concurrency or lifecycle changes:

```bash
mise run test-race
```

A root-level `go test ./...` is not a substitute: Go does not cross nested module boundaries, and it ignores directories whose names begin with `_`.

### Kafka integration tests

Kafka integration tests require Docker. The helper starts a single-node Apache Kafka 3.8.1 KRaft container when needed, waits for its port, runs the integration tests, and removes a container it created when the script exits:

```bash
mise run kafka-it-race
```

Use `mise run kafka-it` to run the same integration tests without the race detector.

Use `KAFKA_IT_PORT` to change the host port (default `19092`). Set `KAFKA_IT_KEEP=1` to keep a container created by the script after the test run. A running container with the helper's expected name is reused.

### Documentation checks

Run the documentation symbol check after changing Markdown that contains API references:

```bash
mise run doc-check
```

The script also checks its default documentation set. It verifies selected backticked references to project symbols; it does not validate Markdown links, prose accuracy, or code examples. Review those separately.

## Documentation

Keep the two top-level READMEs aligned in scope and factual claims. When changing user-visible behavior or setup steps, update both `README.md` and `README_ZH.md`. Keep `docs/USAGE.md` and `docs/USAGE_ZH.md` aligned when application setup or composition guidance changes, and keep the contribution guides aligned when repository workflow changes.

The deeper design references in `docs/` are maintained primarily in Chinese. Update the relevant reference when a change alters a documented contract or design decision; do not treat historical decision records as current API documentation.

## Design and module boundaries

- **Keep the root module small.** The root module has no third-party dependencies and does not import `net`, `net/http`, or `encoding/json`. Put optional integrations in their own `contrib` module.
- **Keep wiring explicit.** Do not add global mutable state, implicit environment or command-line reads, automatic interface-based registration, or mutation of the standard library's global logger. Construct dependencies in ordinary Go code and pass them explicitly. Starters follow the same rule: the application declares each one it wants in `start.With` (or through the starter's `Provide` with Wire), and a starter never enables itself.
- **Preserve lifecycle safety.** A `Unit` must tolerate `Up` and `Down` overlapping. Put resource cleanup in one place rather than closing the same resource from both `Up`'s cancellation path and `Down`.
- **Use contexts and budgets as contracts.** Component shutdown paths should honor their context. A framework timeout bounds waiting; it cannot forcibly terminate a goroutine that ignores cancellation.
- **Prefer deterministic tests.** Avoid timing sleeps where the repository's fake clock or lifecycle test helpers can express the behavior directly.
- **Format Go code with `gofmt`.** Add or update tests for behavior changes, and keep public API documentation in sync with exported behavior.

### Multi-module repository

Every directory containing a `go.mod` is an independent Go module, and module paths must match their directory paths. When adding a module:

1. Add its directory to the root `go.work` `use` list.
2. Keep `replace` directives out of `go.mod`. Versioned replacements needed for local, unpublished modules belong only in the root `go.work`.
3. Declare only the dependencies the module actually needs; keep third-party dependencies out of the core module.
4. Ensure the repository test script discovers and tests the module.
5. If the module is released, add it to the `modules` list in `scripts/tag-modules.sh`, keeping the list in dependency order.
6. When the module requires a sibling module that has no release tag yet, add the matching versioned `replace` to the root `go.work`. The test script then skips the standalone `GOWORK=off` build check for this module. `go mod tidy` cannot resolve an untagged local version, so maintain that `go.mod` by hand until the tags exist, then run `go mod tidy`.

Modules are released independently. A change that adds or changes a dependency on another repository module may also require updating workspace replacements for local testing. See the installation notes in [README.md](README.md#install).

Create and atomically push the core and contrib release tags from a clean, pushed commit with `mise run tag-modules -- X.Y.Z`; append `--dry-run` to preview them. Standalone demo modules under `_examples/` are intentionally not release-tagged.

### Starters and the assembly layer

`contrib/start` defines how a service is assembled from configuration: a `Bootstrap` and the `Starter` contract. Concrete starters live with the module they assemble. When adding one:

- Put the starter in its own module under `<module>/starter`, requiring that module and `contrib/start`. Applications that use only the base module must not pull the assembly layer into their module graph.
- Define it as a package-level `var Starter = start.NewStarter(name, new, (*Product).Build)`. The constructor only stores configuration. Validation and I/O — opening pools, listening — belong in `Build`, which runs synchronously inside `start.New` (or `Starter.Enable`); honor the context it receives. Register each resource with `Builder.Closer` as soon as it exists, and do not roll back yourself: `Abort` is the only rollback path.
- Provide a `Provide(b, …)` function so the starter can join a Wire graph: it calls `Starter.Enable` and returns the product; business output such as the root handler goes in through `Starter.With`.
- A configuration section is a plain struct with `yaml` tags, or a map of structs keyed by name, placed wherever it fits in the application's config struct: the assembly layer finds it **by type**, so it must appear exactly once. Map fields, such as named databases or Kafka topics, cannot be reached through `env` tags.
- Test the `Build` failure path, the close order relative to the other starters, and the error reported when the handle is used before `Build`.
- When the application completes the product after `Build` — `kafkastarter` takes a handler per consumer endpoint between `start.New` and `Run` — do not check that in `Build`. Register a unit and check it in its `Up`, so the gap fails at startup and names what is missing.

[`_examples/start/internal/ops`](_examples/start/internal/ops/ops.go) is a hand-written starter of fewer than a hundred lines, comments included. [Core design](docs/DESIGN.md) §16 is the normative reference.

### Wire-generated code

Commit Wire-generated injectors (`wire_gen.go`). Declare `github.com/google/wire/cmd/wire` as a `tool` in the example's `go.mod` and regenerate with `go tool wire ./...`. Do not use `go generate`: the directive in the generated file passes `-mod=mod`, which Go rejects inside the workspace. Confirm with `go tool wire diff ./...` before submitting.

## Submitting a change

Before opening a pull request:

- Explain the problem and the intended behavior in the pull request description.
- Add or update tests for code changes and documentation for user-visible changes.
- Run the relevant checks above and report exactly which commands passed or were skipped.
- Keep unrelated formatting or refactoring out of the change where possible.

For questions or reproducible bug reports, use [GitHub Issues](https://github.com/deeplooplabs/orbit/issues). When intentionally submitting a contribution for inclusion, the Apache License, Version 2.0 applies as described in Section 5 of [LICENSE](LICENSE), unless the contributor explicitly states otherwise.

## License

By contributing, you agree that your contributions are offered under the Apache License, Version 2.0, subject to its terms. See [LICENSE](LICENSE).
