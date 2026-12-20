# CLAUDE.md

This file provides guidance to coding agents working with code in this repository. `AGENTS.md` is a symlink to this file, so agents that look for either name get the same guidance.

## Project Overview

Oxia is a distributed metadata store and coordination system written in Go, designed for large-scale distributed systems. It features a sharding architecture optimized for cloud-native applications.

## Build Commands

The tasks are recipes of the [`justfile`](justfile), run with [just](https://github.com/casey/just)
(`brew install just`, `cargo install just`, or see its
[installation guide](https://just.systems/man/en/packages.html)). `just` lists them all.

```bash
just build            # Build bin/oxia binary
just test             # Run all tests with coverage and race detection
just lint             # Run golangci-lint across all workspace modules
just proto            # Regenerate gRPC code from .proto files
just docker           # Build Docker image (oxia:latest)
just license-check    # Verify copyright headers
just license-format   # Auto-format copyright headers
just rust-fmt         # Format the Rust workspace (rust-fmt-check checks it)
just rust-lint        # Run clippy on the Rust workspace with -D warnings
just rust-test        # Run the Rust tests
```

## Running a Single Test

```bash
go test -v -run TestName ./path/to/package/...
```

## Project Structure

The codebase uses Go workspaces with 5 modules:

- **cmd/** - CLI entry points (Cobra-based). Commands: `server`, `coordinator`, `client`, `admin`, `standalone`, `health`, `wal`, `perf`
- **common/** - Shared code: gRPC proto definitions (`common/proto/`), RPC utilities, metrics, security
- **dev/** - Development tools: `coverignore` removes the blocks marked with `// coverage-ignore` from the coverage profile
- **oxiad/** - Server implementations:
  - `coordinator/` - Cluster management, shard orchestration, leader election
  - `dataserver/` - Data storage using Pebble (LSM-tree KV store)
  - `dataserver/wal/` - Write-ahead log implementation
- **tests/** - Integration tests

The client library, which exposes the `SyncClient` and `AsyncClient` interfaces, is in
[oxia-client-go](https://github.com/oxia-db/oxia-client-go).

## Architecture

```
Client (oxia-client-go) ──gRPC──> Coordinator (oxiad/coordinator/)
                                       │
                                       ▼
                                 Data Servers (oxiad/dataserver/)
                                 [Sharded, Pebble-backed storage]
```

Key components:
- **Coordinator**: Manages cluster state, shard assignments, and leader balancing
- **Data Servers**: Handle actual data storage/retrieval with WAL for durability
- **Client Library**: Provides sync/async APIs with automatic request batching

## Code Style

- Line length limit: 120 characters
- Import grouping: stdlib, external, then `github.com/oxia-db/oxia` (enforced by goimports)
- All Go files require Apache 2.0 license header
- Cyclomatic complexity limit: 15
- Cognitive complexity limit: 25
- Use the simplest design that meets the requirements, and look for an existing abstraction before adding another
  representation of the same concept
- Name types and methods for what they hold or do
- Comments explain why, not what: document the behavior, preconditions and failure modes of an API, and the
  non-obvious decisions and invariants; don't restate the code or narrate the history of a change, and keep them short
- Check the APIs in this checkout: an older release, or another project, may not match the code here

## Rust Style

The Rust workspace (`crates/`, [docs/rust](docs/rust)) follows the
[Google Rust style guide](https://google.github.io/styleguide/rustguide.html):

- Format with `just rust-fmt` (`cargo fmt --all`); CI checks the format with stable rustfmt. The guide's unstable
  rustfmt options are reviewed by convention, not enforced: one `use` per module (`imports_granularity = "Module"`),
  lowercase hex literals (`hex_literal_case = "Lower"`), and formatted macro matchers
  (`format_macro_matchers = true`).
- The rules that clippy can check are lints in `[workspace.lints.clippy]` (`Cargo.toml`) and `clippy.toml`;
  CI runs clippy with `-D warnings`.
- The other rules of the guide are checked in review: e.g. borrow rather than clone, prefer named fields to
  tuples and an `enum` to a `bool` parameter, and don't abbreviate.

## Changes

- **Keep changes focused**: one concern per pull request. Open a separate pull request for an unrelated issue found
  along the way.
- **Separate mechanical changes**: move and rename code in its own pull request, apart from the changes of behavior,
  so that each diff can be reviewed on its own, e.g. a file split, then the change to the split code.
- **Update the docs in the same change** when a behavior or an API changes.
- **Discuss large changes first**: open an issue, or a proposal in the GitHub Discussions, before a substantial
  change.

## Errors and Retries

- **Return errors, don't retry inside**: a function that does the work returns its error to the caller, and never
  retries in place. The caller decides whether and how to retry.
- **Retry in a wrapper**: when an operation must be retried, wrap it in `xxxWithRetries`, which calls `xxx`, e.g.
  `deleteShardWithRetries` and `deleteShard`. Retry with `oxiatime.NewBackOff(ctx)` so that it stops when the
  component closes, and mark the errors that must not be retried with `backoff.Permanent`.
- **Don't block an event loop**: a handler of an event loop never retries in place. If it fails, it sends its
  message to the channel again later, e.g. with `time.AfterFunc(time.Second, ...)`, or leaves it to the next
  periodic round. A request that has a caller waiting for it, e.g. a change of ensemble, fails fast instead and its
  caller retries it.

## Test Structure

- **One test file per source file**: the tests of `xxx.go` live in `xxx_test.go`, in the same package. Don't add
  test files per feature or per scenario (e.g. `xxx_leadership_test.go`); if a test file grows too large, split the
  source file, and its tests follow.
- **Naming**: name the tests `Test<Type><Method><Behavior>`, e.g. `TestRuntimeCreateNamespaceRepairsCommittedWrite`,
  or `Test<Function><Behavior>` for a function, without underscores.
- **Layout**: order the tests by the method they test, and put the fakes and helpers at the end of the file.
- **Fakes**: prefer one fake per interface, with a hook for each method a test overrides, over a fake type per test.
- **End-to-end tests**: the tests that run a cluster or go through the public endpoints live in the top-level
  `tests/` module, not in the package.
- **Coverage**: every statement is covered by a test. Reach a branch that the public behavior doesn't, in this
  order:
  1. Make the state impossible by construction, and remove the branch: e.g. a typed value instead of a type
     assertion, or drop an error result that is never returned.
  2. Use a failpoint (`common/failpoint`), which compiles to a no-op in release builds: to return the error
     of a call that can't fail, e.g. a Pebble call, or to reproduce a behavior that is hard to reach, e.g. pause a
     call at a named point to run a race deterministically, or crash between two steps.
  3. Only for process termination (`os.Exit`, `main`, signal handling) and for what the CI environment can't
     provide (a terminal, a CPU feature): mark the block with `// coverage-ignore: <reason>`.
- **No test-only shortcuts**: never ignore an error, remove a check, or add a seam that exists only for a test.

## Validation

- Add a regression test to every bug fix.
- Report the checks that actually ran and their results, e.g. `just test` and `just lint`, and the checks that were
  skipped.
- Verify the cause of a failure before calling it unrelated to the change.

## Commits and Pull Requests

- Sign off every commit with `git commit -s`: the DCO check fails without it.
- Prefix the titles with the type of change: `fix:`, `feat:`, `perf:`, `refactor:`, `test:`, `docs:`, `ci:`, `chore:`.
- Keep a pull request to one change, and its description short. Split a larger change into stacked pull requests.
- Open a pull request as a draft when an agent creates it, and mark it ready for review only after the contributor
  confirms they have reviewed the change.
- Write the description with the [PR template](.github/pull_request_template.md): Checklist, Motivation,
  Modifications, Shared state (only when the change adds shared mutable state), Testing and AI Usage. A few
  sentences plus the test results are enough for a simple change; don't repeat the diff.
- Leave the boxes of the checklist unchecked: the contributor checks them, after reviewing the change. The
  contributor remains responsible for understanding and validating it.
- Complete the AI Usage section accurately, including your own involvement: the code, the tests, the description, or
  creating the PR. Don't claim that the contributor reviewed the changes unless they have confirmed it.
- Keep the AI disclosure in the PR description: don't add AI coauthor or generated-by trailers to the commits.
- Identify a review written by an agent as such, give concrete findings with their evidence, and tell confirmed
  problems apart from questions. The maintainers make the review and merge decisions.

## Concurrency: Avoid New Shared Mutable State

Shared mutable state (a struct field, package-level variable, map, or slice that more than one goroutine reads
or writes) is the main source of data races and lock-ordering bugs in this codebase. Treat adding one as a design
decision, not a convenience.

Before introducing new shared state, stop and look for a design that avoids it:

- **Confine ownership**: keep the state inside a single goroutine (e.g. an event loop or controller run loop) and
  have other goroutines talk to it through channels or by submitting work to that loop.
- **Pass, don't share**: pass values as function arguments or return values, or send immutable copies/snapshots
  instead of exposing a pointer to live data.
- **Derive instead of cache**: recompute the value from existing authoritative state (e.g. metadata, the WAL,
  Pebble) rather than mirroring it in a second variable that has to be kept in sync.
- **Reuse existing state**: extend a structure that already has a clear owner and synchronization rather than adding
  a parallel one.
- **Make it immutable**: build it once before any goroutine starts and never modify it afterwards.

Only when none of these fit should you add shared mutable state, and then make ownership explicit:

- **Exactly one owner**: name the single component or goroutine that owns the state. Only the owner creates,
  mutates, and tears it down.
- **Everyone else is a borrower**: borrowers only read, through an accessor the owner provides (a locked getter, a
  snapshot copy, or a read-only view). A borrower never writes the state, never keeps a reference past the call
  that lent it, and never hands it on to a third party.
- **Borrowers ask, they don't write**: when a borrower needs a change, it asks the owner (method call, channel
  message, or submitted task) and the owner applies it.
- **Document it on the field**: write down the owner, the borrowers, and the lock or mechanism that protects it.
  If you cannot name a single owner, the design is not ready.
- Prefer guarding it with an existing lock of the owning struct over adding a new lock; never acquire locks in an
  order that differs from existing code.
- Use `atomic` types only for independent single values; do not combine several atomics to represent one invariant.
- Cover the concurrent access in tests and run them with `-race`.
- Call out the new shared state in the PR description: its owner, its borrowers, and why it could not be avoided.

## Proto Files

Protocol buffer definitions are in `common/proto/`. After modifying `.proto` files:
```bash
just proto
```

Requires: `protoc-gen-go`, `protoc-gen-go-grpc`, `protoc-gen-go-vtproto`

Pull requests are checked for breaking changes to the proto definitions by `buf breaking` (rules in `buf.yaml`).
An intentional break needs the `buf skip breaking` label on the pull request.

## Key Dependencies

- **CockroachDB Pebble**: LSM-tree key-value store for data persistence
- **gRPC + vtprotobuf**: Optimized RPC communication
- **Cobra/Viper**: CLI framework and configuration
- **OpenTelemetry**: Metrics and tracing
