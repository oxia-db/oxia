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
just rust-lint        # Run clippy on the Rust workspace with -D warnings, rust-module-files, rust-source-files and rust-shard-boundary
just rust-module-files # Check that lib.rs and mod.rs hold declarations only, and that the tests are in src/test/
just rust-source-files # Check the size of the Rust files, and where their tests and test data are
just rust-shard-boundary # Check that the shards (oxia-shard, oxia-db, oxia-key, oxia-checksum) name no message of the coordinator
just rust-sim-ignores  # Check that no new test is ignored under compio-sim (sim-ignore-allowlist.txt; --update shrinks it)
just rust-ledger      # Check that the tests' ledger has an entry for each Go test of the baseline
just rust-doc         # Build the Rust docs with -D warnings, so a broken doc link fails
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

On top of the guide, the module files and the names of the API follow the conventions of grpc-compio
(its `style/api.md`), the gRPC library that the Rust servers use.

Read the clock with std (`Instant::now()`, `SystemTime::now()`) and wait with `oxia_rt::{sleep, sleep_until, timeout}`:
the simulation replaces both. Only what starts tasks takes a `Runtime`: the slot owns it, hears of the panics of its
tasks, and hands it down.

### Crates

The crates are small and named after their function; there is no `common` or `utils` crate. They form layers,
each using only the ones above it ([docs/rust/implementation-plan.md](docs/rust/implementation-plan.md) §2):
- foundation: `oxia-rt`, `oxia-async`, `oxia-proto`, `oxia-error`, `oxia-key`, `oxia-checksum`, `oxia-backoff`, `oxia-yaml`;
- infrastructure: `oxia-tls`, `oxia-config`, `oxia-logging`, `oxia-metrics`, `oxia-auth`, `oxia-rpc`;
- storage: `oxia-db`; the log is fanwal (crates.io), which `oxia-shard` opens;
- the server: `oxia-shard`, the shards of a slot; `oxia-ctl`, what changes the whole server, which knows no shard; and
  `oxia-server`, which joins them: its life, the slots, the routing of the calls and their services, on the ports; the
  binaries: `oxia-cli`, `oxia-maelstrom`;
- tests: `oxia-compat` (the ledger of the Go tests) and `oxia-integration` (the simulation).

The crates are grouped by component, and a grouping directory holds only crates or other groups:
`crates/oxia-cli`; `crates/oxia-dataserver/` for the data server (`oxia-server`), its shards (`oxia-shard`) with their
storage (`oxia-db`, `oxia-key`, `oxia-checksum`), and what changes the whole server (`oxia-ctl`); `crates/oxia-share/`
for the libraries that the others share; and `crates/oxia-test/` for `oxia-integration`, `oxia-maelstrom` and
`oxia-compat`. A grouping directory never has the name of a crate.

New code goes to the crate of its function, or to a new crate. Test fixtures that other crates' tests use compile
under the crate's `test-util` feature, which only dev-dependencies turn on.

### Module files

`lib.rs` and every `mod.rs` hold declarations only:
- the module's doc comment;
- `mod` declarations, `use` lines and `pub use` re-exports;
- public trait definitions and type aliases.

They contain no implementation: no `impl` blocks, no functions, no structs or enums, no statics or constants. A
module with submodules is `foo/mod.rs`, not `foo.rs` beside `foo/`, and its code lives in `foo/foo.rs`, named after
the module (as `db.go` in the Go package `database`), or in a file named after a type; `foo/mod.rs` re-exports
it. A module without submodules stays `foo.rs`, with no `foo/` beside it: the tests are under `src/test/` (see
"Files and tests"), where a split's `mod.rs`, like every `mod.rs`, holds declarations only. Anyone opening
a module file sees its API at a glance, and a change of the implementation never touches the files that define the
API. `just rust-module-files` checks it, and `just rust-lint` and CI run it.

The crates of the data server (`crates/oxia-dataserver/`) go further (D52):
- **Root**: `lib.rs`, with the trait of the crate if it has one, and `error.rs`, with its only error type. The type that
  the crate is about can be there too, if it takes a few files, e.g. `director.rs` of `oxia-shard`, with its `config.rs`
  and its `metrics.rs`. Everything else is in a directory.
- **Ownership**: a directory is inside the one of its owner, e.g. the quorum in `leader/`, as only a leader has one.
  What several own is in the nearest directory that they share.
- **Names**: the directory of a type is its name in lower case, without a `_`, e.g. `leader/` and `notmember/`.
- **Traits**: a trait is for what several types implement, e.g. the states of a shard, or for what another crate calls:
  then the trait has the full name and the type a short one, e.g. `DataServer` and `Server`. Without a trait, the docs
  of the `mod.rs` say what its main type does.
- **Configuration**: it is in a file of its own, e.g. `config.rs`, apart from what is made of it. Its type is a
  `Config`, e.g. `SlotConfig`, never `Options`.

### Names of the API

- **Getters**: `foo(&self) -> &T`, or `-> T` if `T: Copy`; `foo_mut(&mut self) -> &mut T`; `is_foo()` or
  `has_foo()` for a boolean, named for the positive case; `foo(&self) -> Option<&T>` for a value that can be
  missing. No `get_` prefix, and a getter never panics.
- **Setters**: `set_foo(&mut self, value)`; `take_foo(&mut self) -> Option<T>` to take a value out; on a
  builder, `foo(self, value) -> Self`, with no `set_`/`with_` prefix; `with_foo(self, value) -> Self` to copy a
  value type with a change.
- **Constructors**: `new` is the main one, `try_new` when it can fail (`try_new_*` for its variants), `from_*`
  to build from another form, and `builder()` returns a builder.
- **Conversions**: `as_*` is a cheap borrow, `to_*` an expensive or owned copy, `into_*` consumes. Implement
  `From`/`TryFrom`/`FromStr` instead of look-alike methods.
- **Fields**: private fields with accessors by default; public fields only on passive records, such as options,
  configurations and results.
- **Exceptions**: names that must match Go or the wire format keep their form: the generated protobuf types, the
  methods named after an RPC (`get_status`, `get_notifications`), configuration keys, metric names, and the
  tests named after the Go test that they port.

### Files and tests

Each file stays small enough to read whole, and the tests stay apart from the code:

- **Size**: a code file has at most 500 lines, and a test file at most 800, counted as `wc -l` counts them,
  license header and docs included. A test file is a file under `src/test/`, or a Cargo integration test under
  `crates/<crate>/tests/`.
- **Split by responsibility**: a module over the limit gets a submodule per responsibility (e.g. `read.rs`,
  `write.rs`, `sessions.rs`), not per so many lines. The module still ports its Go file: the mapping holds per
  module, and the tests keep their Go names.
- **Tests in a mirror tree**: the code directories hold code only, and the unit tests of a crate are under its
  `src/test/`, in the path of their module: the tests of `src/a/bar.rs` are `src/test/a/bar.rs`, those of
  `src/a/mod.rs` (the module `a`, through its API) `src/test/a.rs`, and those of `lib.rs` or `main.rs`
  `src/test/lib.rs` or `src/test/main.rs`. The tests stay a child module of their code, so they keep its private
  items: the code file declares them with a `#[path]`, relative to its own directory, on the line above:
  `#[cfg(test)] #[path = "../test/a/bar.rs"] mod tests;` in `src/a/bar.rs`. So each submodule of a split brings
  its own. Tests that outgrow 800 lines, e.g. those of a whole module through its API, become
  `src/test/a/bar/mod.rs` (`#[path = "../test/a/bar/mod.rs"]`), which holds declarations only, with a file per
  behavior (`src/test/a/bar/<behavior>.rs`) and the shared fixtures in `src/test/a/bar/fixtures.rs`. A file of a
  split is never named after a submodule that has tests of its own, as both would be the same file. For Rust,
  these replace the rule against test files per feature in "Test Structure". `scripts/test-layout/move.sh`
  moves tests from the old layout (`bar/tests.rs`, `bar/tests/`), as `scripts/rust-migrate-branch.sh` does.
- **Tests without code**: a test that checks Go's formats or behavior through the public API of the crates, and
  tests no module of its own, is in `crates/oxia-test/oxia-compat`, under its `src/test/`.
- **No inline tests**: no `#[cfg(test)] mod tests { .. }` and no `#[test]` in a code file. As in rustc, a change
  to a test doesn't rebuild the code, and the coverage, which skips the test files, counts the code alone.
- **Visibility**: a split keeps each item as private as it can: `pub(super)` or `pub(in crate::...)` before
  `pub(crate)`, and never `pub` for a split.
- **Test paths**: a move that changes the path of a ported test updates `crates/oxia-test/oxia-compat/ledger.toml`.
- **Unit tests and the simulation**: a unit test is a plain test on compio, run once, on the real clock. The
  simulation (`--cfg compio_sim`, compio-sim) runs only the black-box scenarios of
  `crates/oxia-test/oxia-integration` ([docs/rust/5-testing.md](docs/rust/5-testing.md) §5). Don't add a
  `cfg_attr(compio_sim, ignore)` to a unit test. The Rust code has no failpoints or test hooks: a fault or a race
  that a unit test can't reach is a scenario there, through compio-sim's disk, network, scheduler and crashes. A
  unit test doesn't assert an exact time or a timer race; logic that depends on time takes the time as an argument.
- **Test data**: `crates/<crate>/src` holds `.rs` files only. Test data goes in
  `crates/<crate>/testdata/<module path>/`, loaded with
  `include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/..."))` or `include_bytes!`. A file that the Go
  tests share byte for byte stays in the Go tree, its single source, loaded with
  `concat!(env!("CARGO_MANIFEST_DIR"), "/../../../...")`, one `../` per directory between the crate and the
  root.
- **Checked in CI**: `just rust-module-files` checks where the tests are and their `#[path]`, and that every file
  under `src/test/` is declared (rustc skips a file that nothing declares, so its tests would never run);
  `just rust-source-files` checks the size, the inline tests and the test data, and
  `just rust-lint` and CI run it. The files that predate the rules are listed, one per line and sorted by path,
  in `.github/scripts/rust/file-size-allowlist.txt` and `.github/scripts/rust/inline-tests-allowlist.txt`: a
  listed file may shrink, never grow, and leaves the list once it fits (`just rust-source-files --update` lowers
  the numbers). Split a file rather than add it to a list.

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
