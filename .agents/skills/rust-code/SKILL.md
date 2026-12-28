---
name: rust-code
description: Rules for the Rust code of Oxia and its tests - style, crates, module files, API names, file sizes, test layout. Use before writing, moving or reviewing anything under crates/, including tests and Cargo manifests.
---

# Rust code

The Rust workspace (`crates/`, [docs/rust](../../../docs/rust)) follows the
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
the simulation replaces both. Start a task with the `oxia_async::Tasks` of its owner, as below, over `oxia_rt::spawn`,
which is compio's: it runs on the thread that calls it, and no function takes a runtime. A panic ends the process of a
binary, whose `main` starts with `oxia_panic::exit_on_panic()`; a library never sets a hook. A binary has an async main
(`#[compio::main]`), and a library never starts a runtime but for the slots. A test that needs one is
`#[compio::test] async fn`, and its helpers are async: only a run that isn't the test's own, such as that of a thread,
starts a `compio::runtime::Runtime`. The panic of a task goes to its handle only, so a test awaits the handle of a task
whose panic is to fail it.

Every task has a context, an owner that tracks it, and a graceful end:
- **Context**: a child of its owner's `CancellationToken`. The task looks at it wherever it waits for something that
  may never come, and nowhere else: it is never cut in the middle of a write.
- **Tracker**: the `Tasks` of its owner starts it. No bare `spawn(..).detach()`: an owner that needs the
  output of its task keeps the handle, and awaits it. `just rust-detached-tasks` checks it, and `just rust-lint` and
  CI run it.
- **Shutdown**: the owner cancels the context and waits for the tracker (`Tasks::close` does both), closes the
  resources that the tasks used, then returns.

A component that runs ends in two ways only: its parent closes it, or it panics. It never ends by itself, and never
cancels its parent: what can fail as it starts is an error of its start, and what it can't go on after is a panic.
Except what only helps the server, and which it can serve its data without, as `/metrics` and `watch_file`: that may
fail with a warning, and the server goes on ([docs/rust/2-architecture.md](../../../docs/rust/2-architecture.md) §2).

## Crates

The crates are small and named after their function; there is no `common` or `utils` crate. The data
server's are `oxia-ds-*`. They form layers,
each using only the ones above it ([docs/rust/implementation-plan.md](../../../docs/rust/implementation-plan.md) §2):
- foundation: `oxia-rt`, `oxia-async`, `oxia-proto`, `oxia-error`, `oxia-ds-key`, `oxia-crc`, `oxia-backoff`,
  `oxia-yaml`, `oxia-sharding`;
- infrastructure: `oxia-lifecycle`, `oxia-net`, `oxia-panic`, `oxia-signal`, `oxia-file`, `oxia-tls`,
  `oxia-logging`, `oxia-metrics`, `oxia-auth`, `oxia-rpc`, `oxia-stream`, `oxia-banner`;
- storage: `oxia-ds-db`; the log is fanwal (crates.io), which `oxia-ds-shard` opens;
- the server: `oxia-ds-config`, its configuration; `oxia-ds-shard`, the shards of a slot; `oxia-ds-slot`, the slots,
  with the routing of the calls and their services, on the ports, and what changes the whole server; and
  `oxia-ds-server`, the life of the server;
- the coordinator: `oxia-coord-config`, its configuration; `oxia-coord-metadata`, its two documents and the providers
  that keep them; `oxia-coord-balancer`, which places the shards and plans their moves; `oxia-coord-ctl`, the core: the
  cluster, its shards and data servers, and the calls to them; `oxia-coord-reconciler`, which applies the
  configuration to the cluster; `oxia-coord-slot`, the slot, its ports and what serves on them, with the
  leadership; and `oxia-coord-server`, the life of the coordinator;
- the binaries: `oxia-cli`, `oxia-maelstrom`;
- tests: `oxia-compat` (the ledger of the Go tests) and `oxia-integration` (the simulation). `oxia-sim`, outside the
  workspace, is a workaround for roble's file system in the simulated builds: its package is named `compio`, which it
  stands in for ([its README](../../../crates/oxia-test/oxia-sim/README.md)).

The crates are grouped by component, and a grouping directory holds only crates or other groups:
`crates/oxia-cli`; `crates/oxia-ds/` for the data server (`oxia-ds-server`), its configuration
(`oxia-ds-config`), its slots (`oxia-ds-slot`), and its shards (`oxia-ds-shard`) with their storage (`oxia-ds-db`,
`oxia-ds-key`); `crates/oxia-coord/` for the coordinator (`oxia-coord-server`), its slot (`oxia-coord-slot`), its
core (`oxia-coord-ctl`), its reconciler (`oxia-coord-reconciler`), its configuration (`oxia-coord-config`), its documents
(`oxia-coord-metadata`) and its planner (`oxia-coord-balancer`); `crates/oxia-share/` for the libraries that the others
share; and `crates/oxia-test/` for `oxia-integration`, `oxia-maelstrom`, `oxia-compat` and `oxia-sim`. A grouping
directory never has the name of a crate.

New code goes to the crate of its function, or to a new crate. Test fixtures that other crates' tests use compile
under the crate's `test-util` feature, which only dev-dependencies turn on.

## Module files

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

The crates of the data server (`crates/oxia-ds/`) go further (D52):
- **Root**: `lib.rs`, with the traits of the crate that others use, one after the other, so that it shows the whole API;
  `error.rs`, with its only error type; and what the crate is about, with a file for each thing that is worth a name,
  e.g. `shard.rs`, `status.rs` and `log.rs` of `oxia-ds-shard`. A directory never repeats the name of its crate, and
  what is a line or two, or has one user, is with that user. A part that has files of its own is a directory, e.g.
  `state/`.
- **Ownership**: a directory is inside the one of its owner, e.g. the quorum in `leader/`, as only a leader has one.
  What several own is in the nearest directory that they share. Who opens something closes and deletes it too.
- **Names**: the directory of a type is its name in lower case, without a `_`, e.g. `leader/` and `follower/`.
- **Traits**: a trait is for what several types implement, or for what another crate calls:
  then the trait has the full name and the type a short one, e.g. `Database` and `Db`. Without a trait, the docs
  of the `mod.rs` say what its main type does. The `impl`s are in the files of the types, and a trait that is private
  to the crate is with its module, or in `lib.rs` after the others that the same type has.
- **Configuration**: it is in a file of its own, e.g. `config.rs`, apart from what is made of it. Its type is a
  `Config`, e.g. `DataSlotConfig`, never `Options`.

## Names of the API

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
- **Context**: a `CancellationToken` is named `ctx`, and is the first parameter after `self`, as Go's
  `context.Context`. A type that lives in a context takes it in its constructor, first, and not in a later call:
  `Server::new(ctx, config)`, then `bootstrap()`.
- **Exceptions**: names that must match Go or the wire format keep their form: the generated protobuf types, the
  methods named after an RPC (`get_status`, `get_notifications`), configuration keys, metric names, and the
  tests named after the Go test that they port.

## State and loops

- **Only the shard is a state machine**: only the calls of the coordinator and of the leaders on other servers
  change its state (`handler/` of `oxia-ds-shard`), one at a time. The data path calls directly, and everything else is
  called by its methods. What has to wait for the disk, the network or the clock is a worker: a coroutine that waits,
  then calls a method. It is named for what it does (`expire_sessions`, not `run_loop`), and gets no commands by a
  channel
  ([docs/rust/2-architecture.md](../../../docs/rust/2-architecture.md) §3.2).

## Files and tests

Each file stays small enough to read whole, and the tests stay apart from the code:

- **Size**: a code file has at most 500 lines, and a test file at most 800, counted as `wc -l` counts them,
  license header and docs included. A test file is a file under `src/test/`, or a Cargo integration test under
  `crates/<crate>/tests/`. The `src/lib.rs` of a crate has no limit: it holds declarations only, which
  `just rust-module-files` checks, so its length is the docs of the API. A `mod.rs` has the limit of a code file.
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
  these replace the rule against test files per feature in the `go-tests` skill. `scripts/test-layout/move.sh`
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
  `crates/oxia-test/oxia-integration` ([docs/rust/5-testing.md](../../../docs/rust/5-testing.md) §5). Don't add a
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
