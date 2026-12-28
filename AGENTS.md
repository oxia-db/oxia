# AGENTS.md

This file provides guidance to coding agents working with code in this repository. `CLAUDE.md` is a symlink to this file, so agents that look for either name get the same guidance.

## Project Overview

Oxia is a distributed metadata store and coordination system written in Go, designed for large-scale distributed systems. It features a sharding architecture optimized for cloud-native applications.

## Skills

The rules for a kind of work are in a skill, `.agents/skills/<name>/SKILL.md` (`.claude/skills` is a symlink to the same
directory). They are as binding as this file: read the skill before you start that work, even if your tool doesn't load
it by itself.

| Before you | Read |
|---|---|
| write or review Rust code or tests (`crates/`) | [rust-code](.agents/skills/rust-code/SKILL.md) |
| write or review Go code: errors, retries, event loops, shared mutable state | [go-code](.agents/skills/go-code/SKILL.md) |
| write or review Go tests, or close a coverage gap | [go-tests](.agents/skills/go-tests/SKILL.md) |
| commit, open or update a pull request, or post a review | [pull-request](.agents/skills/pull-request/SKILL.md) |
| open, update or close the daily report of `main`, or file a problem that it found | [daily-maintain](.agents/skills/daily-maintain/SKILL.md) |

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
just rust-lint        # Run clippy on the Rust workspace with -D warnings, rust-module-files, rust-source-files, rust-shard-boundary and rust-detached-tasks
just rust-module-files # Check that lib.rs and mod.rs hold declarations only, and that the tests are in src/test/
just rust-source-files # Check the size of the Rust files, and where their tests and test data are
just rust-shard-boundary # Check that the shards (oxia-ds-shard, oxia-ds-db, oxia-ds-key, oxia-crc, oxia-stream) name no message of the coordinator
just rust-detached-tasks # Check that no code detaches a task, which nothing would wait for: its owner's `Tasks` starts it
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

## Changes

- **Keep changes focused**: one concern per pull request. Open a separate pull request for an unrelated issue found
  along the way.
- **Separate mechanical changes**: move and rename code in its own pull request, apart from the changes of behavior,
  so that each diff can be reviewed on its own, e.g. a file split, then the change to the split code.
- **Update the docs in the same change** when a behavior or an API changes.
- **Discuss large changes first**: open an issue, or a proposal in the GitHub Discussions, before a substantial
  change.

## Validation

- Add a regression test to every bug fix.
- Report the checks that actually ran and their results, e.g. `just test` and `just lint`, and the checks that were
  skipped.
- Verify the cause of a failure before calling it unrelated to the change.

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
