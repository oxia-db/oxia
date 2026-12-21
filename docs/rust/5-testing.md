# 5. Testing

> Part of the [Oxia in Rust design](README.md).
> Previous: [4. Compatibility](4-compatibility.md). Next: [6. The coordinator and the rest](6-coordinator.md).

All the existing tests are converted (D5). This document says what that is, how each
kind of test converts, and which tests hold the two implementations to each other while
both exist. Everything but D5 is a proposal.

## 1. What exists

In `main` at `a804a440`, without generated code:

| Area | Source lines | Test lines | Test files |
|---|---|---|---|
| `oxiad/dataserver` | 19,390 | 42,564 | 70 |
| `oxiad/common` | 3,123 | 4,254 | 31 |
| `common` | 5,786 | 6,401 | 49 |
| `tests` | 392 | 12,932 | 44 |
| `oxiad/maelstrom` | 2,388 | 2,397 | 8 |
| `cmd` | 6,822 | 8,986 | 59 |
| `oxiad/coordinator` | 14,900 | 24,936 | 58 |
| `oxia` (the Go client) | 7,180 | 8,523 | 34 |
| `oxiad/backup` | 1,292 | 992 | 5 |

The first five rows are what the data server needs: about 31,000 lines of source and
68,000 of tests, with close to 1,000 test functions in `oxiad/dataserver` alone and 130
in `tests`. With everything in Rust at the first release (D18), every row but the Go
client is owed: about 54,000 lines of source and 103,000 of tests
([the coordinator and the rest](6-coordinator.md) §6.3 for the coordinator's). The tests
are about twice the code, and porting them is most of the work.

The kinds of tests, and what each relies on:

| Kind | Examples | Relies on |
|---|---|---|
| Unit | `feature_test.go`, `option_test.go`, `errors_test.go` | Nothing. |
| A component on real files | `leader_controller_test.go`, `follower_controller_test.go`, `follower_cursor_test.go` | A real Pebble store and a real log in `t.TempDir()`, and mock gRPC streams (`common/rpc/mock.go`). |
| Fakes with a hook per method | `public_rpc_server_test.go`, `internal_rpc_server_test.go`, `shards_director_test.go` | Hand-written fakes of the shards director, the dispatcher and the controllers. |
| Failpoints | `kv_pebble_test.go`, `kv_pebble_formats_test.go`, `wal_test.go`, `split_deferred_filter_test.go` | `common/failpoint`, compiled in unless the build has `disable_trap`. |
| Disk faults and crashes | `kv_pebble_snapshot_test.go`, `db_read_errors_test.go`, `TestPebbleSnapshotLoader_SurvivesMachineCrash` | Pebble's `errorfs` and crashable in-memory filesystem, and `os.Chmod`. The log's tests use real files. |
| A server on loopback | `server_test.go`, `standalone_test.go` | A real gRPC server on `localhost:0`. |
| End to end | `tests/coordinator`, `tests/control`, `tests/client`, `tests/security` | Data servers and a coordinator started in the test's own process. |
| Scenarios in text | `tests/kvscript`, with `testdata/{common,hierarchical,natural}` | A standalone server in process, and `cockroachdb/datadriven`. |
| Maelstrom | `oxiad/maelstrom`, the `lin-kv` workload with partitions, on every pull request | The data server with Maelstrom's messages in place of gRPC. |
| The model | `tlaplus/OxiaReplication.tla` | TLC, by hand (`just tla`): no CI job runs it. |

Two facts shape the conversion. Only five test files use the fake clock
(`common/time.MockedClock`); the rest wait in real time, with about 230 `Eventually`
and 60 `time.Sleep`. And every test starts its servers in its own process: nothing can
point a test at a server that is already running.

## 2. Converting a test

- **What has to be converted** (D5). Most tests were added for one of two reasons: to
  assert the behaviour expected of a feature when it was implemented, or to pin a bug
  when it was found and fixed. Those are the tests that must have a counterpart. A test
  can be not applicable, for a reason that is written down (below).
- **One for one.** Each Go test function has a Rust test with the same name, in snake
  case, beside the Rust code that replaces its source file.
- **The same assertions.** What a test sets up changes with the code under it. What it
  asserts doesn't: the same inputs, the same expected values, the same error codes.
- **A ledger.** A file, `tests/compat/ledger.toml`, lists every Go test function of
  the baseline commit with one of two states: ported, with the name of the Rust
  test, or not applicable, with the reason. CI fails when a Go test of the baseline has no entry. It is the test half of
  following `main` ([compatibility](4-compatibility.md) §6): a Go change that adds a
  test adds a line that is owed.
- **With its source file.** A Go source file and its `_test.go` are ported in one
  change ([implementation plan](implementation-plan.md) §1).
- **The Go tests go in the end** (D24). While the Go server is what ships, its tests
  stay and guard it. They are dropped with the Go code, once the Rust tests have taken
  their place.

How each thing a Go test relies on converts:

| In Go | In Rust |
|---|---|
| Mock gRPC streams (`MockServerReplicateStream`, `MockRpcClient`, …) | The frames of [routing](3-routing.md) §4, exchanged in memory. A shard's entry takes frames, so a test drives a shard with no network and no mock of one. |
| Fakes of the director, dispatcher and controllers | The same fakes, on the interfaces between the transport, the router and a shard. |
| `MockedClock`, and waits in real time | The runtime's virtual clock, always (D26, [implementation plan](implementation-plan.md) §3). A test that waits for an expiry moves the clock, so it neither sleeps nor times out on a slow machine. No Rust test reads the real clock, except the runtime's own tests of its side on compio, which is the real clock. What runs in real time is what needs a real process beside it: the tests in containers, Maelstrom, the chaos job (§3). |
| A Pebble store and a log in a temporary directory | roble and the log on roble's simulated filesystem, or on a temporary directory where the test is about real files. |
| `errorfs`, the crashable filesystem, `os.Chmod` | The simulated filesystem, which fails any single operation and crashes on command. |
| Failpoints | The same names (§4). |
| A server on `localhost:0` | The same, on compio. |
| Unexported constructors and struct literals in white-box tests | Tests inside the module they test. |
| `t.TempDir`, `t.Cleanup`, `t.Context` | Their equivalents in a small test-support crate. |

**Not applicable** is for a test of something the Rust server doesn't have: the adapter
of Pebble's logger, the labels of goroutines, a failpoint on a Pebble call that roble
has no counterpart for. Each such entry says what covers the behaviour instead, or why
nothing needs to. The tests of `tests/embedded` are of this kind: a server inside a Go
process no longer exists, Go applications use testcontainers instead (D17), and a Rust
host has the library, with tests of its own ([architecture](2-architecture.md) §6).

## 3. Holding the two implementations to each other

Ported tests show that the Rust code does what the Go tests ask. These show that it
does what the Go code does:

| Test | What it compares | From |
|---|---|---|
| Golden files | Every kind of file a Go data server writes is read by the Rust code, and the reverse: log segments and their indexes, databases, snapshots, the `MANIFEST` ([compatibility](4-compatibility.md) §2). | Phase 0 |
| The bytes of a write | The same log entries, applied by the Go database and by the Rust one, give the same batch bytes, the same checksum and the same stored records, for every set of features ([compatibility](4-compatibility.md) §3). | Phase 0 |
| The scenarios of `tests/kvscript` | The same text files, with the same expected output, run by a Rust test against a Rust standalone server. | Phase 1 |
| Clients against the other implementation, in containers | The Go client against a Rust server, with several of the existing end-to-end tests kept in Go for it, so that the two don't drift apart. The Java client's suite too. The other direction, the Rust client against a Go server, is already tested in the Rust client's own repository, from the Go image. | Phase 1 |
| Swapping directories | A Go server writes, stops, and a Rust server opens its directories and goes on, and the reverse, several times over. | Phase 1 |
| Mixed clusters | The converted cluster tests with Go and Rust data servers in one ensemble, each as leader in turn. | Phase 2 |
| Maelstrom | The `lin-kv` workload of CI, with Rust nodes, and with both in one run. | Phase 2 |
| The chaos job | The image and chart of CI's chaos-mesh job, with the Rust binary. A leg with `oxia-rs` data servers under the Go coordinator runs already. | Phase 6 |

**The end-to-end suites of `tests/` are converted like every other test** (D28): Rust
tests that run the Rust client and the servers in one process, as the Go tests run the
Go client and the Go servers in theirs. They are not run from Go against a Rust binary.

- **What it asks of the server** is what embedding already asks
  ([architecture](2-architecture.md) §6): a server is a value that a test starts and
  stops, several live in one process, and a test can reach inside one, as the Go tests
  of `tests/control` read the checksums out of the shards' controllers.
- **What it asks of the Rust client.** Today its only transport is HTTP/2 over a socket,
  and it takes its timers from compio directly. On loopback sockets it runs as it is,
  in real time. To run on the virtual clock, as every test must (D26), and under the
  simulation, it needs two things: a transport that hands its frames to a server in the
  same process ([routing](3-routing.md) §11), and its clock through the runtime's seam.
  Both are what a host that embeds Oxia wants from the client anyway. The client lives
  in a repository of its own, so the seam it shares with the server is a crate both
  depend on: the runtime crate, published on its own (D36,
  [implementation plan](implementation-plan.md) §2).
- **Across the two implementations**, one process isn't possible, and containers do
  it (D28): integration tests of the Go client against a Rust server, and the mixed
  clusters, where a Rust test starts its Go nodes from the Go image. The Rust client
  against a Go server needs no new test: its own repository already has them. Those run
  in real time. None of them is to wait for a line of the server's log to know that it
  is ready, as the Rust client's do today, nor are the testcontainers providers (D32,
  [the coordinator and the rest](6-coordinator.md) §6.2).
- **The Go client's tests stay Go tests.** About fifty of the tests of `tests/` need
  only the Go client and a standalone server: `tests/client`, `tests/sequence`,
  `tests/kvscript`, part of `tests/resolver`. Beside their conversion to Rust, several
  of them are kept in Go and pointed at a Rust server in a container, which is where
  Go applications go for their own tests too (D17). They belong with the Go client, and
  guard it against a server that no longer shares its code: a behaviour that drifts
  between the two shows there.

**Maelstrom with both** needs a launcher that Maelstrom runs for every node, and that
starts the Go node or the Rust node by the node's id.

## 4. Failpoints

The Go code has two forms, and the Rust code keeps both, with the names unchanged, so
that a ported test reads like its original:

- **Hooks of a component**: a map from a name to a function, given to the database, the
  log or the leader when it is built, and triggered at the named point.
- **A registry for the process**: a name set to a value, read at the named point. In
  Rust these are compio-sim's named failpoints: `buggify!(name = READ_NEXT, p = 0.0)` at
  the point, which reads the value with `compio_sim_buggify::value`, and a simulated test
  that forces it with `compio_sim::buggify::force` and `force_value`. compio-sim keeps
  the forces per simulation, so the servers of a simulated cluster share them. A point
  is `false` in the normal build, as `disable_trap` compiles them out of the Go
  binaries, so the tests that force one are simulated only, and the coverage counts the
  simulated build too (§6). Their probability is 0: they fire only when forced, not in
  the random sweep of compio-sim's other `buggify!` points.

Not every name survives. About a dozen fail the creation of a Pebble iterator or a
batch mutation (`getCeiling.newIter`, `batchPut.set`, …), which exist to cover the
error path of a Pebble call that can't otherwise fail. Where roble's call can fail, on
a read from disk, the simulated filesystem fails it and the test stays. Where it can't
fail at all, the error path doesn't exist in Rust, and the ledger says so.

One point has no name in Go: `reader.readNext` fails the read of an entry of the log, where
Go's tests of the leader give the log a hook of `ReadNext`. A retried apply reads its entry
from the entries the log keeps in memory, which the simulated filesystem can't fail.

## 5. Simulation

Every failure scenario has to be testable deterministically (D12). A shard's code runs
sequentially on its thread, which leaves only the order in which waiting tasks resume,
and when timers, disk operations and messages complete. The simulation decides all of
them: a whole cluster on one thread, in virtual time, from one seed, with every core of
every data server as tasks, the network as queues that carry the frames, roble and the
log on the simulated filesystem, and the coordinator as a script of the calls it makes.
A failing run replays exactly.

- **Faults**: connections delayed, broken and cut; a disk that fails an operation; a
  server that crashes at any point and restarts on what its disk kept.
- **Checks**: what clients saw is linearizable; no acknowledged write is lost; every
  replica of a shard has the same checksum at the same offset; and the invariants of
  `tlaplus/OxiaReplication.tla`, each written as a check over the simulated servers.
- **What it is for**: the interleavings that the Go tests reach by chance or by
  `Eventually`. A hop between cores, a role that changes while requests are queued for
  the shard, a deletion followed by a new shard of the same id
  ([routing](3-routing.md) §6): each is a schedule the simulation picks, not a race the
  test hopes for.

It doesn't replace Maelstrom, which runs the real binary and the real transport. And
the model itself stays what it is today, a tool run by hand: it is not checked in CI on
each change (D27).

### compio-sim

The tests run on [compio-sim](https://docs.rs/compio-sim), which simulates
compio itself: its scheduler, its clock, its random numbers, and machines, processes
with their cores, disks and networks. Built with `RUSTFLAGS="--cfg compio_sim"`, compio
is the compio-dst crates, the same release with compio-sim's hooks and the same library
names, so the code is the same in both builds; the workspace's `Cargo.toml` picks one
or the other. The simulated build has its own target directory, `target/sim`, and
compiles on Linux only: on macOS, the simulated tests need CI or a Linux machine.

- A test whose body runs through `oxia_runtime::dst::test(|runtime| async move { .. })`
  runs once on compio in the normal build, and once per seed in the simulated one, where
  `Runtime::now`, `system_time` and the random numbers read compio-sim's.
- `dst::run(|runtime| ..)` runs a body once and returns its output: a test that
  compares what two runs compute, or keeps what it finds across runs, such as one that
  fails each operation of the disk in turn. In the simulated build it runs the first
  seed. `dst::test_allowing` and `dst::run_allowing` let the body make the calls of the
  real machine that they name, by compio-sim's names (`stat`), which otherwise fail the
  run: a server's options stat its directories through std.
- `just sim-test` runs every test of the workspace under the cfg. compio-dst starts no
  runtime outside a simulation, so a test that starts real compio, or needs what
  compio-sim doesn't simulate, is ignored there and says why:
  `#[cfg_attr(compio_sim, ignore = "sim: ..")]` (`git grep 'ignore = "sim:'`): a real
  disk (roble's `FileFs`, until roble runs on compio-dst), the server's OS threads or
  a child process (until the server has a cores seam under the cfg), the kernel's
  io_uring and limits, the process metrics read from procfs, logs captured on the
  test's thread, the system's sockets through std and socket2, key pairs read from
  the real disk, and what varies across seeds. A test that needs machines of their
  own, as the gRPC connection's with a server that moves or stops answering, is
  `#[cfg(compio_sim)]`. `Runtime::block_on_compio` called in a simulation starts its
  runtime on the simulation's world, so its own tests run in each seed.
  Every test runs in the simulation but those about the real OS by nature, such as
  the process metrics and real child processes: the ignored tests are listed, with
  their reasons, in `.github/scripts/rust/sim-ignore-allowlist.txt`, which only
  shrinks. `just sim-check` fails on a test ignored and not listed, and
  `just rust-sim-ignores --update` drops the tests that run in the simulation.
- A test that needs virtual time, as one that sleeps an hour of the log's retention or
  asserts an exact deadline, is simulated only: the normal build skips it (`sim_only`,
  `justfile`), which `just rust-test` and the coverage pass to libtest as `--skip`.
- `just sim-check` runs clippy on the simulated build. `just sim-test [seeds]` runs the
  simulated tests as a pull request does, 8 seeds and the first twice to check that it
  replays (`OXIA_SIM_CHECK_DETERMINISM_SEEDS=8 just sim-test 64` runs main's tier);
  `just sim-shard <first> <seeds>` runs a range of seeds, each twice, as the nightly run; `just sim-replay <seed> <test>` replays one. They set
  `OXIA_SIM_SEEDS`, `OXIA_SIM_FIRST_SEED`, `OXIA_SIM_SEED` and
  `OXIA_SIM_CHECK_DETERMINISM`; compio-sim's own names (`COMPIO_SIM_SEED`, ...) are read
  where Oxia's are unset. A failing seed is printed with its replay command.
- `just sim-nextest [seeds] [checked]` runs them as CI does, on cargo-nextest, a process
  per test: `seeds` seeds per test, the first `checked` of them twice
  (`OXIA_SIM_CHECK_DETERMINISM_SEEDS`). `just sim-archive` builds the tests once into
  an archive that nextest runs in shards (`--archive-file .. --partition count:k/n`).
- **Seed tiers.** The seeds grow with the distance from a change:

  | Run | Seeds per test | Checked to replay | Where | Locally |
  |---|---|---|---|---|
  | Pull request | 8 | the first | `rust.yaml`, 8 shards | `just sim-test` or `just sim-nextest` |
  | Push to main | 64 | the first 8 | `rust.yaml`, 8 shards | `just sim-nextest 64 8` |
  | Nightly | 4,096 | all | `sim-nightly.yaml`, 8 shards | `just sim-shard 0 4096` |
  | Coverage | 1 | none | `rust.yaml` | `just rust-coverage` |

  A pull request finds what most seeds find; main finds a rarer seed before the next
  nightly run, which searches deep. No test runs fewer seeds than the others: the
  slowest take under a minute of a shard per pull request (`final-status-level` of
  nextest's `sim` profile lists them).
- The simulated cluster of `oxia-testing` (`sim`, built under the cfg only) runs each
  server as a process of compio-sim on a machine of its own, through
  `Server::start_on`, on listeners of compio's; a crash is `process::kill` and the
  disk's crash; the network's faults are compio-sim's (`net::partition`, `clog`,
  `add_latency`). The servers' own listeners, which socket2 makes, aren't in the
  simulated tests yet: compio-sim simulates such sockets since 0.3.0.

## 6. Coverage and CI

- **Coverage.** Beside the converted tests, the Rust code is covered above 99% (D25),
  counted in lines: any of lines, regions or branches was acceptable, and lines are the
  nearest to the statements that Go counts.
  The Go build fails when a statement is not covered and not marked
  `// coverage-ignore` with a reason, which is full coverage with exceptions that are
  written down. The Rust build fails below 99%, from its first change: a bar set later
  never gets met. Converted tests alone won't reach it, since the Rust code has paths
  the Go code doesn't, the queues between cores among them, so those get tests of
  their own.
  The coverage job lists the coverage of each file and each line that no test runs in
  its summary, and posts the totals as a status of the commit: `coverage/rust` on main,
  `coverage/rust/pr` on the head of a pull request. A pull request from a fork can't
  post a status, so its totals are a notice in its checks.
  Its line totals count each line once, and as covered when a test runs it in any
  instantiation of its function, so that they agree with the lines listed. llvm-cov's
  own totals count a line once for each function with code on it, and count a generic
  function's lines in its instantiation that runs the most of them: a line that only
  another instantiation runs is missed there, with no line listed.
  A pull request into main also fails when its line coverage is below the one that the
  run on main posted on its base commit (D43). If that run hasn't posted yet, the job
  waits for it, then fails. The job's compiler is pinned, since the number moves between
  compiler versions.
  The job runs the tests twice, in the normal build and in the simulated one,
  and a line counts as covered when either runs it: the tests that force
  a failpoint, and the simulated cluster, run in the simulated build only.
- **Jobs.** A Rust job: format, lint, tests on Linux and macOS, coverage, a short
  simulation with a new seed, the ledger check, and the size and layout of the files
  (`just rust-source-files`). A job with both builds: the golden files, the bytes of a
  write, the mixed clusters, Maelstrom. Longer
  simulations and Maelstrom runs go nightly.
- **Sanitizers.** The Go tests run with the race detector. One thread per shard removes
  the races it looks for inside a shard, and leaves the queues between cores. These are
  tokio's channels ([routing](3-routing.md) §5), which tokio tests under a concurrency
  checker, loom. What the server does with a frame is work of one thread, which the
  simulation runs in any order of the cores' tasks.

## 7. Open questions

None is open in this document. The ones it had were answered in review: which tests are
converted and what becomes of the Go ones (§2), the clock (§2), the coverage and its
measure (§6), and the model (§5).
