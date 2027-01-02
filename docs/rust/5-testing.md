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
- **A ledger.** A file, `crates/oxia-test/oxia-compat/ledger.toml`, lists every Go test function of
  the baseline commit with one of two states: ported, with the name of the Rust
  test, or not applicable, with the reason. CI fails when a Go test of the baseline
  has no entry in its package's table, nor an `# Owed` comment there
  (`just rust-ledger`), and when a Rust test that the ledger names doesn't exist (a
  test of `oxia-compat`). It is the test half of following `main`
  ([compatibility](4-compatibility.md) §6): a Go change that adds a test adds a line
  that is owed.
- **With its source file.** A Go source file and its `_test.go` are ported in one
  change ([implementation plan](implementation-plan.md) §1).
- **The Go tests go in the end** (D24). While the Go server is what ships, its tests
  stay and guard it. They are dropped with the Go code, once the Rust tests have taken
  their place.

How each thing a Go test relies on converts:

| In Go | In Rust |
|---|---|
| Mock gRPC streams (`MockServerReplicateStream`, `MockRpcClient`, …) | The frames of [routing](3-routing.md) §4, exchanged in memory. A shard's entry takes frames, so a test drives a shard with no network and no mock of one. |
| Fakes of the director, dispatcher and controllers | The real ones, on a disk of the test's: a service gets its shard from a director, as in a server. Only the other servers are fakes: the followers of a leader, behind `ReplicationProvider`. |
| `MockedClock`, and waits in real time | A unit test runs on compio and its real clock (D48). Logic that depends on time takes the time as an argument, or is a function of durations, and is tested as such; a loop is tested by its effect, with a short interval, never by asserting an exact time or that something hasn't happened yet. A test that needs an exact deadline, or a fixed timeout too long to wait out, is a scenario of the simulation (§5), in virtual time. |
| A Pebble store and a log in a temporary directory | roble and the log on roble's simulated filesystem, or on a temporary directory where the test is about real files. |
| `errorfs`, the crashable filesystem, `os.Chmod` | The simulated filesystem, which fails any single operation and crashes on command. It renames files only: a test that renames directories, as the installation of a snapshot does, runs on `DirFs`, a layer over it in the tests of `oxia-ds-db`. |
| Failpoints | The same names (§4). |
| A server on `localhost:0` | The same, on compio, on a task of its own, and on ports that the test picks: it waits until their health service answers. |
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
  in real time. To run under the simulation (§5), it needs a transport that hands its
  frames to a server in the same process ([routing](3-routing.md) §11), which a host that
  embeds Oxia wants from the client anyway. The client lives in a repository of its own,
  so what it shares with the server, the tasks of a thread, is a crate both depend on: the
  runtime crate, published on its own (D36, [implementation plan](implementation-plan.md)
  §2).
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
starts the Go node or the Rust node by the node's id. Go's adapter of Maelstrom sends its
streams without the term of the leader, so no Go node can lead a Rust one there until it does.

## 4. Failpoints

The Rust code has no failpoints: no named points, hooks or fault layers in the code
that ships. A path that Go's tests reach through a failpoint is reached in Rust in this
order: by making the state impossible and removing the branch; by a unit test through
the public behaviour; and otherwise by a scenario of `oxia-integration` (§5), through
the simulation itself: compio-sim's disk (`fail_at`, `pause_at`, `crash_at`,
`power_loss`, `latent_error`), its network (partitions, clogs, latency, resets), its
scheduler and its crashes.

About a dozen of Go's points fail the creation of a Pebble iterator or a batch mutation
(`getCeiling.newIter`, `batchPut.set`, …), which exist to cover the error path of a
Pebble call that can't otherwise fail. Where roble's call can fail, on a read from
disk, the simulated disk fails it. Where it can't fail at all, the error path doesn't
exist in Rust, and the ledger says so.

The points that the Rust port used to have, and the scenarios that reach their paths:

| Point | Path | Scenario |
|---|---|---|
| `reader.readNext` | the read of a committed entry by the leader's retried apply | `tests/fault_wal_io.rs`: the apply's reads fail until the entry leaves the log's memory, then its read from the segment fails |
| `batchGet.newIter` | a failed read under the leader's apply, which it retries | `tests/fault_db_io.rs`: a cold read of the apply fails |
| `holdApply` | a leader that closes while it applies a committed entry | `tests/races.rs`: the apply's cold read is held while a new term fences the leader |
| `holdSnapshotResponse` | a follower whose leader goes away once it installed a snapshot | `tests/races.rs`: the open of the installed database is held while the leader crashes |
| `holdApplyAfterRead` | a snapshot that installs while the follower applies entries it read | `tests/races.rs`: the follower's reads of its log are slowed while a snapshot comes |
| `holdBackCommitAdvertisement` | the commit offset sent with a new entry, or alone | `tests/races.rs`: pipelined puts, then a lone one |

## 5. Simulation

Every failure scenario has to be testable deterministically (D12). A shard's code runs
sequentially on its thread, which leaves only the order in which waiting tasks resume,
and when timers, disk operations and messages complete. The simulation decides all of
them: a whole cluster on one thread, in virtual time, from one seed, with every core of
every data server as tasks, the network as queues that carry the frames, roble and the
log on a simulated disk, and the coordinator as a script of the calls it makes. A
failing run replays exactly.

**The simulation runs end-to-end tests only (D48).** A unit test is a plain test on
compio, run once; it never runs under the simulation, and reads the real clock. The
simulation's own tests are black-box: they start real data servers, reach them only
through gRPC, inject faults, and check what the clients saw. They live in one crate,
`crates/oxia-test/oxia-integration`, beside a few scenarios of one component that need their
schedules explored. The seeds go where they find bugs: the order of a leader's streams,
a response lost after the leader applied a write, a disk that drops what it didn't sync
were all found by a cluster, not by a unit test run under seeds.

It doesn't replace Maelstrom, which runs the real binary and the real transport. And
the model itself stays what it is today, a tool run by hand: it is not checked in CI on
each change (D27).

### 5.1 compio-sim

The simulation is [compio-sim](https://docs.rs/compio-sim), which simulates compio
itself: its scheduler, its clock, its random numbers, and machines, processes with their
cores, disks and networks. Built with `RUSTFLAGS="--cfg compio_sim"`, compio is the
compio-dst crates, the same release with compio-sim's hooks and the same library names,
so the code is the same in both builds; the workspace's `Cargo.toml` picks one or the
other. roble, from crates.io, takes compio itself, so its files would be on the real
disk. [`crates/oxia-test/oxia-sim`](../../crates/oxia-test/oxia-sim/README.md) works
around it until roble takes compio-dst too: the simulated builds load its `config.toml`,
which patches roble's compio with compio-dst and keeps a lockfile of its own. The
simulated build has its own target directory, `target/sim`, and compiles on Linux only.

compio-sim replaces libc's clocks and its random numbers too. So the servers read time
with std's `Instant` and `SystemTime`, sleep on compio's timers, and draw their random
numbers from the system, with no seam of Oxia's own: a simulation gives them virtual time
and the numbers of its seed.

`compio_sim` appears in the code of the other crates only for the choice of compio or
compio-dst in their dependencies, and for the HTTP client of an OIDC issuer, which runs on
the real compio. It appears in no test of theirs.

### 5.2 `oxia-integration`

- **The cluster.** Each data server runs as a process of compio-sim on a machine of its
  own, whose `DataServer` puts roble's real filesystem over its machine's disk
  of compio-sim, which keeps what the server synced across a crash (`Cluster::disk`). A
  crash kills the process, which ends every task of the server and closes its sockets at
  once, and its disk loses power: what it didn't sync is lost, kept or torn, as the seed
  decides.
- **The coordinator** is one of two. `Coordinator` is a driver that makes the
  coordinator's calls, for the scenarios that need an exact order of them: elections with
  Go's retries, fencing a quorum, ensemble changes, shard assignments, deletions, and
  splits (`Split`). `Coordinators` are the real ones
  ([the coordinator and the rest](6-coordinator.md)), each a process of its own, for the
  scenarios that a coordinator drives by itself. They share the two documents, in memory,
  and a lease of 15 s that they reach over a network of their own: one of them can die, be
  cut off from the documents, be paused, or go on as if it still led. A test can hold one
  at any store of the status and at any call to a data server.
- **The client** is the crate's own, on the public gRPC API: shard assignments, writes,
  reads, lists and range scans, sessions, notifications, sequential keys and secondary
  indexes. The Rust client of `oxia-client-rust` joins it once it builds under the
  simulation.
- **Faults**: the network's (compio-sim's `net::partition`, `clog`, `add_latency`, in
  named shapes such as a leader isolated or a one-way partition); processes crashed,
  stopped and restarted, and clients killed; a disk that fails an operation or loses
  what it didn't sync; and gRPC faults on single calls: delayed, aborted, stalled, and
  answered after the handler ran but lost on the way back. A scheduler of faults draws
  them from the seed, and heals them all before the checks.
- **The history.** Every operation of the clients is recorded with its outcome:
  acknowledged, refused (not applied), or unknown, when the call failed and the write
  may have been applied, at any time after the call began, even after a retry of it.
  Every notification, and every change of a shard's term and leader, is recorded too.
- **Checkers**, run on the history and on what the cluster holds once the faults are
  healed. They follow Go's behaviour, which is the contract:

  | Checker | What it holds the cluster to |
  |---|---|
  | Key-value | A key holds the value of its last acknowledged write or of a later unknown one, never a refused one's; its version is not below the last acknowledged; its modification count is between the acknowledged writes and those plus the unknown ones. Reads made while writing are linearizable. |
  | Versions | A conditional write on a stale version is refused; versions only grow; no two writes make or replace the same version. |
  | Notifications | One notification per key per batch, the batch's last operation. A put's type comes from the version it notifies: `KeyCreated` if that version's modification count is 0, else `KeyModified`, so a put and its retry in one batch notify one `KeyModified` for a new key. Every acknowledged write is notified, at its version or a later one; a refused write never is. |
  | Sessions | A record of a session that is kept alive is never deleted. A dead owner's records are gone one session timeout after the later of its last acknowledged keep-alive and the shard's last change of leader, plus the time to commit the deletion, not counting time when the shard has no leader: the timeout starts again with each new leader, since keep-alives aren't logged. |
  | Sequences | The keys of a sequence are assigned in order, once each; an unknown append may hold a position or not. |
  | Secondary indexes | What an index returns is what the records imply. |
  | Convergence | The replicas of a shard reach the same offsets and hold the same records. |

  The chaos tests of `oxia-db/chaos` check the same rules in real time on Kubernetes; a
  rule that differs between the two is a bug in one of them.
- **Scenarios** are a workload, a schedule of faults and the checkers: the six cases of
  the chaos tests (basic key-value, versions, notifications, ephemeral records,
  sequences, secondary indexes), leaders that crash or are partitioned away, the power
  loss of every server, snapshots installed while servers crash, disk faults, keep-alives
  and dials that time out, and splits. Each scenario is a `#[test]` of the crate, which
  runs it once per seed through `oxia_integration::scenario`: its body returns what its
  checks found wrong, and a seed with any failure fails with them. Until the checkers
  above are built, the scenarios check each key with the `History` of their puts
  (acknowledged, refused or unknown) once the followers have caught up
  (`wait_caught_up`, `check_history`), and compare the records of the members, each of
  which leads in turn (`check_members`). Those with real coordinators also check what these
  did (`Coordinators::check`): a term of a shard is of one coordinator and has one leader,
  nothing in the status goes back, but for a data server that is back before the end of its
  drain, no shard loses two members at once, and a data server is
  drained only once each shard that had it has caught up without it. A nightly run also
  draws the shape of the cluster from the seed.

  These scenarios hold the shard to what its design relies on:

  | What happens | What must hold | In |
  |---|---|---|
  | A leader crashes, whose followers have committed entries left to apply | The next leader applies them before it serves: its clients miss no write and no session | `tests/races.rs` |
  | A follower's acks are held back, with a long backlog | The leader reads the acks while it sends, and goes on once the connection died | `tests/races.rs` |
  | The connection to a follower breaks while its disk holds the entries | The follower serves the leader's next stream once they are durable, and catches up | `tests/races.rs` |
  | Two servers lead in turn and reach nobody, up to two times each. Then one of them leads with the third one, and the other one comes back | The election ends, no acknowledged write is lost, and the members hold the same records | `tests/led_in_vain.rs` |
  | Clients write while a leader is fenced and its appends fail | A write that heard `NotLeader` is never read, and in no member's log | `tests/fault_wal_io.rs` |
  | Leaders crash while clients create, close and leave their sessions, and go away in the middle of a call | The shard has the sessions that are kept alive, with their records, and nothing of the others | `tests/sessions.rs` |
  | A shard splits while clients write to it, and the split starts over | The child has the records of its range, all of them and no other one | `tests/split.rs` |
  | The member that is to lead a child dies as the snapshot of the parent takes its place, and the split goes on | The same | `tests/split.rs` |
  | An election comes while both followers install a snapshot | No acknowledged write is lost, and the members hold the same records | `tests/split.rs` |
  | A follower dies at one of the steps that put a snapshot in the place of its files, and its leader too | No acknowledged write is lost: it has all that it had, or the snapshot | `tests/split.rs` |
  | A follower dies before the new place of its snapshot is durable, and its machine loses power as it finishes the install | The same | `tests/split.rs` |
  | A follower dies, or its machine loses power, at any operation of an install, and again as it opens the shard | The same | `tests/split.rs` |
  | A coordinator dies at any step of a split, while clients write | The next one completes it, and no acknowledged write is lost | `tests/coordinator_splits.rs` |
  | A coordinator that was overtaken at any step of a split goes on beside the next one | No acknowledged write is lost, and the members of each shard hold the same | `tests/coordinator_splits.rs` |
  | A data server dies at any step of a split, the one that leads the parent or another one | The split completes, and no acknowledged write is lost | `tests/coordinator_splits.rs` |
  | A coordinator dies, is paused or goes on without the leadership at any step of an election | The next one goes on from what is stored, no term has two leaders or two coordinators, and no acknowledged write is lost | `tests/takeovers.rs` |
  | A store of the last coordinator comes late, or someone else stores the status | The late one doesn't go through, and the coordinator that leads goes on from what is there | `tests/takeovers.rs` |
  | A data server takes the place of another one, and a coordinator dies or is overtaken at any step | The shards move, the one that left is drained, with or without it, and no acknowledged write is lost | `tests/moves.rs` |
  | A data server leaves the configuration, and is back in it at any step of its drain, while a coordinator dies or is overtaken | It runs again and has shards, and no acknowledged write is lost | `tests/moves.rs` |
  | The data servers move to other addresses, one after the other, and a coordinator dies on the way | The members of each shard get the new ones, by an election, and no acknowledged write is lost | `tests/moves.rs` |
  | A coordinator dies or is overtaken as it deletes namespaces, which can be made again meanwhile | They are gone, no deleted shard comes back, and those made again have other shards | `tests/configuration.rs` |
  | Nobody can read the configuration any more, and the coordinator dies | Nothing is taken away, the shards still get a leader, and all goes on once it is repaired | `tests/configuration.rs` |
  | A data server restarts at once, closes, dies, or is cut off | Another one leads its shards, or itself again, and it catches up once it is back | `tests/failures.rs` |
  | A follower is down for less than the retention of the log, while the leader fills segments | It goes on from the leader's log, without a snapshot | `tests/fault_wal_io.rs` |
  | The data server that is elected is cut off before it hears that it leads | The shard takes writes as soon as a majority of its members is reached | `tests/failures.rs` |
  | A member of a child has the first entries of the parent in its log, and the others only a snapshot, as the child elects its first leader | The one that is behind doesn't lead, and gets the rest | `tests/coordinator_splits.rs` |
  | The same, and that leader dies before the member has caught up | The third one leads, and no acknowledged write is lost | `tests/coordinator_splits.rs` |
  | A member of a child has entries that the parent never committed, and is down as the parent elects | The split waits for it, and empties it: no acknowledged write is lost | `tests/coordinator_splits.rs` |
  | Another coordinator takes over while a follower installs a snapshot | The follower tells its term and its role at once | `tests/stalls.rs` |
  | A client stops reading a scan | A new term doesn't wait for it, and a deletion, an install and the shutdown a few seconds at most | `tests/stalls.rs` |
  | The disk holds the flush of a server that closes | Its ports answer until its shards are closed | `tests/close.rs` |
  | A client scans as its server closes, and stops reading for a while, or for good | It gets every record if it reads on within the grace of the database, and what was sent to it within that of the port. It doesn't hold up the close if it never does | `tests/close.rs` |

- **Scenarios of one component**, through its public API, where only explored schedules
  find the bug: the log under crashes at each disk operation, the handshakes of the
  coordinator and of a leader with its followers, the expiry of sessions at their exact
  deadline, and the routing while shards are deleted and made again, as clients call them.

### 5.3 Running it

- `just sim-test [seeds]` runs the scenarios as a pull request does, the first seed
  twice to check that it replays; `just sim-shard <first> <seeds>` runs a range of
  seeds as the nightly run; `just sim-replay <seed> <scenario>` replays one. They set
  `OXIA_SIM_SEEDS`, `OXIA_SIM_FIRST_SEED`, `OXIA_SIM_SEED` and
  `OXIA_SIM_CHECK_DETERMINISM`; compio-sim's own names (`COMPIO_SIM_SEED`, ...) are read
  where Oxia's are unset. A failing seed is printed with its replay command. With
  `OXIA_SIM_LOG=1`, the replay writes the logs of the servers, with the virtual time.
- `just sim-nextest [seeds] [checked]` runs them as CI does, on cargo-nextest, a process
  per test, and `just sim-archive` builds them once into an archive that nextest runs in
  shards (`--archive-file .. --partition slice:k/n`). `just sim-check` runs clippy on
  the simulated build.
- **Seed tiers.** The seeds grow with the distance from a change: a pull request runs a
  few per scenario (the first checked to replay), a push to main more, and the nightly
  run a thousand, other ones each night, in 8 shards each (`rust.yaml`,
  `sim-nightly.yaml`). A pull request's shards split the scenarios, and the others' the
  seeds: each runs every scenario, on a range of seeds. A scenario that costs more runs
  fewer, so that a shard of a pull request stays within minutes, and the nightly run has
  as many seeds as fit in its hours: one that is cut off loses the same scenarios every
  night.
- CI's required check is `Simulation (compio-sim)`: it passes when the simulated lint,
  the build and every shard passed.

**Every unit test runs plain only**, on compio, and none needs the simulation or is
ignored under the cfg. A scenario is ignored there only while a known bug keeps it from
passing, until the bug is fixed, listed with its reason in
`.github/scripts/rust/sim-ignore-allowlist.txt` (`just rust-sim-ignores`).
The simulated runs run the tests of the `sim` profile of `.config/nextest.toml`:
`oxia-integration` only. Its runner (`scenario`, `test`) runs a body once per seed on
compio-sim's runner, with the seeds of the environment (`OXIA_SIM_SEED`, `_SEEDS`,
`_FIRST_SEED`, `_CHECK_DETERMINISM`, `_CHECK_DETERMINISM_SEEDS`), and prints
`just sim-replay <seed> <test>` for a seed that fails; `costly_scenario` runs an eighth
of the seeds, for the scenarios whose seeds take long. Beside the scenarios, the crate
holds the component scenarios of the routing (C-HANDSHAKE, C-ASSIGN, C-ROUTER,
`tests/components.rs`), the connections' keep-alive, dial and re-address (E-KEEPALIVE,
E-DIAL, E-READDRESS, `tests/connections.rs`), and the harness's own tests
(`tests/harness.rs`).

**The network faults** are compio-sim's (`compio_sim::net`), between the machines of
the servers (`Cluster::machine`) and the code outside them, where the clients and the
coordinator run (`Group::outside()`): partitions, clogs that hold the packets for a
while, extra latency, and resets of the connections; a clog longer than a call's
deadline loses the response of a call that the server ran. The scripted coordinator
retries as Go's does, and only there: a new election a second after a failed one, a
follower fenced again with backoff, and the assignments pushed after a handshake until
they go through. It pins to each term the features that every server's handshake
reports, as Go's coordinator negotiates them.

## 6. Coverage and CI

- **Coverage.** The unit tests cover the Rust code 100%, in lines, regions and functions
  (D49), as Go's build fails on a statement that no test runs. A branch that the public
  behaviour doesn't reach is reached, in this order, as the `go-tests` skill says: by making the
  state impossible and removing the branch; by a scenario of `oxia-integration` that
  fails the call through the simulated disk or network (§4); and only for process
  termination (`main`, exit, signals) and what CI can't provide, by marking it
  `// coverage-ignore: <reason>`. The coverage merges the normal build with the
  simulated run of `oxia-integration` at its first seed (`just rust-coverage`): a line
  counts as covered when either runs it.
  The coverage job lists the coverage of each file and each line that no test runs in
  its summary, and posts the totals as a status of the commit: `coverage/rust` on main,
  `coverage/rust/pr` on the head of a pull request. A pull request from a fork can't
  post a status, so its totals are a notice in its checks.
  Its totals count each line once, and as covered when a test runs it in any
  instantiation of its function, so that they agree with the lines listed. llvm-cov's
  own totals count a line once for each function with code on it, and count a generic
  function's lines in its instantiation that runs the most of them: a line that only
  another instantiation runs is missed there, with no line listed.
  A pull request into main also fails when its coverage is below the one that the run
  on main posted on its base commit (D43). If that run hasn't posted yet, the job waits
  for it, then fails. The job's compiler is pinned, since the numbers move between
  compiler versions.
  Until the gaps close, the bar is 99% of lines and the base's coverage; it is raised
  to 100% of all three once they are closed. Until the move of §5.3 ends, the job also
  runs the tests in the simulated build, and a line counts as covered when either runs
  it.
- **Jobs.** A Rust job: format, lint, tests on Linux and macOS, coverage, the
  simulation of `oxia-integration`, the ledger check, and the size and layout of the
  files (`just rust-source-files`). A job with both builds: the golden files, the bytes
  of a write, the mixed clusters, Maelstrom. Longer simulations and Maelstrom runs go
  nightly.
- **Sanitizers.** The Go tests run with the race detector. One thread per shard removes
  the races it looks for inside a shard, and leaves what the cores share: their mailboxes,
  which are grpc-compio's ([routing](3-routing.md) §5), and the watch of the assignments.
  Each is a value behind a mutex. What the server does with a frame is work of one thread,
  which the simulation runs in any order of the cores' tasks.

## 7. Open questions

None is open in this document. The ones it had were answered in review: which tests are
converted and what becomes of the Go ones (§2), the clock (§2), the coverage and its
measure (§6), and the model (§5).
