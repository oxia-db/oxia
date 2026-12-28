# Implementation plan

> Part of the [Oxia in Rust design](README.md).
>
> §9 lists the open questions.

How the Rust data server gets built. The work is split into seven phases. Each one ends
with something that runs, and with a checkpoint: the tests and measurements that must
pass before the next phase builds on it. All of it is a proposal, on the decisions of
the [README](README.md) §2.

## 1. Approach

- **The Go code is the specification.** A question about behaviour is answered by
  reading the Go code at the baseline commit, and its tests, not these documents. The
  documents say how the Rust server is built, and where it must not differ.
- **Compatibility risk first.** The files, the bytes of a write and a gRPC server on
  compio are settled in phase 0, before a server exists, as roble settled Pebble's
  formats in a crate of their own before it had an engine. If one of them is a problem,
  it is a problem there, cheaply.
- **End to end first, then deeper.** Phase 1 runs the whole path, from a client's write
  through the transport and the hop to the log and the database and back, in a
  standalone server. Every later phase widens a path that already runs.
- **A source file comes with its tests** (D5). A Go source file is ported together with
  its `_test.go`, in one change, and the change isn't done until those tests pass
  ([testing](5-testing.md) §2).
- **The two implementations hold each other.** At every phase, something compares the
  Rust server with the Go one: files written by one and read by the other, the same
  writes giving the same checksum, a cluster with both ([testing](5-testing.md) §3).
- **Seams before code** (§3). Every failure scenario has to be testable
  deterministically (D12). A whole cluster on one thread, in virtual time, works only
  if every source of nondeterminism goes through an interface from the first line.
- **The data path doesn't allocate** (D39). What a shard does for every request, key
  and log entry allocates nothing unless it has to: it writes into buffers that it
  reuses, and borrows bytes that already exist rather than copy them. Tests count the
  bytes that it allocates with jemalloc's counter of each thread, as the Go tests count
  the allocations with `testing.AllocsPerRun`, on every target that jemalloc supports
  (all but MSVC's). The coordinator is off the data path, and is written to be simple
  and readable first (D40).
- **Follow `main`** (D8). The port records the commit of `main` it matches, and every
  later change to the Go code being converted is ported or marked as not applying
  ([compatibility](4-compatibility.md) §6).
- **Checkpoints change the documents.** When a result disagrees with a document, the
  document changes before the next phase relies on it.

## 2. Workspace

One Cargo workspace at the root of the repository, beside `go.work` (D7, D35), with its
crates in `crates`, where no Go directory is, laid out by role: `crates/oxia-cli`;
`crates/oxia-ds/`, with the data server (`oxia-ds-server`), its configuration
(`oxia-ds-config`), its slots (`oxia-ds-slot`), and its shards (`oxia-ds-shard`) with
their storage (`oxia-ds-db`);
`crates/oxia-share/` for the libraries that the others share; and `crates/oxia-test/`
for `oxia-integration`, `oxia-maelstrom`, `oxia-compat` and `oxia-sim`. It is where the workspace
ends up once the Go code is gone:

| Crate | Contents | Shipped |
|---|---|---|
| `oxia-proto` | The messages of `common/proto` and the server traits of the gRPC services, generated at build time, the table of gRPC methods, for each method where its shard is ([routing](3-routing.md) §3), and the namespace of a request that names none. | Yes |
| `oxia-rt` | What Oxia adds to compio: a task that gives way to the others, and a timeout that a simulation replays (§3). Its `test-util` feature, which only the tests turn on, counts the bytes that a thread allocates, for the tests of the data path (D39). Shared with the Rust client (D36), and in this repository for now (D42). | Yes |
| `oxia-async` | What the tasks of a component are made of: the promise of a value that another task gives, the watch of a value that changes, across threads, and the tasks that share a context and end together. A context is a `CancellationToken` of tokio-util, as Go's `context.Context`. | Yes |
| `oxia-error`, `oxia-key`, `oxia-crc`, `oxia-backoff`, `oxia-yaml`, `oxia-sharding` | What everything uses, as `common` is in Go, in a crate per function: the statuses of the calls and the errors of the protocol; the keys (their encodings and order, hash, escaping and checks); the checksum of the database's batches; the backoff of the retries; the reading of the configuration files, the durations in them, and what fills their values that aren't set; how a namespace is divided into shards. The data server and the coordinator share `oxia-key`: the order of the keys is in the messages between them. | Yes |
| `oxia-lifecycle`, `oxia-net`, `oxia-panic`, `oxia-signal`, `oxia-file`, `oxia-tls`, `oxia-logging`, `oxia-metrics`, `oxia-auth`, `oxia-rpc`, `oxia-stream`, `oxia-banner` | How a server starts and closes; the addresses that the servers listen on; the end of a binary on a panic; the signals that end them; the watch of a file that changes, the read of a file and its atomic replacement, over roble's filesystem, and whether two directories are the same; TLS; the logger of the servers, with its options; the metrics and `/metrics`, with their options; the authentication of the calls; the gRPC clients, with their pool and keep-alive, the headers and the authority of a call, and what the server of a port is made from; how the handler of a call runs on a server, and what it streams; the banner that the servers print. The admin client, which lives in this repository (D33), is proposed as a crate of its own ([the coordinator and the rest](6-coordinator.md) §6.2). | Yes |
| fanwal | A shard's log ([architecture](2-architecture.md) §4), from crates.io. `oxia-ds-shard` opens it. | Yes |
| `oxia-ds-db` | A shard's database on roble ([architecture](2-architecture.md) §5): how the entries of the log change it, the reads, with the secondary indexes, the sessions and the notifications that it stores, and the features that the shards negotiate. | Yes |
| `oxia-ds-shard` | The shards of a slot, which their director holds: the states of a shard, the quorum of a leader and what it sends its followers, the live sessions, and this member's copy of the shard, its log and its database. It knows nothing of the slots and of the coordinator: no message of the coordinator, which `just rust-shard-boundary` checks. | Yes |
| `oxia-ds-config` | The configuration of the data server: the keys of its file, their defaults and their checks, with the ports by default, and the shards that a server leads without a coordinator. A crate below those that start from it. | Yes |
| `oxia-ds-slot` | The slots of the data server and their messages: the gRPC servers of the two ports, grpc-compio's with Oxia's settings, the routing and the checks of the calls ([routing](3-routing.md)), the services, which have their logic, and what changes the whole server, on the ctl slot: the `MANIFEST`, the assignments of the shards, which the data slots watch, and the table of the shards ([routing](3-routing.md) §6). | Yes |
| `oxia-ds-server` | The data server: its life, from its configuration to the close of the slots, with the shards that it leads without a coordinator. A library that a host process embeds (D3). | Yes |
| `oxia-coord-metadata` | The two documents of the coordinator, their encoding, which is Go's, their snapshots and changes, and the providers that keep them: Kubernetes, files and memory ([the coordinator and the rest](6-coordinator.md) §5.4). | Yes |
| `oxia-coord-balancer` | Where a new shard goes, and the moves that even the shards out. It is pure: a snapshot of the cluster in, a plan out. | Yes |
| `oxia-coord-config` | The configuration of the coordinator: the keys of its file, their defaults and their checks. | Yes |
| `oxia-coord-ctl` | The core of the coordinator: the cluster that it manages while it leads, with the controllers of the shards and of the data servers, and the calls to the data servers ([the coordinator and the rest](6-coordinator.md) §5). | Yes |
| `oxia-coord-reconciler` | The reconciler of the coordinator, which applies the configuration to the cluster, as Go's `reconciler`. | Yes |
| `oxia-coord-slot` | The slot of the coordinator: its two ports, the admin and health services, and the leadership. | Yes |
| `oxia-coord-server` | The coordinator: its life, from its configuration to the close of its slot. A library too, so that a host can embed a whole cluster. | Yes |
| `oxia-cli` | The `oxia-rs` binary (D14), with the commands that have been converted. | Yes |
| `oxia-maelstrom` | The node that Maelstrom runs, as `oxiad/maelstrom` is today. | No |
| `oxia-integration` | The end-to-end tests on compio-sim: the simulated cluster, its faults and its checkers ([testing](5-testing.md) §5). | No |
| `oxia-sim` | A workaround for roble's file system in the simulated builds, outside the workspace: compio-dst under the name of compio, until roble takes compio-dst itself ([testing](5-testing.md) §5.1). | No |
| `oxia-compat` | The ledger of the Go tests ([testing](5-testing.md) §2), checked by a test, and the tests of compatibility with Go across crates. | No |

The crates follow the top of the Go tree (`common`, `oxiad/dataserver`,
`oxiad/coordinator`, `cmd`), and inside a crate the modules follow the Go packages, which
keeps the port and the tests' ledger simple. The data server and the coordinator are
apart because neither needs the other's code, only the protocol, and their dependencies
differ: roble on one side, raft and the calls to Kubernetes on the other. A module
becomes a crate of its own only when something asks for it: a user outside its crate,
build times, or a decision to publish it alone. The build times asked for the crates
above: a change anywhere rebuilt the whole data server and its 90,000 lines of tests in
one unit. There is no common crate: each crate is named after its function, and the
crates form layers, each using only the ones above it (foundation, infrastructure,
storage, the server, the binaries).

**The crates of the data server follow the ownership instead** (D52): a directory has
what one owner has, as the quorum in `leader`, since only a leader has one. What several
own is in the nearest directory that they share, as the log of a shard and its database,
which every state has in its turn. So the path of a file says what it is a part of, and a
change of one state of a shard stays in one directory. At the root of a crate are its docs
and the traits that others use, in `lib.rs`, its one error, in `error.rs`, and what the crate
is about, with a file for each thing: no directory has the name of its crate. The `mod.rs` of
a directory says what it holds. A configuration is a `Config`, in a file apart from what is made of it,
and where a trait has the full name, its type has the short one, as `Database` and
`Db`. What is at the root of each crate, and in each directory:

```
oxia-ds-server    DataServer: what it starts from, how it starts, and how it closes; and
                  DataServerError

oxia-ds-slot      the slots, which send each other messages; and SlotError
  route           which slot runs a call: where each method has its shard, and which slot has
                  that shard
  admission       what lets a call in, before its handler: the authority that it was sent to, on
                  the public port, and the instance of the cluster that it comes from
  assignments     a version of the assignments, with what the calls look up in it; what a slot
                  has of the latest, and its clients that follow them
  initial         what stands in for the coordinator of a server that has initial shards, on the
                  ctl slot and on the data slots
  ctl             the ctl slot, how it starts, and the changes of the whole server, with the
                  table of the shards
    config        how the server follows the file of its configuration
    manifest      the MANIFEST, and its JSON
    messages      what it is told, a file per message
    handler       what it serves: the messages of the data slots, the calls for the whole
                  server, and the health checks
  data            the data slots, what they start from, and how they start, with the gRPC
                  server of each port
    handler       what they serve: a file per service of the protocol

oxia-ds-config
                  Config, its defaults and its checks; DataServerConfig, with the file that
                  it comes from; InitialShards; the small sections; and ConfigError
  server            the ports, and the cores that serve them
  storage           the logs, the databases and the notifications
  scheduler         the periodic tasks

oxia-ds-shard     ShardDirector, and a trait for each of the callers of a shard: ShardWriter,
                  ShardReader, ShardSession, ShardControl and ShardReplication; ShardError; the
                  Director; and the shard: the Shard, with its status, how it opens and closes its
                  files, the Storage, and how it goes from one state to the next
  config            the configuration of the Director, and that of the logs
  log               the Log, whose clones everyone has who reads or appends, and its offsets
  handler           when the Shard has its state do a call, in a file for each trait of its
                    callers, where the slots have one for each gRPC service: writer, reader,
                    session, control, replication
  state             the ShardState, what each change does in each state, and what several of them
                    do for one
    apply_worker    ApplyWorker, which applies the committed entries, in every state with a term
    fenced          Fenced
    follower        Follower, what takes the entries of a stream, and the install of a snapshot
    leader          Leader: how a member becomes it, the calls of the clients, and what it
                    does on its own
      quorum        the Quorum of the term, which appends to the log; the proposals; the votes of the members,
                    which commit; and the worker that waits for the disk
        sender      what the leader sends another member
      session       the Sessions of the clients: the live ones, their records, and their expiry
  transport         how a shard reaches its other members: what its leader calls them with

oxia-ds-db        Database, DatabaseReader, DbError
  db                the Db, which makes the changes, its DbReaders, and what it keeps
                    for itself, such as its term and its features
  factory           how the databases of a core open
  kvstore           the store, on roble
  sec_indexes       the entries of the secondary indexes, and the reads through them
  session           the records of the sessions, and the keys of their ephemeral records
  notifications     the batches of the notifications, their readers and their trimmer
  sequences         the keys of the sequences, and who waits for the next one
  split             what a split child does with the records of its parent
```

`oxia-key` and `oxia-crc` are values and functions, and have no trait.

**The runtime is a crate of its own, shared** (D36). The tasks of a core depend on
nothing but compio, and Oxia's servers are not their only user: the Rust client, which
lives in another repository, starts tasks too, and so does any other project built this
way on compio. So the runtime is one crate, published on its own. It lives in this
repository for now (D42), as `oxia-rt`, named as the other crates are. Until it is
published, the Rust client takes it as a pinned commit of this repository.

From roble it takes its edition (2024) and minimum Rust version, its compio
version, its metrics stack (nanometer over OpenTelemetry, with the version nanometer
pins), and its lints: `unsafe` denied, and allowed only at call sites that say why. Both
OpenTelemetry crates are patched, as nanometer patches them, to that version with
`MetricProducer` added back: nanometer exports the histograms through it, and no
release of OpenTelemetry has it yet. The license header is the repository's, "The Oxia
Authors". roble is a dependency like any other, from crates.io, and patched to a local
path when both change together.

CI gains a Rust job beside the Go ones: tests on Linux, where io_uring runs, and on
macOS for development, and coverage on every pull request. The Go jobs don't change. A
job that needs both, such as a cluster with Go and Rust nodes, builds both.

## 3. Seams

Everything that a test replaces goes through an interface, from the start. For time and
randomness, that is std and compio themselves: compio-sim simulates compio, and replaces
libc's clocks and random numbers ([testing](5-testing.md) §5.1).

| Seam | In production | In tests |
|---|---|---|
| Time | compio's timers, and std's clocks. | A virtual clock, which jumps to the next timer when every task waits. |
| Randomness | The system's. | One seed per run. |
| Network | HTTP/2 over TCP, and direct calls in process, both carrying the frames of [routing](3-routing.md) §4. | Connections in memory that carry the same frames, and that a test can delay, break and cut. |
| Disk | Files on compio: the database's through roble's `Fs` trait, the log's through fanwal. | compio-sim's disk under both, which fails an operation, or loses, in a crash, what wasn't synced. The unit tests of the database run on roble's simulated filesystem, which fails or crashes at any single operation. |
| Cores | One runtime per core. | Every core of every server, as tasks on one thread. |
| Failpoints | None. | None either: the paths that Go's force are reached through the disk, the network, the order of the tasks and the crashes ([testing](5-testing.md) §4). |

Two rules follow. Code reads the clock with std, sleeps with compio's timers, and starts
its tasks with compio's `spawn`, on its own thread (D50). And no core keeps its state in
thread-locals: its state is passed to it, so that many cores share one thread in a
simulation, and two servers share one process when embedded (D3).

What several cores wait for wakes them in the order in which they came, never in a
random one: otherwise a seed doesn't give the same run twice. That is why the watch of
the assignments is Oxia's own ([architecture](2-architecture.md) §2).

The clock matters for more than tests. Session expiry and the timestamps of records
depend on it, and what the database writes must not depend on which node applied it
([compatibility](4-compatibility.md) §3).

## 4. Phases

| Phase | Ends with | Checkpoint |
|---|---|---|
| 0. Groundwork | The workspace and its seams, the generated messages, the log's codec, and the spikes of §5. | Every spike answered; files and batch bytes checked against Go. |
| 1. Standalone | A standalone Rust server that every existing client works with. | The clients' own test suites pass against it; Go opens its directories, and it opens Go's. |
| 2. Replication | A Rust data server in a Go cluster, as follower and as leader. | Mixed clusters in both directions; Maelstrom; the checksums agree. |
| 3. A shard's whole life | Snapshots, splits, deletion, every feature. | Every ported data server test passes; a rolling upgrade and a rolling downgrade. |
| 4. Performance | A tuned hop, caches and data path. | The benchmark run again: higher throughput and lower latency than the Go server (D13). |
| 5. The coordinator and the rest | The coordinator, the command-line tools, the embedding API (D3). | Their tests ported and passing; a cluster with no Go process. |
| 6. Production and the first release | Security, operations, packaging: `oxia` becomes the Rust binary (D14, D18). | A soak with failures, on a real cluster upgraded from the last Go release and downgraded back. The Go server code is removed. |

**Where it stands** (2026-12-19). Phase 0 is done: its spikes are answered (§5). The
data server of phases 1 to 3 is on `main`, each part with its ported tests: the log and
the database, the gRPC servers and clients with TLS, OIDC authentication, the client
pool and the metrics endpoint, the leaders and the followers with snapshots and splits,
the director of the shards, the services of the public and internal ports, the records
of the checksums, and the life of the server, as Go's `server.go` (PR #2093, PR #2099).
`oxia-rs server` runs it under the Go coordinator (PR #2098), and `oxia-rs standalone`
alone (PR #2114). Most of the three checkpoints are met. What is met, and what isn't:

- **Phase 1.** `oxia-rs standalone` takes the options of `oxia standalone` (PR #2114).
  A server is ready when the gRPC health service `oxia-readiness` serves (D32), which
  `oxia-rs health` asks (PR #2120). In a container under the default seccomp profile,
  io_uring is refused and the server falls back to epoll (PR #2130). The clients'
  suites, run by hand against `oxia-rs standalone`: the Go client's 81 of 81, the Java
  client's 22 standalone integration tests of 22, and the Rust client's whole suite,
  once an empty value was no longer returned as present (PR #2124). The Java client's
  two split tests need a cluster, as do the auth, cluster and TLS scripts. CI doesn't
  run these suites, and the testcontainers providers still wait for a line of the log.
  Go and Rust servers open each other's directories in the local chaos scenario below,
  not in a test of the repository. No suite of `tests/` is converted.
- **Phase 2.** Replication runs between Go and Rust data servers. CI's Chaos Mesh test
  has two Rust legs, neither a required check: `rust`, where every data server is
  `oxia-rs`, and `mixed` (PR #2107), with Go's data servers in the pods of even ordinal
  and `oxia-rs` in the others, so that a leader of each kind replicates to followers of
  the other. The coordinator, the probes and the load are Go's. Maelstrom's `lin-kv`
  workload passes in CI with partitions on Rust data servers under Go's coordinator
  node (`Maelstrom (rust)`, PR #2129, with the fix of terms of PR #2131), not yet with
  Go and Rust data servers in one run. `oxia-integration` simulates a cluster of Rust data
  servers on one thread, over a simulated network, driven as Go's coordinator does
  (PR #2108, PR #2112, PR #2115, PR #2126, PR #2127, PR #2128). The checks of the
  properties of `tlaplus/OxiaReplication.tla` on that simulation, and its scenario of
  random faults, are not on `main`: that work is paused, to be resumed. Run from a
  branch, the scenario found that a log opened again on a full-size segment never
  synced the segment's name, so a machine crash could drop entries a follower had
  acknowledged; PR #2137 syncs the file and its directory after every open.
- **Phase 3.** Snapshots, splits (a test runs one end to end, PR #2100), deletion,
  freezing and feature negotiation (PR #2104) are ported. The ledger is closed: the
  ledger's baseline has 1,401 Go tests in `oxiad/dataserver`, `oxiad/common` and
  `common` (top-level `func Test…`, `TestMain` left out, counted by package and name),
  and each has an entry in `crates/oxia-test/oxia-compat/ledger.toml`, 1,081 `ported` and 320
  `not_applicable`, with no `# Owed` comment left. Over every package, the ledger has
  1,164 `ported` entries and 359 `not_applicable`. PR #2121, PR #2122, PR #2123,
  PR #2135 and PR #2138 closed the last of it. The ported tests found bugs, each fixed
  with its test: the leader didn't log requests at debug level (PR #2105), the
  follower cursor lacked Go's failpoint that holds back the commit (PR #2110), and a
  write stream at its limit of pending writes didn't end when its client cancelled,
  and failures were logged at the wrong levels (PR #2138). A rolling upgrade and
  downgrade ran in a local chaos scenario on kind, not in CI: six data servers, half
  Go and half Rust, each switched to the other implementation on its own disk, one at
  a time under load, and back, and it passed on `main`. CI's mixed leg runs Go and Rust
  side by side, but no node there changes implementation.
- **Phase 5.** The coordinator is on `main` with its rebalancing, its splits and three of
  its providers, on Kubernetes, on files and in memory (D59), started before phase 4
  (D60). `oxia-rs coordinator` runs it. Its raft provider, the commands and the backups
  are left.

Still open from these phases: a rolling upgrade and downgrade in CI; the clients'
suites in CI; and the suites of `tests/`, none of them converted.

Next are phase 4, the performance, the rest of phase 5, and phase 6, the first release.

Every milestone that adds code, once done:

- has ported the tests of the Go files it replaces, and they pass;
- tests its failure paths, on the simulated disk and in the simulation;
- on the data path, has tests that count the bytes it allocates (D39);
- adds the metrics of what it builds, under the Go server's names;
- leaves the documents describing the code.

### Phase 0: groundwork

- The workspace, CI, and the shared runtime crate with its simulation (D36).
- `oxia-proto`: the messages generated from `common/proto`, checked against messages
  that the Go code encoded.
- The log's codec, against segment files that the Go server wrote.
- The key encoding of `common/compare`, against the Go encoder.
- A corpus of golden files, written by the Go server, for every file a data server
  keeps ([compatibility](4-compatibility.md) §2), with the harness that regenerates it.
- The spikes of §5.

**Checkpoint.** Each spike has an answer, and the documents say it. A Go-written log
segment and a Go-written database are read whole. For one sequence of writes, the Rust
code builds the same batch bytes as Go, for every feature set.

### Phase 1: standalone

- The server's transport, and the router with one core, then several.
- The log whole, and the database on roble, with the tests of the Go packages they
  replace.
- The leader role with no followers: writes, reads, scans, sessions, notifications,
  sequences, secondary indexes.
- The standalone server, `oxia-rs standalone`, with the options that `oxia standalone`
  takes.
- A way to know that a server in a container is ready that isn't a line of its log,
  for the clients' suites and the testcontainers providers (D32).

**Checkpoint.** The test suites of the Go, Java and Rust clients pass against the Rust
standalone server. Those three gate the phase: the Python and Node clients are, or will
be, built on the Rust client (D37), so they don't gate it on their own. The Go
standalone server opens the directories that the Rust one
leaves, and the reverse, with writes in between. The converted suites of `tests/` that
need only a standalone server pass, with the Rust client and the server in one process
([testing](5-testing.md) §3).

### Phase 2: replication

- The internal services: `OxiaCoordination` and `OxiaLogReplication`.
- The follower role, the leader's replication to its followers, the quorum, terms and
  fencing, truncation.
- The connections a shard opens, per core ([routing](3-routing.md) §10).
- The simulation, in `oxia-integration`, and the Maelstrom node, in `oxia-maelstrom`.

**Checkpoint.** A cluster with a Go leader and Rust followers, and one with a Rust
leader and Go followers, pass the cluster tests, and their checksums agree. Maelstrom's
linearizability workload passes with Rust nodes, under the faults CI runs today. The
replication properties of `tlaplus/OxiaReplication.tla` hold in simulation.

### Phase 3: a shard's whole life

- Snapshots sent and installed, in both directions between Go and Rust.
- Splits, with their filters and notifications; deletion; freezing.
- Feature negotiation, and every feature of `main`.
- Everything else the data server tests cover.

**Checkpoint.** Every test of `oxiad/dataserver` and the shared packages has a ported
counterpart that passes, and so does every converted suite of `tests/`. A
cluster is upgraded from Go to Rust and downgraded back, one node at a time, under load,
with no error that a version upgrade wouldn't give.

### Phase 4: performance

- The hop: batching, wakes, how often a core drains its inbox, and the measurements of
  phase 0 again, on the benchmark's hardware and with more than two cores (§5).
- The cache's budget moving between cores, in place of the even split of the first
  version ([architecture](2-architecture.md) §5).
- One owner for the memory of the server, a memory controller, in two steps:
  1. As the server starts, it takes the memory that the process may use, the limit of its
     cgroup, else the memory of the machine, and gives a share to the buffer of the logs
     and one to the caches of the databases. That is for what the configuration doesn't
     set: a value that is set wins.
  2. While the server runs, it moves memory between the two as the load changes, together
     with the move between cores above.

  What the shares are is open ([architecture](2-architecture.md) §7).

  It also bounds the entries that wait for the disk, in bytes, for all the shards of a slot
  together. The buffer of the logs doesn't count them, and the quorum of a shard only limits
  how many writes there are, so a disk that is slow or stuck can take a lot of memory.
- Memory per shard, and what the write and read paths still allocate (D39).
- If the hop's cost calls for it: connections aware of the shard's core, first between
  Rust data servers (D45, [routing](3-routing.md) §12).

**Checkpoint.** The benchmark is run again, on the same hardware as the Go server:
throughput higher, and latency lower (D13). The benchmark is oxia-db/benchmark, and
the runs are those of its published report ([goals](1-goals.md) §2).

### Phase 5: the coordinator and the rest

Everything is in Rust when the first release is out (D18), so this comes before it.
The coordinator came before phase 4 (D60). How it is built, and what is left, are in
[the coordinator and the rest](6-coordinator.md).

- The coordinator, which is built, but for the raft provider. That one is built on tikv's
  `raft` library, over the Go node's files, with a gRPC protocol between coordinators
  (D19).
- The command-line tools, on the Rust client and on an admin client that lives in this
  repository (D33). `oxia pebble` is removed (D31).
- Backups, as far as the Go implementation has come by then (D34).
- The embedding API, on the entry that the transport already uses
  ([architecture](2-architecture.md) §6).

**Checkpoint.** The tests of the coordinator and of the commands are ported and pass. A
cluster runs with no Go process. A Rust coordinator takes over the metadata a Go one
left, and the reverse.

### Phase 6: production and the first release

- TLS, authentication, the health command, metrics and dashboards, logs.
- The first release, in which the `oxia` binary becomes the Rust one (D14): the image,
  which also carries roble's tool (D31), the Helm chart, the release process. Nothing
  is shipped before it.
- Faults on a real cluster.

**Checkpoint.** A soak of a week with node failures, on a cluster that is upgraded from
the last Go release during it, data servers and coordinator, and downgraded back. The Go
server code is removed.

## 5. The spikes of phase 0

Each tests an assumption the design rests on, before a phase depends on it.

| Spike | Question | Decides |
|---|---|---|
| A gRPC server on compio | Does HTTP/2 serve unary calls and streams in both directions on compio, with TLS, keep-alive and flow control that the router can drive, for the Java, Go and Rust clients? | hyper or `h2` directly; whether [routing](3-routing.md) stands as written. |
| The hop | What does a request cost when it crosses cores, with idle cores and with loaded ones, against the same request served on the accepting core? First with two cores, as the benchmark's data servers have ([goals](1-goals.md) §2), then with more. | The queues of [routing](3-routing.md) §5; whether every core accepts; how soon §12 is wanted. |
| The bytes of a write | For the same replicated writes, does Rust build the batch that Go builds, byte for byte, and the same stored values? | The protobuf encoder; how the database builds a batch. |
| roble under Oxia's tests | Do the tests of the Go `kvstore` package, ported, pass on roble? | What roble still owes ([architecture](2-architecture.md) §5). |
| The protobuf library | Which one decodes a request in place from the buffer it arrived in, and encodes a stored value exactly as the Go code does? | `oxia-proto`. |
| The log without `mmap` | Do explicit writes and syncs on compio give what the Go log gets from a mapped file: the same files, the same durability, readers that see appended entries? | The log. |

**The protobuf library: buffa (D41).** `oxia-proto` generates the messages at build
time, from `common/proto` compiled by protox, so that no `protoc` is needed. The string
fields of the data path's files are generated as bytes, the same wire type without the
UTF-8 check, which Go doesn't do either: a key can be any bytes. The coordinator's
files keep their strings: `metadata.proto`, whose documents are stored with protobuf's
JSON mapping, in which bytes are base64, and `admin.proto`, its service. Both
the owned messages and the views encode the messages that a data server stores to the
bytes that Go writes, unknown fields included, without allocating. A view decodes in
place, but allocates once for each repeated field that has elements, and again as it
grows, once for each message field and each message of a oneof that is set, and twice
for unknown fields. Of the two other libraries tried, prost drops unknown fields, and
femtopb, which decodes without allocating, loses whether an optional field is set when
its value is zero, and its generator didn't compile the map fields.

**roble under Oxia's tests: they pass.** In `oxia-ds-db`, `kvstore` is Go's package on
roble: the key encodings, the internal keys that reads leave out, the batches that read
through their writes, and the marker of a store's key encoding. Its tests, ported, pass
on roble's simulated filesystem, and the writes of the batches that the Go database
commits, made through it, give the same bytes. A factory given a meter provider exports
the metrics of its stores through it, roble's own (D21), with the labels that Go gives
the metrics of a shard. The counters go out through the provider, and the histograms,
the latencies among them, through nanometer's `Producer`, which a reader of the
OpenTelemetry SDK takes (§2): the tests give it to theirs, and the server will give it
to its own. A store in another key encoding than the one asked for is converted as
Go converts it, through the same directory names, which `Fs::rename` renames on disk:
its tests run there. The snapshots are ported too: a store is checkpointed into one,
whose files are read in chunks, and a leader's is installed in place of a store,
through renames and syncs that the tests crash on the simulated disk
([compatibility](4-compatibility.md) §2.3). A store records Oxia's own metrics too, under
Go's names. Once warm, a get and a scan's seeks and steps allocate nothing, whether the
store records its metrics or not, but a get that reads past the internal keys on a snapshot. What roble allocates
elsewhere, and what else it owes, is in [architecture](2-architecture.md) §5.

**The bytes of a write: the same.** `oxia-ds-db` applies the entries of the log, the writes
and the control requests, as the Go database does, with the shadow keys of the sessions
and the entries of the secondary indexes beside the records. On the entries of Go's
golden lists, with either key encoding and the features of each release, each batch
that roble commits is the one that the Go database commits, byte for byte, but for the
sequence number that the commit gives it: its records, its notifications, and the
records of the commit offset, the last version id and the checksum, which chains the
bytes of the batches and so must be the same on every replica. Once its buffers have
grown, a write allocates nothing of its own: it encodes the records into the batch,
from the views of the request, and the notifications into a buffer that it reuses,
which the tracker of the notifications caches for the readers. What allocates is the
decoding of the views (above), and the reads of a batch, which return their values in
buffers of their own. A pass of the trimmer of the notifications deletes the batches
past their retention, in a batch of its own, outside the checksum. It has the database
to itself, as a write does: the replica runs one every tenth of the retention, within
500 ms and 5 minutes, between two entries that it applies. One range deletion that Go
writes, roble refuses ([architecture](2-architecture.md) §5). The proposals of the
leader are ported too, and the filters of a split child's data and notifications, and
the database's side of the deferred split filter: its record, its steps, and the reads
and writes that skip the records it hasn't deleted yet. The database records Go's
`oxia_server_db_*` and `oxia_server_notifications_read*` metrics, and gives the shard's
statistics. So is the filter of a child seeded with a snapshot of its parent, which
deletes the records outside its hash range and filters the writes of the parent's
entries ([compatibility](4-compatibility.md) §2.1).

**The shards.** The leader is ported: its life, with followers and observers, its
writes, reads, sessions, notifications and sequence updates, the retry of an entry that
fails to apply, its status, the freeze and the removal of observers of a split, and the
deletion of a split child's records outside its hash range. Its cursors stream the log
to each follower, and a snapshot to one behind the log. So is the follower: its life,
its replication stream, which appends, syncs, acknowledges and applies the leader's
entries, the install of a leader's snapshot, and the conversion of its database to a new
term's key sorting. A shard moves from one state to the
next in place, as a call has it change ([architecture](2-architecture.md) §3), and the
services of the public and internal ports get it from the director of their slot. Each
leader has the members record the checksums of their databases. `oxia-rs server` and
`oxia-rs standalone` run them (§4, where it stands).

**A gRPC server on compio: `h2`, used directly (D44).** The spike served the public
service, under both its names, and the health service, on compio 0.19.2, once through
the HTTP/2 server of hyper 1.13.0 and once through `h2` 0.4.21 alone, with state that
isn't `Send`, over TCP and over TLS. Its code, a fake server that keeps the data in
memory, is not in the repository. The Go, Java and Rust clients made every kind of call
to both, on Linux and macOS, and the Go and Java ones stayed connected through idle
spells of up to 25 seconds. The two were alike in what a call allocates, in how soon a
cancel or a disconnection reaches the call, and in throughput, where the client was the
limit. Nothing was compared with the Go server, and the internal port, its streams,
client certificates and authentication were not tried. What decided is a stream that
has to wait ([routing](3-routing.md) §8). hyper gives a frame's window back as soon as
it hands the frame over, so it can hold a stream back only by leaving its frames unread
in `h2`, which closes the connection when too many small frames wait: one stream of
30-byte messages that waited closed it at a connection window of 8 MiB. With the
largest connection window, on macOS, 100 such streams waited without closing it, each
waiting frame taking about 290 bytes beyond its payload, and 200 closed it. Used
directly, `h2` lets the router read the frames and keep their window: that held every
load the spike tried, with only the payloads in memory, and the client went on when the
window came back. In both, the transport has to set `TCP_NODELAY`, without which a
small answer waits about 40 ms on Linux, and to keep the deadline of a call, which
neither library reads. Left for phase 1 is the router's credit: the spike kept a window
only in its own test methods, gave it all back at once after a pause, and never kept
one while a message larger than the window arrived.

The transport is grpc-compio's, on `h2` (D44): the server serves TLS and checks the
token of each call with an authentication provider, such as the OIDC one, which is
ported; the client makes unary calls and streams, with grpc-go's keep-alive, from a pool
of connections that check their servers' health; and the replication's calls go through
it, as Go's `ReplicationRpcProvider`. The metrics are served to Prometheus on
`/metrics`, over HTTP or TLS. The client and the server count their gRPC calls under
go-grpc-prometheus's names ([compatibility](4-compatibility.md) §1, §4).

**The hop: one inbox per core, and connections aware of the core in phase 4 (D45).**
The spike ran on compio 0.19.2, on a Linux virtual machine of 6 vCPUs on a Mac (aarch64,
io_uring), each core pinned to a vCPU. A core that parks there is a thread of the host
that sleeps, so its wakes don't tell what the benchmark's hardware will do. Its code is
not in the repository. Its inbox was the unbounded channel of `futures`, which allocates
a node for each frame where D39 asks the data path not to, and that is in every number.

Without the network, one core sent requests to the other's inbox, and the answers came
back to its own. One at a time and 100 µs apart, a hop took 37 µs at the median, 2–5 µs
more than two threads of that machine take to wake each other through an eventfd and
back, and 22–24 µs more CPU than the same request served on its own core: a park and a
wake on each side. With 64 requests in flight, it took 0.5–0.6 µs more CPU, and a core
parked once in a hundred requests: a burst costs one wake ([routing](3-routing.md) §5).
A spin of 10 or 50 µs before parking, run without a CPU quota, took a hop between
requests sent back to back from 37 µs to 1–2 µs, but shortened it by 11% at most at gaps
of 100 µs and 1 ms, where the rule set before the runs asked for a fifth, for up to 4.3
times the CPU: a core parks without spinning. With five cores sending to one, the
receiver's CPU per request went from 0.25 µs to 0.34–0.35 µs, and to 0.33–0.34 µs with a
queue per sender instead. Where the rise comes from was not traced, but a queue per pair
of cores doesn't remove it: one inbox per core stands.

Through gRPC, the spike's `h2` server ran on two cores, each with a shard, and the Go
client read 64-byte values held in memory, over TLS, at 5,000, 25,000 and 75,000 reads a
second, in three rounds. A read that hopped cost 35–45%, 39–42% and 23–25% more server
CPU than one served on its own core. Parks don't explain it, as there were about as
many, and where it goes was not traced. At the median, a read that hopped took
130–224 µs longer. In one round instrumented for it, where the hop added 155–183 µs to
the client's median, 99–132 µs of it passed in the server, most of that in the two
inboxes. At low load, a frame waited there about twice as long as without gRPC, and the
hop without gRPC doubled the same way when loads that wake and sleep, as the client
does, ran on the other vCPUs. Under load, a frame waited 26–31 µs in each inbox, which
fits the receiving core's loop coming back to its inbox once per round, though no run
varied the loop. The rule set before the runs brought connections aware of the shard's
core forward above 30%, which two of the three rates passed. They stay in phase 4 (D45).

A core that only accepted connections, with both shards on the other core, was compared
with two cores that each did both, where half the reads hop, as with today's clients. It
used 1–7%, 19–22% and 29–30% less CPU per request at the three rates, but one core that
did everything, with no hop, used less again, in the one round it ran: the saving comes
from gathering the work on fewer cores, not from keeping TLS away from the shards. Its
median was 60–414 µs higher, its p99 tied or higher, and at 75,000 reads a second its
core was 75% busy while the shards' core was 16–17%. Every core accepts, as
[routing](3-routing.md) §2 proposes. Nothing was compared with the Go server, and the
spike didn't run more than two cores through gRPC, requests that reach the log and the
database, a shard hotter than the other, or the benchmark's hardware.

**The log without `mmap`: the same files, the same durability, and more throughput
once shards share a core.** It has the two segments of the Go log, on roble's `Fs`:
the one that the log appends to keeps the records it hasn't written yet in memory, and
a flush writes them at their position and syncs the file, while appends and reads go
on. It writes the segments of the Go log's golden test byte for byte, index files
included, and reads them, in both formats; its ported tests pass on the simulated
filesystem, crashes included. Measured on one core, one flush in flight per shard,
each shard with its segment, against the Go segment with `GOMAXPROCS=1`, on a VM of 16
cores with ext4 on a virtio disk, the median of three runs of 5 seconds
(`oxia-wal`'s `examples/segment_bench.rs`, removed with the crate):

| Shards, entry per flush | Go (`msync`) | Rust (`fsync`) | Rust (`fdatasync`) |
|---|---|---|---|
| 1, 100 B | 9.0k entries/s, p99 0.47 ms | 0.69x, p99 0.62 ms | 0.77x, p99 0.51 ms |
| 16, 100 B | 13.1k, p99 27 ms | 1.34x, p99 2.3 ms | 1.50x, p99 2.3 ms |
| 64, 100 B | 11.8k, p99 103 ms | 1.65x, p99 17 ms | 2.05x, p99 9 ms |
| 1, 10 of 1 KiB | 30.3k, p99 0.77 ms | 0.81x, p99 0.85 ms | 0.83x, p99 0.86 ms |
| 16, 10 of 1 KiB | 66.0k, p99 12 ms | 1.11x, p99 9 ms | 1.25x, p99 6 ms |
| 64, 10 of 1 KiB | 56.9k, p99 65 ms | 2.12x, p99 18 ms | 2.18x, p99 15 ms |

With one shard, a flush is two operations where Go makes one `msync`, and costs some
35 µs more. A file opened with `O_DSYNC`, whose write is durable when it returns, gives
0.92x, with a p99 of 0.38 ms. The Rust runs take 1.6 to 2.7 times the CPU time per
entry, nearly all of it in the kernel, where io_uring's workers run the syncs. The
mapping's `msync` is an `fdatasync` of the range: a flush syncs with `fdatasync`,
roble's `Disk::sync_data`. The log of the data server is fanwal, which writes without
`mmap` too, with direct I/O where the file system supports it
([architecture](2-architecture.md) §4 and §7).

**On a real disk**, the VM's syncs turn out to have been cheap: its disk sat on the
host's write-back cache. The same benchmark, built from `main` after the spike merged,
ran in a pod of a staging EKS cluster: x86 (AMD EPYC 7R13, a `c6a.8xlarge` shared with
other pods, Linux 6.12), the benchmark on one CPU, ext4 on an EBS gp3 volume whose cache
is write-through, so that a sync reaches durable storage, about 1 ms each. The median of
three runs of 10 seconds, the engines' order rotated each run:

| Shards, entry per flush | Go (`msync`) | Rust (`fdatasync`) | Rust (`fsync`) | Rust (`O_DSYNC`) |
|---|---|---|---|---|
| 1, 100 B | 1.0k entries/s, p99 3.0 ms | 0.98x, p99 3.0 ms | 0.79x, p99 3.0 ms | 0.99x, p99 3.0 ms |
| 16, 100 B | 11.6k, p99 5.3 ms | 0.99x, p99 4.5 ms | 0.79x, p99 4.9 ms | 1.07x, p99 4.7 ms |
| 64, 100 B | 10.8k, p99 29 ms | 1.13x, p99 18 ms | 1.14x, p99 12 ms | 1.15x, p99 19 ms |
| 1, 10 of 1 KiB | 3.3k, p99 3.2 ms | 1.00x, p99 3.3 ms | 0.99x, p99 3.4 ms | 1.00x, p99 3.3 ms |
| 16, 10 of 1 KiB | 26.6k, p99 9.5 ms | 0.86x, p99 12 ms | 0.86x, p99 11 ms | 0.87x, p99 12 ms |
| 64, 10 of 1 KiB | 31.3k, p99 34 ms | 2.07x, p99 17 ms | 2.09x, p99 17 ms | 1.66x, p99 28 ms |

This is the volume provisioned with 12,000 IOPS. On one with gp3's default of 3,000,
both logs stop at about 3,000 syncs a second from 16 shards on, and the cells with many
shards measure the volume: with 100 B, Rust then matches Go, with half its p99. Where
the disk is the cost, the second operation of a flush costs nothing that shows: with one
shard Rust matches Go. From 64 shards it gives more, with a lower p99, and with 16
shards of 10 × 1 KiB less, 0.86x, which wasn't explained. The CPU time per entry, of the
whole process, is Rust's from a tenth more than Go's down to two thirds of it (6 µs
against 9 µs with 64 shards of 10 × 1 KiB): the VM's 1.6 to 2.7 times don't recur.
`fsync` costs a fifth of the entries with 1 and 16 shards of 100 B, which settles it
for `fdatasync`. Not measured: a local NVMe disk, which no node of that cluster has,
and N runtimes against Go on N cores.

## 6. What can go in parallel

What doesn't have to wait for something else, inside a phase. It is not a plan to do it
all at once: not too many things are done in parallel (D38).

- The log and the database need only the seams, not each other.
- The transport and the router need neither.
- The golden corpus and the comparison tests can be written against the Go server alone,
  before the Rust code they will judge.
- Porting tests can run ahead of the code they test, file by file: a ported test that
  doesn't compile yet names what is owed.

## 7. Risks

| Risk | What limits it |
|---|---|
| HTTP/2 on compio is slower or less complete than expected. | The first spike. The transport is one crate behind the frames, so it can be replaced. |
| The hop costs more than the Go server's own handoffs. | The second spike, and the hop measured again in phase 4, on the benchmark's hardware; the one-in-N local path; connections aware of the core, in phase 4 (D45). |
| A hot shard has one core, and can't move (D11). | Splits. Placement at restart. Measured in phase 4. |
| A difference in batch bytes shows up only in a mixed cluster. | The third spike, and a comparison test for every feature set, in CI from phase 0. |
| roble has not run in production. | Go Pebble opens what roble writes, so a node can go back to Go (D4). roble's own tests against Pebble. |
| `main` moves faster than the port. | The owed list of [compatibility](4-compatibility.md) §6, kept short by porting in the order `main` changes. |
| Porting about 100,000 lines of tests takes longer than the code. | It is the schedule, and the plan says so: tests are ported with their source file, not at the end. |
| A cache per core wastes memory when shards are uneven. | An even split in the first version, measured in phase 4, where the quotas start to move between cores, which roble has to support ([architecture](2-architecture.md) §5). |

## 8. Left for later

- Connections aware of the shard's core (D6, D10).
- Moving a shard between cores (D11).
- The end of `route/nasty_method.rs` in `oxia-ds-slot`, which finds the shard in the messages,
  once the clients and the coordinator name it in the `shard-id` header of every request
  ([routing](3-routing.md) §3).
- The change to the coordinator for clients aware of a shard's core (D10). By then the
  coordinator is the Rust one.
- The Go client SDK in a repository of its own, which could make sense in the long term
  ([goals](1-goals.md) §4).

## 9. Open questions

1. **Who ports what.** Agents can port a source file with its tests, checked by the
   comparison tests. Which parts need a design review before any code: the router, the
   shard's roles, the log?

The others were answered in review: where the workspace sits (D35), sharing the runtime
(D36), which clients gate phase 1 (D37), and whether phase 5 starts early (D38). Where
the runtime crate lives was answered when its code was added (D42).
