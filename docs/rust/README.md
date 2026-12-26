# Oxia in Rust — design

Status: first proposal, for review. The spikes of phase 0 are answered, and the data
server is on `main`: `oxia-rs server` runs it under the Go coordinator, and
`oxia-rs standalone` alone. Most of the checkpoints of phases 1 to 3 are met, and what
is left of them is listed in the [implementation plan](implementation-plan.md) §4.
Phases 4 to 6 come next.

This is the design for reimplementing Oxia in Rust, starting with the data server. The
Rust data server stores its shards in [roble](https://github.com/merlimat/roble), whose
files are Pebble's, and runs thread-per-core on
[compio](https://github.com/compio-rs/compio), with each shard owned by one event loop.
It replaces a Go data server in a running cluster, one node at a time, on the same data
directory, and a Go data server can replace it back.

The Go code these documents describe is `main` at `a804a440`, 14 commits past
`v0.18.1-rc3`. Function and type names are given without line numbers, since `main`
moves ([compatibility](4-compatibility.md) §6).

## 1. Documents

Meant to be read in order:

| | Document | What it covers |
|---|---|---|
| 1 | [Goals](1-goals.md) | What the conversion is for, the compatibility bar, what changes from the Go server and what doesn't, scope and order, non-goals. |
| 2 | [Architecture](2-architecture.md) | Crates, threads, a shard on one core and how the Go server's goroutines and locks map to it, storage under a shard, embedding. |
| 3 | [Routing](3-routing.md) | How a gRPC request reaches the event loop that owns its shard, and how the answer gets back. |
| 4 | [Compatibility](4-compatibility.md) | The wire, every file on disk, the bytes of a write, behaviour, upgrade and downgrade, and how the port follows `main`. |
| 5 | [Testing](5-testing.md) | Porting every existing test, tests that hold the two implementations to each other, no failpoints, simulation. |
| 6 | [The coordinator and the rest](6-coordinator.md) | Preliminary research: what it takes to convert the coordinator and the rest of the `oxia` binary, by the same approach. |
| | [Implementation plan](implementation-plan.md) | Workspace, seams, phases with their checkpoints, the spikes of phase 0, risks. |

Each document ends with its open questions.

## 2. Decisions

D1 to D47 were made by Matteo Merli from 2026-12-01 to 2026-12-18, D48 and D49 on
2026-12-20, when the simulation moved out of the unit tests, and D50 to D53 on
2026-12-25, in the review of the data server. The other documents refer to them as D1 to
D53.
D1 to D7 were stated as decisions. D8 to D11 were said more loosely, as answers to a
proposal, and are recorded with the words used: they are the direction, and still open
to change. D12 to D14, D17 and D18 came from the review of the [goals](1-goals.md), D15
and D16 from the review of the [architecture](2-architecture.md), D19 and D29 to D34
from the review of [the coordinator and the rest](6-coordinator.md), D20 to D23 from
the review of the [compatibility](4-compatibility.md), D24 to D28 from the review of
the [testing](5-testing.md), D35 to D38 from the review of the
[implementation plan](implementation-plan.md), D39 to D47 from the start of the
implementation, and D48 and D49 from the first weeks of the simulation
([testing](5-testing.md) §5 and §6).

| | Decision | As said |
|---|---|---|
| D1 | The storage engine is roble. | |
| D2 | One shard is sticky to one event loop, on compio. | |
| D3 | The data server is converted first, and eventually everything, with the goal of making Oxia embeddable into another Rust process. | |
| D4 | Full compatibility with the current Oxia release, in behaviour and in disk and metadata formats. A node upgrades and downgrades in place, like a normal version upgrade. The Rust server never writes anything the Go binary of that release can't open. | |
| D5 | All the existing tests are converted, so that the behaviour is the same and the bugs they guard against stay guarded. | Of tests that don't apply: "There can be 'non applicable' tests, for various reason. In general, most tests were added either to assert the expected behavior when a particular feature was implemented, or they were added when a bug was found fixed. These are the tests that need to be converted." |
| D6 | A request reaches its shard's event loop by a hop between cores, which is measured before anything more is built. Later, new clients and servers can be aware of where a shard runs, and fall back to the hop when the other side isn't. | |
| D7 | The Rust code lives in this repository, beside the Go code. | |
| D8 | The port tracks `main`. Every change that goes into the Go code meanwhile is checked ([compatibility](4-compatibility.md) §6). | First: "at this point we target 0.18.1-rc3, though by the time this work is completed `main` will have moved". Then, asked which of the two the working branch should follow: "probably we can track main directly". |
| D9 | When Oxia is embedded, it owns its core threads, and the host process talks to it through handles that are `Send`. | "This looks like the easiest/cleanest option". |
| D10 | Where a shard runs is told to clients in the shard assignments, in optional protobuf fields. The change to the Go coordinator that this needs can come later. | "This could be added to the assignment map, in optional protobuf fields, without breaking the compatibility". Of the coordinator change: "It's ok to do it later". |
| D11 | A shard does not move between cores in a running process, in the first version. | "This is probably not going to be needed in first version". |
| D12 | Every failure scenario can be tested deterministically. | "It should be possible to deterministically test every failure scenario. Given that code for a shard is single-threaded, everything is executed sequentially." |
| D13 | At the end, the Rust data server has higher throughput and lower latency than the Go one, on [oxia-db/benchmark](https://github.com/oxia-db/benchmark). | "At the end of exercise, we will run bench again to confirm throughput > before and latency < before." Asked which benchmark: "https://github.com/oxia-db/benchmark". Asked which runs: "Same tests as reported https://oxia-db.github.io/docs/benchmarks". |
| D14 | The Rust binary is named `oxia-rs` while the project is ongoing, and is not shipped. The first release switches the `oxia` binary to the Rust one. | "Let's name it `oxia-rs` while the project is ongoing". Then: "Let's not ship it for now. We'll switch the binary in first release". |
| D15 | A data server runs as many cores as its cgroup's CPU limit, rounded up, or the number of CPUs, by default. An option, `server.cores`, and a command-line flag, `--cores`, override it. | "Use cgroup limit or number of CPUs by default. Add option/cli to override it". Of a limit that isn't a whole number: "Let's round it up". Of the two names: "LGTM". |
| D16 | The first target is not to improve on the Go architecture. It is improved where that makes sense, and left for later where it is too complex. | "The initial target is not to necessarily improve the Go architecture. We can improve where it makes sense, and leave for later when it's too complex". |
| D17 | Go applications that start an Oxia server inside their own tests move to testcontainers. | "It should move to using testcontainers instead of embedding." |
| D18 | When the first release is out, everything is in Rust: the data server, the coordinator and the rest of the `oxia` binary. | "When first release is out, I'd like to have everything in rust. Reason for which I want to include preliminary research to what it takes to convert the coordinator as well, with same exact approach." |
| D19 | The coordinator's raft provider is built on tikv's `raft` library. It keeps the Go node's written state and log, and breaks compatibility on the wire, with a gRPC-based protocol between coordinators. | "This could be the only place where breaking compatibility *might* make sense." "If the written state and log can stay the same, it might be viable option". "tikv raft. perhaps we can define gRPC based protocol for the transport". |
| D20 | A node goes to the Rust server from a Go release of 0.15 or later, which converts a store's key encoding when it opens it. | "That's ok. This was already changed several version ago. (in 0.15?). An upgrade would have to start from 0.15". |
| D21 | The store's metrics are roble's own, tagged with their namespace and shard, and as coming from Oxia. The ones named after Pebble are not kept. | "We'll just use roble metrics there. We'll be tagging that these are from a specific namespace/shard and that these are coming from Oxia." |
| D22 | Where the Go server's durability falls short, the Rust server fixes it: the log's directory is synced, and the installation of a snapshot survives a crash. | "Yes, fix the durability here." |
| D23 | Logs are structured, as text or JSON, through `tracing`. Their lines are not kept word for word. | "Not directly 100% the same, though we should retain similar structured logging, with text/json format, using `tracing`". |
| D24 | The Go tests are eventually dropped. | "No, eventually they are dropped". |
| D25 | Beside the converted tests, the Rust code is covered above 99%. Superseded by D49. | "Apart from converting the tests, we should achieve >99% code coverage of rust code." Of the measure: "either of lines/regions/branches". |
| D26 | Tests always use the virtual clock. Superseded by D48: only the simulated tests do. | "Always use the virtual clock for tests". |
| D27 | The TLA+ model is not checked in CI on each change. | "No need to test each time in CI". |
| D28 | The end-to-end tests are converted to Rust tests that run the Rust client and the servers in one process. Integration tests in containers cover the Go client against a Rust server, with several of the existing end-to-end tests kept in Go for it, and the reverse. | "These tests needs to be using the Rust client & server in one process". "We can then also add integration tests, using container to test go-client -> rust-server and vice versa". Of the Go client against a Rust server: "This could port several of the e2e existing tests, to ensure no drifting in behavior". |
| D29 | The coordinator talks to Kubernetes through plain HTTP calls of its own, with no Kubernetes client library, to start with. | "Let's start with simple HTTP client". |
| D30 | The Rust reader of the stored documents may accept more YAML than the Go one does. What the Rust coordinator writes can still be read by Go. | Asked whether accepting a little more than Go is acceptable: "Yes, as long as what we write can still be read by go". |
| D31 | The `oxia pebble` command is removed. roble's own command-line tool is included in the Docker image. | "Let's remove. `roble` has its own CLI tool which will be included in the Docker image". |
| D32 | No test waits for a line of the log to know that a server is ready. There is to be a better way, and the testcontainers providers use it too. | "We can find a better way and include that in testcontainer providers too". |
| D33 | The admin client lives in this repository. | "It should live in this repo." |
| D34 | Backups are converted as well. Their Go implementation is still in progress. | "Backup implementation is still in progress, though it will have to be converted as well." |
| D35 | The Cargo workspace is at the root of the repository, with its crates in `crates`. | Of "At the root with `crates`, as proposed": "yes". |
| D36 | The runtime is one crate, shared with the Rust client, and published on its own. | Asked whether the runtime should be one shared crate, published on its own, with the Rust client as a user: "ok". |
| D37 | The Python and Node clients are, or will be, built on the Rust client, so they don't gate phase 1 on their own. The Go, Java and Rust clients' suites do. | Asked which clients gate phase 1: "python/node are or will be based on rust". |
| D38 | Not too many things are done in parallel. The coordinator's conversion doesn't start early, beside the data server's. | Asked how much of phase 5 can start early: "let's not do too many things in parallel". |
| D39 | The code of the data path is written for performance: nothing on it allocates unless it has to. | "Let's make sure all the code is high-performance oriented (in the data path). Like, make sure no allocations, unless strictly needed." |
| D40 | The coordinator's code favours simplicity and readability over performance. | "For coordinator, we want to favour simplicity, readability instead". |
| D41 | The messages are generated with buffa, for now. Its views allocate when they decode a repeated field, a message field, a oneof's message or unknown fields, short of D39: the choice is to be revisited. | Asked which protobuf library `oxia-proto` should use, after the spike: "buffa", then "we can revisit later on". |
| D42 | The shared runtime crate lives in this repository, for now. | Asked where the shared runtime crate should live: "This repo for now". |
| D43 | A pull request fails when its line coverage is below its base's. | "I also want to fail the PR if the coverage goes lower". |
| D44 | The transport serves HTTP/2 with `h2` used directly, not through hyper, so that the router can read a stream's frames and still keep their window ([routing](3-routing.md) §8). Superseded: grpc-compio, on `h2`, now serves and makes every call, and Oxia uses no `h2` or HTTP/2 code of its own. | Asked which binding the router should use, after the spike: "h2 directly". |
| D45 | Connections aware of the shard's core ([routing](3-routing.md) §12) stay in phase 4, where the plan has them. The rule that the hop's spike set before its runs said to bring them forward: a hop added more than 30% to the server's CPU for a read held in memory, at two of the three rates it ran ([implementation plan](implementation-plan.md) §5). | Asked whether §12 should move earlier, as the spike's rule said, or stay in phase 4: "Keep it in phase 4". |
| D46 | A status that grpc-go answers with itself keeps its code, and the point of the call at which it comes. Its text is the Rust server's own ([compatibility](4-compatibility.md) §1). The Rust client keeps grpc-go's codes too, except for three malformed or abnormal responses, which no Oxia server sends, where it follows gRPC C++ and the HTTP/2 spec, as grpc-compio does: a `grpc-status` that isn't a code ([grpc-compio#141](https://github.com/mattisonchao/grpc-compio/issues/141)), a reset with `FLOW_CONTROL_ERROR` ([grpc-compio#142](https://github.com/mattisonchao/grpc-compio/issues/142)), and an HTTP status other than 200 without a `grpc-status` ([grpc-compio#143](https://github.com/mattisonchao/grpc-compio/issues/143)). | Asked whether the transport should keep grpc-go's texts too: "retain error codes compatibility, though not care about error texts". Asked whether the client may follow gRPC C++ for those three responses, where grpc-compio does: accept gRPC C++'s behavior. |
| D47 | Oxia's latencies are nanometer's: timed with the CPU's counter, in nanometer's buckets, Renard's R5 from 100 ns to 63 s, and exported in seconds, so their names end in `_seconds` where Go's end in `_milliseconds` ([compatibility](4-compatibility.md) §4). | Of the latencies that PR 2043 kept in Go's units: "I want to use nanometer instead". Asked whether to use nanometer's latency as it is, or to give nanometer Go's units first: "nanometer's latency as is". On nanometer 0.2, not 0.1: "cannot we just pickup latest version of nanometer?" roble moved to 0.2 first, in 0.3.4, since a producer exports the histograms of its own version only. |
| D48 | Unit tests are plain tests on compio, run once, without the simulation. The simulation runs only black-box end-to-end tests, in one crate, `oxia-integration`: real data servers and the coordinator, reached only through gRPC, under network, process, disk and gRPC faults, with checkers of what the clients saw; and a few scenarios of one component that need schedules explored, through its public API ([testing](5-testing.md) §5). | "make the SIM only for e2e black box. And all of them should be single crates". "We need to write a lot of e2e testing like chaos". The crate's name: `oxia-integration`. |
| D49 | The Rust code is covered 100%, in lines, regions and functions, by the unit tests alone; a block that no test can reach is marked `// coverage-ignore: <reason>`, as in Go, for process termination and what CI can't provide ([testing](5-testing.md) §6). | "And then the unit test should be 100". Of the measure: lines, regions and functions. |
| D50 | The servers read std's clocks, sleep on compio's timers and draw the system's random numbers, all of which compio-sim simulates, with no seam of Oxia's own. A data slot owns its runtime, which hears of the panics of its tasks, and hands it only to what starts them ([implementation plan](implementation-plan.md) §3). | Of the runtime that every function took: "I think we don't need it". "we could give the runtime to the slot. and then pass from slot to the following if someone really need it". |
| D51 | The data server is three crates. `oxia-server` has its life, its slots, the routing of the calls and the services, one file per service with its logic. `oxia-shard` has the shards, which the server reaches only through their director. `oxia-ctl` has what changes the whole server. Each has one error ([architecture](2-architecture.md) §1). | "every proto service should be a file with the logics". "we could simply only expose the shard director from here. and maybe the crate could be rename to oxia-shard". "we could merge shard handle logics into the service directly and the service can hold the shard director". "I think we should use single error for oxia-dataserver". Of the three crates: "the oxia-shard only focus a single shard thing. and the slot will be server side resources. and the ctl only communicate with the server". |
| D52 | The crates of the data server have formal APIs. The root of each has only `lib.rs`, with its traits, and `error.rs`, with its one error; its directories are alike and follow the ownership, and a configuration is apart from what is made of it, and is a `Config`, never `Options`. The director of the shards, at the root of its crate, only holds them: a call gets its shard, in the role that it needs, and calls it. Every request goes to its `Shard`, a trait that is a `ShardWriter` and a `ShardReader`: from there, a write goes to the quorum, a `ShardWriter` too, and then to the log, and a read to the replica, a `ShardReader` too, and then to the database. A read is a cursor: a change of role leaves it alone, and the close of the database ends it, even that of a client that stopped reading. Each state of a shard is a directory, with the name of its type in one word: `notmember`, `fenced`, `follower`, `leader`. A `Replica` is this member's copy of the shard, which goes from one state to the next: it holds the log and the database, neither of which has a directory in the crate, and the task that applies the one to the other. Who writes to the log, the quorum of a leader or the upstream of a follower, gets a handle on it, and none on the database. What a leader wants to change is a `Proposal`, which can fail until a majority holds it. The database has one owner at a time, which alone changes it: the task of the replica while it runs, and the replica otherwise. The owner has a method for each kind of change, which are the committed entries, in the order of the log, the term, a split, and the trim of the old notifications. Everyone else gets a reader. "Database" is its only name. The ctl keeps the assignments in one watch, which the data slots read. | "for every crate in the dataserver. we should better only have a lib.rs with the trait in the file". "split the config and instance". Of the options: "since we changed a lot to Conf. we should rename them to Conf for all the options in the dataserver". "every crate should only have single error type". "we should use ownership for the dir". "we should let director only the shard holder", "I think the director don't need extra dir". Of its methods: "I think we should use get(self, id), and we also need the expected role as a second param, or an option", "we could have another method, get_or_create, to replace the create method". Of the reads: "why do we need async fn reader... we should expose the list, get or other methods directly". Of the traits: "we should make that trait for the ShardWriter and ShardReader. And the shard also needs to impl writer and reader. We should let the quorum impl ShardWriter, the replica impl the ShardWriter and Reader. In that case, the flow will become: all requests -> shard -> quorum/replica (local, upstream, downstream) -> log/db", then, of the page that shows them, "looks great design". Of the reads that the close of the database ends: "ok and good". Of the states: "make it as a new dir like lead or follow", then "the lead should be rename to leader", and of `not_member`: "it's ugly as pkg name". "I don't think we still need wal dir". "let replica hold the database directly", then "I think we don't need to merge log and db at the same storage. we could merge them into the replica". Of the database: "a more formal to avoid too casual", "get rid off state machine". Of its writes, first "only have single write method. and then rest of them are read", then, as a shard becomes an actor (D53), "since our shard will be an event loop ... we could make our database have diverse write methods. the shard should ensure the single write at the same time". Of a `Proposal` for what a leader wants to change: "LGTM". Of the assignments: "store assignments at the ctl", "that value watch can be shared across slot". |
| D53 | A shard is an actor, without a lock. One task per shard alone has its state, as plain fields. Its main loop waits for the end of its context, a call, or the end of the change that is under way, and handles one at a time. A change is a task of its own, which takes the state, and gives back the next one with the answer to its call. What the director holds is a handle on it, the `ShardHandle`, whose operations are `async`. The clients and the status don't wait for a change: they take what the role of the shard publishes, and a client hears at once that the shard doesn't lead. The calls start in the order in which they came. But a change can wait for another server, which may be gone: so a later term cancels the one under way, and goes ahead of the calls that wait. The deletion of the shard cancels it too, and so does the next snapshot of the same leader. A call that the shard would refuse cancels nothing, and goes ahead of nothing. The install of a snapshot changes nothing until the snapshot is whole, so that a member whose install a later term cuts still has all that it acknowledged. The shards of a server close together ([architecture](2-architecture.md) §3.2). The sessions of a leader are an actor too, whose loop writes through the quorum, and finishes what a client started though it goes away ([architecture](2-architecture.md) §3.3). | Of the lock of a shard: "we are single thread, why do we need the lock", "I don't think we need a lock, we need to find a way to remove it". "We should have a main loop which ensures the single thread operations. And sometimes we need async to avoid blocking the main loop. In that case, we need to use select for events to drive the actor machine". "Use simple local state to control the main loop". "We should let the main loop also select the context", as "if we have the cancel, we will never go there". "We should make all things become an event for the shard. It should stop with the waiting events, but should not busy loop". Of the channels: "ctx, write, read, ctl (newTerm, etc)". "Every component should own its own background thread for its work, and the shard can control them". "I want the shard API to become pure async". Of the page with the whole design: "they look great". Of the one where each part of a role, such as the sessions, has a loop of its own: "looks great design". The rules on what cancels a change, on the status and on the install come from a review of that page. |

D4 and D8 together: "the current release" is the Go release at the commit the port
matches. That was `v0.18.1-rc3` when the work began, and it moves with `main`, so a
Rust data server is always released against one Go release
([compatibility](4-compatibility.md) §6).

D4 and D19 together: the wire between raft coordinators is the one place where
compatibility is broken. What those coordinators write stays the same
([the coordinator and the rest](6-coordinator.md) §4).

## 3. Decided, proposed, unmeasured

Three kinds of statements appear in these documents, and they shouldn't be read alike:

- **Decided.** A statement followed by one of D1 to D53.
- **Proposed.** Everything else. It is a proposal for review, however plainly it is
  written: who owns the table of shards, the queues between cores, where a request is
  decoded, the crates other than the data server's, the phases.
- **Unmeasured.** A proposal that rests on something nobody has run yet, and says so. A
  gRPC server on compio, the cost of a hop between cores, the cost of waking another
  core and the log written without `mmap` were the four that mattered, until their
  spikes of phase 0 ([implementation plan](implementation-plan.md) §5). The hop's and
  the log's ran on a virtual machine, whose wakes and disk don't tell what the
  benchmark's hardware will do.
