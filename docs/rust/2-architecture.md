# 2. Architecture

> Part of the [Oxia in Rust design](README.md).
> Previous: [1. Goals](1-goals.md). Next: [3. Routing](3-routing.md).

What a Rust data server is made of, which thread runs what, and how a shard that the Go
server guards with locks becomes a shard owned by one event loop. Everything here is a
proposal except what D1, D2, D3, D9, D11, D15, D16, and D51 to D54 fix. The Go code is
described as it is in `main` at `a804a440`.

## 1. Components

| Component | What it does | Crate, module |
|---|---|---|
| Transport | TLS, HTTP/2, gRPC framing, authentication, the checks made before a shard is known. | grpc-compio, with the settings and the checks of `oxia-ds-slot` (`data::slots`), `oxia-auth` and `oxia-tls` |
| Route | Finds the shard of a call and the core that runs it, and checks the call there ([routing](3-routing.md)). | `oxia-ds-slot`: `route` for the shard and the core, `admission` for the checks |
| Services | Decode a request, get its shard, run the request there, and encode the answer: a file per service of the protocol. | `oxia-ds-slot`, `data::handler`, and `ctl` for the calls for the whole server |
| Slots | The data slots, each with its shards and its reference to the latest assignments, and the ctl slot, which owns what belongs to the server and not to a shard (§2). | `oxia-ds-slot` |
| Ctl slot | What the coordinator changes in the whole server: the `MANIFEST` that `Handshake` binds, the assignments that every data slot watches, and which slot has each shard. | `oxia-ds-slot`: `ctl`, and `assignments`, which the data slots use too |
| Shards | The shards of a data slot, which a director holds. Each leads or follows, with its log, its database, its sessions and its streams (§3). | `oxia-ds-shard` |
| Log | The shard's write-ahead log (§4). | fanwal, opened by `oxia-ds-shard` |
| Database | The shard's records, on roble (§5). | `oxia-ds-db` |
| Runtime | compio's tasks, clock and timers, which a task that has much to do gives way to. A panic ends the process of a binary (`oxia-panic`). | `oxia-rt`, a crate of its own, shared with the Rust client (D36) and in this repository for now (D42) |

The data server is three crates (D51), each of which knows only those below it:
`oxia-ds-server` uses `oxia-ds-slot`, which uses `oxia-ds-shard`. The slots know the threads and
serve the ports; the server starts them, and closes them. Its configuration is a crate
below them all, `oxia-ds-config`, which has no trait: the values of the file, and
`ConfigError`, why they can't be read or are refused. The
[implementation plan](implementation-plan.md) §2 has all the crates, and what each
directory of these holds.

Each has the traits that say what it does at its root, with its one error (D52), and so
does `oxia-ds-db`, below the shards. The slots have no trait: only the server uses them. A
method of a trait is a whole operation, so that a caller has no step to remember between
two calls:

| Crate | Trait | Type | Error |
|---|---|---|---|
| `oxia-ds-server` | `Lifecycle`, of `oxia-lifecycle`: how a server starts and closes, the coordinator too (§6). | `DataServer` | `DataServerError`: why the server doesn't start, or stops by itself. |
| `oxia-ds-slot` | None: it has two sets of slots, which `oxia-ds-server` starts. | `DataSlots` and `CtlSlots` | `SlotError`: why the slots don't start, or stop by themselves, and why a change of the whole server fails. |
| `oxia-ds-shard` | `ShardDirector`, the shards of a data slot, and a trait for each of the callers of a shard: `ShardWriter`, `ShardReader` and `ShardSession` for the clients, `ShardControl` for the coordinator, and `ShardReplication` for its leader on another server. A service imports those that it calls. | `Director` and `Shard` | `ShardError` |
| `oxia-ds-db` | `Database`, the records of a shard, for the owner that changes them, and `DatabaseReader`, for whoever reads them (§5). | `Db` and `DbReader` | `DbError` |

An error wraps those of the crates below. A call fails with a gRPC status: `SlotError`
and `ShardError` give theirs, as Go's `IntoGrpcStatusError` does.

- **The director only holds the shards.** A service gets the `Shard` of its call from
  the director of its slot (`get`), whatever its role, and then calls the shard, which says itself, as the
  call starts, whether it has the role for it. To a call that only a leader takes, a shard that isn't here
  is one that doesn't lead (`get_leader`). So the director has no copy of the calls of a
  shard, and what a shard is made of, its changes (§3.2) and its state (§3.3), stays
  inside it. What the director does itself is about which shards there are: it has an entry for each
  that the slot has (`assign`), makes the shard of it that a call opens, in the namespace that this names
  (`get_or_create`), forgets one that was deleted (`remove`), and closes them all, together (`close`).
- **Every request goes to the shard**, and from there to its leader. That passes a write on to its
  quorum, which puts it in the log, and reads the database itself:

  ```
  request -> Shard -> Leader -> Quorum (ProposalWriter) -> log
                             -> database
  ```

  A read is a cursor, which has a reader of the database, and nothing of the shard. The
  service reads on as the client takes the results. So a change of role doesn't wait for
  a slow client, and the read ends by itself as the database closes (§5).
- **`oxia-ds-shard` never sees a message of the coordinator.** The service of
  `OxiaCoordination` gets its calls decoded and moves a shard between terms and roles with
  plain arguments and the crate's own types, such as `Leadership`, whose results, such
  as `FencedHead`, it encodes in the responses. The shard keeps the checks of Go's
  controllers, such as the fencing of the terms, in their order.
  `just rust-shard-boundary` (in `just rust-lint` and CI) fails on the name of a
  coordinator's message in the crate, or in those of its storage.
- **The ctl slot knows nothing of the shards** but which slot has each, and how many of
  each slot lead. Its operations are what a whole server is asked for: bind it to an
  instance, give the assignments, find a shard, place it on a slot, count it no more once
  it is deleted. They run for the messages that it gets and for the calls that it serves,
  and it gives the data slots the assignments ([routing](3-routing.md) §5, §9).

## 2. Threads

A data server runs one compio runtime per core, a data slot of grpc-compio's `Slots`,
and one more, the ctl slot. State is `!Send` and owned by one slot. The slots share three
things: the latest assignments, how many shards of each slot lead
([routing](3-routing.md) §6), and the instance that the server is bound to, which is
written once (§9 there). For the rest, the data slots ask the ctl slot, with the messages of its §5.

- **Cores.** Each accepts connections and runs the shards placed on it. A core runs
  many shards: a data server holds hundreds, and each belongs to exactly one core (D2)
  for as long as the process runs (D11).
- **How many cores.** By default, what the process may use: its cgroup's CPU limit when
  it has one, rounded up when it isn't a whole number, so that 2.5 CPUs give three
  cores, else the number of CPUs. An option of the configuration file, `server.cores`,
  and a command-line flag, `--cores`, override it (D15). The Go server reads its file
  with a YAML decoder that ignores keys it doesn't know (`TryReadAndInitConf`), so one
  file with the new option serves both implementations. A flag doesn't: the Go binary
  refuses one it doesn't know, so a node that may be downgraded sets the option in the
  file.
- **The ctl slot** owns what the Go server keeps for the whole process:

  | | In the Go server |
  |---|---|
  | The table of shards and their cores | The shards director's maps, behind its lock. |
  | The latest assignments, in one watch that the data slots subscribe to | The assignment dispatcher. |
  | The `MANIFEST`, and the instance id, which the data slots read | `manifest.Manifest`. |

  It serves the coordinator's calls for the whole server, and the health checks, which the
  ports of the data slots hand over to it (D54, [routing](3-routing.md) §9).

  The endpoint of the metrics, grpc-compio's `HttpServer`, has a slot of its own,
  `metrics`, so a scrape holds up no data slot ([compatibility](4-compatibility.md) §4).
- **A component that runs ends in two ways only: its parent closes it, or it panics.** It
  never ends by itself, and never cancels its parent. So whoever starts a component has
  one end to wait for, that which it asks for, and a failure that nothing foresaw has one
  outcome, wherever it comes: the panic below. What can fail as a component starts is an
  error of its start.

  The rule is for what the server needs to serve its data. What only helps may fail while
  the server runs, with a warning, and the server goes on without it. There are two:
  - **The server of `/metrics`**: once its slot has failed, which grpc-compio logs as an
    error, the server has no metrics to scrape, and still serves.
  - **The watch of the configuration's file** (`watch_file`, `oxia-file`): once it has
    failed, or if it can't start, the server keeps the configuration that it has.
- **The context ends a server.** The server has no loop (D53), and no task watches it: a
  `DataServer` is made from what it starts from, and its `bootstrap` lasts as long as its
  context: it starts the two sets of slots, then the metrics, and waits. The context is a
  child of the host's, which a signal cancels, and what the server runs has a child of it
  in its turn, but for the shards, which the close ends. Whoever runs the server then
  closes it, which cancels the context of the server, and not the host's, and waits for all
  that the server runs: nothing of it is left.
- **A slot that ends by itself is a failure**: it panicked, or a port broke, such as one
  that can accept no more. grpc-compio stops the other slots of its set, and the
  `bootstrap`, which waits for the two sets beside the context, panics, and says which one
  it was, and why. No close in order is tried: the logs of the shards are what makes that
  safe. During the start, it is an error of the `bootstrap`.
- **The server follows its configuration.** It is given a `Config`, which never changes,
  or a `DataServerConfig` of a file and of the flags under it. The ctl slot follows the
  file, as a change of it is one of the whole server: a task of that slot watches it
  (`oxia-file`) until the context ends, reads each version over the same flags, and
  applies what a server can while it runs, the level of the logs. A warning says that
  the rest applies once it starts again.
- **A panic ends the process** of a binary, as Go's does on that of a goroutine, and TiKV's.
  It is a bug, and may leave a shard half-updated, while compio's executor keeps the panic
  of a task for its handle. The binaries set a hook first thing (`oxia-panic`), which exits
  with 1 once the message is written, and a shard recovers from its log at the next start.
  The library doesn't: whoever embeds the server chooses.
- **A slot that fails ends the server at once.** A port can break without a panic, as when its socket can accept no
  more. The `bootstrap` then panics as soon as the first data slot stops, which the binaries exit on, and grpc-compio's
  line in the log says which slot failed, and why. It doesn't wait until the other slots have ended, seconds later:
  they would close the shards beside a runtime that has ended in the middle of its I/O.
- **The assignments are in one watch** (D52): every slot needs all of them, and none
  changes them. The ctl slot stores each version once, with what the calls look up in it and
  the encoded answer of the clients of each namespace. A task of each data slot waits
  for the next version, and keeps the slot's own reference to it
  ([routing](3-routing.md) §9). The calls read that reference and never the watch: each
  call of a client checks its authority against the assignments, and a look at the
  watch, which takes no lock but which all the cores share, costs more than one at what
  a core has alone (D39). The watch is Oxia's own (`oxia_async::watch`), which wakes the
  slots in the order in which they came to wait. tokio's picks an order at random, so a
  seed of the simulation would not give the same run twice ([testing](5-testing.md) §5).
- **Start and close.** The start opens the `MANIFEST`, and checks that its ports are free.
  Then each data slot binds a socket of its own for each: a slot that can't fails the
  start, which stops the others. The start waits until the server is ready, or until its
  context is cancelled: it then closes what has started, without waiting for the shards that
  still open. As the server closes, the ctl slot refuses every change, and ends the health
  checks and the coordinator's streams of assignments. The close goes in
  the Go server's order on each data slot: the dispatcher, which
  ends the clients' streams of assignments; the shards, which
  end their calls, while new ones are refused; then, once every slot has done it, the
  public port, and the internal one. The ctl slot stops after the data slots, whose calls it
  still serves. A port cuts the calls that are left after 5 s, those
  of the clients that stopped reading, where Go waits for ever ([routing](3-routing.md)
  §8). A slot that fails as it closes is an error of the close, which logs it, and the
  binary exits with it.
- **The driver of I/O.** compio's driver uses io_uring where the kernel allows it,
  and polls with epoll where it doesn't, such as under the default seccomp profile of
  Docker or of Kubernetes: the file system's operations then run on compio's pool of
  threads. The driver is chosen as each runtime starts. macOS always polls, with
  kqueue.
- **Nothing blocks a core.** File I/O and syncs go through compio. roble compacts in
  slices and hands the thread back between them. A scan, a snapshot or a replay of the
  log yields as it goes. What takes long takes long for its own stream, not for the
  core.

What the Go server shares across shards, and what becomes of it:

| Shared in Go | Here |
|---|---|
| One pool of connections to the other servers. | One per core ([routing](3-routing.md) §10), each connection checking its server's health as Go's does ([compatibility](4-compatibility.md) §1). |
| One cache of verified tokens, and one copy of each OIDC issuer's keys. | One of each per core: a core verifies the tokens of its own calls, and fetches an issuer's keys on the first token that needs them. |
| One block cache. | One per core, each with a quota of the configured size, adjusted between the cores as they need it (§5). |
| One snapshot counter, for the names under `snapshots`. | One per core, in its factory of databases: the path has the shard's id, and the counter outlives a database, so that one opened again never names a snapshot after one still held. |
| One shards director, whose lock each shard's change of role takes. | One per core, for the shards it runs. The changes of a shard run one at a time (§3.2). |
| One assignment dispatcher, whose lock each call of a client takes. | One per core, over the version that they share ([routing](3-routing.md) §9). |
| One checksum scheduler, which walks every leader. | None: each leader has a task of its own for it, which ends with its term (§3.3). |
| One meter provider, set when the process starts. | The same: one for the process (§6). |

## 3. A shard on one core

### 3.1 What the Go server does

A shard is a leader controller or a follower controller, replaced by the other when the
role changes. Each is guarded by a read-write lock, and its work is spread over
goroutines that hand entries to each other:

| Work | In Go |
|---|---|
| Taking a write | The stream's goroutine, under the controller's read lock and `proposeMu`, which orders the offsets and the appends. |
| Syncing the log | One goroutine per log, `runSync`: it syncs once for all the entries appended meanwhile, then runs their callbacks in order. |
| Replicating | A goroutine per follower, the cursor, and another that reads its acknowledgments. A cursor reads the log only up to what is synced. |
| Counting acknowledgments | The quorum tracker, behind a mutex, with a condition that cursors wait on. |
| Applying, and answering | One goroutine, `runCallbacks`: committed entries in offset order, each applied to the database, then answered. |
| Sending responses | A goroutine per write stream. |
| Reads and scans | The handler's goroutine, with no lock once it has checked that the node leads. |
| Notifications | A goroutine per subscription, waiting on a condition that the apply signals. |
| Sessions | One goroutine for all the expiries of a shard, and a lock on the session map. |
| Following | Three goroutines: one appends what the leader sends, one syncs and acknowledges, one applies up to the commit offset. |
| Trimming | A goroutine for the log and one for old notifications. |
| Changing role or term | The controller's write lock, held through flushes, syncs, RPCs to followers and the replay of the log. |

The database itself has no lock: it relies on there being one applier.

### 3.2 What it becomes

One `Shard`, owned by its core. The goroutines become tasks on that core's event loop,
and the mutexes go, because between two points where a task waits nothing else runs.

| In Go | Here |
|---|---|
| `proposeMu` | None: whoever writes gives its proposal the next offset, and appends its entry, without a wait between the two (§3.3). |
| The sync goroutine and its queue | fanwal's writer: one sync covers every entry appended before it started. A worker of the quorum takes what is durable, in the order of the offsets. |
| The tracker's mutex and condition | Plain fields of the quorum, the last entry that each member holds. Each vote counts them, and moves the quorum commit offset, a watch of fanwal's that who waits subscribes to. |
| The goroutine that applies and answers | One task, the only one that applies entries to the database. It waits for the quorum commit offset to reach the next one, applies it, and answers whoever waits for it: the callbacks that Go queues in the tracker are its own. |
| The goroutine that trims the old notifications | The task that applies, between two entries. |
| The goroutine that trims the log | A task of the log, which tells fanwal how far it may trim (§4). |
| A goroutine per stream, per follower, per subscription | A task each. |
| The session lock, and the goroutine that expires the sessions | None: the calls change the live sessions directly, on the thread of the shard, and one task expires them (§3.3). |
| The three goroutines of a follower | Two tasks: one appends what the leader sends and acknowledges what is durable, the other applies, as on a leader. |

**What is kept is the order, not the locks.** These are the orders the Go server
guarantees, each now by construction or by a single task:

1. Offsets are given, and entries appended, in the order writes are taken.
2. A follower is sent an entry only once the leader has synced it.
3. An entry is committed when a majority holds it, and entries are applied in offset
   order, by one applier. Here, one of an earlier term is committed with the first entry
   of the leader's own term after it, and not when a majority holds it: until then, a
   later leader could still drop it.
4. A write is answered after it is applied, and a read sees only applied entries.
5. On one write stream, writes are applied and answered in the order they arrived, and
   the first error ends the stream.
6. A follower acknowledges an entry only after syncing it, and applies only up to the
   commit offset the leader advertised.

**The changes of a shard run one at a time** (D53). In Go, a change of term or role
holds the controller's write lock for as long as it takes, and every request checks the
role under the read lock, so a request that arrives during the change waits and then sees
the result. Here a lock is left for the changes alone, `control`, a fair mutex that holds nothing: one
change at a time has it, in the order in which they came, across all that it waits for: flushes, syncs
and RPCs. The clients don't take it.

**The shard decides when a call runs, and the state what it does.** Every call is a method of the shard (`handler/`),
and each of its functions has no logic of its own: it gets the state, and makes the same call on it. `ShardStateInner`,
which a `ShardState` derefs to, has the traits of the clients as the shard does, and `ShardLifecycle` for the calls of
the coordinator and of the leaders of other servers: the macro `enum_dispatch` passes a call on to the state that it
is. Each state implements the calls that it takes, in its own file, and refuses the others. The traits refuse by
default, with the role of the shard, so that only `Leader` has the calls of the clients.

A change, of the coordinator or of a leader on another server, runs on the task of its call, which goes on to its end
also if the caller goes away: the services of the internal port are shielded. The `Tasks` of the shard track it, so that
the close and the deletion wait for it. It takes the `control`, opens the files of the shard if they aren't open, and
then has the state. Only the end of its slot cuts it, as a slot fails, or as the last grace of a port is over: that
leaves on disk what a crash does.

What several states do for a change is in one function each, in `state/state.rs`, right under the table
of what each change does in each state: the checks of a new term, the fence in it, the truncation, and the start of
a stream.

**Who opens the files closes and deletes them**: the shard. It opens its `Storage`, which is the log, the database,
and what is committed, and passes it from one state to the next. So a deletion is the shard's too, the same in every
state. It removes the database only once the log is gone, where Go removes it all the same: the next call opens what
a failure leaves, and a log without the database that has the entries before it would take those of a leader, and
never apply one.

**A change gives the shard its next state.** The state looks first whether it takes the call, and to refuse it is to
return an error: nothing happened. Otherwise it closes (`ShardLifecycle::close`), which ends its parts and gives its
`Storage` back, still open. It returns the next state, made of that, also if the change fails, with the answer to the
call (`Changed`), and the shard puts it in the place of the one before, in one function (`change_state`). An install
does the same, as it takes the place of the files. Until then the shard keeps the one that has closed, which still
tells its term and how far its log is. So the shard always has a state, and whoever hears the answer finds it in the
next one, or in a later one. If the close itself fails, as a part of the state panicked, the closed state stays, and
takes no other change.

A change that panics leaves the state that has closed behind. It has nothing to give out any more, so every
later change hears that the shard is closed: the process ends then. A
deletion leaves a `NotMember` without files, and cancels the context of the shard, which then takes no call: a new term
that waits behind it hears so, and the coordinator, which repeats it, gets a new member, which is empty.

**What doesn't take the `control`.** The calls of the clients, and those that only a leader takes, to attach a
follower, to detach an observer or to freeze the writes, go to the state that the shard has now, and go on with it
while the shard changes: they leave the state where it is. The term ends them as it ends. And a snapshot loads
without it (§3.4).

What the director holds is the `Shard`, which has the trait of each caller. It is a handle, whose clones are the same
shard: the calls and the changes of the shard hold it too. The states and their parts don't. They hold its
`ShardContext`: its id, its namespace, its configuration, its context, and its metrics. The shard has its state, and no
state has its shard, so the two don't keep each other.

A shard ends by its close, or by its deletion. The close cancels its context, waits for the change that runs and for
the snapshots that load, and then closes the state and the files. The changes that wait for the `control` hear that the
shard is closed once the one before them has ended. It leaves a `NotMember` without files. The director closes its
shards at the same time, each in a task of its own that goes on to its end: the slot drops its shutdown once its grace
is over, and the close of the director as the slot stops waits for those that still run. A director that is dropped
without its close, as by a panic, ends the context of its shards, which refuse their calls from then on. A shard that
is dropped without a close goes with its last holder: only the shard has its tasks, whose drop ends its context, and
with it the parts, which give back the files and the memory. No part of a shard asks it for a change, or closes it: a
change waits for the parts, which would wait for the change.

**What the terms order.** A leader calls this member only once the coordinator has had its answer to the
new term, and each state refuses a call of another term. Every leader says its term, in the header of the stream
and in each message ([compatibility](4-compatibility.md) §1). A term that the coordinator repeats, as its answer was
lost, fences the shard again: a stream that the new leader opened meanwhile ends, and the leader opens the next one.

**Who doesn't wait.** The clients and `GetStatus` wait for no change: they look at the state of the
shard itself, in a `RefCell` that is borrowed only for that. A leader has what its clients need, which is
its quorum, its sessions and a reader of its database. The shard passes the call of a client on to
them, and the call then goes on without the shard: so a change doesn't wait for a long read, nor for
a write that no majority holds yet. A leader is there last as it starts, and is taken away first as it
stops: a client that comes while the shard changes hears at once that it doesn't lead, where Go's
waits, and tries again. A change that is refused never interrupts them, as the state stays where it is. A
leader that freezes its writes, for a split, refuses them at once, and the reads go on.

The status of a shard that changes is the one from before the change, as Go's follower
gives it. Only a leader that ends says so at once: it is fenced from the moment it closes. A shard that is
deleted has no member here from then on. A coordinator that takes over gives each member 3 s to say that it
is in its place, and elects a new leader otherwise: a status that waited for an election
would cost another one.

**A state is set directly, and the control is for the order.** A shard is on one thread, so a read
and a write don't conflict. What one part has to know of another is a state that is set
directly. The `control` is there for the order of the changes of the
state, so that no transition is unexpected, and for nothing else. The limit is the `await`:
the state can change at each of them. So what is looked at before one is looked at again after
it, or it belongs to a change, and no `RefCell` is borrowed across one.

**Only the shard is a state machine**, and only the calls of the coordinator and of the leaders
on other servers change its state, each in its turn. The data path calls directly: the clients
call the leader, and the entries of a stream go to its worker. Everything else is called by
its methods too. What has to wait for the disk, the network or the clock is a worker: a
coroutine that waits, then calls a method. It is named for what it does, as `replication_receiver` or
`expire_sessions`, and gets no commands by a channel.

**What waits for another server.** That server may be gone, and its connection can seem alive for two and a
half minutes, until its TCP keep-alives have gone unanswered (`oxia_rpc::grpc::TCP_KEEPALIVE_IDLE`). So as
little as can be holds up a change:

- **A snapshot** loads beside the state, and takes the `control` only once it is whole (§3.4). A leader that
  sends nothing more holds up neither a later term, nor its own next snapshot. It has files as it comes, before
  its first chunk. They stay until its connection ends, or until the shard closes, or is deleted. Both end the
  snapshots that load, and wait for them: the deletion once it has succeeded, so that one that fails leaves them
  to go on.
- **A follower that joins** is waited for beside the changes, as long as the term lasts, and 30 s at most. One
  member at a time joins, or is removed. A join goes on without its caller, as the follower truncates its log
  all the same, and would refuse to do it again.
- **An election** alone waits for its followers with the `control`: the shard gives its log and its database
  to the quorum meanwhile. It ends with its call, whose context it has, and with the shard. The coordinator
  gives a call 30 s, which the server keeps by itself, but for the election of a split child, which has no
  limit. A later term, or a deletion, waits for it until then: a coordinator sends one election at a time. The
  shard is then fenced in the term of the election, with all of its entries, also the one that the election
  proposed, and the later term goes on from there.

Nothing else ends a change of the shard: one that waits has its turn also if its caller is gone. A
truncation whose leader is gone cuts nothing under the stream of the next one, as a shard whose stream is
open refuses it.

**What runs while an entry is applied.** An apply waits when it reads from disk, and a
long one, such as a range delete over many records, also yields as it goes, so that the
core's other shards keep running. In the shard itself, what may run at those points is
what already runs beside an apply in Go, and nothing more (D16):

- **Reads**, which take no lock in Go either.
- **Taking new writes** into the log and replicating them. Go does this while it
  applies: proposing an entry is not applying it.
- **Not another apply.** Entries are applied one at a time, in offset order, by the one
  task that applies, and the database refuses any other order (§5).

**A wait is where the care goes.** Without threads there are no data races, but a task
that waits can find the shard changed when it resumes: a trim that waited for a flush
while the log was cleared, a read that began before a snapshot was installed. The Go
code guards these with generation counters (the follower's `snapshotGeneration`). Here
the tasks of a state end before anything replaces what they work on (§3.4). A database
takes one write at a time (§5), and closes only once nothing reads it any more; fanwal
orders its own trims, truncations and resets on its writer. The simulation exists to
find the ones nobody has guarded ([testing](5-testing.md) §5).

### 3.3 The states and their parts

A shard always has a state: the role that it has in its term, with all that belongs to
it. It starts as `NotMember`, without files, which the first change opens. `ShardState` of
`oxia-ds-shard` is a handle on it, whose clones are the same state: a call that has one goes
on with it while the shard goes to the next. Behind it is one of the four values of the enum
`ShardStateInner`. Each is a type with a module of its own in `state`, so that what only a
leader has, for example, is all in one place. What each change does in each state is in
`state/state.rs`, as a table.

| State | When | In `state` |
|---|---|---|
| `NotMember` | It has no term, or its files aren't open: no change came yet, a leader called this member before the coordinator did, or the member lost its files. Nothing works on them. | its files alone, if they are open |
| `Fenced` | Its term has no leader yet, as far as this member knows. | `fenced` |
| `Follower` | It takes the entries of the leader of its term. | `follower` |
| `Leader` | It leads its term. It alone serves the clients. | `leader` |

Who owns what, which the directories follow (D52):

```
Director          the shards of a data slot, by their id
└─ Shard          a shard, whose changes have its state in turn, one of:
   ├─ NotMember   the Log and the database, if they are open
   ├─ Fenced      the worker
   ├─ Follower    the worker, and the ReplicationReceiver of a stream, which appends to the Log
   └─ Leader      the worker, Quorum, which appends to the Log and has a ReplicationSender for each
                  other member, Sessions

worker            ApplyWorker, which applies the Log to the database, and has that meanwhile
```

**One log, and one that appends to it.** On a leader, that is the quorum, and on a follower, the worker of a
stream. Nobody appends to it in the other states. Everyone else reads it (§4), and who does follows it with a
cursor of its own: a `ReplicationSender` sends its member what is on this server's disk, and the worker that applies
does so with what a majority holds. So a slow one only falls behind by itself.

**One worker applies.** `ApplyWorker` waits for the commit offset, and applies the committed
entries of the log to the database, one at a time and in their order. It does the same in
every state with a term, so every member applies an entry in the same way; on a leader, it
also answers those who wait for the entry. `NotMember` has none, as nothing is committed for
it without a term.

The database has one owner at a time, which alone changes it (§5). It is the worker while
it runs, which also trims the old notifications between two entries. As it stops, it gives
the database back to the state, and the step to the next one records the term in it, if that
is a new one. Everyone else gets a reader.

Who appends to the log has nothing of the database: neither the quorum, nor
the worker of a stream. A leader gives a reader of it to those of its parts that need one: each
sender, for the snapshot of a member behind the log, and two of its own tasks (below),
the record of the checksums and the deferred filter of a split child.

What a state has beside its worker:

| Part | Of | What it does |
|---|---|---|
| `ReplicationReceiver` | A follower | Takes the entries of one stream of the leader. It appends the entries at the offsets that the leader gave them, acknowledges those that are durable, and moves the quorum commit offset to what the leader committed. |
| `Quorum` | A leader | Appends the proposals to the log until the term ends, counts the members that hold each entry, and moves the quorum commit offset once a majority does. |
| `ReplicationSender` | The quorum of a leader, one for each other member | Sends the member the durable entries after its last ack, and a snapshot first to one behind the log. The acks of a follower are votes of the quorum; those of an observer, such as the member of a split child, are not. |
| `Sessions` | A leader | Creates the sessions of the clients during its term, keeps them alive, closes them, and expires those that are due. The sessions themselves are records of the database (§5), from which the next leader restores them. |

A part closes in one way: it cancels its context, which ends those of its own parts too,
then waits for its tasks. A task leaves only where it waits, so nothing cuts an apply
halfway, and the appends in flight are durable, or dropped by the log, once the state
has ended. The readers of the database that a task has go with it: those left are of the
reads in progress of the clients, which go on in the next state, and end as the database
closes (§5).

**A proposal, then an entry.** What a leader wants to change is a `Proposal`: a write of
a client, a new session, or a request of the leader itself. One kind is empty: the first
entry of a leader whose log has entries of earlier terms, which it commits. The quorum
gives a proposal its offset and appends its entry, so that nothing else decides what the
log holds. A proposal can still fail: the log can drop its entry, and a term that ends
leaves it to the next leader. Once a majority holds the entry, it is decided, and each
member applies it to its database (§5): one whose database fails to take it tries
again until it does, or until its state ends. The two are apart because they are two
stages (D52): a proposal may never be applied, and a committed entry always is, by every
member.

**The quorum has no queue of calls.** A write appends its entry itself, on the thread of the
shard: the log gives it the next offset at once, and only the disk takes time. The leader attaches a
member, or freezes the writes, in the same way: it changes the state of the quorum directly.
Whoever attaches a follower first finds out with it where their logs match, and has it
truncate its own.

**A follower drops the entries that its leader doesn't have.** A member that led an earlier
term and reached nobody can have entries that were never committed, at the offsets of
entries that were. The leader looks at the last entry of the follower. If it doesn't have
that one, it names its own last entry of the same term, or of an earlier one. The follower
drops the entries after that offset, and those of a later term, and answers with its new
last entry, which the leader looks at in the same way. At least one entry goes each time,
so this ends. An entry that the leader has never goes, nor one that is committed: a term
has one leader, and the terms never go down along a log.

**A vote changes the state of the quorum directly** too, and commits what a majority then
holds, if it is one of the term:

- One worker waits for the disk, for the oldest entry in flight. An entry that is durable is
  the leader's vote, and its write goes to the worker that applies, which finishes it once it
  has applied the entry. One that the log drops fails, with those after it. The writes in
  flight are with this worker: if it panics, they go with it, and their promises say that
  they weren't applied, as for one that the term ended before.
- An ack is the vote of a follower, which the task of its `ReplicationSender` gives as it reads it.

Those that come together count once: the worker counts after it has taken every append that
is settled, and a sender after it has read every ack that is there, as the last one
confirms those before it. A count wakes whoever waits for the commit offset, and calls
nobody, so nothing comes back into the state while it is borrowed.

What waits for the disk, as the freeze of the writes does, stands behind the entries in
flight.

At most 4,096 writes are in the log without being applied: whoever makes one more waits for
room, in its turn. A change of the shard never does, as no majority may be there to make
room: the deletions that a new leader proposes, of the ephemeral records without a session,
go past the limit. A caller gives way to the other tasks of the slot after 64 entries, so
that a client that writes much holds up neither the disk, nor the members, nor the other
shards.

As the term ends, a write that waits for room is in no log, and whoever made it hears that
the shard doesn't lead. The worker then ends the senders, which give their last acks, waits
until the entries in flight are durable, or dropped, and counts once more. The leader goes on
once the worker has ended: nothing of the quorum is then on its way to the log. The one that applies ends too:
whoever waits for an entry that it didn't apply hears so, with its offset.

**Each stream of the leader has a worker** (D53). It has the entries in flight and the stream as plain fields,
alone appends to the log, and waits for the end of its context, the oldest entry in flight, or the next
message of the leader. The leader opens one stream after another, as its connections break. The next one ends
the one before at once, and is taken once that worker has ended, which is when no entry of its stream is in
flight: the log can still drop them, and the next stream starts from where the log then ends. An ack that the
leader doesn't take holds up nothing. What is left to acknowledge is a range of offsets, however many they
are, and the follower goes on with the entries.

**The sessions have a worker for their expiry alone.** The calls of the clients, and the expiry,
change the live ones directly: they are on the thread of the shard, and none has them borrowed across an
`await`. A keep-alive finds its session, and moves its deadline. A close takes its session
out of the live ones first, so that whoever closes it again, or keeps it alive, hears at
once that it is gone, then has the quorum delete its record. A creation has the quorum
write the record, and the session is live once that is applied. The write of a call is in a
task of the sessions, which finishes what it starts, though the client goes away: a session
whose record is written is live, or closed. Several are in flight at once.

As the term ends, the calls hear that the shard doesn't lead, and the expiry deletes
nothing more. The leader ends its quorum and its worker first: they say what became of the
proposals in flight, which the clients hear. It waits for the tasks of the sessions last,
then drops the live ones.

**What a leader does on its own.** Three tasks of a leader propose what no call asks
for. They go through the quorum as the write of a client does, so every member does the
same at the same offset:

- **The expiry of the sessions.** One worker, for all of them, sleeps until the
  earliest deadline, then deletes the sessions that are due, with their ephemeral records,
  128 at a time. Each batch waits for the answer to the one before, and is checked again as
  it goes: a client may have kept its session alive meanwhile.
- **The record of the checksums.** Every `scheduler.checksum.interval`, if the database
  has the feature, each member publishes the checksum of its database at the same
  offset, so that one that diverges shows ([compatibility](4-compatibility.md) §3).
- **The deferred filter of a split child**, which starts with all the records of its
  parent: it deletes those outside its hash range, step by step
  ([compatibility](4-compatibility.md) §2.1).

They end with the term. The next leader starts them from what its database holds.

### 3.4 Changing role

The Go server closes the controller of the old role and builds the other, which closes
and reopens the log and the database: the store is flushed and the log is recovered.
Here the shard stays on its core (D11), and its log and its database stay open. The
change closes the old state, whose parts end, and builds the next one on its log
and its database, all that is passed on. It waits for its quorum, or its worker of a stream, until nothing
is in flight: the log then ends where the member says it does. That gives back what is committed, with the
highest commit offset that the member heard of. Its worker gives back the database, as it has ended too: the
next state starts its own, with its own place in the log. So no task of the old state, and
no piece of its state, is carried into the new one: the certainty that a close and reopen
gave before (D16), without its cost.

**Becoming the leader.** The coordinator elects the leader, and tells it so. The member,
fenced in the term, attaches the followers that the call names, once their logs end
where they match its own. It commits the entries that earlier terms left in its log, and
applies them. It checks that the ensemble supports the features that its database
enabled, and reads the sessions from it. Only then is it a `Leader`, which serves the
clients. If a step fails, the shard is fenced again.

Two changes still replace the files, once the state has ended: the install of a snapshot,
and a new term that sorts the keys in another way, which converts the database. When a
change of the files fails, the shard opens what is on disk again, and goes on fenced; if
that fails too, the next call of the coordinator or of a leader opens it.

**An install changes nothing until the snapshot is in its place** (D53). It loads beside the state, in a
directory of its own, while the shard goes on and takes other changes. Once it is whole, it takes the
`control`, as each change does, and takes the place of the log and of the database in one rename: it brings a
mark that the log beside it isn't its own, and the shard removes that log before it opens a new one. So
whatever cuts the install, a failure or a crash, leaves the shard all that it acknowledged, or the snapshot.
The election counts on that: a member that answered with less could have the coordinator elect a leader
without an entry that is committed ([compatibility](4-compatibility.md) §2.3).

**A snapshot can be late.** Its leader may have given up on it, and sent another since, or entries, which the
member acknowledged: the leader counts on those, though the term is still the same. So the shard looks at it again
once it has the `control`.

It refuses the snapshot if

- it isn't of the term of the shard;
- a stream of the leader is open;
- it leads the term itself;
- the member applied more than the snapshot holds, and has entries of an earlier leader after that: only a late
  snapshot is so;
- its log goes past the snapshot, and has changed hands since the snapshot came;
- the member got the range of a split child since, and the snapshot has all of the parent;
- its files are gone, as the shard opened again since, which removes every snapshot that it finds.

**A member that has more than the snapshot, and nothing that the leader may not have, keeps it.** That is so

- if its last entry is of the term, or if it has followed the leader of the term, also if the coordinator has fenced
  it again in that term since: the leader sends the entries of earlier terms too, so their term doesn't tell;
- if it has applied all that it has, as after a snapshot of an earlier leader, whose log is empty: what is applied is
  committed, so each later leader has it. A new one may not know yet that it is committed. A Go leader then sends a
  snapshot that ends before it, which the election waits for. One here goes by the end of its log, and sends the
  entries after what the member has (`Quorum::agree`).

It answers the offset of the snapshot, as if it had installed it. The leader sends the entries after the snapshot
again, and gets the acks for them, which a majority can need: the leader may have lost those that it got, or have only
this member to commit with. Refused, it would send one snapshot after another until it has applied more. A member of a
split child does refuse it, as the install records its range. Entries past the snapshot that the leader doesn't count
on were there before the term, and go.

A member without a term installs the snapshot, whatever it has: it takes no stream before it has a term. It has
applied nothing, though, as the term is on disk before the first entry, and a snapshot brings that of its leader.

A split counts on it too. The members of its children
start from snapshots of the parent, and the split goes on without the parent once they say
how far they are: each filters its snapshot to its range before the snapshot takes its
place, so that none ever has the records of the other child for its own.

What a role change ends, and with which error, is the Go server's
([routing](3-routing.md) §8, [compatibility](4-compatibility.md) §1): the writes not
applied yet fail, and the streams of the clients go on until the shard follows another
leader, or closes.

### 3.5 What gets better without changing behaviour

In the Go server, opening, closing or deleting any shard holds the director's lock, and
no request for any other shard of the server finds its controller meanwhile. Here the
director only looks a shard up, and only the calls that change the shard concerned wait
for one another. The shards of a server close together, and not one after the other.

## 4. The log

The format and what is left on disk are in [compatibility](4-compatibility.md) §2.2. The
log is [fanwal](https://crates.io/crates/fanwal) 0.9, in the Go log's format
(`Format::V1`). `oxia-ds-shard` adds what fanwal can't know: where the log of the shard is,
its offsets as Oxia counts them, with -1 for none, how far it is committed and applied,
and what to do when something happens to it, such as the flush of the database before a
trim.

**Everyone who needs it has a clone of the `Log`** (D52, §3.3), and reads the entries through a cursor of its
own. One at a time appends to it, and a type doesn't say so: the log takes an entry at the next offset from
anyone. What says so is that a change waits until the quorum, or the worker of a stream, has ended with
nothing in flight, before the next one appends, or the log is truncated (§3.4). No clone keeps the log
open: once it is closed, the cursors end, and it only tells how far it went.

**Three offsets** tell how far a log is, and one owner moves each:

| Offset | The entry is | Who moves it | Who waits for it |
|---|---|---|---|
| `durable_offset` | On this server's disk. | The log. | The senders, and the quorum: it is this server's vote. |
| The commit offset, `CommitOffset` | On the disks of a majority, and on this one. The log never drops it, by a truncation or a recovery. | The state of the shard, which has it beside the log: the quorum counts the members, and a worker of a stream hears it from the leader. | The worker that applies. A sender passes it on to its member. |
| `applied_offset` | In the database. | The worker that applies. | No one. The log never trims past it. |

The one that a follower hears from its leader can be past what the follower holds. `CommitOffset` keeps that
one too, from one state to the next, and a fenced member reports it, so that the next leader truncates nothing
that is committed.

- **Appending.** A proposal or a replicated entry is appended without waiting: fanwal
  writes the entries appended meanwhile together, and each append resolves once its
  entry is durable, in the order of the offsets. A worker of who appends awaits them in
  order: a durable entry is the leader's vote for it, or what a follower acks. Every
  write waits for the disk; `storage.wal.sync` is ignored, with a warning.
- **A failed append.** An entry holds its own offset, and is appended there: the log
  refuses it at any other (`OutOfOrder`). When an append fails, as when the disk has no
  room for the next segment (`DiskFull`) or a write or sync of the disk failed
  (`WriteFailed`), every entry that isn't durable yet fails with it, and fanwal goes on
  at its last durable entry: the shard fails their writes, and the next entry takes the
  failed offset again. So an entry is never at another offset than its own, whatever
  a crash leaves. The database checks it all the same (§5), for the logs written before.
- **Reading.** Each stream to a member reads the leader's log with a cursor of its own,
  from the entry after the member's last ack, which waits at the durable end of the log:
  a member never gets an entry that the leader can still lose. A cursor below the log's
  first entry gets `Trimmed`, which sends a snapshot. The entry's previous CRC fills
  `previous_entry_crc`. The worker reads the committed entries with a cursor too,
  applies them, then moves the applied offset. fanwal serves the last entries from its
  buffer, so the follower needs no copy of its own (Go's `appendedEntries`).
- **Trimming.** The log keeps its entries for `storage.wal.retention`, an hour by default,
  as in Go. So a member that was away for less goes on from them. Without that, it would
  need a snapshot of the whole database as soon as the leader has filled a segment, and
  another one if the clients fill the next while the first is sent. A task of the log
  (`LogTrimmer`) looks for the last entry that is past the retention, by a binary search on
  the times that the leaders gave the entries: every 10 minutes, as Go's, or more often if
  the retention is shorter. It goes no further than the applied offset. fanwal then
  removes the sealed segments up to there, after the shard flushes its database
  (`before_trim`): the database keeps no log of its own, so the entries leave the log only
  once their writes are on disk. A flush that fails skips the trim, which fanwal tries
  again once more entries are past the retention, or the next segment is full. The task
  lasts as long as the log is open, across the states of the shard: a follower gets a new
  one with each stream of its leader, which would start the wait over.
- **Snapshots.** One that takes the place of the database makes the log void (§3.4): a
  new one starts, empty. The first entry after the snapshot starts it at its offset
  (`reset`), chained after the CRC the leader sends.
- **Divergence.** The highest entry of a term is found by a binary search on the terms
  of the entries, which never go down.
- **Failure.** fanwal recovers from a failed write by itself (`WriteFailed`, above).
  A log that stops for good (`Error::Failed`: a writer panic, or corruption found
  while writing) fails the shard's writes until the server restarts.
- **Memory.** `storage.wal.cacheSizeBytes` (268435456 by default, 256 MiB) is the limit
  of the memory that all the logs of the server cache their entries in, fanwal's
  `Permits`. Each core takes from it as it needs: it has a buffer that the logs of its
  shards share. The limit is fixed as the server starts, for now: phase 4 plans a
  controller of the server's memory ([implementation plan](implementation-plan.md) §4).
  To move memory while the server runs, it needs from fanwal a limit of `Permits` that can
  change while their buffers are open, with the buffers evicting down to it: 0.9 takes the
  limit in `Permits::new` only.
- **One log per shard, as today.**

**Measured** (fanwal 0.6): the append p99 goes from 2.7 ms to 4.2 ms while a trim
removes files. With fanwal 0.9, on Linux, a trim removes 60 segments in 6 ms, in which the
log appends nothing. A log keeps a file open for each segment, and takes about 0.5 ms to
open for each.

## 5. The database

A shard's database is a roble store (D1), with Pebble's own log off. The crate `oxia-ds-db`
is what the Go `database` package is, and its module `kvstore`, which no other crate
sees, what Go's `kvstore` package is, on roble where Go has Pebble. A `Factory`, one per
core, opens the databases of its shards.

**One owner changes it, and anyone reads it.** Each has a trait, and the two are all
that a shard sees of a database (D52):

- **`Database`**, which `Db` implements, is for the owner (§3.3). It has a method for each
  kind of change:
  - `apply`, for a committed entry of the log;
  - `set_term`, for the term that the shard is fenced in, with its configuration, which
    no entry holds;
  - `trim_notifications`, for the old notifications (below).
- **`DatabaseReader`**, which `DbReader` implements, is for everyone else. A clone of a
  reader is another one, and each keeps the database open.
  - The clients read with `read`, `list` and `range_scan`, each through a secondary
    index if the request names one, with `sequence_updates`, and with `notifications`.
    The first three have a reader of their own. So whoever has the read has all of it,
    and ends it by dropping it, wherever that was.
  - The shard asks what the database knows: the last entry applied, the term, the
    features, the statistics, and the sessions that a new leader restores.
  - The files are read by a `snapshot`, for another member, and made durable
    by a `flush`, for the log, which can then trim. The owner changes the database
    meanwhile.

The owner closes the database, or deletes it. That waits until the readers are dropped,
with those of the reads in progress: nothing reads a database that is closed.

**The close ends the reads of the clients.** The transport runs a call only while its
client takes the answer. So a client that stops reading stops the read too, and the close
would wait for that client, as Go's does. The read wouldn't hear of a cancelled context
either, as nothing runs it. So its cursor isn't its own: it lies in a place that the read
shares with the database (`in_progress`), and `next` takes it out, moves it, and puts it
back. The close gives the reads 5 s (`close_grace`), as most end by themselves, then takes
the cursors that lie there. A read that lost its cursor ends with `DbError::Closed` as its
client goes on, which the client hears as `Unavailable` ([routing](3-routing.md) §8).

A cursor that is out waits for the disk, and for nothing else: its read comes back with it,
sees that the reads have ended, and drops it. That takes someone to run the read
until then. So a call never starts a `next` while its client has a reply to take
([routing](3-routing.md) §8).

A read lets its cursor go with its last result, before its call sends it. The places are
kept from one read to the next: they cost a `Read` no allocation. What reads the database
for no client, such as a snapshot for another member, has no place: it ends by itself, and
the close waits for it.

**One change at a time**, though everything runs on one thread. A change waits in the
middle: it reads the records that it replaces, some of them from the disk, and other
tasks run meanwhile. A second one that started there would give the same version ids
again, and read records that the first is about to change. So a change borrows the whole
database until it ends (`&mut self`), and a second one doesn't compile: there is no lock
to take, and no way around it.

An entry goes in whole or not at all, and only if it is the one after the last applied:
any other is refused (`OutOfOrder`) before anything is written, as the log refuses an
append at another offset. A term never goes back either. Each change builds on the one
before: on its version ids, on its checksum, and on the records that it left. So two
members hold the same records only if they applied the same entries in the same order,
and the database makes sure of it itself, whoever has it.

**Why no channel** to a task that writes. The log is the queue already: its entries wait
there, durable and in their order, until the worker takes the next one. And an entry
that fails to apply must hold back those after it, which through a channel would be on
their way already.

**A store that takes no change any more ends the server.** The next flush makes up for one
that failed, unless it is the store's MANIFEST that failed: roble then refuses every change
until the store opens again. Nothing opens it while the shard has its files open, and they
stay open from one state to the next (§3.2): a leader would go on until its memtables are
full, and then answer no write, while it still says that it leads. So the next flush of
such a store panics (`kvstore::changes`), and the store opens as the server starts again.
Go's server panics too, as soon as the MANIFEST fails: Pebble calls `Fatalf`.

**The old notifications** are trimmed every tenth of their retention, within 500 ms and
5 minutes, as in Go. The database says when the next trim is due, and its owner runs it,
between two entries: a task of the database itself would have to take turns with them.
The worker has one timer from a trim to the next, so that an entry costs
neither a timer nor a look at the clock. A trim that is due goes ahead of the entries,
which may come without a gap. Each member trims by its own clock, so the checksum
doesn't count it.

**All that an entry does is in the database**, in one batch: the records, the entries of
their secondary indexes (`sec_indexes`), the keys that tie the ephemeral records to
their session (`session`), the notifications, the offset and the checksum. So every
member gives an entry to its database in the same way, and only a leader asks for the
response too, for the client that waits. A write that every member rejects alike changes
no record, and its entry is applied. What doesn't come from the log stays in the shard:
which sessions are alive, and until when (§3.3).

**The Go `kvstore` interface, on roble:**

| `kvstore` | roble |
|---|---|
| `NewWriteBatch`; `Put`, `PutMarshalable`, `Delete`, `DeleteRange`; `Commit` | `indexed_batch`; `put`, `put_with`, `delete`, `delete_range`; `commit` |
| The batch's `Get`, `FindLower`, `RangeScan`, `KeyRangeScan` | `get` and `range` on the batch, which read through what it holds |
| The batch's `Count`, `Size`, `Checksum` | `count`, `len`, and `as_bytes` for the checksum |
| `Get` with a comparison | `get` with `Comparison` |
| `KeyRangeScan`, `RangeScan`, `KeyRangeScanReverse`, `Seek`, `Scan` | `range`, stepped with `first`, `next`, `last`, `prev`, `seek_ge`, `seek_lt` |
| `KeyPrefixIterator`, with `Lookup` | A `snapshot`, with `range` and `get` on it |
| `Snapshot`, `SnapshotLoader` | `checkpoint`; the chunks and the installation are Oxia's |
| `Flush`, `Close`, `Delete`, `DiskSpaceUsage` | `flush`, `close`, `destroy`, `disk_usage` |
| The filesystem given to the factory | roble's `Fs` |

Key encoding, the hiding of internal keys from scans, `RangeOverlaps`, `CompareKeys`
and the marker of a store's key encoding are above roble, in `kvstore`.

**Applying a write** builds the batch that the Go code builds
([compatibility](4-compatibility.md) §3). The order inside a put, a delete and a range
delete, from `db.applyPut`, `applyDelete` and `applyDeleteRange`:

| Operation | Records, in order |
|---|---|
| Put | The old shadow key deleted, when the record it replaces was ephemeral. The new shadow key, when this one is. The index entries: the old ones deleted, the new ones put. The record. |
| Delete | The record's shadow key. For a session's own key: every shadow key of the session, with the index entries and the record each stands for. The record's index entries. The record. |
| Range delete | For each record in the range, in scan order, what a delete removes beside the record. Then one range deletion when the range holds more than 100 records or is internal, else one deletion per record. |

A put that fails its checks writes nothing and takes no version id.

**Reads** take no lock, in Go or here: one that runs beside a write sees the store as it
was before the write. A scan sees the store as it was when it started, which a roble
scan does by recording the sequence number it began at. The gets of one `Read` each see
the store as it is when they run, as in Go.

**A split child seeded with its parent's data** reads past the records outside its hash
range, and its own writes drop them, until the steps of its deferred split filter have
deleted them through its log, as Go's `split_deferred_filter.go` does
([compatibility](4-compatibility.md) §2.1).

**Statistics.** `stats` gives Go's `ShardStats`: the size of the store, the reads
and the writes since the database opened, and whether a deferred split filter is still
pending. Pebble tracks the size in memory; roble's is a walk of the store's files. The
statistics can't fail, as in Go: a walk that fails gives a size of 0, with a warning.

**Caches.** The Go server has one block cache for all its shards, so a shard that needs
more of it takes it from those that need less. That has to stay true here, without a
structure that every core locks.

- **Inside a core** it already holds: roble's caches belong to a thread, and the stores
  of a thread share one budget, so the shards of a core take from each other with no
  lock at all.
- **Between cores**, the blocks stay apart and only the budget moves. Each core's cache
  has a quota, a share of `readCacheSizeMB`. A cache that leaves part of its quota
  unused gives it up, and a cache that is evicting takes what others gave up. A cache
  that is asked to shrink evicts down to its new quota, and a quota grows only by what
  another gave up, so the total never passes the configured size. When every cache
  wants more, the quotas go back to equal shares.
- **Nothing shared on a read.** A lookup touches only its own core's cache. What the
  cores share is the account of the quotas: a few numbers, updated a few times a second
  at most, never a block, and never a lock on the path of a read.
- **In roble.** The caches are roble's, and so are the figures that say a cache is
  under pressure, so the mechanism belongs there. Either whole, as one budget that the
  caches of several threads share, which Oxia creates with the configured size and
  hands to each core. Or as the support for it, a quota that can change while stores
  are open and the figures to decide by, with the decision left to Oxia's control
  thread. The first serves anyone who runs roble on several threads (§7).

The first version divides `readCacheSizeMB` evenly among the cores. The sharing between
cores is built in phase 4, once the even split has been measured against the Go server's
one cache ([implementation plan](implementation-plan.md) §4). roble's caches are sized
when they are created today, so this is something roble has to add by then. The budget of
the caches is then one of the two that the controller of the server's memory has, beside
that of the logs (§4).

**Open tables.** Pebble keeps at most 1000 tables of a store open, the default that Go
leaves it. roble's default is no bound, for the tables of all the stores of a core,
which the factory keeps for now. Whether it sets one, and which, is open (§7).

**Compaction and flushes** run on the shard's own core, in slices. A large compaction
takes time from every shard of its core, a slice at a time. roble's design calls this a
bet on small shards.

**What roble owes before a real node switches:**

- The sharing of a cache budget between the caches of several threads, or the support
  for it, as above. This one is owed by phase 4, not by the first switch.
- Its write-stall metrics, which its own list of metrics still owes, now that the
  store's metrics are roble's ([compatibility](4-compatibility.md) §4).
- The operations on directories that its filesystem doesn't have: renaming and removing
  one. The conversion of a store to another key encoding renames its directories with
  `Fs::rename`, which renames a directory on disk and not on the simulated filesystem, so
  its tests run on disk; it empties the directories it removes, and takes an empty one for
  a missing one. So does the installation of a snapshot, whose tests run on a layer over
  the simulated filesystem that renames directories ([testing](5-testing.md) §2). The
  snapshots that are left of a shard are emptied each time before the shard opens
  its store, and their directories stay, as does that of a snapshot that is closed. Those
  of a shard that never opens again stay, where Go removes all of them when it starts.
  Its `destroy` empties the directory of a store, which Go removes.
- Reads that don't allocate (D39). A get of a batch returns the value it found in a
  buffer of its own, where the store's `get_into` and a snapshot's take the caller's,
  and making a snapshot allocates once. So a get of the store that lands on an internal
  key it leaves out, and reads past them on a snapshot so that its two reads see one
  point in time, allocates once, for the snapshot: to allocate nothing, it needs a
  snapshot made without allocating, or a get of the store's at the point in time of a
  read before it. Making a scan allocates eight or nine times, though roble can remake
  one in the allocations it has, inside. Once warm, a scan's seeks and steps still
  allocate once to three times in some cases, which the tests' stores show: a seek to
  the key the scan is on, a seek past the end, the moves after a seek that left a level
  on no table, and the moves that jump over the internal keys. Once warm, the other
  gets of the store, the lookups of a prefix iterator, with which the reads of an
  index read the record of each entry, and a scan's other seeks and steps allocate
  nothing.
- Writes that don't allocate (D39). A write to a batch allocates the internal key of its
  index, `put_with` copies the value out of the batch for its index, and a commit
  allocates seven times. While the store records its metrics, a commit allocates twice
  more, and once more each time its entries double past four: it lists the kinds of its
  entries to count them, and its memtables to count their records.
- The statistics of a scan, its seeks and its steps, which the test of the prefix
  iterator that seeks over the keys between its ranges counts.
- A range deletion whose start isn't below its end, which roble's batch refuses and
  Pebble's writes, to delete nothing. The Go database writes one from the start of a
  range deletion without an end up to the empty key, when the range holds more than 100
  records, with the natural encoding, without `FEATURE_DELETE_RANGE_NOTIFICATION_RECORDS`
  and with the notifications off. Until roble writes it too, such a write fails in
  Rust with an error of the store, not as a rejected write: its entry doesn't apply,
  where Go's does.

The tests of the Go `kvstore` package pass on roble, ported, except those that wait for
the directories, the statistics and the write-stall metrics
([implementation plan](implementation-plan.md) §5). A store records Oxia's own metrics
too, `oxia_server_kv_*`, but for those named after Pebble.

## 6. Embedding

The data server is a library, `oxia-ds-server`, and the `oxia-rs` binary (D14) is one user
of it (D3). A `DataServer` is made from a context that the host gives it and its
configuration (`oxia-ds-config`), and with the shards that it leads by itself if it
has no coordinator (`initial_shards`), and runs nothing until its `bootstrap`, which
returns once the server has to end, or fails if it can't start. The `close`, which comes
next, ends it, for good: another start takes a new server. The two are the trait
`Lifecycle`, which the coordinator will have too. A host that has more to do as the
server runs has the two on a task of its own. It knows the ports, as it gave them to the
server, and asks the health service of a port whether the server serves, as whoever runs
it as a process does.

- **Oxia owns its threads** (D9). Starting a server, on a compio runtime of the host's,
  starts its data slots and its ctl slot. The runtime has to last as long as the server.
  Dropped, the server closes too, but nothing waits.
- **The context is the host's** (§2). It is a `CancellationToken`, as Go's
  `context.Context`. The host cancels it to end the start, or to close the server, which
  makes a child of it, and never cancels it. The host has nothing else to watch than the
  `bootstrap`: once it returns, the host closes the server.
- **A server that fails panics**, in the `bootstrap`, as soon as a data slot fails (§2). It never ends the
  process itself: only the hook of a binary does, so of several servers in one process, the others go
  on. A host that sets no hook, as the binaries do, and goes on has no server left to close: the panic
  drops it with the task that runs it, and its slots end, which nothing waits for.
- **The host talks through the services.** It opens streams to shards through the
  services, with the messages of the calls ([routing](3-routing.md) §11). It never
  touches a shard's state, which it couldn't: that state is `!Send`.
- **Several in one process.** Nothing is a process global but the metrics: not the
  log output, which goes to whatever subscriber the host
  installed. Two servers in one process share nothing but the allocator and the
  metrics. nanometer, which Oxia and roble record their metrics with, keeps one
  registry for the process, and exports a metric through the first provider in the
  process that it was created with, so the metrics are the process's, as Go's global
  meter provider has them: `oxia_metrics` records them through one provider,
  whose text format gives the series of every server together. A registry per
  provider is nanometer's to add. The Go tests that start three data servers in one
  process become Rust tests the same way, and so does the simulation.
- **The allocator is the host's.** No library crate sets a global allocator, but
  for its own tests. `oxia-rs` sets jemalloc (`tikv-jemallocator`) on every target
  that jemalloc supports, all but MSVC's, and the system's allocator stays on the
  others, with no feature to choose: musl's, which the image links statically, is
  slow and contends across the cores' threads. Its background threads
  (`background_thread:true`, on Linux) return the freed pages to the system after
  the default 10 s decay even when the server is idle. jemalloc is built for one
  page size: on arm64 Linux, `.cargo/config.toml` sets 64 KiB pages, which also
  runs on 4 and 16 KiB kernels. The tests of the data path's crates run on jemalloc
  too, and check that the data path allocates nothing (D39) with jemalloc's counter
  of the bytes that each thread allocates (`oxia_rt::allocation`); on the
  other targets, they are left out.
- **The network is optional.** A server can be started with no listener, for a host
  that only calls it directly.
- **Standalone** is the same server with its `initial_shards`, which it leads before it is
  ready ([compatibility](4-compatibility.md) §4). The library has no such mode: `oxia-rs
  standalone` puts the server together from the settings, as a host can.

The coordinator joins the library in phase 5, and with it a whole cluster in one
process ([the coordinator and the rest](6-coordinator.md)).

## 7. Open questions

1. **The cache's sharing between cores** (§5). Whether roble does all of it, or gives
   the support and Oxia decides. And what tells that a cache needs more: its evictions
   alone, or the hits it would have had with more. To settle in phase 4, with
   measurements.
2. **A bound on the open tables** (§5). Whether the factory bounds the tables that a
   core keeps open, as Pebble bounds those of a store, and from what: the limit on open
   files, or a number of the configuration.
3. **How the log writes** (§4) is fanwal's: direct I/O where the file system
   supports it (`IoMode::Auto`), which Oxia leaves at its default.
4. **The shares of the memory** (§4, §5), between the buffer of the logs, the caches of the
   databases, and what is left for the rest. A default for `readCacheSizeMB` other than
   Go's 100 would be a difference from Go, for [compatibility](4-compatibility.md) §2.
   To settle in phase 4, with measurements.
