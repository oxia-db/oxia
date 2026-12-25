# 2. Architecture

> Part of the [Oxia in Rust design](README.md).
> Previous: [1. Goals](1-goals.md). Next: [3. Routing](3-routing.md).

What a Rust data server is made of, which thread runs what, and how a shard that the Go
server guards with locks becomes a shard owned by one event loop. Everything here is a
proposal except what D1, D2, D3, D9, D11, D15, D16 and D51 fix. The Go code is described as
it is in `main` at `a804a440`.

## 1. Components

| Component | What it does | Crate, module |
|---|---|---|
| Transport | TLS, HTTP/2, gRPC framing, authentication, the checks made before a shard is known. | grpc-compio, with the settings and the checks of `oxia-server`, `oxia-auth` and `oxia-tls` |
| Route | Finds the shard of a call and the core that runs it, and checks the call there ([routing](3-routing.md)). | `oxia-server`, `route` |
| Services | Decode a request, run it on the shard, and encode the answer: a file per service of the protocol. | `oxia-server`, `service` |
| Slots | The data slots, each with its shards and its copy of the assignments, and the ctl slot, which owns what belongs to the server and not to a shard (§2). | `oxia-server`, `slot` |
| Ctl | What the coordinator changes in the whole server: the `MANIFEST` that `Handshake` binds, the assignments that every slot gets, and which slot has each shard. | `oxia-ctl` |
| Shard | A leader or a follower of one shard: its log, its database, its sessions and its streams (§3). | `oxia-shard` |
| Log | The shard's write-ahead log (§4). | fanwal, opened by `oxia-shard` |
| Database | The shard's records, on roble (§5). | `oxia-db` |
| Runtime | The tasks of a core, whose panics stop it. The clock, the timers and the random numbers are std's and compio's. | `oxia-rt`, a crate of its own, shared with the Rust client (D36) and in this repository for now (D42) |

The crates are in the [implementation plan](implementation-plan.md) §2 (D51). `oxia-server`
uses the other two, which know neither each other nor it. It alone knows the ports and how many
cores and threads there are, and starts the slots.

- `oxia-shard` knows shards: what each is on this server, and the director that keeps those of
  a slot. The director is all that the server has of them: a service calls it with the id of
  the shard, and the gate of each shard (§3.2) stays inside. For a read, it gives the service
  a `Reader` of the leader's database, which the service reads from as the client takes the
  results.
- `oxia-shard` never sees a message of the coordinator: the service of `OxiaCoordination`
  decodes its calls and moves a shard between terms and roles with plain arguments and the
  crate's own types (`oxia_shard::term`), whose results it encodes in the responses. The
  shard keeps the checks of Go's controllers, such as the fencing of the terms, in their
  order. `just rust-shard-boundary` (in `just rust-lint` and CI) fails on the name of a
  coordinator's message in the crate, or in those of its storage.
- `oxia-ctl` knows no shard. The ctl slot gives it the messages of the data slots, and it
  gives back those for them ([routing](3-routing.md) §5).
- Each has one error, which wraps those of the crates below it: `DataServerError`, why the
  server doesn't start or stops by itself, `CtlError` and `ShardError`. A call fails with a
  gRPC status: the last two give theirs, as Go's `IntoGrpcStatusError` does.

## 2. Threads

A data server runs one compio runtime per core, a data slot of grpc-compio's `Slots`, and
one more, the ctl slot. State is `!Send` and owned by one slot, and slots talk only through
the messages of [routing](3-routing.md) §5.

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
  | The order of the assignments that the coordinators push: each core keeps a copy of the latest ([routing](3-routing.md) §9) | The assignment dispatcher. |
  | The instance id and the `MANIFEST` | `manifest.Manifest`. |

  The server is a handle: it starts the two sets of slots, waits for them and closes them,
  on the runtime of its caller, which is the main thread of the binary. It also applies the
  changes of the configuration file. The endpoint of the metrics, grpc-compio's
  `HttpServer`, has a slot of its own, `metrics`, so a scrape holds up no data slot
  ([compatibility](4-compatibility.md) §4).
- **Start and close.** The start opens the `MANIFEST`, and checks that both ports are free.
  Then each data slot binds a socket of its own for each: a slot that can't fails the
  start, which stops the others. The close goes in the Go server's order on
  each data slot: the dispatcher, which ends the health checks and the
  coordinator's streams of assignments; the shards, which end
  their calls, while new ones are refused; then, once every slot has done it, the public
  port, and the internal one. The ctl slot refuses every change meanwhile. A
  slot that fails, or a task of one that panics, stops the server, for which whoever runs
  it waits: every slot stops at once, and the binary logs why and exits with an error.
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
| One snapshot counter, for the names under `snapshots`. | One per core, in its factory of stores: the path has the shard's id, and the counter outlives a store, so that a store opened again never names a snapshot after one still held. |
| One shards director, whose lock each shard's change of role takes. | One per core, for the shards it runs, and a turn of its own for each shard (§3.5). |
| One checksum scheduler, which walks every leader. | A timer on each core, for the leaders it runs. |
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
| `proposeMu` | Nothing. Taking the next offset and putting the entry in the log is one stretch of code with no wait in it. |
| The sync goroutine and its queue | fanwal's writer: one sync covers every entry appended before it started. One task of the shard takes what is durable, in the order of the offsets. |
| The tracker's mutex and condition | Plain fields, the last entry that each member holds. They move the commit offset, a watch of fanwal's that who waits subscribes to. |
| The goroutine that applies and answers | One task, the only one that writes to the database. It keeps the writes in the order of their offsets, and waits for the commit offset to reach them: the callbacks that Go queues in the tracker are its own. |
| A goroutine per stream, per follower, per subscription | A task each. |
| The session lock | Nothing. |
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

**One gate is kept, for the role.** In Go, a change of term or role holds the
controller's write lock for as long as it takes, and every request checks the role
under the read lock, so a request that arrives during the change waits and then sees
the result. A single thread doesn't give that for free, because the change waits on
flushes, syncs and RPCs, and requests would run in between. So a shard has one gate
that requests pass and that a change of role closes: a queue of tasks on one thread,
not a lock between threads. It is the only thing in a shard that plays the part of a
lock. The queue is first come, first served, which is also what Go's lock gives, where
a waiting writer makes new readers wait: a change of role waits for the requests
already past the gate, and every request that arrives after it waits for it. On one
thread that order is the order of arrival, with nothing left to chance.

**What runs while an entry is applied.** An apply waits when it reads from disk, and a
long one, such as a range delete over many records, also yields as it goes, so that the
core's other shards keep running. In the shard itself, what may run at those points is
what already runs beside an apply in Go, and nothing more (D16):

- **Reads**, which take no lock in Go either.
- **Taking new writes** into the log and replicating them. Go does this while it
  applies: proposing an entry is not applying it.
- **Not another apply.** Entries are applied one at a time, in offset order, by the one
  task that applies.

**A wait is where the care goes.** Without threads there are no data races, but a task
that waits can find the shard changed when it resumes: a trim that waited for a flush
while the log was cleared, a read that began before a snapshot was installed. The Go
code guards these with generation counters (the follower's `snapshotGeneration`). Here
the tasks of a role end before anything replaces what they work on (§3.4), and a
database closes only once nothing reads it any more; fanwal orders its own trims,
truncations and resets on its writer. The simulation exists to find the ones nobody has
guarded ([testing](5-testing.md) §5).

### 3.3 The roles and their parts

A shard is in one of four roles, the values of one enum, `Shard`, in `oxia-shard`:

| Role | When |
|---|---|
| `NotMember` | It has no term: a leader called this member before the coordinator did, or the member lost its files. |
| `Fenced` | Its term has no leader yet, as far as this member knows. |
| `Follower` | It takes the entries of the leader of its term. |
| `Leader` | It leads its term. It alone serves the clients. |

Every role has the shard's log and its database, its `Storage`, and parts of its own,
each with tasks of its own:

| Part | Of | What it does |
|---|---|---|
| `Local` | Every role with a term | Applies the committed entries to the database, and answers the proposals of a leader. It is the only writer of the database, the `StateMachine`. |
| `Upstream` | A follower | Appends the entries of the leader's stream at the offsets that the leader gave them, acknowledges those that are durable, and moves the commit offset to what the leader committed. It is the only writer of the log. |
| `Quorum` | A leader | Gives the proposals their offsets, counts the members that hold each entry, and moves the commit offset once a majority does. It is the only writer of the log. |
| `Downstream` | A leader, one for each other member | Sends the member the durable entries after its last ack, and a snapshot first to one behind the log. The acks of a follower are votes of the quorum; those of an observer, such as the member of a split child, are not. |

`Local`, `Upstream` and `Downstream` are the ends of the replication on this member, the
values of the enum `Replica`. A part closes in one way: it cancels its context, a child
of its role's, then waits for its tasks. A task leaves only where it waits, so nothing
cuts an apply halfway, and the appends in flight are durable, or dropped by the log, once
the role has ended.

### 3.4 Changing role

The Go server closes the controller of the old role and builds the other, which closes
and reopens the log and the database: the store is flushed and the log is recovered.
Here the shard stays on its core (D11), and its log and its database stay open. The
change consumes the old role, whose parts end, and builds the next one on what is left:
the log, which then ends where the member says it does, the database, and the highest
commit offset that the member heard of. The change has nothing else to pass on, so no
task of the old role, and no piece of its state, is carried into the new one: the
certainty that a close and reopen gave before (D16), without its cost.

Two changes still replace the files, once the role has ended: the install of a snapshot,
and a new term that sorts the keys in another way, which converts the database. When a
change of the files fails, the shard opens what is on disk again, and goes on fenced; if
that fails too, the next call of the coordinator or of a leader opens it.

What a role change ends, and with which error, is the Go server's
([routing](3-routing.md) §8, [compatibility](4-compatibility.md) §1): the writes not
applied yet fail, and the streams of the clients go on until the shard follows another
leader, or closes.

### 3.5 What gets better without changing behaviour

In the Go server, opening, closing or deleting any shard holds the director's lock, and
no request for any other shard of the server finds its controller meanwhile. Here only
the shard concerned waits.

## 4. The log

The format and what is left on disk are in [compatibility](4-compatibility.md) §2.2.
The log is [fanwal](https://crates.io/crates/fanwal) 0.9, in the Go log's format
(`Format::V1`): `oxia_shard::wal` opens it for each shard, with no layer of Oxia's own
on top of it.

- **Appending.** A proposal or a replicated entry is appended without waiting: fanwal
  writes the entries appended meanwhile together, and each append resolves once its
  entry is durable, in the order of the offsets. A task of the shard awaits them in
  order: a durable entry is the leader's vote for it, or what a follower acks. Every
  write waits for the disk; `storage.wal.sync` is ignored, with a warning.
- **A failed append.** An entry holds its own offset, and is appended there: the log
  refuses it at any other (`OutOfOrder`). When an append fails, as when the disk has no
  room for the next segment (`DiskFull`) or a write or sync of the disk failed
  (`WriteFailed`), every entry that isn't durable yet fails with it, and fanwal goes on
  at its last durable entry: the shard fails their writes, and the next entry takes the
  failed offset again. So an entry is never at another offset than its own, whatever
  a crash leaves. The replay checks it all the same, for the logs written before.
- **Reading.** Each stream to a member reads the leader's log with a cursor of its own,
  from the entry after the member's last ack, which waits at the durable end of the log:
  a member never gets an entry that the leader can still lose. A cursor below the log's
  first entry gets `Trimmed`, which sends a snapshot. The entry's previous CRC fills
  `previous_entry_crc`. The applier of every member reads the committed entries with a
  cursor too, applies them, then moves the applied offset. fanwal serves the last
  entries from its buffer, so the follower needs no copy of its own (Go's
  `appendedEntries`).
- **Commit offsets.** Each log has two watches the shard sets: the applied offset,
  which fanwal trims up to, and the commit offset, below which a truncation or a
  recovery never drops an entry. A follower's commit offset is the leader's, at most
  what the follower holds.
- **Trimming.** fanwal removes a sealed segment once the applied offset passes its
  last entry, after the shard flushes its database (`before_trim`): the database
  keeps no log of its own, so the entries leave the log only once their writes are on
  disk. A flush that fails skips the trim, which fanwal tries again later. There is
  no retention by time: `storage.wal.retention` is ignored, with a warning, and a
  follower further behind than the log gets a snapshot.
- **Snapshots.** Installing one replaces the follower's log with an empty one; the first
  entry after it starts the log at its offset (`reset`), chained after the CRC the leader
  sends.
- **Divergence.** The highest entry of a term is found by a binary search on the terms
  of the entries, which never go down.
- **Failure.** fanwal recovers from a failed write by itself (`WriteFailed`, above).
  A log that stops for good (`Error::Failed`: a writer panic, or corruption found
  while writing) fails the shard's writes until the server restarts.
- **Memory.** The logs cache their entries in `storage.wal.cacheSizeMB` (256 MiB by
  default), one budget for the process, which each core takes from as it needs: each
  core has a buffer that the logs of its shards share.
- **One log per shard, as today.**

**Measured** (fanwal 0.6): the append p99 goes from 2.7 ms to 4.2 ms while a trim
removes files.

## 5. The database

A shard's database is a roble store (D1), with Pebble's own log off. The `db` module is
what the Go `database` package is, and `db::kvstore` what its `kvstore` package is, on
roble where Go has Pebble.

**The Go `kvstore` interface, on roble:**

| `kvstore` | roble |
|---|---|
| `NewWriteBatch`; `Put`, `PutMarshalable`, `Delete`, `DeleteRange`; `Commit` | `indexed_batch`; `put`, `put_with`, `delete`, `delete_range`; `commit` |
| The batch's `Get`, `FindLower`, `RangeScan`, `KeyRangeScan` | `get` and `range` on the batch, which read through what it holds |
| The batch's `Count`, `Size`, `Checksum` | `count`, `len`, and `as_bytes` for the checksum |
| `Get` with a comparison | `get` with `Comparison` |
| `KeyRangeScan`, `RangeScan`, `KeyRangeScanReverse`, `Seek`, `Scan` | `range`, stepped with `first`, `next`, `last`, `prev`, `seek_ge`, `seek_lt` |
| `KeyPrefixIterator`, with `Lookup` | A `snapshot`, with `range` and `get` on it |
| `Snapshot`, `SnapshotLoader` | `checkpoint`; the chunks and the installation are the `db` module's |
| `Flush`, `Close`, `Delete`, `DiskSpaceUsage` | `flush`, `close`, `destroy`, `disk_usage` |
| The filesystem given to the factory | roble's `Fs` |

Key encoding, the hiding of internal keys from scans, `RangeOverlaps`, `CompareKeys`
and the marker of a store's key encoding are above roble, in `db::kvstore`.

**Applying a write** builds the batch that the Go code builds
([compatibility](4-compatibility.md) §3). The order inside a put, a delete and a range
delete, from `db.applyPut`, `applyDelete` and `applyDeleteRange`:

| Operation | Records, in order |
|---|---|
| Put | The old shadow key deleted, when the record it replaces was ephemeral. The new shadow key, when this one is. The index entries: the old ones deleted, the new ones put. The record. |
| Delete | The record's shadow key. For a session's own key: every shadow key of the session, with the index entries and the record each stands for. The record's index entries. The record. |
| Range delete | For each record in the range, in scan order, what a delete removes beside the record. Then one range deletion when the range holds more than 100 records or is internal, else one deletion per record. |

A put that fails its checks writes nothing and takes no version id.

**Reads** take no lock, in Go or here. A scan sees the store as it was when it started,
which a roble scan does by recording the sequence number it began at. The gets of one
`Read` each see the store as it is when they run, as in Go.

**A split child seeded with its parent's data** reads past the records outside its hash
range, and its own writes drop them, until the steps of its deferred split filter have
deleted them through its log, as Go's `split_deferred_filter.go` does
([compatibility](4-compatibility.md) §2.1).

**Statistics.** `Db::stats` gives Go's `ShardStats`: the size of the store, the reads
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
when they are created today, so this is something roble has to add by then.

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
  snapshots that a previous run left of a shard are emptied before the shard first opens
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

The data server is a library, `oxia-server`, and the `oxia-rs` binary (D14) is one
user of it (D3). Its life is the trait `DataServer`: how it starts, where it serves, when
it fails, and how it closes. A `Server` is one, a member of a cluster or a standalone
server, as its `ServerConfig` says.

- **Oxia owns its threads** (D9). Starting a server, on a compio runtime of the host's,
  starts its data slots and its ctl slot, and returns a handle, which is `!Send`: it stays
  on the thread of that runtime. Closing the handle stops the slots in order and waits for
  them. Dropped, it closes too, but nothing waits.
- **The host talks through the handle.** It opens streams to shards through the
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
- **Standalone** is the same library with the shards it leads opened at start
  ([compatibility](4-compatibility.md) §4).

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
