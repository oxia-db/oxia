# 3. Routing

> Part of the [Oxia in Rust design](README.md).
> Previous: [2. Architecture](2-architecture.md). Next: [4. Compatibility](4-compatibility.md).

How a gRPC request reaches the event loop that owns its shard, and how the answer gets
back. Everything here is a proposal except what D2, D6, D9, D10, D11, D44, D45, D51 and
D52 fix. What a hop costs was measured on two cores of a virtual machine, by a spike of
phase 0 (§13).

The code is in `oxia-ds-slot` ([implementation plan](implementation-plan.md) §2): the
shard of each call, and which slot runs it (`route`: §2, §3, §6); the gRPC servers of the ports
(`data::slots`: §2) and the admission of a call (`admission`: §3, §7); the services, which run
each call on its shard (`data::handler`: §8) and serve the requests with no shard (§9), those
for the whole server on the ctl slot (`ctl`); and the messages that the slots send each other
(§5). The table of the shards (§6) is the ctl slot's too, and the latest assignments (§9), which
both kinds of slots use, are in `assignments`.

## 1. The problem

A shard belongs to one event loop (D2). gRPC doesn't know that: every client opens a
connection to a server and sends the requests of all its shards on it, as HTTP/2 streams.

| Who connects | How many connections | What they carry |
|---|---|---|
| The Go client | One per server address (`clientPool` in `common/rpc`). | Every shard that the server leads. |
| The Java client | `maxConnectionPerNode` per server address, 1 by default, picked at random per call (`ConnectionManager`). | The same. |
| The Rust client | One per server address (`ProviderManager`). | The same. |
| The coordinator | One per data server, to the internal port (a `ClientPool` by address). | Every shard of that server, and the assignments. |
| A leader, to its followers | One per follower address (a `ClientPool` of the data server). | The `Replicate` and `SendSnapshot` streams of every shard it leads. |

So a connection can't be given to one shard's core. The connection stays on the core
that accepted it, and each of its streams reaches its shard's core by a hop (D6). This
has to work whatever a later version adds, because the clients and Go peers that exist
can't change: the hop is the path that is always correct, and anything aware of a
shard's core is an optimization on top (§12).

## 2. Three layers

```
 core A: accepted the connection               core B: owns the shard
┌───────────────────────────────────┐         ┌───────────────────────────────┐
│ transport                         │         │ shard                         │
│  TLS, HTTP/2, gRPC framing        │ frames  │  authority or instance check  │
│  authentication                   │ ──────▶ │  protobuf decode              │
│ routing                           │ ◀────── │  leader or follower logic     │
│  find the shard, find its core    │ frames  │  log, database, sessions      │
│                                   │         │  protobuf encode              │
└───────────────────────────────────┘         └───────────────────────────────┘
```

- **Transport**, on the core that accepted the connection: grpc-compio, which has TLS,
  HTTP/2, gRPC's message framing and the authentication.
  It sets `TCP_NODELAY` and TCP keep-alive on every connection, as Go's sockets have by
  default: without `TCP_NODELAY`, a small answer waits for the client's delayed
  acknowledgement, about 40 ms on Linux.
- **Routing**, on the same core: finds the shard of a call when it opens (§3) and the
  core that runs it (§6). grpc-compio then hands the call over to that core (§4).
- **Shard**, on its own core: a service that grpc-compio's generator makes from the
  protobuf definitions gets the call, whose authority or instance is checked (§3), with
  its request decoded, and passes it to a handler, a function that gets the shard
  from the director of its slot, calls it, and encodes the response. It knows nothing of
  HTTP/2, which is what lets a caller in the same process use it directly (§11).

In the code, a core is a *data slot* of grpc-compio's `Slots`: a thread with a compio
runtime of its own, which accepts connections, with `SO_REUSEPORT`, and runs shards. One
more slot, the *ctl slot*, places the shards (§6) and makes the changes of the whole
server, whose calls it serves (§9). It listens on no port: these calls come from the internal port
of the data slots. Slots share nothing but the latest assignments, which the data slots
watch (§9), and how many shards of each data slot lead, which the ctl slot reads (§6):
for the rest, they send messages and hand calls over.

## 3. Finding the shard

The shard is found without decoding the request. Where it is, in `main` today:

| Service | RPC | Kind | The shard is in | May have it assigned to a slot |
|---|---|---|---|---|
| `OxiaClient` | `GetShardAssignments` | server stream | none (§9) | |
| | `Write` | unary | field 1 of the request, optional | |
| | `WriteStream` | bidirectional | the `shard-id` header | |
| | `Read`, `List`, `RangeScan` | server stream | field 1, optional | |
| | `GetNotifications`, `GetSequenceUpdates` | server stream | field 1 | |
| | `CreateSession`, `KeepAlive`, `CloseSession` | unary | field 1 | |
| `OxiaCoordination` | `PushShardAssignments`, `Handshake`, `GetInfo` | | none (§9) | |
| | `NewTerm`, `BecomeLeader` | unary | field 2 | yes |
| | `AddFollower`, `RemoveObserver`, `FreezeShard` | unary | field 2 | |
| | `GetStatus` | unary | field 1 | |
| | `DeleteShard` | unary | field 2 | yes, to delete what it left on disk |
| `OxiaLogReplication` | `Truncate` | unary | field 2 | yes |
| | `Replicate`, `SendSnapshot` | streams | the `shard-id` header | yes |

The last column: a client with a wrong shard, or an old one, must not make the server create
it.

- **From a header**, the routing has the shard as soon as the stream opens.
- **From a field**, it has to wait for the request message, which for these RPCs is the
  only one. It scans the top-level tags of the message for the field, skipping the
  others by their length, and decodes nothing else. A missing optional field is
  answered as Go answers it (§7).
- **The handler reads the shard again**, from the decoded request, and gets that
  shard from the director of its slot, which refuses a call of a client unless the shard
  leads. A shard that the slot doesn't run is refused as in the Go server (§7). Protobuf
  doesn't promise that a writer emits fields in order, and a scan that stopped at the
  first match must not be what a write goes by.
- **A client does better to name the shard in the `shard-id` header too**, in every request, as
  the streams do. The server takes it already, and knows the slot without waiting for the
  message. No client does yet. The shard in the message still counts for the handler, so the
  two must be the same: a call whose header names another goes to the slot of that one, and is
  refused there as one for a shard that isn't here, unless the slot has both.

The public port serves `OxiaClient` under two names, `io.oxia.proto.v1.OxiaClient` and
the older `io.streamnative.oxia.proto.OxiaClient`, with the same handlers. An unknown
method, or a request message larger than the limit (256 MiB, `MaxGrpcFrameSize`), is
answered by grpc-compio, on the accepting core.

On the internal port, every call except `Handshake`, and `Check` and `Watch` of the health
service, carries the `instance-id` header, which is checked against the server's
`MANIFEST` first, on the core that serves the call, the ctl slot's for a call for the whole
server (§9). gRPC-go decodes the request message
before that check, and so answers a call that fails both with `Internal`, where this
server refuses its instance. The check of the authority on the public port is the same, and
comes before the check of the shard ([compatibility](4-compatibility.md) §1).

## 4. What crosses cores

**A call**, once: grpc-compio hands its head and its stream to the slot of its shard. The
connection stays on the slot that accepted it, which passes the bytes of the call on in
both directions. The call then runs on the shard's slot as one that arrived there: its
service, its deadline, its metrics and its flow control.

**Requests are decoded on the shard's core**, and responses are encoded there: a value
goes from the buffer the network filled into the log entry and the database batch without
a copy, and the accepting core's time goes to connections only.

**The messages of the control path** (§5).

## 5. The control path

Each slot has a mailbox, and a `SlotBridge` joins that of the ctl slot to those of the
data slots. A mailbox takes its messages in the order they went in, whoever sent them.
The messages of the ctl slot are in `ctl/messages/`. What a coordinator asks of the whole
server is no message: the call itself goes to the ctl slot (§9).

| To the ctl slot | |
|---|---|
| `FindOrAssign` | Where is this shard? And whether the call may have it assigned to a slot when none has it. The answer is the shard's slot, or none. |
| `Left` | The shard was deleted on its slot, and counts no more in its load. |
| `Lead` | Have the data slots lead the initial shards of a server without a coordinator, until it embeds one. |

A data slot of a cluster gets no message at all: its shards come with the calls of the
coordinator, and the data slots ask the ctl slot, not the other way round. The one message
that there is, `LeadShards`, has it lead its part of the initial shards of a server without
a coordinator, as above, and goes with `initial/`.

An answer comes back on a channel of its own, which a call awaits, never the handling of
a message. No message brings the assignments to a data slot, which watches them (§9).
And none says that the server starts, is bound or closes: every slot reads the instance
from one value that they share (§9), and grpc-compio tells each slot of the shutdown.

## 6. The table of shards

Which slot runs which shard. The Go server's equivalent is the shards director, a map
by shard id behind a read-write lock.

- **One owner.** The ctl slot owns the table. A data slot knows the shards that it runs.
  Each of its two ports asks for each of the others once, and remembers where it is
  (`route/placement.rs`). That stays right, as a shard never changes its slot. The table,
  and what each port remembers of it, only grow, by a few bytes for each shard that was
  ever on the server.
- **Placement.** A shard gets its slot on the first RPC that may have it assigned (the
  last column of §3), not at startup: a data server doesn't scan its disk. The ctl slot
  picks the slot with the least load, and calls that race for a new shard all get the one
  answer. The shard keeps its slot until the process stops (D11), through every change of
  role, and even once it is deleted: it goes to the same slot if it is made again. Until
  then, its slot refuses the calls for it, as any slot does for a shard that it doesn't
  have. The ctl slot spreads the initial shards of a server without a coordinator evenly
  as it starts.
- **The load of a slot.** A shard counts one, and one more while it leads: a leader does
  the work of a follower, and serves the clients and the followers besides. Among equal
  loads, the slot with the fewest shards gets the new one, then the first slot. The ctl
  slot has the number of shards from its table, without those that were deleted. Each data
  slot counts its leaders in an atomic, which the ctl slot reads as it assigns: a shard
  counts for as long as it shows what it serves its clients with, so nothing is
  counted on the path of a call, and the count is right however the shard stops leading.
- **Its limit.** A shard is assigned as its `NewTerm` comes, before anyone knows whether
  it will lead here, and it never moves. When a server starts and all its shards come at
  once, none leads yet, and the number of shards decides alone: the leaders can still
  gather on one slot. The load counts for the shards that come later.
- **Later, the coordinator can assign the slots**, once it is in Rust: it sees the load of
  all servers, and picks the leaders. It is a proposal
  ([the coordinator](6-coordinator.md) §5.10).
- **Only a call of the server's own instance has a shard assigned, or made**: the slot that
  asks checks it first, and the token of the call is checked before that.
- **Making.** The ctl slot tells no slot that a shard is its own. The slot that the call
  reaches doesn't have the shard, asks too, and hears its own number. The handler of the
  call then has the director of the slot make the shard, as only the call names its
  namespace, which the shard keeps. One that can't name a directory makes none. The
  director makes only the shards that its slot was assigned: a call that found no slot, as
  the server wasn't bound to its instance yet, can be let in by the time that it runs.
- **Nothing persisted.** A shard's directories are its own, not a slot's, so placement
  starts afresh at every start, and the number of slots can change between two runs. The
  shard removes the snapshots that are left of it before it opens anything.
- **Closing.** Each data slot refuses the cluster's calls for a shard once the context of
  the server ends, with `ErrResourceUnavailable` (§7), and then closes its shards, all
  together, which ends their calls, and refuses the clients'. The ctl slot takes no change
  of the whole server any more; a shard that it still places is refused by its data slot,
  as the others.

**A shard must never run on two slots**, and it can't: the one slot that the table has for
it is the only one that makes it, and the table never changes it. Two races are left, on
that slot:

1. **Two calls that open the shard.** Both ask, hear "here", and their handlers have the
   director make it, which gives the second the shard that the first made.
2. **A deletion.** The shard's files are deleted first, by a change of its. If that fails,
   the coordinator's retry comes to the shard. Then the slot mails `Left`, and its director
   forgets the shard. A client that goes away meanwhile doesn't stop it (§8). The order of
   the two is for the count of the ctl slot: a call that makes the shard again asks once
   the director has forgotten it, and so after `Left`, and has it counted again. One that
   had its answer before makes it uncounted, until another call asks: the ctl slot then has
   the load of a slot off by one, and a second `Left` takes nothing off. A call that waited
   for the shard while it was deleted is refused, and the coordinator's retry opens the
   shard again.

A call that comes to the slot of its shard runs there: that port asks, and hears its own
slot, until a call has made the shard. The scenarios of `oxia-integration`'s `slots` race the calls of one
shard on every slot.

## 7. Answers that don't reach a shard

They must be the ones the Go server gives, with the same codes and details
([compatibility](4-compatibility.md) §4). The call is admitted first, on the core that
serves it (§3): the shard's, or the accepting core when the call names no shard or no core
runs the shard.

| Case | What Go does | Where it is answered |
|---|---|---|
| A public request without its shard | `InvalidArgument`, "shard id is required" (`resolveLeader`). | The accepting core. |
| `WriteStream`, `Replicate` or `SendSnapshot` without their headers | The error of `ReadHeaderInt64` or `readHeader`. | The accepting core. |
| Authority validation is on, and the assignments haven't arrived | `ErrNotInitialized` (`validateAuthority`). | The core that serves the call, from its reference to the assignments (§9). |
| An authority that isn't allowed | `PermissionDenied`, "unexpected authority". | The same. |
| A public request for a shard this server doesn't lead | `ErrNodeIsNotLeader`, with the leader that the assignments name as a hint (`resolveLeader`). | The accepting core when no core runs the shard, after asking the ctl slot. The shard's core when the shard is here as a follower. |
| A coordination request for a shard that isn't here in the role it needs | `ErrNodeIsNotLeader` from `GetLeader`, `ErrShardNotMember` from `GetFollower`, `ErrNodeIsNotMember` from `GetStatus` when the shard is in neither role, `ErrInvalidTerm` when a late request would close a leader of another term (`GetOrCreateFollower`). | The same. |
| The server is closing | `ErrResourceUnavailable`. | The core that serves the call: with the check of the instance on the internal port, and as it looks for the shard on the public one. |

## 8. Flow control and the end of a stream

**How a handler runs** (`oxia-stream`). It runs on the task of its call. On the public
port it stops with it, and what it asked of the shard goes on without it: a write, or the
creation or the close of a session, is up to the loop that has it by then
([architecture](2-architecture.md) §3.3). On the internal port, the services of the shards
and of the coordinator are shielded: a handler goes on to its end also once its caller is
gone. Only what waits for others ends then: the wait of an election for its followers, as
in Go, and the wait of a member that joins, or is removed, for its turn. So a change runs
on the task of its call too (§3.2 there), and so do `DeleteShard`, whose shard then leaves
its slot, and `Handshake`, which writes the `MANIFEST`. A stream that changes the shard,
such as `WriteStream`, runs apart from its call, and two channels join the two.

- **Requests.** A message that the handler hasn't taken stays in the transport: HTTP/2's
  window fills, and the client waits. A `WriteStream` has at most Go's
  `maxWriteStreamPendingWrites`, 1024, writes under way.
- **Responses.** A send waits while the transport has about 32 KiB of the call to send, as
  a blocked `Send` does in Go, so a scan doesn't outrun a slow client. The handler of a read
  goes on once the transport wants the next message, and not before: while the client has one
  to take, nothing runs the handler, which then has no read of the disk under way. The
  database can so end its read ([architecture](2-architecture.md) §5). The price: a read
  prepares nothing while the client takes its last message, so with a disk that is slow
  beside the network, a long scan doesn't overlap the two.

**The windows.** A client sends a window's worth, then waits a round trip for more. The
window of a stream starts at 65,535 bytes, and grows up to 16 MiB with what the link
takes in a round trip, both as in Go. A stream that waits keeps its window's worth of
the connection's window, which Go's server gives back as the bytes come. So the
connection's window is 16 MiB: 256 streams can wait, with the window that they start
with, before they hold back the others of the connection. For none ever to do so, it
would have to be at least the streams that a connection may have open times a stream's
window. That needs a limit on these streams, which the Go server doesn't set (§13).

**Ending.**

- **The client goes away.** A reset, a disconnection or an expired deadline drops the call,
  and with it a handler that runs on its task. A stream that runs apart sees its channels
  close. grpc-compio keeps the deadline's timer.
- **A connection goes quiet.** The transport pings a connection that has been idle for
  two hours, and closes it when the answer doesn't come within 20 seconds, as gRPC-go's
  server does by default. `h2` answers the client's pings, but sends none of its own.
- **The server closes.** Its ports stop once every shard is closed, however long that
  takes, one port after the other, as in Go. Each gives the calls that are left 5 s to
  end. The shards have ended theirs by then, so what still runs only waits for its
  client. One that takes what was sent to it by then gets the status of its call too.
  The port then cuts the call, which the client hears as `CANCELLED`, where Go's
  `GracefulStop` waits for ever. grpc-compio bounds the close of the shards by the grace of the first server of
  their slot. So a server that has no port, and no grace, comes before the two ports.
- **The shard goes away.** The streams of a client, `write_stream`, `notifications` and
  `sequence_updates`, end by themselves with the term that the shard leads, also if it leads the next
  one: the client opens them again, and goes on after the last offset that it got, where Go's server
  has them go on across the terms that it leads. So a handler has nothing to look at but its stream. A write stream gets
  `ErrNodeIsNotLeader`, which clients retry, as `WriteStream` does today when the leader's
  context ends, also while its writes wait for a majority; one whose client leaves more
  than 1,024 responses unread hears it as the client reads on. The two others end once
  their client takes the message before, without the notifications and the keys that were
  left: `GetNotifications` with `ErrResourceUnavailable`, and `GetSequenceUpdates` without
  an error. The three hold nothing of the shard while they wait, so a client that stops
  reading one holds up neither a deletion nor the shutdown.
- **The database closes**, for the install of a snapshot, for another sorting of its
  keys, for a deletion, or as the server closes. It gives the calls that read it, `Read`,
  `List`, `RangeScan`, and `GetNotifications` while it reads, 5 s to end: a client that
  goes on gets all of its records. It then ends the reads that are left, even the one of a
  client that stopped reading ([architecture](2-architecture.md) §5). Their calls fail with
  `ErrResourceUnavailable`, after what was sent already. A client library may not try
  again by itself once it gave a part of a scan to its caller, as Go's doesn't. In Go,
  the database waits for the calls, however long they take. A change of role alone
  doesn't end them.

## 9. Requests with no shard

| RPC | Where it is served |
|---|---|
| `PushShardAssignments` | The ctl slot, which gives each update to every data slot (below). |
| `GetShardAssignments` | The accepting core, from its reference to the latest assignments: the stream of each client sends each new version. Nothing hops. |
| The authority check, and the leader hint | The core that serves the call (§3), from its own reference. |
| `Handshake` | The ctl slot, the owner of the server's `MANIFEST`. |
| `GetInfo` | The ctl slot. |
| `grpc.health.v1` | The ctl slot, from the latest assignments. |

**The calls for the whole server cross to the ctl slot** (D54), whole and unread. The router
of the internal port sends every call of `OxiaCoordination` that is for no shard, these
three, over a `ServerBridge` of grpc-compio's to a server of the ctl slot that has no port,
and whose service (`ctl/handler/coordination.rs`) has it make the change. The accepting core
has checked the token by then, and keeps the connection; the ctl slot checks the instance.
The service of the data slots has the other methods of `OxiaCoordination`: each of the two answers
`Unimplemented` to those of the other, which never come to it. A server without a
coordinator has no internal port, and no such server.

- A call that crosses before the ctl slot serves waits for it, 1 s at most, and then fails
  with `Unavailable`, which the coordinator tries again. The data slots take calls as soon as
  they are ready themselves.
- The data slots stop first as the server closes, and then the ctl slot, so that the calls
  that crossed end on it. It takes no change any more once the context of the server has
  ended, and says so with `ErrResourceUnavailable`.
- If the ctl slot failed, which has the server panic, such a call gets the plain `Unavailable` of
  grpc-compio, without the details of Oxia's error.

**One watch has the latest assignments** (D52), and the ctl slot owns it. The ctl slot
makes a version of each update, with what the calls look up in it, the leader of each
shard and the authorities that a call may name, and what the clients of each namespace
get, which it encodes once. It stores the version in place of the one before. Each data
slot subscribes to the watch before it serves. A task of the slot waits for the next
version, keeps the slot's own reference to it, and wakes the streams of its clients. So
the slots share each version, and copy nothing: every client of a namespace is sent the
same bytes. Only a standalone server encodes the answer of each client, which names the
authority that the client connected to as the leader: a layer that only its public port
has notes it for the call. A slot that was busy while several came takes the last one, as
each client does in the Go server. The calls read the reference of their slot, which no
other core touches ([architecture](2-architecture.md) §2). The last that has a version
frees it, whichever slot that is.

**The updates get one order, and only the newest stream counts.** A coordinator that was
deposed and doesn't know it yet can push while the new one does, each on a connection of its
own. Both streams end on the ctl slot, which stores one update at a time, without waiting in
between, and the watch only has the last one: so the slots all end up with the same
assignments. In the Go server, the dispatcher's lock does it.

As a stream opens, the ctl slot ends the one before with `Aborted`, so that a late update of a
deposed coordinator doesn't overwrite those of the one that leads, which opened its stream
last. If the deposed one opens another by mistake, the stream of the leader ends, and it opens
a new one, on which it sends its assignments again: a coordinator does so at each end of its
stream, Go's since v0.17. One before that notices the end only as it sends the next update.
The Go server takes the updates of all the streams, and the last one wins.

**A core can be behind.** As in the Go server, no answer tells the coordinator that an
update was applied. Until the task of a core takes a version, the core answers as the Go
server does before it applies one: with `ErrNotInitialized` before the first, with the
leader of the version before as the hint, and with `PermissionDenied` for an authority
that only the new version allows. A client of `GetShardAssignments` gets the version
before, then the new one.

**A handshake is answered once the `MANIFEST` has the id.** Two coordinators can call at once,
and the write waits for the disk: a lock of the ctl slot has one handshake bind the server at
a time, and the other finds it bound. The write goes on if the coordinator leaves. The id is one value
that all the slots share, an `OnceLock` that the `MANIFEST` sets once it is written, before
the handshake is answered: from the answer on, every data slot takes the calls of that
instance. Nothing changes it afterwards. The id that the `MANIFEST` has when the server
starts counts as a handshake. A server that has initial shards has none, for good. Only the
calls of the internal port read it, one atomic load each, and the streams to the followers,
as they open.

**The close of the server ends the streams** of the clients, and that of the coordinator,
which never ends it: with `OK`, as in the Go server.

What health reports stays what the Go server reports
([compatibility](4-compatibility.md) §4): the default service serves from the start,
`oxia-readiness` serves from the first assignments, and only a shutdown turns them off.
Nothing keeps these statuses: the ctl slot tells them from whether the first assignments
have come, and whether the server closes. The health checks of both ports cross to it, those
of the public port over a bridge of its own, to a server that has nothing else: no client
gets at what is a coordinator's. They say `NOT_SERVING` as soon as the context of the server
ends, before the data slots are told to close.

Nothing in the Go server makes it unhealthy from inside. Here a check fails if the ctl slot
is stuck, or the data slot that accepted it. Another data slot that is stuck stops every
shard it owns while the checks go on, so §13 asks whether the ctl slot should ping the cores.
Every channel of a client watches the health of its server ([compatibility](4-compatibility.md)
§1): the ctl slot has a stream for each of them, which costs it nothing until the health
changes.

## 10. Connections that a shard opens

A leader replicates to its followers from its own core. Each core keeps its own
connections to the peers it replicates to, so a leader's `Replicate` and `SendSnapshot`
streams are written and read by the shard's core with no hop on the sending side. A
server opens at most one connection per core to each peer, where the Go server opens
one. On the receiving side they are streams like any other (§3).

## 11. A caller in the same process

The entry into a shard is its handlers (§2), functions of the bytes of the messages, on
the slot of the shard. The gRPC services are one user of them. A host process that embeds
Oxia is another (D9): its client needs a handle that is `Send`, which finds the shard's
slot and passes the same messages, encoded or, later, typed. Nothing between the ports and
the shard is a process global or a thread-local, so two servers in one process don't see
each other ([architecture](2-architecture.md) §6).

## 12. Later: clients that know the shard's core

Not in the first version (D6), and not before phase 4, which takes it up if the hop's
cost calls for it (D45). Recorded here so that the first version doesn't close the door:

- **Where it is told.** In the shard assignments, as optional protobuf fields (D10).
  A client gets a shard's leader and how to reach its core in one update. Old clients
  skip the fields, and a server that doesn't set them leaves the client on the hop.
- **How it gets there.** A data server only knows its own shards' cores, and the
  assignments are built by the coordinator from its stored status
  (`computeNewAssignments0`), so the data server has to report it to the coordinator.
  `BecomeLeaderResponse` is empty today, and a restart always goes through
  `BecomeLeader`. That is the change to the coordinator which can come later (D10). By
  then the coordinator is the Rust one (D18).
- **It is a hint.** A connection that reaches the wrong core, because the hint is old
  or the client ignored it, takes the hop and is answered correctly.
- **Replication first.** Two Rust data servers can use it between themselves before
  any client does.

**How a connection reaches its core.** A connection can't move once HTTP/2 has started
on it: its state belongs to the core that runs it. So it either arrives on the right
core, or is handed over before its first HTTP/2 byte is read. There are three ways:

| | How | What it costs |
|---|---|---|
| A port per core | Each core also listens on a port of its own, and the assignments give the port of the shard's core. The kernel delivers the connection to that core. Nothing is handed over. | A range of ports to open on every server. For a client it is only another port, so every gRPC library can do it. |
| One port, and a handoff | The accepting core reads only what names the target, without consuming it, and passes the socket to the target core through its mailbox. That core starts TLS and HTTP/2 on it. | One handoff per connection. With TLS the name can travel in the first message of the handshake. Without TLS, HTTP/2 has no place for it before the first request, whose headers would have to be decoded by hand. |
| One port, steered by the kernel | The listeners share the port, and a filter on it picks the listener from the connection's source port, which the client chooses to match the core. Nothing is handed over, and nothing changes on the wire. | Linux only, and the client has to choose its source port. Through address translation the port no longer matches, and the connection lands on any core, which the hop covers. |

In each of them, a client opens a connection for each core it needs on a server, not one
per server. And a connection that arrives on the wrong core still works, by the hop.

**The direction is the second**, to be explored. A port per core is the simplest for a
client and the worst to deploy: every port has to be open on every pod, and through
whatever stands in front of it.

**What the handoff needs** is the name of the core before anything else is read. The
accepting core looks at the first bytes of every connection without consuming them. An
HTTP/2 preface or a TLS handshake is an ordinary connection, which it keeps and serves by
the hop. A name is a connection to hand over: it takes the socket back from its runtime
and hands it to the named core (§4). A name
it can't use, for a core that doesn't exist or its own, costs nothing: it keeps the
connection. Three places the name could be:

| | How | What it asks |
|---|---|---|
| Before everything | The client writes a few bytes naming the core as soon as it connects, before TLS and before HTTP/2. | The least of the server: nothing is decoded, and TLS starts on the core that keeps the connection. Of a client, a way to write first, which not every gRPC library has (below). |
| In the TLS handshake | The server name the client asks for. | Only with TLS, and certificates that cover a name per core. |
| In the first request | The accepting core decodes the first HTTP/2 frames by hand, finds the request's shard as the routing does (§3), and hands over the socket with the bytes it read. | Nothing of a client but one connection per core. Of the server, an HTTP/2 and header decoder of its own, and with TLS a session that has to move with the socket. |

The first is the proposal to explore: it is the same with and without TLS, and it keeps
the hard part out of the server.

**What the client libraries allow**, read in the versions the clients use today, and
not tried:

| Client | Library | Write a name first | Choose the source port |
|---|---|---|---|
| Go | grpc-go 1.83 | Yes. `WithContextDialer` hands the library a connection the client opened, and may have written to. | Yes, in the same dialer. |
| Rust | Its own transport, hyper on compio | Yes. | Yes. |
| Java | grpc-java 1.84, on Netty | Yes, in two ways. `channelFactory` takes a channel of the client's own, which can write before the library's handlers do. Or the proxy support: `proxyDetector` makes the library send an HTTP `CONNECT`, with headers the client sets, before TLS and HTTP/2, which the server would answer. | Yes. `localSocketPicker` gives the local address for each connection. |
| Python | A wrapper over the Rust client | Yes, as the Rust client. | Yes. |
| Node | grpc-js 1.14 today, to become a wrapper over the Rust client too | Not with grpc-js: its proxy comes from the process's environment, not from a channel, and it gives no access to the socket. Yes once it wraps the Rust client. | The same. |

So both ways are open to every client: to the Go and Java ones through their gRPC
library, and to the Rust one through its own transport, with the Python and Node clients
that wrap it. The Java client builds its channel with the generic builder today, and
would use Netty's for either. For Java, choosing the source port is
one call on the builder, where writing first is a channel of the client's own or the
detour through the proxy support. That weighs for steering by the kernel, the third row
of the first table, at least for the client that matters most.

**What a name written first does to HTTP.** The connection is not HTTP from its first
byte. It becomes an ordinary TLS or HTTP/2 connection once the server has read the name,
and between a client and a server that both know it, nothing else changes. On the way,
whatever only forwards bytes passes it, as it passes the PROXY protocol, which is built
the same way. Whatever reads HTTP or ends TLS itself refuses it: a proxy that speaks
HTTP/2, a load balancer that terminates TLS.

**Old and new clients on one port.** The first bytes tell them apart: an HTTP/2 preface
starts with `PRI`, a TLS handshake with a record of type 22, and the name with a marker
that is neither. So an old client is served as today, with nothing to configure. The
other direction needs care: a server that doesn't know the name takes it for broken
HTTP/2 and closes the connection. So a client writes one only when the assignments carry
the shard's core (D10), which only a server that hands connections over sets. And when
such a connection fails anyway, because of what stands in between, the client goes back
to the ordinary one. The worst case is always the hop.

**If the wire has to be HTTP from its first byte**, the name can't be written first. It
travels in the TLS handshake, or is read from the first request, or the kernel steers
the connection, which changes nothing on the wire at all.

## 13. Open questions

1. **A gRPC server on compio: answered** ([implementation plan](implementation-plan.md)
   §5). The transport is `h2` used directly (D44). The routing stands as written, but
   for how §8 holds a stream back: the transport reads its frames and keeps their window,
   where it was to stop reading them.
2. **What a hop costs: measured on two cores**
   ([implementation plan](implementation-plan.md) §5). One mailbox per core, and no
   spin before a core parks (§5). Connections aware of the shard's core stay in phase 4
   (D45). Still open, for phase 4: the hop through gRPC with more than two cores and on
   the benchmark's hardware, and whether a core should drain its mailbox more often.
3. **Should every core accept connections? Measured with an even load**
   ([implementation plan](implementation-plan.md) §5). The alternative is a few cores
   for connections and the rest for shards, which makes every request hop. Against two
   cores that each accept, with today's clients, a core that only accepted used less
   CPU per request, but by gathering the work of both on itself: one core that did
   everything used less again. Its median was 60–414 µs higher, its p99 tied or higher,
   and at the highest rate its core was 75% busy while the shards' core was 16–17%. So
   every core accepts, as §2 has it. Still open: a hot shard, whose core the alternative
   would spare TLS and HTTP/2.
4. **Placing by count.** The load of §6 counts the shards and their leaders, not what
   each one does: a busy leader counts as much as an idle one, and the shards of a start
   are placed before any of them leads. With no moves (D11), a bad placement lasts until a
   restart. Is the size of a shard on disk, known at startup, worth using?
5. **A core that is stuck.** Should the ctl slot ping every core through the
   queues, and report the server as not serving when one stops answering? The Go
   server has no such check, so it is a change of behaviour, and the coordinator would
   start an election for every shard of that server, including those on healthy cores.
6. **`SO_REUSEPORT` on macOS** doesn't spread connections as Linux does. Development
   there can use one acceptor that deals connections out to the cores.
7. **A limit on the streams of a connection.** The windows of §8 need one. The Go
   server has none: gRPC-go sets no limit by default, and Oxia doesn't set one. A
   client that reaches the limit waits for a stream to end before it opens another.
   What limit is high enough for every client, and what stream window does it leave,
   with a connection's window of 2 GiB at most?
8. **Pings more often than every 5 s: answered.** grpc-compio sends away a client that
   pings more often, with `ENHANCE_YOUR_CALM`, as the Go server does
   ([compatibility](4-compatibility.md) §1).
