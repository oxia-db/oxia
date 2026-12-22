# 3. Routing

> Part of the [Oxia in Rust design](README.md).
> Previous: [2. Architecture](2-architecture.md). Next: [4. Compatibility](4-compatibility.md).

How a gRPC request reaches the event loop that owns its shard, and how the answer gets
back. Everything here is a proposal except what D2, D6, D9, D10, D11, D44 and D45 fix.
What a hop costs was measured on two cores of a virtual machine, by a spike of phase 0
(§13).

The crates ([implementation plan](implementation-plan.md) §2): the router (§2, §3, §7), the
table of shards (§6) and the control thread are in `oxia-dataserver`. What a call is as it
crosses cores, its method (§3), its headers, its stream (§4, §8) and the queues (§5), is in
`oxia-stream`, which every side uses. A shard reads its calls through its end of the
stream: those of the clients and of the leaders in `oxia-dsdp`, the data plane, and those
of the coordinator in `oxia-dscp`, the control plane, which also serves the requests with
no shard (§9).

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
│  TLS, HTTP/2, gRPC framing        │ frames  │  protobuf decode              │
│  authentication, authority check  │ ──────▶ │  leader or follower logic     │
│ router                            │ ◀────── │  log, database, sessions      │
│  find the shard, find its core    │ frames  │  protobuf encode              │
└───────────────────────────────────┘         └───────────────────────────────┘
```

- **Transport**, on the core that accepted the connection: TLS, HTTP/2 with `h2` used
  directly (D44), gRPC's message framing, authentication, and the authority check that
  `validateAuthority` does today. It never decodes a request beyond finding its shard.
  It sets `TCP_NODELAY` and TCP keep-alive on every connection, as Go's sockets have by
  default: without `TCP_NODELAY`, a small answer waits for the client's delayed
  acknowledgement, about 40 ms on Linux.
- **Router**, on the same core: finds the shard of a stream when it opens (§3), finds
  the core that owns it (§6), and passes the stream's frames (§4).
- **Shard**, on its own core: decodes the request, executes it, encodes the response.
  Its entry takes frames, and knows nothing of HTTP/2 or gRPC, which is what lets a
  caller in the same process use it directly (§11).

Every core does both jobs: it accepts connections, with `SO_REUSEPORT`, and it runs
shards. When a stream's shard is on the core that accepted its connection, which
happens one time in as many as there are cores, the frames are pushed to a local queue
by the same code, and nothing crosses threads.

## 3. Finding the shard

The shard is found without decoding the request. Where it is, in `main` today:

| Service | RPC | Kind | The shard is in | Opens the shard if absent |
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

- **From a header**, the router has the shard as soon as the stream opens.
- **From a field**, it has to wait for the request message, which for these RPCs is the
  only one. It scans the top-level tags of the message for the field, skipping the
  others by their length, and decodes nothing else. A missing optional field is
  answered as Go answers it (§7).
- **The shard's core checks again.** After decoding the request, it compares the shard
  in it with its own. Protobuf doesn't promise that a writer emits fields in order, and
  a scan that stopped at the first match must not be what routes a write.

The public port serves `OxiaClient` under two names, `io.oxia.proto.v1.OxiaClient` and
the older `io.streamnative.oxia.proto.OxiaClient`, with the same handlers: the table of
methods has both. An unknown method, or a request message larger than the limit
(256 MiB, `MaxGrpcFrameSize`), is answered on the accepting core, as gRPC-go would.
gRPC-go decodes the request message before the handler: the router decodes the message
of a call that it refuses, and answers one that doesn't decode with `Internal` instead.

On the internal port, every call except `Handshake`, and `Check` and `Watch` of the health
service, carries the `instance-id` header, which is checked against the server's
`MANIFEST` before anything else but the request message. That check is the transport's
too, on the accepting core.

## 4. What crosses cores

Frames of a stream, in both directions:

| To the shard's core | |
|---|---|
| `Open` | The method, the request's metadata (term, namespace, the split headers), the deadline, and the caller's identity from authentication. |
| `Message` | One gRPC message, as the bytes that arrived. |
| `HalfClose` | The client finished sending. |
| `Cancel` | The client reset the stream, disconnected, or its deadline passed. |
| `Credit` | Room for more responses (§8). |

| To the accepting core | |
|---|---|
| `Message` | One response, already encoded. |
| `Close` | The status, its details and trailers. |
| `NotHere` | The core doesn't run the shard: the call comes back whole, its `Open` and its request (§6). |
| `Credit` | Room for more requests (§8). |

**Requests are decoded on the shard's core.** A message crosses as one reference-counted
buffer. The shard's core decodes it in place, so a value goes from the buffer the
network filled into the log entry and the database batch without a copy, on the core
that uses it, and the accepting core's time goes to connections only. Responses are
encoded on the shard's core for the same reason.

A stream's frames stay in order: in each direction they have one sender and go to one
core's inbox, which keeps each sender's order (§5).

The accepting core names the stream, with an id that it never uses again for that core.
Either side can end a stream while frames of the other are on their way: they find no
stream of that id, and are dropped.

## 5. The queues between cores

Each core has one inbox, a queue with many senders and one receiver. Every other core
and the control thread send to it, and one task on the core drains it and hands each
frame to the stream it belongs to, which is local state of that core. Only the answers
to the coordinator's calls don't come through it (§9). The spike of phase 0 measured it,
with two cores and with up to five senders
([implementation plan](implementation-plan.md) §5).

- **One wake for a burst.** A sender wakes the receiving core only when its drain task
  is parked. Under load the task rarely parks, so a batch of frames costs one wake or
  none. compio has no `MSG_RING`: one runtime wakes another through its eventfd. In the
  spike, a hop between idle cores cost a park and a wake on each side, 22–24 µs more
  CPU than a request served on its own core, where with 64 requests in flight it cost
  0.5–0.6 µs more, and a core parked once in a hundred requests.
- **No spin before parking.** A core that spins a while before it parks is quicker
  only for a frame that arrives during the spin. In the spike, a spin of 10 or 50 µs
  shortened a hop between requests 100 µs or 1 ms apart by 11% at most, and the longer
  one took about four times the CPU.
- **Not one queue per stream.** With one waker per stream, every response to a
  different stream could be a wake of its own.
- **Not one queue per pair of cores.** A queue for each ordered pair has one sender, so
  two senders never touch the same memory, which is how Seastar does it. An inbox has
  its senders meet at the queue's tail: a few atomic operations per frame, on cache lines
  that the sending cores pass around. With the two cores of the benchmark's data
  servers ([goals](1-goals.md) §2), the two designs are the same queue. With five cores
  sending to one, in the spike, the receiver's CPU per request rose about as much with a
  queue per sender as with the inbox. And the inbox is simpler: one queue and one waker
  per core, where the pairs grow with the square of the cores, and nothing to keep fair
  between senders. It also gives one order to what different threads send: a frame comes
  behind every one that led to it, whichever thread sent that. The table of shards
  counts on it (§6).
- **Not the HTTP/2 library's own handles.** A shard's core could be handed a stream's
  body and read it directly, if the library's handles can cross threads. But `h2` keeps
  the state of all the streams of a connection behind one mutex (`Arc<Mutex<Inner>>` in
  its `Streams`), which every shard core would take on every message, against the core
  that reads the socket. That is a contended lock on the data path, which this design
  exists to remove.
- **Bounded by credit, not by the queue.** A queue never refuses a frame. What bounds
  the frames in flight is each stream's credit (§8).
- **The queue is tokio's unbounded channel**, which needs none of tokio's runtime. It
  keeps the frames in blocks of 32 and gives the blocks read back to the senders, so a
  queue of up to 64 frames doesn't allocate once it is warm, and a longer one allocates
  a block for each 32 frames at most (D39). On a Mac, with 16 or 64 requests in flight
  from each of five cores to a sixth, a request and its answer took 95–162 ns through
  it, 181–255 ns through a vector behind a mutex, and 387–426 ns through the channel of
  `futures`, which allocates for each frame. From one core to another, with 64 in
  flight, the mutex was ahead, at 109–115 ns to 139–142 ns. But a core that the system
  stops while it holds the mutex stops every core that sends to the same inbox.

**A frame waits for the loop.** The drain task runs when the receiving core's loop comes
to it: compio takes the wakes from other threads once per round of its loop, and queues
them behind the tasks that are already waiting. The task takes at most 256 frames in a
row, and then leaves the core to the others. Under load, in the spike, a frame waited
26–31 µs in each inbox at the median, which fits that wait, though no run varied the
loop. Whether a core should drain its inbox more often is for phase 4.

## 6. The table of shards

Which core owns which shard. The Go server's equivalent is the shards director, a map
by shard id behind a read-write lock.

- **One owner.** The control thread owns the table. It is the only one that adds or
  removes an entry.
- **Copies.** Each core keeps its own copy, which the control thread updates with a
  message when an entry is added or removed. A lookup that hits the copy costs nothing
  shared. The core of a new shard hears of it before the others, so it runs the shard by
  the time one of them sends it a call.
- **Placement.** A shard gets its core when it is first opened in the process. As in
  the Go server, that is on the first RPC that opens it (the last column of §3), not at
  startup: a data server doesn't scan its disk, and learns its shards from the
  coordinator's calls. A standalone server opens its own at startup. The control thread
  picks the core with the fewest shards, the first one of them, and two requests that
  race for a new shard both get the one answer. The shard keeps that core until the
  process stops (D11), through every change of role: where the Go server closes a
  follower controller and builds a leader controller, the shard does the same on the core
  it already has ([architecture](2-architecture.md) §3.3).
- **Leaving.** A shard that was deleted, or that failed to open, leaves the table once it
  has closed its log and its database. Its core drops it, and tells the control thread,
  which removes the entry and tells the other cores. From then on, a call that opens the
  shard opens a new one, on any core.
- **Nothing persisted.** A shard's directories are its own, not a core's, so placement
  starts afresh at every start, and the number of cores can change between two runs.
- **Closing.** The shutdown of the server closes the table, as the Go server closes its
  director: it places no more shards, and closes the copy of each core, through its
  inbox, behind every shard that it placed there. From then on a call for any shard is
  refused with `ErrResourceUnavailable` (§7), and each core closes the shards that it
  runs, one at a time, which ends their calls.

**A copy can be behind, and that must never show.** The Go server deletes a shard's
controller on `DeleteShard`, and a later `NewTerm`, `BecomeLeader`, `Truncate` or
`Replicate` opens the same shard id again. Here the second opening may place it on
another core, while some core's copy still names the first. So:

1. **A hit is a hint.** The router sends the stream to the core its copy names.
2. **Only the control thread says no.** A core that receives a stream for a shard it
   doesn't run answers the router, not the client: it sends the call back (`NotHere`,
   §4), so the router keeps no copy of a call that it passes on. It comes back whole, as
   the router sends no request message before the shard grants credit for it (§8). The
   router then asks the control thread, which either names the core that runs the shard
   now, or says that no core does.
3. **A miss asks too.** A router whose copy has no entry asks the control thread
   before answering, and for an RPC that opens the shard, the control thread places it.
4. **Then the answer is Go's** (§7).

The control thread is asked only for shards that are new, gone or moved by a deletion,
never on the path of a request for a shard that is running.

**The order of the inboxes makes it right** (§5).

- An answer of the control thread names no core: it only has to arrive. It comes through
  the inbox of the core that asked, behind every change that the table had gone through
  when the control thread took the question. So by then the copy is as new as the
  question, and the router looks there again.
- A shard leaves the table before its core sends a call for it back. So the question
  that follows finds the table without it, and the router sends the call to the same core
  again only if the shard was opened there again.
- Each call asks for itself. If it waited for the answer to the question of an earlier
  call, the answer could be older than the call, and say that a shard isn't there which
  was opened before the call came.

**Any call can be the first.** A shard's core makes it when the control thread places it
there, before the call that opens it arrives. Another call can arrive earlier, and that
one may never do, when its client goes away meanwhile. So a shard that no call has opened
yet answers the others as the router does for a shard that no core runs.

## 7. Answers that don't reach a shard

They must be the ones the Go server gives, with the same codes and details
([compatibility](4-compatibility.md) §4):

| Case | What Go does | Where it is answered |
|---|---|---|
| A public request without its shard | `InvalidArgument`, "shard id is required" (`resolveLeader`). | The accepting core. |
| `WriteStream`, `Replicate` or `SendSnapshot` without their headers | The error of `ReadHeaderInt64` or `readHeader`. | The accepting core. |
| Authority validation is on, and the assignments haven't arrived | `ErrNotInitialized` (`validateAuthority`). | The accepting core, from its copy of the assignments (§9). |
| An authority that isn't allowed | `PermissionDenied`, "unexpected authority". | The accepting core. |
| A public request for a shard this server doesn't lead | `ErrNodeIsNotLeader`, with the leader that the assignments name as a hint (`resolveLeader`). | The accepting core when no core runs the shard, after asking the control thread. The shard's core when the shard is here as a follower. |
| A coordination request for a shard that isn't here in the role it needs | `ErrNodeIsNotLeader` from `GetLeader`, `ErrShardNotMember` from `GetFollower`, `ErrNodeIsNotMember` from `GetStatus` when the shard is in neither role, `ErrInvalidTerm` when a late request would close a leader of another term (`GetOrCreateFollower`). | The same. |
| The server is closing | `ErrResourceUnavailable`. | The accepting core. |

## 8. Flow control and the end of a stream

**Credit, in both directions, tied to HTTP/2's own windows.**

- **Requests.** The shard's core grants each stream a number of requests in flight. The
  router reads a stream's frames as they arrive. The window of the bytes of a message
  that the stream has credit for goes back to the client as they arrive, so a message
  larger than the window still arrives whole. The bytes past the credit wait in the
  router, and keep their window: HTTP/2's window fills, and the client waits, until the
  shard frees credit and the router passes the waiting messages on and gives their
  window back. The Go server already bounds a write stream this way, with
  `maxWriteStreamPendingWrites`, 1024: the credit of a `WriteStream` is that number, so
  the bound a client sees is the same.
- **Responses.** A scan or a notification stream must not outrun a slow client. The
  router grants credit as HTTP/2 lets it send, and the task that produces the responses
  on the shard's core waits for it, holding its snapshot or its position meanwhile, as
  a blocked `Send` does in Go. The credit is in bytes, and is grpc-go's: a stream starts
  with 64 KiB, and a message goes while some is left, however large it is. Counted in
  messages, a credit of one would have each small response between two cores wait for a
  round trip, and a larger one would let a scan have several batches of 2 MiB on their
  way to one client. The router grants the credit back by halves, so short responses
  bring none back: a unary call to another core costs three frames, the call with its
  request, the response, and the status. grpc-go gives the credit of each write back at
  once, so a client that doesn't read can hold the shard back up to 32 KiB sooner here.

**Why the router reads the frames.** Leaving them unread in `h2` would hold the client
back too, but since 0.4.16, `h2` counts the DATA frames of less than 256 bytes that wait
unread in it, each at 256 bytes less its size, and closes the whole connection, with
`ENHANCE_YOUR_CALM`, when they pass half the connection's window. A write is often a
few tens of bytes, so a stream's window holds thousands of them. In the spike, the
frames of one `WriteStream` of the Rust client, left unread, closed its connection at
windows of 1 MiB, with every other stream on it, and a frame that waited in `h2` took
about 290 bytes beyond its payload ([implementation plan](implementation-plan.md) §5).
Read into the router, a frame no longer counts, and costs its payload. hyper gives a
frame's window back as soon as it hands the frame over, so it can hold a stream back
only by not reading it: that is why the transport is `h2` (D44).

**The windows.** A stream that waits keeps its window's worth of the connection's
window. So the connection's window is at least the streams a connection may have open
times a stream's window, or a few streams that wait would hold back every other shard
on the connection. That needs a limit on the streams of a connection, which the Go
server doesn't set (§13). Until then, the transport keeps `h2`'s windows, 65,535 bytes
for a stream and as much for the connection, so one stream that waits holds back the
others of its connection.

**Ending.**

- **The client goes away.** A reset, a disconnection or an expired deadline becomes
  `Cancel`, and the shard's core stops the work of that stream. The deadline travels in
  `Open`, so the shard's core can also refuse work that is already too late. The
  transport keeps the deadline's timer: `h2` doesn't read `grpc-timeout`.
- **A connection goes quiet.** The transport pings a connection that has been idle for
  two hours, and closes it when the answer doesn't come within 20 seconds, as gRPC-go's
  server does by default. `h2` answers the client's pings, but sends none of its own.
- **The shard goes away.** When a shard stops leading or closes, its core answers every
  open stream and every frame still queued for it. A write stream gets
  `ErrNodeIsNotLeader`, which clients retry, as `WriteStream` does today when the
  leader's context ends.
- **The connection's core is slow or the shard's is.** Neither blocks the other: the
  first shows as unused response credit, the second as unused request credit.

## 9. Requests with no shard

| RPC | Where it is served |
|---|---|
| `PushShardAssignments` | The control thread: the stream crosses to it from the core that accepted it (below). It decodes each update and sends it to every core: they share the one version. |
| `GetShardAssignments` | The accepting core, from its copy of the assignments, with a task per client stream that sends each new version. Nothing hops. |
| The authority check, and the leader hint | The same copy. |
| `Handshake` | The control thread, which owns the server's `MANIFEST`: the call crosses to it. |
| `GetInfo` | The control thread, as the coordinator's other calls for no shard: the call crosses to it. The features are the binary's. |
| `grpc.health.v1` | The accepting core, from its copy of the assignments. |

**The updates get one order.** A coordinator that was deposed and doesn't know it yet
can push while the new one does, each through a core of its own. The control thread takes
one update at a time and sends it to every core, so they all end up with the same
assignments. In the Go server, the dispatcher's lock does it.

**A core can be behind.** As in the Go server, no answer tells the coordinator that an
update was applied. Until a core reads it in its inbox, the core answers as the Go server
does before it applies one: with `ErrNotInitialized` before the first, with the leader of
the version before as the hint, and with `PermissionDenied` for an authority that only the
new version allows. A client of `GetShardAssignments` gets the version before, then the
new one.

**A handshake is answered once every core has the id.** The calls that follow carry it,
those of the coordinator and those of the leaders on other servers. Any core may accept
them, and one without the id would refuse them. So the control thread writes the
`MANIFEST`, then tells each core and waits for it. That happens once in the life of a
server.

**The coordinator's calls cross to the control thread.** The internal port serves the
coordinator and the leaders of other servers alike, for Go's compatibility, so every core
accepts them. Each core is a slot of grpc-compio, and the control thread the only slot of
a group of its own. The internal port's server on each core is one end of a grpc-compio
`Bridge`, and a server on the control thread, on a port of the loopback that no client
connects to, the other: as a call to `PushShardAssignments`, `Handshake` or `GetInfo` opens,
the core's router sends it across, unread, and the control thread's server checks it as a core
does (the instance id, the authentication, its metrics) and serves it. Every other call of
the internal port, the health service's too, runs on the core that accepted it. grpc-compio
routes on the headers alone, so the calls for a shard keep the hop of §4 to §6.

**These requests have a task of their own** on the control thread, apart from that of the
table (§6), so the write of the `MANIFEST` holds back no question about a shard. It takes
one request at a time, and its answers go straight to the call that waits. A handshake
that the coordinator gives up on still binds every core. The control thread keeps a copy
of the id too, which it sets before it tells the cores, for the calls that cross to it.

**The close of the server ends the streams** of the clients, and that of the coordinator,
which never ends it: with `OK`, as in the Go server.

What health reports stays what the Go server reports
([compatibility](4-compatibility.md) §4): the default service serves from the start,
`oxia-readiness` serves from the first assignments, and only a shutdown turns them off.
Nothing keeps these statuses: a core tells them from its copy of the assignments, which
learns of the first ones, and of the close. Nothing in the Go server makes it unhealthy
from inside. With one loop per shard, a loop that is stuck stops every shard it owns
while the other cores go on answering health checks, so §13 asks whether the control
thread should ping the cores.

## 10. Connections that a shard opens

A leader replicates to its followers from its own core. Each core keeps its own
connections to the peers it replicates to, so a leader's `Replicate` and `SendSnapshot`
streams are written and read by the shard's core with no hop on the sending side. A
server opens at most one connection per core to each peer, where the Go server opens
one. On the receiving side they are streams like any other (§3).

## 11. A caller in the same process

The entry into a shard is the frame interface of §4, behind a handle that is `Send`
(D9). The gRPC transport is one user of it. A host process that embeds Oxia is another:
its client asks the router for a shard's handle and exchanges the same frames, with
messages it encodes itself or, later, typed requests that skip the encoding. Nothing
between the router and the shard is a process global or a thread-local, so two servers
in one process don't see each other ([architecture](2-architecture.md) §6).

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
| One port, and a handoff | The accepting core reads only what names the target, without consuming it, and passes the socket to the target core through its inbox. That core starts TLS and HTTP/2 on it. | One handoff per connection. With TLS the name can travel in the first message of the handshake. Without TLS, HTTP/2 has no place for it before the first request, whose headers would have to be decoded by hand. |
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
and sends it to the named core through that core's inbox (§5). A name
it can't use, for a core that doesn't exist or its own, costs nothing: it keeps the
connection. Three places the name could be:

| | How | What it asks |
|---|---|---|
| Before everything | The client writes a few bytes naming the core as soon as it connects, before TLS and before HTTP/2. | The least of the server: nothing is decoded, and TLS starts on the core that keeps the connection. Of a client, a way to write first, which not every gRPC library has (below). |
| In the TLS handshake | The server name the client asks for. | Only with TLS, and certificates that cover a name per core. |
| In the first request | The accepting core decodes the first HTTP/2 frames by hand, finds the request's shard as the router does (§3), and hands over the socket with the bytes it read. | Nothing of a client but one connection per core. Of the server, an HTTP/2 and header decoder of its own, and with TLS a session that has to move with the socket. |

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
   for how §8 holds a stream back: the router reads its frames and keeps their window,
   where it was to stop reading them.
2. **What a hop costs: measured on two cores**
   ([implementation plan](implementation-plan.md) §5). One inbox per core, and no spin
   before a core parks (§5). Connections aware of the shard's core stay in phase 4
   (D45). Still open, for phase 4: the hop through gRPC with more than two cores and on
   the benchmark's hardware, and whether a core should drain its inbox more often.
3. **Should every core accept connections? Measured with an even load**
   ([implementation plan](implementation-plan.md) §5). The alternative is a few cores
   for connections and the rest for shards, which makes every request hop. Against two
   cores that each accept, with today's clients, a core that only accepted used less
   CPU per request, but by gathering the work of both on itself: one core that did
   everything used less again. Its median was 60–414 µs higher, its p99 tied or higher,
   and at the highest rate its core was 75% busy while the shards' core was 16–17%. So
   every core accepts, as §2 has it. Still open: a hot shard, whose core the alternative
   would spare TLS and HTTP/2.
4. **Placing by count.** The core with the fewest shards is not the core with the least
   load. With no moves (D11), a bad placement lasts until a restart. Is the size of a
   shard on disk, known at startup, worth using?
5. **A core that is stuck.** Should the control thread ping every core through the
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
8. **Pings more often than every 5 s.** The Go server sends away a client that pings
   more often ([compatibility](4-compatibility.md) §1). `h2` answers pings on its own
   and, as read in 0.4.21 and not tried, doesn't tell the transport of them, so the
   transport doesn't do the same. Does it have to, when no client of Oxia pings that
   often?
