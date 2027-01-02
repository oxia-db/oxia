# 6. The coordinator and the rest

> Part of the [Oxia in Rust design](README.md).
> Previous: [5. Testing](5-testing.md). Next: [Implementation plan](implementation-plan.md).

When the first release is out, everything is in Rust (D18). So the coordinator and the
rest of the `oxia` binary are converted before it, by the same approach as the data
server: the same behaviour, the same stored formats, a switch in place in both
directions, every test ported, every failure testable. Its code differs from the data
server's in one way: it has no data path, so it favours simplicity and readability over
performance (D40).

This document has two parts. The coordinator is built: §2 and §3 say what it does and what
stays the same, and §5 how it is made. `oxia-rs coordinator` runs it, on files and on
Kubernetes. The raft provider (§4) and the rest of the binary (§6) are preliminary
research: there, everything that is neither a description of the Go code nor a decision of
the [README](README.md) is a proposal, and §8 holds the questions still open. The Go code
is `main` at `a804a440`.

## 1. What there is

| | Source lines | Test lines | Tests |
|---|---|---|---|
| `oxiad/coordinator` | 14,900 | 24,936 | 653 |
| of which the shard and data server controllers | 4,369 | 11,063 | 218 |
| the metadata and its providers | 2,993 | 3,948 | 135 |
| the scheduler | 2,605 | 2,911 | 111 |
| the RPC provider and its scripted fake | 1,513 | 403 | 15 |
| the runtime, the reconciler, actions, options | 2,427 | 4,462 | 109 |
| the coordinator itself and the management server | 993 | 2,149 | 65 |
| `cmd`, the whole `oxia` binary | 6,822 | 8,986 | 342 |
| `tests/coordinator`, `control`, `assignments`, `scheduler` | | | 62 |

The coordinator is three quarters of the data server's size, and of another kind: it
has no data path and no storage engine. What it has instead is a protocol it drives
against the data servers, two documents it keeps, and three ways to keep them.

## 2. What the coordinator does

One coordinator is active at a time, and the others stand by. The components are Go's; those of
the Rust one are in §5.

| Component | What it does |
|---|---|
| Metadata | Two versioned documents, the cluster configuration and the cluster status, each read and written whole through a provider, with a compare-and-swap on the version. |
| Runtime | Owns the controllers, computes the shard assignments, runs the actions the scheduler asks for. |
| Shard controller, one per shard | An event loop with mailboxes. It runs the election of the shard's leader, changes of its ensemble, its deletion. |
| Election | Fences a quorum with `NewTerm`, picks the member with the highest head entry, records it, sends `BecomeLeader`, then brings in the members that missed the fence with `AddFollower`, and reports when the ensemble has caught up. |
| Split controller, one per split | Bootstrap, catch-up, cutover, finalize, with a point of no return, and an abort before it. |
| Data server controller, one per data server | Health by a watch and a periodic check, the handshake that binds a data server to the cluster, the stream that pushes the assignments, and the drain of a server that leaves. |
| Scheduler | Rounds that plan one kind of move at a time: replace a replica, transfer a leader, split a shard. The planner is a pure function of what the collector gathered. |
| Reconciler | Applies a change of the configuration: data servers added and drained, namespaces created and deleted. |
| Management server | The `OxiaAdmin` API. Its writes change the configuration, and the reconciler applies them. |

It serves `OxiaAdmin` and health on the public port, 6651, health on the internal port,
6649, and metrics on 8080. A standby serves the same, and answers every admin call with
a redirect to the leader.

## 3. What has to stay the same

A Rust coordinator takes over what a Go one left, and a Go one takes it back (D4).

### 3.1 The two documents

`ClusterStatus` and `ClusterConfiguration`, of `common/proto/metadata.proto`. The
status is written by the active coordinator only. The configuration is written by
operators, and by the coordinator on behalf of the admin API.

**They are not written and read the same way**, and the encoding depends on the
provider (`oxiad/common/metadata/codec`):

| | Written as | Read as |
|---|---|---|
| File, ConfigMap | YAML, by `yaml.v3` over the generated Go structs: lowerCamel keys, four spaces of indent, enums as integers, 64-bit integers as numbers. | YAML converted to JSON by a YAML 1.1 library, then protobuf's JSON reader, ignoring unknown fields. So it accepts YAML or JSON, either naming of the fields, enums by number or name. |
| Raft | protobuf's JSON: lowerCamel keys, enums as names, 64-bit integers as strings. | The same JSON reader. |

What follows for the Rust coordinator:

- **It reads everything the Go reader reads, as the same values.** That is more than
  what the Go coordinator writes: an operator's configuration can be any YAML that the
  Go reader accepts. The reader follows YAML 1.1, where an unquoted `yes`, `no`, `on`
  or `off` is a boolean and `012` is ten, so the Rust reader follows it too.
- **It may read more** (D30). In a field that is a string, such a value is an error in
  Go, and the Go coordinator stops on a document it can't decode. The Rust reader
  doesn't have to reject exactly what Go rejects. One consequence: a hand-written
  configuration that only the Rust reader accepts stops a Go coordinator after a
  downgrade, until it is corrected.
- **It writes what the Go reader reads back as the same document** (D30). A string that
  YAML 1.1 would take for something else has to be quoted, as `yaml.v3` quotes it.
- **Bytes need not match.** Nothing compares the documents byte for byte, and
  protobuf's JSON writer already varies its spacing from one build to another.
- **A field one side doesn't know is lost.** The reader drops unknown fields, and the
  next write of the document is without them. This is true between two Go versions
  today, and it is why where a shard runs (D10) is better kept out of the stored
  status ([routing](3-routing.md) §12).
- **An enum value one side doesn't know** is kept by the file and ConfigMap encodings,
  which store its number, and becomes zero through raft's, which stores its name.

**How `oxia-coord-metadata` does it.**

- **It reads** the events of serde-saphyr's parser, and resolves the scalars itself, by
  Go's rules: serde-saphyr's own are close, but take `12e4567` for an infinite float,
  which Go writes without quotes, being a string to it. protobuf's JSON mapping does the
  rest. An empty document is an error, as in Go.
- **It writes** the ids of the shards, the 64-bit integers and the enums as numbers, as
  Go does: the releases before 0.18 read nothing else, and a cluster may go back to one.
  The order of the fields of the status is alphabetical.
- **Golden files** hold both sides to each other. Go's codec tests write what Go writes,
  and what Go reads from some 280 documents, in `oxiad/common/metadata/codec/testdata`.
  The Rust tests read those, and write their own in
  `crates/oxia-coord/oxia-coord-metadata/testdata/document`, which Go's
  `TestDocumentsFromRust` reads.
- **What Go accepts and it doesn't read the same**, none of which a coordinator writes: a
  `!!binary` scalar is refused, and so is a `-` alone inside `{}`; `0b-1` is a string;
  an enum of the status can't be a float, such as `1.0`; and a key such
  as `.Inf` keeps its spelling, where Go makes it `.inf`.

### 3.2 The three providers

| | Where | Version | Who is active |
|---|---|---|---|
| File | `cluster.yaml` and `cluster-status.json` in a directory. The second holds YAML, despite its name. | A counter in memory. A write is a plain overwrite of the file, with no temporary file, rename or sync. | Whoever holds an exclusive `flock` on the status file. |
| ConfigMap | The ConfigMaps `oxia-cluster-config`, key `config.yaml`, and `oxia-cluster-status`, key `status`. | The object's `resourceVersion`. A write is a create, or a server-side apply with the field manager `oxia-coordinator`. | Whoever holds a Lease named after the status ConfigMap, by client-go's leader election: 15 s lease, 10 s renew deadline, 2 s retry. |
| Raft | A hashicorp/raft node per coordinator, under `<dataDir>/<address>/`. | A counter in the replicated state. | The raft leader. |

A fourth, in memory, is for tests and Maelstrom.

- **File.** Simple to match, and the lock is the same kind on both sides, an `flock`,
  so a Go and a Rust coordinator exclude each other on one directory. It is why a write
  can't put a new file in place by a rename: nobody would have locked that one. Go's plain
  overwrite loses the document if a crash cuts it.
  - **The copy.** The Rust provider writes and syncs a copy beside the file first,
    `.cluster-status.json.storing`, and removes it once the file is written and synced. The
    next Rust coordinator that leads finds a copy only if a store was cut. It writes the
    file again from it if the file has only the beginning of the copy, or can't be read, as
    with the zeros that some file systems leave after a crash of the machine. Any other
    document is kept.
  - **A Go coordinator doesn't look at the copy.** If it is the first to lead after a store
    of a Rust one was cut, it finds what the crash left, as after a crash of a Go one: an
    empty file, which it takes for a new cluster, or one that it can't read, on which it
    stops, or a beginning that it takes for the whole. So after a crash, let a Rust
    coordinator lead once before going back to Go, or, if there is a copy, put it in the
    place of the file while no coordinator runs.
  - **The configuration** is stored the same way, with `.cluster.yaml.storing`, so the
    coordinator has to be able to write in its directory, and not only the file. If a store
    is cut while an operator saves a configuration that can't be read, the coordinator goes
    back to the one of that store.
  - **The version** changes with the content, whoever wrote it, so a store never writes over
    what an operator did since.
- **ConfigMap.** The calls are few: get, create, apply and watch one ConfigMap, and get,
  create and update one Lease. The Rust coordinator makes them as plain HTTP calls, to
  start with (D29, §5.8). The Lease has to be taken and renewed by client-go's rules,
  so that a Go standby and a Rust coordinator, or the reverse, never both think they
  are active during an upgrade.
- **Raft.** This is the hard one, and §4 is about it.

A Go coordinator that loses its Lease or its raft leadership exits, so that it can't act
on stale state, and so does one that can't read a document. The Rust one goes on as a
standby: it ends the elections and the calls of what it managed, then waits for the
leadership again, and a document that can't be read is tried again until someone repairs
it. Its ports, its health and its metrics serve meanwhile.

What a coordinator that led still has on its way can't change the status any more once
another one leads: that one stores the status before anything else, also as it is, and
the store on its way is for the version before. On Kubernetes, where a store that changes
nothing keeps the version, the status has an annotation with the leadership that stored
it. A coordinator that loads the status first can still store it, such as one of Go that
hasn't heard yet that it lost its Lease (oxia#2536). The one that leads finds it out with
its next store, which fails: it closes the cluster, and starts another one from what is
stored, which verifies every shard.

### 3.3 The wire

- **To the data servers**: the client side of `OxiaCoordination`, with the `instance-id`
  header on every call, and gRPC health with its watch.
- **To admins**: `OxiaAdmin`, with the redirect of a standby: `ABORTED`,
  `NODE_IS_NOT_LEADER`, and the leader's address under `coordinator-leader`.
- **The configuration of the process**: the same YAML keys and flags, those since Oxia
  0.17 only. The coordinator refuses to start on a key from before: `server.admin`,
  `cluster.configPath`, `metadata.kubernetes.configMapName` and `metadata.file.path`, with
  an error that names those that replace it. Nor does it have the flags `--conf`,
  `--cconfig` and `--admin-addr`. They are in use: the Helm chart starts the coordinator
  with `--cconfig=configmap:…`, and sets `server.admin` and `configMapName`, and the Rust
  client's own tests start one with `--conf`. All have to change first, which they can
  under a Go coordinator, since 0.17.
- **The status file of Oxia 0.16 or before** is refused too, where Go reads it as that of
  a new cluster. Its `ConfigMap` is read, by both.
- **Metrics**: the same names, `oxia_coordinator_is_leader` among them.

### 3.4 Behaviour

What the ported tests define (D5). Some things worth knowing beforehand:

- **The protocol is the one the data server tests already exercise** from the other
  side, and the one `tlaplus/OxiaReplication.tla` models: the election, the fencing of
  both ensembles in a change, late followers.
- **Some choices are left to chance in Go**: the leader among members with equal heads,
  and the order of the assignments within a namespace, follow the iteration order of a
  Go map. The Rust coordinator can't reproduce a random order and doesn't need to: any
  order was already possible. It picks a fixed one, which is what makes its runs
  replay (D12). For the leader, that goes by the id of the shard. After one that didn't get
  to lead, it is the next of these members: that one may reach a member that the last one
  didn't, and whose log it has to cut before it leads.
- **Its periods are part of how a cluster behaves**: health every 2 s with three
  failures to declare a server down, 30 s for an RPC, a 100 ms grace after a quorum is
  fenced, a scheduler round every 30 s, 5 minutes for a split.
- **A data server that was down takes no leader back for 5 minutes**, unless an election after a
  failure chooses it. One that fails its health checks under load would get that load back with
  its leaders, and fail again.
- **A leader isn't moved while a member of its shard catches up**: only a member that has every
  entry can be elected, and the election would stop the copy to one that hasn't. After a move
  that failed, the leader stays for `loadBalancer.quarantineTime`, 5 minutes by default.
- **A data server that restarts at once** can answer its next probe, and leads nothing any
  more. So once it answers again after its health watch broke, or after a probe failed, each
  shard that it leads asks it for its status, and elects if it doesn't lead the term that is
  stored. Go's coordinator doesn't yet: the shard stays without a leader.
- **A data server that is back can be elected before its next health check**, at most about a
  minute later, and fail before that. So after each further check that fails, each shard that
  it leads asks it, and elects if it doesn't answer that it leads. One that is only overloaded
  answers, and keeps its shards. Go's coordinator doesn't yet: the shard stays without a
  leader.
- **The deletion of a shard starts with its leader.** A leader opens its stream again to a member
  that is deleted before it, which creates an empty copy there, and nothing in the status tells of
  it any more. Go's coordinator doesn't yet: it deletes the members in the order of the status.
- **A split takes Go's steps**, and either coordinator goes on with what the other one
  stored. The steps and what ends each of them are in the docs of
  `oxia-coord-ctl/src/shard/split`. Some things differ from Go, by design:
  - The controller of the parent drives it, and there is no split controller. The
    children get controllers of their own once the split has ended, so none has to wait
    for that.
  - The parent is never unfrozen. A split that can't pass the point of no return ends the
    freeze with an election of the parent, whose new leader isn't frozen. Go's leader
    takes writes again when it is told to, which a coordinator that doesn't lead any more
    could still do, after the next one has frozen it.
  - One coordinator only empties the members of the children in a term of the parent:
    another one elects the parent first.
  - Once a term of the parent has passed, the split needs every member of the children
    emptied before it starts over, and not a majority: one that is down could come back with
    entries that the parent never committed. A split that Go began needs them all too.
  - **No split while Go and Rust coordinators run side by side**, as during an upgrade. Go's
    split starts over with a majority, and doesn't store which members it left out. A Rust
    coordinator that takes over after that can't tell, and may have the one that was down
    lead the child, with such entries.
  - The children are elected once they have taken the place of the parent, as any shard,
    where Go's split elects them before that. Their data is safe by then: a majority of
    each child has all of it.
  - The copies of the children of a split that is given up are deleted, where Go leaves
    them on the data servers. A data server that is down then keeps its copies: nothing
    in the status tells of them any more.

## 4. Raft

The raft provider is hashicorp/raft v1.7.3, used as a library:

| | |
|---|---|
| Between coordinators | hashicorp's TCP transport: a type byte, then a msgpack structure for each of append entries, request vote, pre-vote, install snapshot and timeout now. Protocol version 3. |
| Log and votes | A Pebble store, opened through the data server's `kvstore` package, under `store/raft/shard-0`. A log entry is the key `log-%020d` and the JSON of hashicorp's `Log` structure. |
| Snapshots | hashicorp's file store: a directory per snapshot, with `meta.json` and `state.bin`. |
| What is replicated | A JSON command: the document's key, its new content, the version expected. |
| Membership | Set once at bootstrap, from `bootstrapNodes`. Nothing adds or removes a member afterwards. |

### 4.1 The same files, another wire

The Rust provider keeps the files and changes the wire (D19):

- **The files stay.** A Rust raft library runs on a store that reads and writes the Go
  node's log, votes and snapshots as they are (§4.3). A node keeps its identity and its
  state when it changes implementation.
- **The wire is new.** The Rust coordinators speak a protocol of their own to each
  other (§4.4), not hashicorp's. This is the one place where compatibility is broken
  (D4), and it is broken on the wire only.
- **A Go and a Rust coordinator never form one group.** The coordinators are still
  replaced one at a time, by reasoning that a test has yet to confirm (§4.3).

The Helm chart configures the ConfigMap provider, so raft is for clusters outside
Kubernetes.

### 4.2 The library

The provider is built on tikv's `raft` (D19):

| | |
|---|---|
| What it is | The consensus core alone, ported from etcd's, and the one TiKV runs on. The caller supplies the storage, the transport and the loop that drives it. |
| Runtime | None. It has no thread, timer or I/O: the caller calls `tick` and `step`. So time is the simulation's ticks, and a run replays (D12). |
| What it wants stored | Entries, and a hard state of term, vote and commit index. Node ids are 64-bit integers. The storage is the caller's to write, so its format stays the Go node's. |

To check there: whether its randomized election timeout can be seeded.

### 4.3 Keeping the files

What a Go node keeps, and what a Rust store over the same files does with it:

| On disk | A Rust store |
|---|---|
| The log: `log-%020d`, the JSON of hashicorp's `Log`, of the types command, no-op, barrier and configuration. | Writes commands and no-ops, in that JSON. Reads a barrier as a no-op: the Go coordinator writes one when it becomes active, and the Rust one doesn't need to. |
| The configuration entry that the bootstrap writes, in msgpack. | Reads it for the members, and writes the same entry when it bootstraps a new group. Membership never changes afterwards, in Go or here, so no other is written. |
| Three keys: `CurrentTerm`, `LastVoteTerm`, `LastVoteCand`. | The term and the vote of the hard state. The candidate is an address in Go and an integer id in the library. A node's id is the rank of its address among the sorted addresses of the stored membership, counted from one, since the library keeps zero for no node. It comes from what is stored and not from `bootstrapNodes`, which Go reads only when a node has no state: a restart with a reordered list, or with none, must not change who a node is. A vote is written back as the address. |
| No commit index: hashicorp keeps it in memory. | Starts from the last snapshot's index, as a Go node does. |
| Snapshots: `meta.json` with its checksum, and `state.bin`, the two documents. | The same. |

**Replacing the coordinators one at a time still works**, by this reasoning, which a
test has to confirm before anything relies on it:

1. The first node restarts as Rust. It can't talk to the two Go nodes, which still have
   a majority and go on.
2. The second node restarts as Rust. The Go side has one node left and no majority. The
   Rust side has two, and elects a leader by raft's own rule: a node votes only for a
   candidate whose log is at least as up to date as its own. Every committed entry is
   on two of the three nodes, so on at least one of these two, and the one whose log is
   behind doesn't get the other's vote. So the winner holds everything committed,
   whichever of the two it is. It need not be the second node: an entry committed on
   the first and third nodes just before step 1, which the second had not received,
   is kept because the first one wins.
3. The third node restarts and catches up.

That is raft's argument for any new leader, and it carries across the switch because
the log, the term and the vote are the ones the Go node left (the table above). At any
moment at most one implementation has a majority, because a node is one or the other.
The coordinators are without a leader between the stop of step 2 and the Rust election,
which is what a failover of the leader costs today. A downgrade is the same steps in
reverse. It rests on three things: a node keeps its address and its directory across
the switch; the two never run on one directory together, which is the lock of
[compatibility](4-compatibility.md) §5 again, for the log's store; and a node of one
implementation refuses the other's connections cleanly (§4.4).

### 4.4 The transport

The wire between coordinators is new, since no Go coordinator ever speaks it, and it is
a gRPC service (D19):

- **What it carries.** The library's messages are protobuf already. A stream between
  two coordinators carries them in order, each in an envelope with the cluster's
  instance id and the two nodes, so that a coordinator of another cluster, or one
  that took a node's address, is refused.
- **On the shared `rpc` module**, like every other service: the same TLS and
  authentication options as the coordinator's other ports, which hashicorp's transport,
  plain TCP, doesn't have, and the same network seam, so the simulation delays and cuts
  it like any connection.
- **On the node's own address**, `metadata.raft.address`, which is also its identity.
  A Go node that receives an HTTP/2 preface there closes the connection, and a Rust
  node that receives hashicorp's bytes does too, which is the clean refusal that §4.3
  needs.
- **Snapshots** go as one message: the state is two small documents.
- **In `common/proto`**, as a new service. It is an addition, so the breaking-change
  check has nothing to say about it.

## 5. How it is built

### 5.1 The crates

In `crates/oxia-coord/`:

| Crate | What it has |
|---|---|
| `oxia-coord-metadata` | The two documents, their encoding (§3.1), `Metadata`, which reads and changes them, and the providers that keep them, behind the trait `MetadataProvider`: files, Kubernetes and memory. |
| `oxia-coord-balancer` | Where a new shard goes, and which moves even the shards out. It is pure: it reads a snapshot of the cluster, and says what to do. |
| `oxia-coord-config` | The configuration of a coordinator: the keys of its file, their defaults and their checks, and how a coordinator follows its file. |
| `oxia-coord-ctl` | The core: the cluster that the coordinator manages while it leads, with a controller for each shard, its elections and splits, and for each data server, the rounds that even the shards out, and the calls to the data servers. |
| `oxia-coord-reconciler` | The reconciler, as Go's `reconciler` beside its runtime: it applies the configuration to the cluster as the coordinator starts to lead, then on each change, through the public methods of `Cluster`. |
| `oxia-coord-slot` | The slot of the coordinator (§5.2), its two ports and what serves on them: the admin and health services, and the leadership, which makes the cluster and its reconciler while the coordinator leads, and closes the reconciler first. |
| `oxia-coord-server` | `Coordinator`, from its configuration to the close of its slot, with the provider of the metadata that its configuration names. |

The dependencies go one way. `oxia-coord-config`, `oxia-coord-metadata` and
`oxia-coord-balancer` use none of the others. `oxia-coord-ctl` is on the last two, and
`oxia-coord-reconciler` on `oxia-coord-ctl`. `oxia-coord-slot` is on both of these and on the
configuration, and `oxia-coord-server` is on top, as `oxia-ds-slot` and `oxia-ds-server` are for the
data server.

`Coordinator` has the life of the data server's `DataServer`, by the same trait,
`Lifecycle`: it is made from a context and a configuration, its `bootstrap` lasts until
the context ends, and its `close` returns once nothing of it runs. It is a library, which
a host can embed (D3), and it never ends its host.

### 5.2 One slot

The whole coordinator is one slot of grpc-compio's (D55): one thread with one compio
runtime, which serves the two ports and does all the rest. It has no data path, so
thread-per-core gives it nothing, and on one thread nothing needs a lock to be read. A
call of an admin finds the cluster by a method call.

What that thread costs was measured, on one core:

| | 1,000 shards, 51 data servers | 10,000 shards, 51 data servers |
|---|---|---|
| Read the status and the configuration | 0.2 ms | 2.9 ms |
| Plan a round of moves | 0.65 ms | 7.4 ms |
| Make the assignments, once per turn in which a leader is elected | 0.24 ms | 12.9 ms |

### 5.3 Who leads

`Leadership` has the only loop at the top, `lead`: it waits for the leadership, runs the
`Cluster` for as long as it lasts, closes it, and waits again. The ports serve before
that, so a standby answers its probes, and sends the admins to the leader.

- **A leadership that is lost doesn't end the process** (D56), as it does in Go. The
  `Cluster` closes first: no call and no election of it runs once the coordinator waits
  for the Lease again. What it still has to store is refused, by the check of the
  leadership before each store and by the version of the document after it.
- **A document that can't be read doesn't either** (D56). Go panics on one, so a bad edit
  of the configuration stops the leader, then the next one, and so on. Here the leader
  keeps the last configuration that it could read. While the stored one can't be read, it
  elects, and watches the data servers, and does nothing that adds or removes: no
  reconcile, no rebalancing, no change by an admin. The last one that it could read may be
  older than what was stored before the broken edit, and lack a namespace that was just
  added.
- **A coordinator that never had a configuration doesn't ask for the leadership**, such as
  one that starts while the stored one is broken. It would keep the Lease from the
  standbys, which have the last good one.
- **A configuration that is gone, with namespaces in the status**, is an error too: an
  empty one would delete them.

### 5.4 The documents

`Metadata` gives snapshots of the two documents, which a change replaces and never
modifies. A change of the status is a function on it, which runs at once, on what the
changes before it left.

**The stores of the status are grouped** (D57). One is under way at a time, and the
changes that come meanwhile go together in the next one. Each election makes two changes
(the term, then the leader), and each store writes the whole document, which is about
750 KiB for 1,000 shards. Go writes one store per change. The caller of a change hears
once it is stored, so nothing is sent to a data server before what it relies on is.

After a store that failed, which may have been applied all the same, the document is
loaded again.

### 5.5 No event loop

Nothing in the coordinator has an event loop, not even a shard (D58). Go's shard
controller is one, with mailboxes. Here a `ShardController` is an object with a method for
each change of the shard, an election, a new member, another leader, a split and the
deletion, and what the shard is, is in the stored status.

- **The changes of one shard take turns**, through a fair async lock, in the order in
  which they came. Each looks at the status as it is by then: another one may have elected
  a leader already. The shards don't wait for each other.
- **There are three async locks**, each for something that waits in the middle and must
  not run twice at once: the load of the status, the read, check and store of the
  configuration, and the changes of one shard. Everything else is on one thread, and needs
  none.
- **What waits for the network or the clock is a worker**, named for what it does, which
  its owner tracks, cancels and waits for, by the rules of the data server (D53). A child
  never cancels its parent.

| Owner | Workers |
|---|---|
| The slot | `lead`, and `watch_config` for the file of the process's configuration |
| `Metadata` | `follow_config`, `store_changes`; its provider on Kubernetes, `renew_lease` and `watch_config` |
| `Cluster` | `publish_assignments`, `rebalance` |
| `Reconciler` | `reconcile_changes`, which waits until the controllers of its cluster have started |
| `DataServerController` | `watch_health`, `ping_health`, the push of the assignments, `finish_drain` |
| `ShardController` | `run_periodic_tasks`, `retry_election`, and those of a term, which end with it: they add the members that missed the fence, and wait until all have caught up |

### 5.6 The splits

A split is a change of its parent shard, which the `ShardController` of the parent makes
(D58). Go has a controller of its own for it, which changes the same shard beside the
shard's, so each has to look out for the other.

- **Each step takes the turn of the parent**, like an election, and looks at the status as
  it is by then. So the parent can elect a leader between two steps, and the split goes on
  from the new term.
- **The parent owns its two children** until the split ends. Only then does the `Cluster`
  make a controller for each, which has nothing to wait for. Two whose parent is gone get theirs
  as the coordinator starts to lead, and are deleted: Go's leaves them behind when it deletes a
  namespace in the middle of a split (oxia#2359).
- **What the status stores of a split is as Go stores it**, so that a coordinator of
  either language goes on with a split that the other one started.
- **The writes to the parent wait** from the freeze until a child leads: 0.1 to 0.6 s in
  the runs of §5.11. If the leading coordinator dies in between, they wait for the next
  one, which is up to 18 s with a Lease, as Go's. A coordinator that dies in another phase
  delays the split, and no write.
- **The automatic splits measure the disk space of a shard**, as Go's do. After a split,
  each child still has the data of the other one on disk, until compactions drop it, which
  took some members more than 3 minutes for 20 MB. A child that is still over the limit
  after the cooldown, 5 minutes by default, is split again.

### 5.7 The calls to the data servers

They share one connection per data server, of the same pool as the replication's. The one
difference: this pool doesn't watch the health of the server, and never holds a call back
for it. The coordinator is the one who judges it, and it tells a server that closes
(`NOT_SERVING`, so its shards get other leaders at once) from one that is only slow (three
probes in a row). Both pools drop a connection on which the server answers no call
([compatibility](4-compatibility.md) §1), without which the probes would never reach a
server that is well behind it.

### 5.8 Kubernetes, over plain HTTP

Seven kinds of request, written by hand on cyper, an HTTP client on compio, with no
Kubernetes client library (D29). They need no more rights than the Role of the Helm chart
gives.

- **Who it is.** The service account of its pod: the address from the pod's environment,
  the CA read once, and the token read again for each request, as Kubernetes replaces it
  before it expires.
- **The documents.** A store is a server-side apply, forced, as the field manager
  `oxia-coordinator`, as Go's, with the `resourceVersion` that it expects. The API server
  answers with the metadata alone, and not with the document that it was just sent.
- **The watch** of the configuration is a response that stays open, with one JSON event
  per line. The API server ends it after 2 minutes, and the coordinator opens it again and
  reads the configuration then, so a connection that dies without a word hides a change
  for 2.5 minutes at most.
- **The Lease**, by client-go's rules and with its times (§3.2). An expired one is never
  judged by its own timestamp: a standby counts 15 s from when it saw the record change,
  as client-go does, so clocks that disagree do no harm.

It runs in a pod only: a kubeconfig file, which Go also takes, is in §8.

### 5.9 Where else it runs

- **The simulation** (D12, D48): the provider in memory keeps its documents outside of
  the coordinator, so that a second one can take over. The one on Kubernetes isn't in a
  simulated build: nothing there speaks HTTP to an API server.
- **Embedded** (D3): not yet. A process that runs a data server and a coordinator, and
  `oxia-rs standalone` with a coordinator on files, are for later.
- **Outside of Kubernetes**, `oxia-rs coordinator` runs on files, which is Go's default.

### 5.10 Who assigns the slots

A proposal, which comes with the Rust coordinator: until then, there is nothing of it in
the protocol or in the code. Today a data server assigns the slots of its shards itself
([routing](3-routing.md) §6): the coordinator knows servers, not their slots. A Rust one
could do better, as it sees the load of all servers, and picks the leaders.

The coordinator tells the server in its `Handshake` which of two modes it wants:

| Mode | Who assigns the slot of a shard |
|---|---|
| `Hosted`, the default | The server, as now. Its value is 0, so it is what a coordinator that doesn't know the field gets, such as Go's. |
| `Coordinator` | The coordinator. A call that opens a shard without saying its slot is refused. |

The second mode needs three things:

- **The number of slots**, which the server gives in its answer to the handshake.
- **The slot of a shard**, which the coordinator names as it opens the shard, e.g. in
  `NewTerm`.
- **The load of each slot**, which the server reports.

**Open: what a change of mode does**, as when a Go coordinator takes over from a Rust one,
or the reverse. Proposed: a shard keeps its slot until the process ends, whoever assigned
it, even once it is deleted, as a shard never moves (D11). The new mode is for the shards
that open from then on.

### 5.11 In a real cluster

It ran on 2026-12-27 in kind, by the Helm chart 0.0.9 with the changes of §6.1: 3 data
servers with a coordinator beside each, while clients wrote and read back. The same runs
were made with Go's coordinators. No acknowledged write was lost, no shard had two leaders
in one term, and the replicas were the same at the end. The machine was shared with other
work, so the times say how large, and not how exact.

| What happens | Rust | Go |
|---|---|---|
| The leading coordinator dies | Another one leads up to 18 s later, once the Lease has run out. No write waits, unless a data server fails meanwhile. | The same |
| It is paused for longer than its Lease, then goes on | Another one leads. The old one stands by. | Another one leads. The process of the old one ends. |
| It can't reach the API server for 30 s | The same | The same |
| Its connections to the API server go silent, and new ones work | It loses the Lease after 12.0 s, and takes it again 8 ms later, on a new connection. | Its process ends. Another one leads 17.9 s after the cut. |
| The configuration can't be read, and a data server dies | Its shards have other leaders after 0.7 s. | The coordinators end again and again, and its shards have no leader until the repair: 67.9 s in the run. |
| The token of its service account is replaced | It goes on. | Not tried |
| A data server dies, and is back before the coordinator looks | Its shards have leaders 64 ms after the coordinator looks again. | They have none until the coordinator is restarted: 93 s in the run. |
| The coordinator dies in any phase of a split | The next one finishes it, of either language. | The same |
| A data server is down for good during a split, and led the parent | The parent takes writes with another leader. The split is given up after 5 minutes. | Not tried |

- **Go and Rust take over from each other**, by one Lease or one `flock`: in 12 takeovers
  in Kubernetes and 24 on files, with elections on both sides, and in 16 in the middle of a
  split.
- **The same configuration of the process** did for both.
- **A cluster half Go and half Rust** held for 12 minutes under faults: 6 data servers and 6
  coordinators, with the leadership moved 11 times between the two languages, a data server
  drained, and four killed.
- **A data server that was drained can't come back** under its old name, in either language:
  the coordinator refuses it, and logs so. One that is back in the configuration before its
  drain ends, at the same internal address, runs again and keeps the replicas that it still has.

**1,000 shards** on 3 data servers, whose status has 758 KB (970 KB as Go writes it, near the
1 MiB that a ConfigMap may have), with one data server killed:

| | Rust, 1 CPU | Go, 1 CPU | Rust, 0.1 CPU | Go, 0.1 CPU |
|---|---|---|---|---|
| All shards led after the start | 18 s | 200 s | 25 to 36 s | 14 min |
| The shards of the dead server led again | 3.1 s | 61 s | 1.6 s | more than 10 min, killed as it still came up |
| Longest time between two renewals of the Lease | 2.0 s | not measured | 2.3 s | not measured |

- **The difference is the grouped stores** (§5.4): Rust stored the status 225 to 425 times to
  bring them up, and 9 to 13 times after the kill. Go stores it for each change.
- **The memory**: Rust needs 145 MiB while the shards come up, 70 at rest, and Go 160 and 125.
  With the 128 MiB of the Helm chart, both are killed again and again and no shard gets a
  leader: that many shards need at least 192 MiB.
- **A chaos run** of `oxia-db/chaos` (`mixed-nasty`, 48 shards on 6 data servers, half of them
  Go's) passed all its checks with the Rust coordinator, and with Go's.

## 6. What is left

### 6.1 Of the coordinator

- **The raft provider** (§4). Until it is there, `oxia-rs coordinator` refuses to start
  with it, and a cluster on raft stays on Go's coordinator.
- **The Helm chart**, which is in `oxia-db/helm-charts`, has to give the keys since Oxia
  0.17 (§3.3) before it can start a Rust coordinator.
  In the chart `oxia-cluster` 0.0.9 these are four places, which work for Go's coordinator
  as well:

  | File | Now | Then |
  |---|---|---|
  | `templates/daemon-configmap.yaml` | `configMapName: {{ .Release.Name }}-status` | `statusName: {{ .Release.Name }}-status`, and beside it `configName: {{ .Release.Name }}-coordinator` |
  | `templates/dataserver-statefulset.yaml` | `--cconfig=configmap:…` in the command of the coordinator | gone |
  | `values.yaml` | `coordinator.config.server.admin` | `coordinator.config.server.public` |
  | `templates/dataserver-networkpolicy.yaml` | `.Values.coordinator.config.server.admin.bindAddress` | `.Values.coordinator.config.server.public.bindAddress` |

  Whoever sets `coordinator.config.server.admin` in the values of a release has to rename
  it too.
- **A coordinator in the process of a data server**, and in `oxia-rs standalone` (§5.9).

### 6.2 The rest of the binary

`oxia` is one binary with these commands, all converted for the first release (D18),
but for `pebble`, which is removed (D31):

| Commands | Lines | What it takes |
|---|---|---|
| `server`, `standalone`, `coordinator` | 435 | The options and flags, on the libraries above. |
| `client` and its sub-commands, `shell` | 3,000 | The Rust client. The shell needs a line editor in place of go-prompt. |
| `admin` | 1,567 | An admin client: twelve calls of `OxiaAdmin`, with the redirect. It lives in this repository (D33), where the Go one is, in `oxia`. Proposed: as a crate of its own, beside `oxia-rpc`, so that the commands, the tests and a host get it without the coordinator's code. |
| `perf` | 328 | Exists beside the Rust client as `oxia-perf`, without two of the flags. |
| `wal scan`, `truncate`, `perf` | 564 | On fanwal, which the data server's logs are on ([architecture](2-architecture.md) §4). |
| `health` | 124 | A gRPC health check, on the `rpc` module. |
| `config create-schema`, `validate` | 206 | A JSON schema generated from the Rust types of the configurations, to compare with `conf/schema`. |
| `pebble` | 36 | Every command of Pebble's own tool, linked in. Removed (D31): roble has a tool of its own, `roble`, and the image carries it. |
| `version`, `completion` | | Small. Completion scripts come from the argument parser, and differ. |

**What the Rust client lacks** for these, from reading its public API, not from an
audit: a scan that leaves the values out, which `client list` now is; and a linger time
for batches, which `perf` sets. A blocking client isn't needed, and the admin client is
not the Rust client's to have (D33).

**Packaging.** The image has no entry point and runs whatever command it is given, so
the Helm chart, which lives in `oxia-db/helm-charts`, decides the command lines. As of
July 2026, it runs three:

- `oxia server --sconfig=…`, for the data server;
- `oxia coordinator --sconfig=… --cconfig=configmap:<namespace>/<name>`, in a second
  container of the same pod, with the ConfigMap provider;
- `oxia health --port=…` as the liveness and startup probes, and with
  `--service=oxia-readiness` as the readiness probe.

So those three commands, with those flags, are what a deployed cluster depends on.

The image gains one binary: `roble`, roble's own command-line tool, which takes the
place of `oxia pebble` for looking into a shard's store (D31).

The release publishes archives for Linux and macOS, and one for Windows on amd64, which
the Rust release doesn't have while Windows is out of scope ([goals](1-goals.md) §5).

**Knowing that a server is ready.** Tests that start a server in a container wait for a
line of its log today, and two lines are waited for:

- `Started Grpc server`, by the Rust client's integration tests, in six files;
- `Serving Prometheus metrics`, by the container helpers of the Python and Node
  clients, in versions that may no longer be current.

The Java client's tests that start containers wait for something else, an answer from
`/metrics`. Log lines are not kept word for word (D23), so no test should wait for one.
There is to be a better way to know that a server is ready, and the testcontainers
providers use it too (D32). It is the gRPC health check, which a standalone server
answers on its public port, and a data server and a coordinator on their internal one.
`oxia health` calls it from inside the image, and the chart's probes already rely on
it. The Rust data server serves `oxia-readiness` there, and `oxia-rs health` asks it;
the testcontainers providers don't use it yet
([implementation plan](implementation-plan.md) §4).

### 6.3 Tests

All converted (D5), as in [testing](5-testing.md) §2:

| In Go | In Rust |
|---|---|
| Controllers against the scripted fake data servers | The same script, over the network seam. |
| The metadata on the file provider in a temporary directory | The same, or the simulated filesystem. |
| One suite run over every provider | The conformance suite of the provider seam. |
| A fake Kubernetes client, with a reactor that checks resource versions | A fake API server that speaks HTTP, since no client library is being faked any more. |
| A single raft node, on a real port or an in-memory transport | The same, and what the Go tests don't have: groups of several nodes, and groups whose nodes are switched between Go and Rust on the same directories, one at a time, in both directions, including with a node that lags behind when the switch starts (§4.3). |
| The scheduler's simulation, from a seed | The same. |
| End to end, in `tests/coordinator` and three other directories | Converted to Rust tests, with the Rust client, the coordinator and the data servers in one process (D28). The combinations with a Go coordinator or Go data servers start the Go ones in containers. |

`tlaplus/OxiaReplication.tla` models the coordinator's side of the election and of a
one-for-one change of ensemble. It is not checked against the code today. Its
invariants become checks of the simulation ([testing](5-testing.md) §5), which is the
first time they are held against an implementation.

### 6.4 Backups

The backup implementation is still in progress in Go, and it is converted as well
(D34). On `main` at the baseline it is `oxiad/backup`, a library that nothing calls
yet: the layout of a backup, its manifest, retention, and blob stores in memory and on
S3, in 1,292 lines with 992 of tests. `docs/backups.md` documents admin commands that
don't exist yet.

- **It is owed like the rest.** What lands in Go before the first release is ported
  with its tests ([compatibility](4-compatibility.md) §6).
- **Its formats are kept** (D4). A backup that a Go server wrote is restored by a Rust
  one, and the reverse, so the layout and the manifest enter the list of formats, with
  golden files of their own.
- **The S3 store needs a client that runs on compio.** The Go store is on the AWS SDK.
  Which client the Rust one is on is open (§8).

## 7. Order

The coordinator came first, before the performance phase of the data server, which
changes D38 (D60). In its place in phase 5 of the
[implementation plan](implementation-plan.md) §4, what is left goes in this order, which
is a proposal:

1. The raft provider (§4).
2. The commands (§6.2).
3. Backups, as far as the Go implementation has come (§6.4).

The coordinator is where `main` moves fastest: of the 92 commits since `v0.18.0-rc1`, 49
touch `oxiad/coordinator` and 22 the data server. What was ported is ported again as it
changes ([compatibility](4-compatibility.md) §6).

## 8. Open questions

1. **Raft** (§4). The library and the direction are set (D19). To settle: whether the
   reasoning of §4.3 holds, which needs a group switched node by node between Go and
   Rust, under writes and with a lagging node, before the provider is built on it.
   Whether the library's
   messages cross as opaque bytes, or its protobuf definitions are imported into
   `common/proto`. And who runs the raft provider today: the Helm chart uses the
   ConfigMap one.
2. **A kubeconfig file** (§5.8). The plain HTTP calls start from the pod's service
   account, which is how the chart runs the coordinator. The Go coordinator also takes
   a kubeconfig file, from `KUBECONFIG` or the home directory, so it runs outside a
   cluster against one. Does the Rust coordinator have to?
3. **The Windows archive.** The release has one today.
4. **The S3 client for backups** (§6.4). Requests signed and sent by code of our own on
   compio, or the AWS SDK for Rust, which runs on tokio, behind the blob store's seam.
   It can wait for the Go implementation to settle.

The others were answered in review: the Kubernetes client (D29), how exactly YAML has
to match (D30), `oxia pebble` (D31), waiting for a log line (D32), where the admin
client lives (D33), and backups (D34).
