# 1. Goals

> Part of the [Oxia in Rust design](README.md).
> Next: [2. Architecture](2-architecture.md).

## 1. What this is

Oxia's data server is rewritten in Rust, and the rest of Oxia after it (D3). The Rust
data server is the same data server: it speaks the same gRPC services, keeps the same
files, and behaves the same, so that a cluster changes implementation one node at a
time, the way it changes version (D4).

Two things change underneath:

- **Storage.** Each shard's database is a [roble](https://github.com/merlimat/roble)
  store (D1). roble reads and writes Pebble's files, so the database a Go data server
  leaves is the one a Rust data server opens, and the reverse.
- **Threads.** Every shard belongs to one event loop for as long as the process runs
  (D2, D11). Its log, its database, its sessions and its leader or follower state are
  touched by that thread only, with no locks. The Go server protects the same state with
  mutexes and hands work between goroutines ([architecture](2-architecture.md) §3).

The end goal beyond the data server is an Oxia that another Rust process can embed (D3):
a library that owns its threads and is called through handles (D9), with the network as
one way in rather than the only one ([architecture](2-architecture.md) §6).

## 2. Goals

| Goal | What it means |
|---|---|
| Same wire | The four gRPC services of `common/proto` are served unchanged: every client and every Go peer talks to a Rust data server without knowing it. Additions go through the same rules as today (`buf breaking`, feature negotiation). |
| Same disk | A Rust data server opens the data and WAL directories a Go one left, and a Go one opens what Rust leaves. That covers every file, not only Pebble's ([compatibility](4-compatibility.md) §2). |
| Same bytes for a write | A Rust node applies a replicated write as the byte-identical database batch a Go node builds, because each replica publishes a checksum chained over those bytes, and the replicas of a shard have to agree ([compatibility](4-compatibility.md) §3). |
| Same behaviour | Status codes, error details, ordering, session expiry, notifications, and every rule a feature gates. The existing tests define it, and every one that asserts a feature's behaviour or pins a fixed bug is converted (D5, [testing](5-testing.md) §2). |
| Upgrade and downgrade in place | Stop the Go process, start the Rust one on the same directories, and the reverse, at any point, with no export and no resync (D4). |
| Mixed clusters | Go and Rust data servers lead and follow each other in one cluster, under a coordinator of either implementation, for as long as an upgrade takes. A shard splits onto a Rust server only under a coordinator of v0.18.0 or later ([compatibility](4-compatibility.md) §2.3). |
| One loop per shard | A request for a shard is decoded, executed and answered on the thread that owns the shard. It crosses threads at most once each way to get there ([routing](3-routing.md)). |
| Embeddable | The entry into a shard knows nothing about gRPC, and nothing in the server is a process global or a thread-local, so several servers can live in one process and a host can call one directly (D3, D9). |
| Every failure testable, deterministically | Every failure scenario can be tested deterministically (D12). A shard's code runs on one thread, so it executes sequentially. The only choices left are which waiting task runs next, and when a timer, a disk operation or a message completes. Time, randomness, the network, the disk and the cores are std's and compio's, which the simulation replaces, so a test makes those choices: a whole cluster runs on one thread, in virtual time, any failure is placed at any point, and a run replays from its seed ([implementation plan](implementation-plan.md) §3). |
| Faster than the Go server | At the end, the benchmark is run again: throughput higher than before, and latency lower (D13). The benchmark is [oxia-db/benchmark](https://github.com/oxia-db/benchmark), and the runs are those of the [published report](https://oxia-db.github.io/docs/benchmarks), in its environment: data servers of 2 vCPU and 4 GiB, in clusters of 3, 6 and 12, with a replication factor of 3 and the Java client. Throughput is the insert load and YCSB A to D, unpaced. Latency is the p50, p99 and p99.9 of reads and writes at 10,000 operations per second. The report also has runs on larger servers, of sessions, of state beyond memory and of recovery after a failure. |

## 3. What changes from the Go server

| Go data server | Rust data server |
|---|---|
| Pebble, one store per shard. | roble, one store per shard, the same files (D1). |
| A shard's state behind mutexes, with goroutines for the log's sync, the replication to each follower, the apply loop, each write stream and each timer. | A shard's state owned by one thread, as tasks on its event loop (D2). |
| Any goroutine serves any shard: the Go scheduler spreads the work over the cores. | A shard is placed on a core when it opens and stays there until the process stops (D11). A hot shard has one core. |
| gRPC-go, which reads a connection and runs its handlers on goroutines. | HTTP/2 on the core that accepted the connection, with `h2` (D44), and a hop to the shard's core, both tried by the spikes of phase 0 ([implementation plan](implementation-plan.md) §5). The gRPC layer is Oxia's own, held to grpc-go by gRPC's interop tests. |
| go-oidc and go-jose. | `jsonwebtoken`, by the standard checks of a token ([compatibility](4-compatibility.md) §1). |
| cenkalti/backoff. | `backon`, with Go's intervals ([compatibility](4-compatibility.md) §1). |
| The write-ahead log maps its segment files in memory. | The same segment files ([compatibility](4-compatibility.md) §2), read and written through the disk seam. |
| OpenTelemetry's Go SDK. | [nanometer](https://docs.rs/nanometer) over OpenTelemetry, as in roble. Oxia's own metrics keep their names, but for the latencies, in seconds (D47), and the store's are roble's (D21). `/metrics` is written by OpenTelemetry's Prometheus exporter, `opentelemetry-prometheus` ([compatibility](4-compatibility.md) §4). |
| One block cache shared by every shard of the process. | roble's caches belong to a thread, so there is one per core. The configured size is split evenly among them at first, and from phase 4 is a budget that moves between the cores ([architecture](2-architecture.md) §5). |
| Failpoints compiled in by a build tag. | No failpoints: the simulation reaches their paths through its disk, network, scheduler and crashes ([testing](5-testing.md) §4). |

What does not change: the protocol, the formats, the clients, the configuration files
and their flags, the names of Oxia's own metrics but the latencies' (D47), and what the
coordinator stores.

## 4. Scope and order

1. **The data server**, including the standalone server, which is a data server that
   leads all its shards itself. A standalone server is the first thing that runs end to
   end ([implementation plan](implementation-plan.md) §4).
2. **A Rust data server in a Go cluster**: replication in both directions, under the Go
   coordinator.
3. **Everything else** (D3): the coordinator, the command-line tools, and the library
   that makes Oxia embeddable. What that takes, for the coordinator above all, is in
   [the coordinator and the rest](6-coordinator.md).
4. **The first release**, when everything is in Rust (D18).

The Go coordinator is not changed by steps 1 and 2. The one change it is known to need
is for clients that are aware of where a shard runs, and it comes later (D10).

While the project is ongoing, the Rust binary is named `oxia-rs`, and it is not shipped.
The first release switches the binary: `oxia` becomes the Rust one, with every command
it has today (D14, D18) but `oxia pebble`, which gives way to roble's own tool (D31).
So a cluster goes from Go to Rust by upgrading to that release, data servers and
coordinator alike, and back by downgrading from it.

Two things follow for Go applications. The Go client stays a library for them, which a
Rust rewrite doesn't replace, and in the long term it could make sense to move it to a
repository of its own. And an application that starts a standalone server inside its
own tests, as `tests/embedded` does, moves to testcontainers (D17).

## 5. Non-goals, for the first version

- **Any change of protocol or format.** A change that would be an improvement is made in
  the Go code first, behind a feature, and then ported.
- **Connections aware of the shard's core.** Every request takes the hop (D6).
- **Moving a shard between cores** (D11). A shard that is too hot is split, as today.
- **Access to one shard from several threads.**
- **A storage engine of Oxia's own, or a log format of its own.**
- **Tuning before it behaves the same.** The first version has to be the same first.
  Whether it is faster is judged at the end, by the benchmark of §2
  ([implementation plan](implementation-plan.md) §4, phase 4).
- **Other platforms.** Linux for production, on io_uring where the kernel allows it
  and on epoll where it doesn't (§2 of the [architecture](2-architecture.md)), and macOS
  for development, on compio's polling driver, as roble does. Windows, or any other
  target, is out of scope at this point.

## 6. Open questions

None is open in this document. The ones it had were answered in review, and their
answers are in §2, §4 and §5. One consequence to keep in mind: the benchmark's data
servers have 2 vCPU, so a Rust data server there runs two cores, and that is the shape
in which the hop has to be measured first ([implementation plan](implementation-plan.md)
§5).
