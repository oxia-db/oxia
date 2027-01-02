# 4. Compatibility

> Part of the [Oxia in Rust design](README.md).
> Previous: [3. Routing](3-routing.md). Next: [5. Testing](5-testing.md).

The Rust data server is compatible with the Go one in behaviour and in disk and
metadata formats, and a node upgrades and downgrades in place (D4). This document says
what that covers: the wire (§1), every file on disk (§2), the bytes that two nodes must
agree on (§3), behaviour (§4), the switch of a node from one implementation to the other
(§5), and how the port follows `main` (§6, D8). It is about the data server. The
coordinator is held to the same bar (D18), and what it stores and how one is switched
are in [the coordinator and the rest](6-coordinator.md) §3.

The Go side is described as it is in `main` at `a804a440`. The facts come from reading
the code, and each is to be pinned by a test against the Go code before the Rust code
depends on it ([testing](5-testing.md) §3).

## 1. The wire

**Services.** Unchanged, from `common/proto`:

| Port | Services |
|---|---|
| Public, 6648 | `io.oxia.proto.v1.OxiaClient`; the same handlers under the older name `io.streamnative.oxia.proto.OxiaClient`; `grpc.health.v1.Health`. |
| Internal, 6649 | `replication.OxiaCoordination`, `replication.OxiaLogReplication`, `grpc.health.v1.Health`. |

There is no reflection service.

**What a peer can observe of the transport**, and so has to match:

| | Go server |
|---|---|
| Largest message received | 256 MiB (`MaxGrpcFrameSize`). |
| Keep-alive | Pings accepted no more often than every 5 s, and without an open stream. The clients ping every 10 s, with a timeout of 3 s. |
| Size of a response | `Read` and `List`: up to 2 MiB each. `RangeScan`: 1,000 records or 2 MiB. |
| Writes in flight on a `WriteStream` | 1,024. |
| Request headers | `shard-id`, `namespace`, `term`, `instance-id`, and the four split headers (`split-hash-range-min`, `-max`, `split-parent-hash-range-min`, `-max`). A Rust member wants the `term` of a replication stream, which the leaders send since v0.9.0: one before that can't lead it. They have the same term in each `Append` and each `SnapshotChunk`, where the parent of a split has its own. |
| TLS | TLS 1.2 at least; the key pair is read again at each handshake; client certificates optional, verified when given a CA, or required. |
| Authentication | A bearer token in `authorization`, verified against the OIDC issuers configured. Any failure is `UNAUTHENTICATED`. |
| Instance id, internal port | Every call but `Handshake`, and `Check` and `Watch` of the health service, carries `instance-id`, compared with the `MANIFEST` (§2). |

**Statuses of the transport.** A status that grpc-go answers with itself, such as
for a message over the limit or a malformed `grpc-timeout`, keeps its code, and the
point of the call at which it comes: a message over the limit fails with
`RESOURCE_EXHAUSTED` as soon as its length arrives. Its text is the Rust server's own,
since clients act on the codes (D46). The head of a request is checked in grpc-go's
order, with its HTTP statuses: more than one `host`, the content type, a malformed
header, no authority, the method, a `grpc-timeout` of zero, and the encoding. The
answer to a request that hasn't ended is followed by a reset with `NO_ERROR`, as grpc-go
does. The server is grpc-compio's, on `h2`; where it differs, it is because of them or of
gRPC C++:

- `h2` resets a request with a connection-specific header with `PROTOCOL_ERROR`, before
  any check. grpc-go does so only for `connection`, and lets `te` other than
  `trailers`, `upgrade`, `keep-alive`, `transfer-encoding` and `proxy-connection`
  through. Clients of gRPC send none of them.
- The largest message that the server sends is 5 bytes below grpc-go's, `MaxInt32`,
  so that a message and its prefix fit in one send of `h2`'s.
- A request whose head is refused with an HTTP status other than 200, such as a
  wrong content type or method, is answered after a random pause of 100 ms to 1 s,
  as gRPC C++ does, where grpc-go answers at once. Clients of gRPC send none of them.
- A call whose deadline passes gets `DEADLINE_EXCEEDED`, where grpc-go resets it with
  `CANCEL`. The client, whose deadline has passed too, reports the same.
- A path with a query is served as the one without it, and `h2` resets a request whose
  path has no slash first, where grpc-go answers `UNIMPLEMENTED` to both. A header's name
  in capital letters closes the connection, where grpc-go resets the call. Clients of gRPC
  send none of them.

**Connections.** The server binds its address as Go's `net.Listen` does: a wildcard,
such as the default `0.0.0.0:6648`, binds IPv6's, which takes IPv4's clients too where
the system maps IPv4 into IPv6, and a name binds its first IPv4 address. Its backlog is
the system's largest. A connection that it accepts has `TCP_NODELAY`, and TCP
keep-alive: a probe after 15 s without traffic, then every 15 s, and the connection
fails after 9 go unanswered. A client that hasn't sent HTTP/2's preface within 120 s is
disconnected. A client can open and cancel any number of calls on a connection, as with
grpc-go: `h2`'s limit of 20 on those that the server hasn't taken up is off. An accept
that fails for want of a descriptor, or for another temporary error, is retried after
5 ms, then twice as long each time up to a second, as grpc-go does; any other error
stops the server, which logs it. Where it differs:

- Go listens with Multipath TCP where the system has it, on Linux, and the Rust server
  with TCP, which an MPTCP client falls back to.
- A server of several cores binds a port with a socket for each core, which share it
  with `SO_REUSEPORT` ([routing](3-routing.md) §2). The first binds it as Go does, and
  only then lets the others share it: a port that another socket has fails the start,
  as in Go. But once the server has started, a program that binds the port with
  `SO_REUSEPORT`, as the same user on Linux, can take some of its connections, where
  Go's socket refuses the bind.
- The port is a number: Go takes the name of a service too, such as `http`.
- grpc-go's 120 s are one limit for the TLS handshake and the start of HTTP/2, the client's
  preface and its first frame. Here each of the two has 120 s.
- A data server closes a connection whose client sends nothing for the first 5 s, where Go
  waits for the 120 s: grpc-compio looks at the first bytes for a client that asks for a
  slot, before any TLS.
- An accept that fails because its client aborted the connection is retried after 5 ms
  too, where Go retries it at once.

**TLS.** Go's options of TLS (`security.TLSOptions`), with the same keys, make the
configurations of rustls: the key pair is read again at each handshake, and HTTP/2 is
negotiated with ALPN, as grpc-go does. A handshake that fails, or that hasn't ended
within grpc-go's 120 s, ends its connection, and closing the server ends the handshakes
in progress. Where it differs, because of rustls on ring:

- The cipher suites are ring's: TLS 1.2's ECDHE with AES-GCM or ChaCha20-Poly1305, of
  which `cipherSuites` keeps the ones it lists, and TLS 1.3's, which aren't
  configurable, as in Go. Go's other TLS 1.2 suites don't exist, and there is no
  post-quantum key exchange, which Go 1.24 offers.
- Versions that hold neither TLS 1.2 nor 1.3, such as `minVersion: 0x0305`, fail the
  start, where Go fails each handshake.
- A server that requires the clients' certificates without `trustedCaFile` trusts the
  system's authorities, as Go does, but fails to start when the system has none. A
  client certificate that can't be read at a handshake is not sent, where Go fails the
  handshake.

**Authentication.** The bearer token of each call is checked before the call reaches
its service, and a failure is `UNAUTHENTICATED`, with Go's message. A verified token is
cached as in Go, up to 10,000 tokens for at most a minute, but by each core, where Go
shares one cache between its goroutines. An OIDC ID token is verified with
`jsonwebtoken`, by the standard checks, without go-oidc's exceptions:

- A token signed with ES512 (P-521) is refused: `jsonwebtoken` doesn't support it.
  Distributed claims aren't resolved.
- `exp` and `nbf` are checked with a leeway of 60 s, where go-oidc gives `exp` none
  and `nbf` 5 minutes.
- Only the compact form of a JWT is taken, not the JWS JSON serialization; its parts
  must be strict unpadded base64url.
- The issuer of the discovery document must be the configured one exactly: there is
  no exception for Google's `accounts.google.com`. Any asymmetric algorithm that
  `jsonwebtoken` supports is taken, whatever `id_token_signing_alg_values_supported`
  lists, and the key's type must match it.
- Each core of a data server makes its own provider at the start, so the discovery
  document of an issuer is fetched once per core and port, where Go fetches it once
  per port.
- The keys are fetched by each core, on its first token, and again when a token names
  a key id that they don't have, at most once every 30 s; go-oidc fetches them again
  whenever a signature fails, without a limit. A key that can't be parsed is skipped.
- A user name claim must be a string: go-oidc's `null` as an empty name is refused.
- The documents are fetched over HTTP/1.1, one connection each.
- The texts of the errors are `jsonwebtoken`'s, after `oidc:`; a forbidden audience
  keeps Go's text.

**The gRPC client.** The connections that a server dials, such as to replicate, are
grpc-compio's `Channel`, as the server side is grpc-compio's, and do what grpc-go's
`ClientConn` does with Oxia's options: a target is dialed when a call first needs it,
and again after its connection broke; `tls://host:port` is dialed with TLS, with the
system's authorities unless options are given; a dial gives up after 20 s; and the
connection pings the server once it has read nothing for 10 s, also with no call open
and for as long as it stays idle, and fails when nothing comes within 3 s. Calls fail
with grpc-go's codes at the points where grpc-go fails them: `UNAVAILABLE` for a
connection that can't be dialed or that broke, `DEADLINE_EXCEEDED`
for a deadline that passed, which resets the call with `CANCEL`,
and the code of its HTTP status for a response that isn't gRPC's. The texts of the
statuses are the Rust server's own (D46). A connection makes unary calls and opens
client, server and bidirectional streams; a message that doesn't decode ends its call
with `INTERNAL`. As Go's `ClientPool`, a core keeps one connection per target, and a
call without a deadline gets 30 s. A channel watches its server's health
(`Health/Watch`), where Go's pool pings it every 10 s: the calls fail with
`UNAVAILABLE` while the server says that it doesn't serve, and go again once it does. A
server that answers `UNIMPLEMENTED` counts as healthy. The watch and the pings don't find a
connection that a proxy keeps open, and answers the pings of, once the server it led to is
gone. So the pool also calls `Health/Check` every 10 s, and drops a connection after three
calls in a row that fail, as Go's does, 40 s at most after it stopped answering: the calls
left on it end with `CANCELLED`, and the next one dials again. Once its connection breaks, the
channel dials again on its own, 100 ms after a dial that failed at first and 1 s at most,
where gRPC's own backoff grows to 120 s. As the Go data server's pools, the
Rust ones send no token, nor does the watch, which a port that requires one refuses. The
replication's calls carry the `namespace`, `shard-id`, `term` and `instance-id` headers,
and the split headers that the caller gives; a `Truncate` has 30 s. Their errors stay
gRPC statuses, read with their `ErrorInfo` (§1, errors), where Go converts them with
`FromGrpcError`.

Three malformed or abnormal responses fail with gRPC C++'s codes, as grpc-compio gives
them, where grpc-go's differ (D46). No server of Oxia's sends any of them:

- A `grpc-status` that isn't a code of 32 bits, such as `abc`, an empty one, `-1` or
  `2147483647` and more, fails the call with `INTERNAL`, where grpc-go gives
  `UNKNOWN` (grpc-compio#141).
- A stream reset with `FLOW_CONTROL_ERROR` fails with `INTERNAL`, as the HTTP/2 spec's
  table maps it, where grpc-go gives `RESOURCE_EXHAUSTED` (grpc-compio#142).
- A response with an HTTP status other than 200 and no `grpc-status` fails with the
  code of its HTTP status, even with gRPC's content type, where grpc-go reads it as
  gRPC's and gives `UNKNOWN` (grpc-compio#143).

**Retries.** The backoff of `oxiatime.NewBackOff` is the `backon` crate's exponential
backoff, with Go's intervals: from 100 ms, or the given first interval, 1.5 times
longer each time, up to a minute, without end. Its jitter adds up to a whole interval,
so a wait of interval `d` falls in `[d, 2d)`, where Go's falls in `[d/2, 3d/2]`. The
random numbers are the system's, which a simulation replays, and the waits with them.

**Errors.** A status carries a `google.rpc.ErrorInfo` with a reason, the domain
`oxia.io`, and metadata (`IntoGrpcStatusError`). Clients act on them, so the table is
part of the protocol:

| Error | Code | Reason |
|---|---|---|
| `ErrNodeIsNotLeader`, `ErrNodeIsNotMember` | `ABORTED` | `NODE_IS_NOT_LEADER`, `NODE_IS_NOT_MEMBER` |
| `ErrAborted` | `ABORTED` | `ABORTED` |
| `ErrInvalidSessionTimeout` | `INVALID_ARGUMENT` | `INVALID_SESSION_TIMEOUT` |
| `ErrSessionNotFound`, `ErrNamespaceNotFound`, `ErrShardNotFound` | `NOT_FOUND` | `SESSION_NOT_FOUND`, `NAMESPACE_NOT_FOUND`, `SHARD_NOT_FOUND` |
| `ErrInvalidTerm`, `ErrInvalidStatus`, `ErrNotificationsNotEnabled`, `ErrResourceConflict`, `ErrUnsupportedFeatures` | `FAILED_PRECONDITION` | `INVALID_TERM`, `INVALID_STATUS`, `NOTIFICATIONS_NOT_ENABLED`, `RESOURCE_CONFLICT`, `UNSUPPORTED_FEATURES` |
| `ErrNotInitialized`, `ErrResourceUnavailable` | `UNAVAILABLE` | `NOT_INITIALIZED`, `RESOURCE_UNAVAILABLE` |
| A status that a call passes on, such as the error of a stream | Its own | `UNKNOWN`, which the Rust data server leaves out: it names no error |
| A request that the server's checks refuse, such as one without a shard id | Its own | none |
| Anything else | `UNKNOWN` | none |

The leader hint is the metadata `shard` and `leader` on `NODE_IS_NOT_LEADER`, set when
the assignments name a leader ([routing](3-routing.md) §7).

**The checks of a call.** Before a call reaches its shard, it is checked in the order of
grpc-go and of the Go handlers: the method; the request message, which grpc-go decodes
first; the instance id, on the internal port; the headers, or the shard of the request;
then the authority, on the public port. Where it differs:

- The request message is decoded last, as its service gets it: a call that also names another
  instance, or an authority that isn't allowed, gets that refusal, where Go answers
  `INTERNAL`.
- The authority is checked before the shard, whatever the method. Go checks the shard first
  for `Write`, `Read`, `List` and `RangeScan`, whose shard is optional, and `WriteStream`,
  so a call of theirs that names no shard, with an authority that isn't allowed, is told of
  its shard there, and of its authority here. The same calls are refused.
- A message of a `WriteStream` that doesn't decode ends the call at once, as one over the
  size limit does: the writes before it that still wait for the shard are dropped,
  unanswered, where Go proposes them first. And if it is the first message, the call may
  get `INTERNAL` where Go answers that the server doesn't lead the shard.
- A client that closes its side of a `WriteStream` while its writes wait gets their
  responses, and then the end of the call. Go ends the call at once, without them.
- A shard that is fenced refuses `FreezeShard` and `RemoveObserver` with
  `NODE_IS_NOT_LEADER`, where Go gives `INVALID_STATUS` for the first and `OK` for the
  second, and its status has no `shard_stats`, where Go's has them. The coordinator takes
  any refusal of the two alike, and asks for the stats of the shards that lead.
- An integer in a header is its decimal digits, with or without a sign, and anything else
  is refused. Go reads it with `fmt.Sscan`, which also takes spaces before it, a base
  prefix, underscores, and anything after it, and `010` for 8.
- A `host` header that isn't UTF-8 is refused as an invalid authority,
  `INVALID_ARGUMENT`, where Go refuses it as another server's, `PERMISSION_DENIED`.
- A message that quotes a header's value quotes it as Rust's `{:?}` does, which is Go's
  `%q` for a printable value.

**Fields a server doesn't know.** The Go messages keep the fields they don't recognize
and write them back when encoded again. A data server passes on messages it didn't
build: the assignments, from the coordinator to every client, and the writes inside a
log entry. The Rust server has to pass those fields on too, which is also what lets a
later optional field of the assignments (D10) go through a server that predates it. The
simplest way is to forward such a message as the bytes it arrived in.

## 2. The disk

Everything a Go data server keeps, under its two directories:

| Path | What | Written |
|---|---|---|
| `<db>/MANIFEST` | JSON, `{"instance_id":"…"}`, or `{}` before a cluster binds the server. | At start, and once by `Handshake`, through a temporary file, a sync, a rename and a sync of the directory. A standalone server has none. |
| `<db>/<namespace>/shard-<id>/` | The shard's Pebble store, and the file `oxia-key-encoding-format`. For a moment, as the Rust server installs a snapshot, the empty file `temporary.000000.dbtmp` too. | §2.1, §2.3. |
| `<db>/<namespace>/shard-<id>-backup/`, `…-tmp-<encoding>/` | A store being converted to another key encoding. The backup is also the store that a snapshot replaces. | §2.1, §2.3. |
| `<db>/snapshots/shard-<id>/snapshot-<n>/` | A checkpoint being sent to a follower. | §2.3. Go removes `snapshots` at start, Rust the files of a shard as it opens. |
| `<db>/snapshots/shard-<id>/install-<n>/` | A snapshot being installed. | §2.3. The same. |
| `<wal>/<namespace>/shard-<id>/<base>.txnx`, `.idxx` | A segment of the shard's log and its index. | §2.2. |
| `<wal>/<namespace>/shard-<id>/<base>.txn`, `.idx` | The same, in the older format. | §2.2. |

`<db>` is `storage.database.dir` and `<wal>` is `storage.wal.dir`, which must differ.
`MANIFEST` and `snapshots` are not valid namespace names.

**The `MANIFEST`** is the JSON that Go's `encoding/json` writes, byte for byte, which also
escapes `<`, `>`, `&`, U+2028 and U+2029: the golden files of Go's `TestManifestGolden`
hold one unbound, one bound, and one whose id needs every escape. Go writes it through a
temporary file `.MANIFEST.<random>` of mode 0600, and the Rust server through
`.MANIFEST.tmp`, of mode 0666 less the umask, as its other files: a crash can leave either
behind, and neither server reads it. Both readers take the fields in their order: of an
`instance_id` that comes twice, the last string wins and a `null` leaves it. Go's reader
also matches `instance_id` in any case, and reads a byte that isn't UTF-8, or a lone
surrogate, as U+FFFD, which no release writes: the Rust one refuses both. Ignoring the
name in another case, as the term options do (§2.1), would read the server as unbound
where Go reads it as bound, and let a `Handshake` from another cluster bind it.

**The Rust server keeps these files and no others** (D4). Nothing of the design needs a
file of its own: which core runs a shard is not stored ([routing](3-routing.md) §6), and
where it does better than the Go server, it does it with the names above, and with one
of Pebble's, whose file a Go server removes by itself (§2.3).

### 2.1 The database

A roble store in place of a Pebble one, in the same directory (D1). roble's design fixes
its target as what Oxia asks of Pebble, and its tests hold both directions to Go Pebble
itself. What Oxia asks, in `newKVPebble`:

| Option | Value |
|---|---|
| Format | `FormatVirtualSSTables`, the comparer left at Pebble's default. |
| Pebble's own log | Off. A commit doesn't sync. The store is durable at a flush, and Oxia's log replays what came after. |
| Flushes | When the store closes, before the log is trimmed, when the term changes, and before a checkpoint. |
| Memtable | 4 MiB. |
| Blocks | 16 KiB, with a bloom filter of 10 bits per key, on every level. |
| Compression | None in L0, Snappy below. |
| Cache | One for the whole process: `storage.database.readCacheSizeMB`, 100 by default, plus room for the memtables. |

The cache is where the two differ: roble's caches belong to a thread
([architecture](2-architecture.md) §5).

**Keys.** A record's key is encoded so that bytewise order is the order Oxia wants
(`common/compare`):

- `hierarchical`: two bytes, big-endian, then the key with every `/` replaced by `0xff`.
  The two bytes count the `/` of the key, less one when it ends in `//`, capped at
  32,767, with the top bit set for an internal key, one that starts with `__oxia/`.
- `natural`: the key as it is, except that an internal key has its first two bytes
  replaced by `0xff 0xff`.

The file `oxia-key-encoding-format`, in the shard's directory, holds the encoding's name
with no newline. A store whose encoding isn't the one its namespace asks for is
converted when it opens: copied into `shard-<id>-tmp-<encoding>`, swapped in through
`shard-<id>-backup` by two renames, with the interrupted states repaired at the next
start. The Rust server does the same conversion, through the same directory names, so
that either implementation finishes what the other left.

Each open syncs the directory of the namespace, which roble does, as Pebble, and `<db>`,
which the Go server doesn't: a power loss takes neither the directory of a store nor the
one of its namespace, with all that they hold. Nobody syncs the directory that holds
`<db>`: if the server makes `<db>` itself, a power loss soon after can still take it.

A directory with no marker is in a third, older encoding: raw keys under a comparer of
Oxia's own (`oxia-slash-spans`), which the Go server only opens to convert. roble
refuses any comparer but Pebble's default, so the Rust server can't read such a store,
and doesn't have to: the Go server has converted on opening since 0.15.0, and an upgrade
to the Rust server starts from 0.15 or later (D20, §5). A store it still finds in that
encoding, one that no server opened since, is refused with an error that says so.

**The term.** `__oxia/term` holds the shard's term, in decimal ASCII, and
`__oxia/term-options` its options, in the JSON that Go's `encoding/json` writes for
`TermOptions`, e.g. `{"NotificationsEnabled":true,"KeySorting":0,"Features":[1]}`: the
features sorted by number, `null` when there are none, and the key sorting 0, which
`ToDbOption` leaves out. Both are internal values (§3), committed in a batch of their
own, and the store is flushed after it: no entry of the log holds the term. The golden
databases that Go's `TestDBGolden` writes hold a term with every feature. The releases
before 0.15 wrote only `NotificationsEnabled`, 0.15 to 0.17 `KeySorting` too, and the
later ones `Features`: a field that is missing reads as its default, and a term without
options has the default ones. Go's reader also matches the names in any case, and takes
`null` for a bool or a number, which no release writes: the Rust one ignores a name in
another case, as it does an unknown one, and refuses those `null`s.

**The split filters.** A split child seeded with all of its parent's data keeps its
deferred filter in `__oxia/split-deferred-filter`, in the JSON that Go writes (its hash
range, the parent's term and the cursor of the deletion), until the filter's last step
deletes it; the Rust server reads and writes it as Go does. A child seeded with a
snapshot of its parent keeps the other filter, `__oxia/split-filter`, in Go's JSON too
(its hash range and the parent's term), and the Rust server reads and writes it as Go
does.

### 2.2 The log

Oxia's write-ahead log, which roble has no part in: [fanwal](https://crates.io/crates/fanwal), in the Go log's format.

**A segment** is a file of 64 MiB plus one byte, sparse, named after the offset of its
first entry, in decimal. Entries follow each other from the start of the file, and a
length of zero marks the end, so the bytes after the last entry must be zero. All
integers are 32 bits, big-endian.

| | Entry | Index |
|---|---|---|
| `.txnx`, `.idxx` (written today) | Length, the previous entry's CRC, this entry's CRC, payload. | The CRC of what follows, then the position in the file of each entry. |
| `.txn`, `.idx` (older) | Length, payload. | The position of each entry. |

- **The CRC** is CRC-32C over the payload, seeded with the previous entry's stored
  value, then rotated and offset by a constant (`crc.Checksum.Value`). The chain runs
  across segments. It starts at zero in a new log, and again after a segment in the
  older format, which has no CRC.
- **The payload** is a `LogEntry` (term, offset, value, timestamp), encoded by the node
  that appends it. A follower encodes the entry again, it doesn't copy the leader's
  bytes (§3).
- **Which format.** The Rust log is fanwal 0.9 in `Format::V1`, which writes the
  newer format byte for byte, at Go's segment size. It reads segments in the older
  format that come before the newer ones, as Go leaves them, until they are trimmed,
  and writes new segments in the newer format.
- **The index** is written when a segment is sealed, and is rebuilt from the segment
  when it is missing or doesn't match.
- **A segment is full** when the next entry wouldn't fit in 64 MiB. The next segment
  starts at the next offset.

**What the Rust log leaves on disk:**

| Operation | On disk |
|---|---|
| Opening an empty directory | A segment at the offset after the database's commit offset: `0.txnx` for a new shard. |
| Recovery | The last segment is scanned. A damaged tail that starts past the committed offset (the database's, when the log opens) is a write that a crash cut short: it is dropped, and its bytes are zeroed. Damage at or below it fails the open. |
| Truncating to an offset | The segments above it are deleted, and the bytes after that entry are zeroed. A truncation that would drop a committed entry fails. |
| Installing a snapshot | Once the snapshot is in the place of the store (§2.3), the log's directory is renamed, then removed: a crash leaves the whole log or none. The log then opens again, empty, after the last entry of the snapshot, and starts over at the first entry that the leader sends, chained after the CRC that comes with it. |
| Starting over at an offset | The new first segment is written as `reset-<offset>.pending`, a name that the Go server doesn't list. The old segments are removed, then it takes its own name: a crash leaves the old log or the new one, empty. |
| Trimming | Once all the entries of the oldest sealed segment are past `storage.wal.retention`, and in the database, the database is flushed, then the segment is deleted. |

**Durability.** Every entry is acknowledged once it is on the disk:
`storage.wal.sync` is ignored, with a warning. The Go log maps its segments in memory
and syncs the mapping; fanwal doesn't map files, which would stop the shard's thread
on a page fault, and writes with direct I/O where the file system supports it.

**Memory.** `storage.wal.cacheSizeBytes`, 268435456 (256 MiB) by default, is the limit
of the memory that all the logs of the server cache their entries in. The key is the
Rust server's only: the Go server's YAML parser ignores a key it doesn't know, so a file
that sets it still loads there, but `conf/schema/dataserver.json`, which the Go options
generate, doesn't list it, and an editor that checks the file against it flags it.

### 2.3 Snapshots

A follower too far behind receives the whole database (`SendSnapshot`).

- **Taken** by flushing the store and checkpointing it into
  `snapshots/shard-<id>/snapshot-<n>`, with the encoding marker linked beside it.
  Closing it removes its files. The Rust server leaves the directory behind, empty, as
  roble's filesystem removes no directory: a snapshot of the same name takes its
  directory as long as it holds no file. The files that a crash leaves go when their shard
  opens again, or is deleted, where the Go server removes the directory `snapshots` whole
  when it starts. Those of a shard that the server never gets again stay.
- **Sent** as its files, in the order of their names, each cut in chunks of 1 MiB:
  `SnapshotChunk` carries the term, the file's name, the chunk's index and count, and
  the content. The namespace, shard and term are request headers.
- **Installed** by writing and syncing the files of the new store beside the old one,
  then, once all of them are there, closing the log and the old store, moving the new
  one into its place, and only then removing the log (below). The answer is the commit
  offset read from the installed store. The Go server clears the log and closes the
  store at the first chunk.
- **Filtered** for a member of a split child, to the hash range of the child (§2.1),
  before the new store takes its place. The Go server filters the store once it is there:
  a process that dies in between comes back with the commit offset of the snapshot, and
  the records of the other child too. The split, which waits for that offset, can then
  complete before the parent has sent its snapshot again, and the child keeps them.
- **Refused** by a leader, if the snapshot is of its own term. So a shard splits onto a Rust
  server only under a coordinator of v0.18.0 or later: those of v0.17.0 and v0.17.1 elect
  a leader of the empty child first, then send that leader the snapshot of the parent in
  the same term.
- **Not installed** by a member that has all of it already, and nothing that the leader may
  not have: from this leader, whose acks were lost, or as it has applied all that it has. It
  answers the offset of the snapshot, and the leader sends the entries after it again.

**The installation is made safe against a crash** (D22). In both servers, it keeps one
whole store on disk at every step, and makes each step durable before the next one
relies on it:

1. It writes the new files in `snapshots/shard-<id>/install-<n>`, and syncs them and their
   directory. It also syncs `<db>`, where the directory of the namespace may be new.
2. It renames the old store to `shard-<id>-backup`, and syncs the namespace's
   directory.
3. It renames the new store into place, and syncs the directories on both sides of
   the rename.
4. Only then it removes the backup.

A rename is durable only once its directory is synced. Without the syncs of steps 2
and 3, a machine crash could keep the removal of the backup and lose the rename that
replaced it, which leaves no store at all. The tests stop the installation at each
operation on the disk, by a failure, the death of the process and a crash of the
machine, on Pebble's crashable filesystem in Go and on the simulated disk in Rust
([testing](5-testing.md) §2), and check that the shard opens with the old store or the
new one. Until step 4, the shard takes the disk of both stores.

It uses the same names in both: what is left in `snapshots` is gone before a shard opens,
and either server, when it opens a shard, puts a backup back if the store is missing and
removes it if the store is there, as after an interrupted conversion (`checkConvertDB` in
Go). So after a crash at any point, whichever implementation starts next finds the old
store or the new one, whole.

**The log goes with the old store, and not before.** It has entries that the member
acknowledged, and that the old store may not have on disk. Nor may it stay beside the
new store, which may not know some of its entries. So the rename of step 3 settles both:
the new files come with a mark, the empty file `temporary.000000.dbtmp`, which says that
the log beside them isn't theirs. A shard that finds the mark as it opens, at the end of
the installation or after a crash, removes the log, then the mark. Each is durable
before the next, and step 3 before both: the process can have died between its rename and
its syncs, so the shard syncs the two directories again. Only then it opens the store,
which it may convert to another key encoding, and a new log. So whenever the process dies,
or the machine loses power, the shard has its old store and its log, or the new store
without it.

The mark has the name of a temporary file of Pebble's, with a number that Pebble gives
to none. roble leaves such a file alone, and Pebble removes it, durably, as it opens a
store. So the mark never has the Rust server remove a log that a Go server wrote to
since.

A Go server that starts between step 3 and the removal of the log keeps that log beside the
new store, which it never does itself. It can follow: the member tells the end of its log,
with the commit offset of the store, and gets the entries after it, or the snapshot again.
But the entries of its log that the leader doesn't have stay there. And while its log ends
before the store does, it can't lead: up to 0.17.1 it acknowledges writes that no other
member holds, and later its writes fail. So a Rust server that was killed, or lost power,
starts once more before its node goes back to the Go server (§5).

**An installation that ends before the snapshot is in its place**, as its leader is
gone, as the shard has gone on meanwhile (D53), or as it fails, leaves the follower all that it
had: its store, its log, and the commit offset that its leader told it. The next
election counts on them. A member that answered with less than it acknowledged could
have the coordinator elect a leader without an entry that is committed: of the Go
server's members, one whose installation fails has lost its log. A crash loses only the
commit offset that it heard.

**An installation that fails after that** leaves it the new store, and an empty log. The
member still tells the commit offset that it heard, below which the leader truncates
nothing. Its head is the store's commit offset, of no term, as with a snapshot just
installed: the leader streams the entries after it if its log still has the next one,
and sends the snapshot again otherwise. While the log can't be removed, the shard
doesn't open.

**The backup is put back before the key encoding is read.** A shard opened without a
key sorting, as a follower is by `Replicate` or `Truncate`, takes its encoding from the
store's marker file (§2.1). Both servers restore a backup first, so the marker they read
is the restored store's. The Go server did it in the other order before PR #1918
(`newKVPebble`): with the store missing it found no marker and took the hierarchical
encoding, then restored the backup and converted it. While the only thing that left a
backup there was an interrupted conversion, that did no harm: a natural store is only
ever being converted to the hierarchical encoding, which is what the fallback picked.
The installation above is what makes it wrong: it leaves a natural store under the
backup name with no conversion under way, and a Go server without the fix would convert a
namespace sorted naturally to the hierarchical encoding. So the scheme depends on that
fix in the Go release a node downgrades to: it is in none yet (§5).

The files are Pebble's, moved as they are from one node to another. So a snapshot from
a Go leader is what a Rust follower opens, and the reverse, which is why roble's
compatibility with Pebble's files is a matter of correctness in a mixed cluster and not
of convenience.

A shard of the Go server has two more methods, for a backup: `Checkpoint` takes a snapshot of
its database, whose offset and term `ReadCheckpoint` reads, and `WithDatabase` runs a function
on the directory of the database that a checkpoint was taken from. The Rust server has no
counterpart of them yet, for lack of a caller: in Go too, only the tests call them.

## 3. Bytes that two nodes must agree on

Reading each other's files isn't enough. Each replica keeps a checksum of what it
wrote, so for the same input the two implementations must write the same bytes.

**The checksum.** A write becomes one batch of the store per `WriteRequest`, and the
database's checksum is CRC-32C chained over the bytes of each such batch, in Pebble's
representation (`PebbleBatch.Checksum`), once `FEATURE_DB_CHECKSUM` is enabled or a
checksum is already stored. The leader proposes a `RecordChecksumRequest` every
`scheduler.checksum.interval`, 5 minutes by default, and each replica that applies it
publishes its checksum as `oxia_dataserver_db_checksum`. Neither the data server nor
the coordinator compares the replicas: the metric is what shows that one of them
diverged, and the tests of `tests/control` compare them directly. A Rust replica that
builds a batch one byte differently reports a corruption that isn't one, in every shard
it shares with a Go node.

**What is in a batch**, in order (`db.processWrite`):

1. The operations of the request: all the puts, then the deletes, then the range
   deletes. With `FEATURE_ORDERED_WRITES`, by their `op_index`.
2. `__oxia/commit-offset`.
3. `__oxia/last-version-id`.
4. `__oxia/notifications/<offset>`, when notifications are enabled, even when empty.
5. `__oxia/checksum`, which is the checksum of 1 to 4 and is not covered itself.

A put is itself several records, in a fixed order: the shadow key of an ephemeral
record, its secondary index entries, then the record. A delete or a range delete
removes them in a fixed order too, and a range becomes one range deletion above 100
keys and one deletion per key below ([architecture](2-architecture.md) §5).

**What decides the bytes:**

| | Rule |
|---|---|
| A record's value | A `StorageEntry` as the Go generated code encodes it: fields in ascending number, zero scalars and an empty value left out, an optional field written whenever it is set, even to zero, and the unknown fields of the entry it replaces written again after the known ones. |
| An internal value | A number in decimal ASCII, or JSON, wrapped in a `StorageEntry` with a version id of -1. |
| Keys | The encodings of §2.1. Index keys and the shadow keys of ephemeral records escape the record's key with Go's `url.PathEscape`. Sequence keys append `-%020d`. Notification keys are `%016x` of the offset. |
| Notifications | One batch per write, sorted by key, the last operation of each key kept. A put is notified with the type of the version that it wrote, not of the change across the write: `KEY_CREATED` when the record's modifications count is 0, `KEY_MODIFIED` otherwise. So two puts of a new key in one write notify `KEY_MODIFIED` at the second version, and a delete then a put of a key notify `KEY_CREATED`. A range delete is notified under its start key, so it supersedes the operations on that key before it, or is superseded by the ones after it. |
| Time | The timestamp of the log entry, which the leader took from its clock when it proposed. A replica never uses its own clock in a write's batch. |
| Ids | A version id is the last one plus one. The exception is a put that carries `override_version_id`: its record takes that id and the counter doesn't move, so the next automatic id is still the last automatic one plus one. `override_modifications_count` replaces the record's count the same way. A session id is the offset of the entry that created it. Nothing is random. |
| Features | Features 1 to 9 and 13 each change the bytes of a write's batch, and 10 does on the child of a split; 11 and 12 change none. Both implementations must hold the same set for the term, which the protocol already ensures (§4). |

**Batches outside the checksum** are not chained: control requests, rejected writes, the
term and its options, the split filters, and the trimming of old notifications. Those
are also the ones that use the replica's own clock, and the trimming happens at each
replica's own pace.

**A log entry** is encoded again by each node that appends it, from four fields in
order (term, offset, value, timestamp), and the log's CRC chain runs over those bytes.
The value inside it is the leader's encoding of the requests, carried as it is. Each
replica publishes the chain as `oxia_dataserver_wal_checksum`, so these bytes must match
too.

The rule that follows: nothing a replica writes into a write's batch may come from the
replica itself. Not its clock, not a random number, not the order of a hash map, not its
encoder's choices. Everything comes from the log entry, from the database as it was
before the entry, and from the term's options.

The comparison test of phase 0 applies the same entries with both implementations and
compares the batches byte for byte, under every set of features
([testing](5-testing.md) §3).

## 4. Behaviour

What the ported tests define (D5). The parts that no file or message shows:

- **Features.** The thirteen features of `main` gate behaviour per term. A data server
  lists the ones it supports in `Handshake`, the coordinator picks a set for each term,
  and a node reports the ones already enabled in its database, which a new term must
  cover. A Rust data server lists a feature only once it implements it, and a shard
  whose database has a feature the Rust server lacks can't be placed on it. So a Rust
  data server belongs in a real cluster once it has all thirteen
  ([implementation plan](implementation-plan.md) §4, phase 3).
- **Health.** The default service serves from the start. `oxia-readiness` is unknown
  until the first assignments arrive, then serving. A shutdown turns both off, and ends
  the watches with `OK`. A watch of the Go server often ends without that last status.
  The Rust server always sends it first, so the coordinator, which probes and watches
  the default service, learns at once that the node stops. It refuses a watch that comes
  after that, with `RESOURCE_UNAVAILABLE` and no status. The Go server may send one: a
  client of gRPC then watches again at once, and so without a pause until the server has
  closed, where one that got no status waits first.
- **Clients that stop reading.** In Go, one that takes nothing more of a scan holds up
  the close of the database, and so the install of a snapshot, a deletion and the stop
  of the server, for as long as it stays connected. The Rust server gives the reads 5 s
  to end as the database closes, then ends those left, with `RESOURCE_UNAVAILABLE`: a
  long scan is cut too, which Go lets end. As it stops, it gives the calls left on each
  port 5 s more, once its shards are closed ([routing](3-routing.md) §8).
- **A follower that truncates its log.** The leader names its own last entry of the term of
  the follower's last one, or of an earlier term. A Go follower drops the entries after that
  offset, whatever their terms, and answers with the leader's term. So it can keep an entry
  that the leader doesn't have, or refuse an offset past its end, which fails the election
  (#2537). A Rust follower drops those of a later term too, and answers with its last entry,
  so that a Rust leader asks again if it doesn't have that one
  ([architecture](2-architecture.md) §3.3). It takes both: a Go leader asks only once, and a
  Go follower goes by the offset alone, whatever its leader is.
- **The instance id.** `Handshake` binds a data server to a cluster by writing the id
  to the `MANIFEST`, answers `BOUND`, `ALREADY_BOUND` or `MISMATCH`, and the internal
  port refuses calls with another id. The Rust server refuses an id that isn't UTF-8,
  with `INVALID_ARGUMENT`. The Go server takes it, but writes it with U+FFFD in place of
  the bad bytes, so once it restarts it belongs to another instance.
- **Standalone.** One namespace, `default`, whose shards the server leads itself, with
  a replication factor of one. Its assignments name as leader the authority the client
  connected to. It enables ten of the thirteen features: not the checksum, the deferred
  split filter or the commit advertisement. It has no internal port and no `MANIFEST`.
- **Containers.** The Go server runs under the default seccomp profile of Docker and
  Kubernetes (`RuntimeDefault`), which refuses io_uring. So does the Rust server: there
  its I/O polls with epoll, and the file system's operations run on compio's pool of
  threads.
- **Open files.** As they start, `server`, `standalone` and `coordinator` raise the soft
  limit of open files to the hard one, as Go's runtime does for every program, though Go
  stops one short of it. A data server keeps files open for each of its shards, and the
  usual soft limit, 1,024, is too low for some hundreds of them. A server embedded in
  another process keeps the limit of its host.
- **Periods and limits.** Log retention and notification retention, 1 hour each. The
  trimmer of the log runs every 10 minutes, but as often as the retention if that is
  shorter, which Go's doesn't. A session's timeout is the client's, refused with
  `INVALID_SESSION_TIMEOUT` outside the server's minimum and `MaxSessionTimeout`.
- **Configuration.** The same YAML keys and the same flags, with the same defaults
  (`oxiad/dataserver/option`, `cmd/server`, `cmd/standalone`). A file that the Go
  server accepts is one the Rust server accepts, but for a float where an integer goes,
  such as `readCacheSizeMB: 1.5`, which Go truncates, and for YAML 1.1's booleans in
  quotes, such as `sync: "yes"`, which Go reads as booleans: a value in quotes is a
  string, which a boolean or a number refuses, as Go refuses `sync: "true"`. As Go's
  yaml.v3 does, the Rust server ignores the keys it doesn't know, refuses a key given
  twice, reads the first document only, a null as the default, YAML 1.1's booleans
  (`yes`, `off`) and merge keys. Unlike Go, which reads a null first document as no
  options, it skips the null documents before the first one with options.
  The coordinator takes the keys since Oxia 0.17 only, and refuses the former ones, which
  Go still takes, rather than ignore them ([the coordinator and the
  rest](6-coordinator.md) §3.3).
- **Metrics.** What Oxia itself measures keeps its names, units and labels on
  `/metrics`, since dashboards and alerts read them: about sixty under `oxia_server_`
  and `oxia_dataserver_`, and the gRPC counters. They are named as Go 0.18 names them
  (since 0.16.2, whose OpenTelemetry exporter puts `count` in the names, as
  `oxia_server_db_puts_count_total`). So are the nine `process_*` metrics of
  client_golang's process collector, which `oxia-containers` reads: read from `/proc`
  as Go reads them, under Go's names, help and types, without labels: without
  `/proc`, as on macOS, only the two limits, `process_max_fds` and
  `process_virtual_memory_max_bytes`. The text format is the one of OpenTelemetry's
  Rust exporter, `opentelemetry-prometheus`: the unit and `_total` in the names,
  `otel_scope_name`, `target_info`, and the series sorted. As Prometheus keeps them,
  the samples are Go's, but for the bounds of the buckets from 1,000,000 up, which are
  written as `le="1000000"` where Go writes `le="1e+06"`: a Prometheus before 3.0
  keeps them as other series than Go's. The text differs from Go's otherwise only in
  what Prometheus doesn't keep: the order of the labels, and `otel_scope_version` and
  `otel_scope_schema_url`, which are empty. They are served on
  `observability.metric.bindAddress`, over HTTP or TLS, as Go's `PrometheusMetrics`
  serves them, with a 404 for any other path, and an accept that fails for a while is
  retried as Go's `http.Server` retries it. Where the endpoint differs, because it
  is grpc-compio's HTTP/1.1 server: it speaks HTTP/1.1 alone, where Go's offers
  HTTP/2 over TLS too; it doesn't compress, where promhttp compresses for a scraper
  that asks for it; it sends no `Date` header, and refuses a head over 64 KiB, where
  Go takes 1 MiB; and it gives a request's head 120 s, where Go gives it 1 s, and
  closes a connection that is idle for as long, which Go keeps.
  These change, with the first release:
  - **The store's metrics are roble's own** (D21), each tagged with its namespace and
    shard, and as coming from Oxia. The twenty or so named after Pebble
    (`oxia_server_kv_pebble_*`) are gone, with what they said of Pebble's internals.
    Three dashboards of `deploy/dashboards` read them and change with it:
    `oxia-nodes`, `oxia-shards` and `oxia-overview`.
  - **The latencies are in seconds** (D47), nanometer's: those of the data
    server, as `oxia_server_db_get_latency_milliseconds`, which becomes
    `oxia_server_db_get_latency_seconds`. Their buckets are nanometer's, five
    per decade from 100 ns to 63 s, in place of Go's, from 0.1 ms to 50 s. Three
    dashboards of `deploy/dashboards` read them, and their panels' units change with
    the names: `oxia-nodes`, `oxia-shards` and `oxia-overview`.
  - **The Go runtime's metrics are gone**, and the `oxia-golang` dashboard with them.
  - **`oxia_build_info`** keeps `version` and `commit`. Its third label, `go_version`,
    becomes `rust_version`: no dashboard here, nor the Helm chart, reads it.
  - **A series is exported from when what it measures starts**, at zero, where Go
    exports one once it is first recorded: nanometer makes the series of a counter or
    a histogram with its handle. A gauge that is set still waits for its first value,
    and its series goes once its last handle is dropped.
  - **A metric has at most 65,536 series**, where Go has no limit: the Rust SDK can't
    turn its limit off, and sizes each instrument's table to it up front. Past it, the
    series of a metric fold into one, `otel.metric.overflow`.
  - **A unary call that authentication refuses counts no message received**, where Go
    counts one: Go decodes the request before its interceptors run, and the Rust
    server checks the token before it reads the message.
  - **A stream whose client goes away ends as `Canceled`** in `grpc_server_handled_total`,
    where Go counts what its handler returned: `OK` for `GetShardAssignments`, and
    `Unknown` for `WriteStream`, `GetNotifications` and `GetSequenceUpdates`. The panel of
    `oxia-grpc` that shows the codes other than `OK` gets the first of them too.
- **Logs.** Structured, as text or as JSON by the same flag, through `tracing`. The
  lines are not kept word for word (D23). The version, the commit and the Rust version
  are logged at start, as `oxia version` gives them today. `server`, `coordinator` and
  `standalone` print Go's banner to stdout before they start, byte for byte, and none
  with JSON logs; its pprof line always says `disabled`, as `oxia-rs` has no pprof server.
  Tests that start a server in a container wait for a line of the log today. The Rust
  server is ready when `oxia-readiness` serves, which is what they are to wait for
  instead (D32, [the coordinator and the rest](6-coordinator.md) §6.2). The text has
  colours on a terminal only, where Go writes them to a file or a pipe too, and
  `NO_COLOR` turns them off, as in Go.

## 5. Switching a node

An upgrade is a version upgrade. The first release with the Rust data server ships it
as the `oxia` binary (D14), so a node goes from the last Go release to that one as it
goes between any two releases: stop one process and start the other, with the same
configuration and the same directories. A downgrade is the reverse. For that to hold at
any moment, including after a crash:

- **A clean stop or a crash, either way.** The next process recovers the log by the
  rules of §2.2, opens the store as of its last flush, and replays the log from the
  store's commit offset. Both implementations do exactly this, so neither needs the
  other to have stopped cleanly.
- **Never a format the other can't open** (D4). The Rust server writes the store at
  the format the Go server sets, the log in the formats of §2.2, and nothing else. If
  the Go code raises Pebble's version or format, roble moves first.
- **Never both at once.** Pebble locks the file `LOCK` of a store with `fcntl`
  (`F_SETLK`). roble used `flock`, which Linux keeps apart from `fcntl` locks, so the
  two could have opened one shard together. roble now takes a lock that Pebble's
  conflicts with: on Linux an open file description lock over the same range, which
  still belongs to the open and not to the process, and elsewhere `flock`, which those
  systems already check against `fcntl`. Its tests run each engine against the other's
  lock, in both directions. It shipped in roble 0.3.0.
- **From 0.15 or later** (D20). The Go server has converted a store's key encoding on
  opening since 0.15.0, and roble can't read the encoding before it (§2.1). So a node
  goes to the Rust server from a Go release of 0.15 or later, on which its shards have
  been opened.
- **An interrupted conversion or snapshot.** What one implementation left half done,
  the other finishes or discards as the first would (§2.1, §2.3). For a snapshot left
  between its two renames, that needs the Go server to put a backup back before it
  reads the key encoding, which `main` does since PR #1918, and no release yet (§2.3).
  The mark of a snapshot whose log isn't gone is the Rust server's alone, and Pebble
  removes it, but the log stays (§2.3): before a downgrade, a Rust server that didn't
  stop cleanly starts once more, and opens its shards.
- **A feature in the database.** A node only goes to an implementation that has every
  feature its databases have enabled (§4).

In a cluster with both, a leader of one implementation and followers of the other
exchange log entries, snapshots and checksums. Nothing in the protocol says which
implementation a node is, and nothing should need to.

## 6. Following `main`

The port tracks `main` (D8), and `main` moves: 14 commits since `v0.18.1-rc3`, six of
them in the data server or the code it shares.

- **A baseline.** The Rust workspace records the commit of `main` that the Rust code
  matches.
- **What is owed.** Every change after the baseline to Go code that is converted
  already is owed: ported, with its tests, or marked as not applying, with the reason.
  When nothing is owed up to a commit, the baseline moves to it.
- **A change to code not converted yet** isn't owed: the step that converts that code
  takes it in, as it reads the Go code at the baseline, and until then the ledger keeps
  its tests owed. So the baseline follows `main` from step to step, while what is
  converted grows to `oxiad`, `common`, `cmd` and `tests` by the first release (D18):
  the coordinator and the commands as well as the data server, and the backups, which
  are still being written in Go (D34).
- **The tests' ledger** is the other half: a Go test added after the baseline is a
  line with no Rust counterpart ([testing](5-testing.md) §2).
- **The protocol comes for free.** The Rust messages are generated from the same
  `common/proto` files, so a new field exists in Rust as soon as it is merged. A new
  feature number doesn't: the Rust server doesn't list it until it implements it (§4).
- **Formats change in Go first.** A change to a file format, to the bytes of a write
  or to the protocol is made in the Go code, behind a feature, and then ported. The
  Rust server never leads.
- **A release.** A Rust data server is released against a Go release: the one whose
  commit is its baseline.

## 7. Open questions

None is open in this document. The ones it had were answered in review: the oldest key
encoding (§2.1, D20), the store's metrics and the build's labels (§4, D21), the
durability the Go server lacks (§2.2, §2.3, D22), the logs (§4, D23), and the lock of a
store (§5).
