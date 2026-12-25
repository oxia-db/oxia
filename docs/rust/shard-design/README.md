# The components of a shard

A draft of the data server's replication, as a small crate that runs. It changes no code of
the server: it is here to settle the components, and how they hold together, before they
replace `LeaderController` and `FollowerController`.

```bash
cd docs/rust/shard-design
cargo test
```

## Where to start reading

| File | What it defines |
|---|---|
| `src/shard/mod.rs` | `ShardRole`: what can be asked of a shard, in three groups: calls (`&self`), changes within a role (`&mut self`), and changes of role (`self`, which give the shard back). |
| `src/shard/shard.rs` | `Shard`: `NotMember`, `Fenced`, `Follower` or `Leader`. |
| `src/shard/handle.rs` | `ShardHandle`: the gate that every call passes, and that a change closes. |
| `src/shard/{fenced,follower,leader}.rs` | What each role holds, and how it becomes the next one. |
| `src/quorum/quorum.rs` | `Quorum`: the leader's only writer of the log. It proposes, counts, and moves the commit offset. |
| `src/quorum/votes.rs` | `Votes`: which offsets a majority holds. Pure. |
| `src/replica/` | `Replica`: `Local` applies, `Upstream` receives from the leader, `Downstream` sends to a member. |
| `src/statemachine.rs` | `StateMachine`: the database. |
| `src/oxia_async.rs` | `Promise`, `Resolver`, and `Tasks`: a `CancellationToken` and a `TaskTracker` that end together. |
| `src/tests.rs` | Three members: writes, a failed sync, a promise of an ended term, elections, a snapshot, a freeze. |

## How a component closes

Every component that runs tasks holds a `Tasks`, and closes in the same way:

1. cancel its context, which cancels those below it;
2. close its tracker, and wait until every task has ended.

Cancelling asks a task to end, and never cuts it. A task waits for its context wherever it waits
for something that may not come: a commit, a leader, a follower, a retry. It doesn't where
stopping would leave something half done: an apply, or the entries in flight.

A parent closes its children first: the Quorum its Downstreams, then a role its Quorum or its
Upstream and its Local, and last the shard its log and its database.

## What is a model here

- `src/fanwal.rs` is fanwal in memory, with the API below, which 0.8 doesn't have. A failed
  sync does what 0.8 does: every append that isn't durable fails, and the log goes on at its
  durable head.
- `src/statemachine.rs` is a map, not roble, and `src/rpc.rs` calls the other members in the
  process, not through gRPC.
- The tasks run on tokio, not compio.

So the tests say that the components fit together. They say nothing yet of the real log, the
real database, or gRPC.

## What it needs from fanwal

1. `Log::append(offset, entry)`, which refuses any offset but the next one, and writes nothing
   then: an entry holds its own offset, and must never land at another.
2. `Log::next_offset()`: the offset that the next append must have. After a failed write it is
   the durable head again, so the log's own counter is the only one.
3. `Log::reset(offset, previous_crc)`: empties the log, which goes on at `offset`, chained after
   `previous_crc`. The first entry after a snapshot brings that CRC, and the log's handles stay
   valid.
4. `CommitWatch::subscribe()`: a subscription reads the commit offset and waits for one, and
   can't set it. Any number at once.
