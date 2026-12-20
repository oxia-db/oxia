# Sessions and ephemeral records

A client creates a session on each shard it writes ephemeral records to,
and keeps it alive with keep-alives. When the session ends, Oxia deletes its
ephemeral records. This document states when that happens, and what Oxia
guarantees about it under failures. The Go and Rust data servers behave the
same way.

## Lifecycle

- **Create.** The leader of the shard writes the session's key, with its
  timeout and client identity, in a log entry. The session's id is that
  entry's offset.
- **Keep-alive.** The leader moves the session's deadline to the time of the
  keep-alive plus the timeout. Keep-alives are not written to the log, so
  only the leader that received them knows when the last one came.
- **Close.** A client that closes its session gets its ephemeral records
  deleted right away: the leader writes the delete of the session's key, and
  every replica deletes the session's records when it applies that entry.
- **Expiry.** Once a session's deadline passes, the leader writes the same
  delete. The records are gone once that entry is committed.

## A new leader starts the timeout again

A leader that takes over a shard reads the sessions from its database and
starts each one's timeout at the time of its election. It cannot do
better: the keep-alives went to the old leader, and are in no log. ZooKeeper
does the same with its sessions after a leader change.

So a session can also outlive its client's last keep-alive when the leader
that expired it could not commit the delete. That happens when the old
leader was cut off from its followers, or lost its term while the delete
waited for acknowledgements. The delete is then never committed, and the new
leader expires the session again, a full timeout after its election.

On the Go data server, that lost delete is logged as
`Failed to delete expired sessions` with the error
`oxia: failed to append to wal: oxia: resource unavailable`. Despite its
wording, the entry was written to the WAL: the error comes from the wait
for the followers' acknowledgements, which is cancelled when the term ends.
It is not a disk error, and not back pressure from the WAL.

## The bound

The ephemeral records of a client that crashed are deleted within

```
timeout after the later of
  - the client's last keep-alive that the leader received, and
  - the last leader change of the shard,
plus the time to commit the delete
```

Some consequences:

- **No failures:** within about one timeout after the crash.
- **One failover after the crash:** within a timeout after the new leader
  is elected, so the time the failover took plus up to two timeouts. A
  failover that takes 30 s, with a 30 s timeout, gives about 90 s.
- **Repeated failovers:** if a shard's leader changes more often than the
  session timeout, the session doesn't expire until the leader stays put
  for a full timeout.
- **A stalled cluster:** the delete is written when the deadline passes, but
  commits only once a quorum of the shard's replicas can acknowledge it.

A session never expires early: a live client's records are kept for at
least a timeout after its last keep-alive that the leader received. A client
whose keep-alives don't reach the leader for a timeout, for example during a
network partition or a long pause of the client process, has its session
expired. Its next request fails with `SESSION_DOES_NOT_EXIST`, and it has to
create a new session and write its records again.
