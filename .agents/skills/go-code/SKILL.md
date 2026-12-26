---
name: go-code
description: Rules for the Go code of Oxia on errors, retries, event loops and shared mutable state. Use before writing or reviewing Go code under cmd/, common/ or oxiad/, above all when it retries, starts a goroutine, or adds a lock, an atomic, a cache or a field that goroutines share.
---

# Go code

## Errors and Retries

- **Return errors, don't retry inside**: a function that does the work returns its error to the caller, and never
  retries in place. The caller decides whether and how to retry.
- **Retry in a wrapper**: when an operation must be retried, wrap it in `xxxWithRetries`, which calls `xxx`, e.g.
  `deleteShardWithRetries` and `deleteShard`. Retry with `oxiatime.NewBackOff(ctx)` so that it stops when the
  component closes, and mark the errors that must not be retried with `backoff.Permanent`.
- **Don't block an event loop**: a handler of an event loop never retries in place. If it fails, it sends its
  message to the channel again later, e.g. with `time.AfterFunc(time.Second, ...)`, or leaves it to the next
  periodic round. A request that has a caller waiting for it, e.g. a change of ensemble, fails fast instead and its
  caller retries it.

## Concurrency: Avoid New Shared Mutable State

Shared mutable state (a struct field, package-level variable, map, or slice that more than one goroutine reads
or writes) is the main source of data races and lock-ordering bugs in this codebase. Treat adding one as a design
decision, not a convenience.

Before introducing new shared state, stop and look for a design that avoids it:

- **Confine ownership**: keep the state inside a single goroutine (e.g. an event loop or controller run loop) and
  have other goroutines talk to it through channels or by submitting work to that loop.
- **Pass, don't share**: pass values as function arguments or return values, or send immutable copies/snapshots
  instead of exposing a pointer to live data.
- **Derive instead of cache**: recompute the value from existing authoritative state (e.g. metadata, the WAL,
  Pebble) rather than mirroring it in a second variable that has to be kept in sync.
- **Reuse existing state**: extend a structure that already has a clear owner and synchronization rather than adding
  a parallel one.
- **Make it immutable**: build it once before any goroutine starts and never modify it afterwards.

Only when none of these fit should you add shared mutable state, and then make ownership explicit:

- **Exactly one owner**: name the single component or goroutine that owns the state. Only the owner creates,
  mutates, and tears it down.
- **Everyone else is a borrower**: borrowers only read, through an accessor the owner provides (a locked getter, a
  snapshot copy, or a read-only view). A borrower never writes the state, never keeps a reference past the call
  that lent it, and never hands it on to a third party.
- **Borrowers ask, they don't write**: when a borrower needs a change, it asks the owner (method call, channel
  message, or submitted task) and the owner applies it.
- **Document it on the field**: write down the owner, the borrowers, and the lock or mechanism that protects it.
  If you cannot name a single owner, the design is not ready.
- Prefer guarding it with an existing lock of the owning struct over adding a new lock; never acquire locks in an
  order that differs from existing code.
- Use `atomic` types only for independent single values; do not combine several atomics to represent one invariant.
- Cover the concurrent access in tests and run them with `-race`.
- Call out the new shared state in the PR description: its owner, its borrowers, and why it could not be avoided.
