// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! The waiters of the sequences, as `db_sequences_wait_tracker.go` keeps them
//! in Go: each waits for the last key of a sequence, which the writes that
//! commit a key of the sequence give it.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

/// The waiters of the sequences of a database.
///
/// The database owns them: it gives them the keys that its writes commit, and
/// ends them when it closes or drops. Each [`SequenceUpdates`], held by the
/// task that waits on it, borrows them to wait for its keys and to leave. The
/// tasks of a shard run one at a time, in its slot, and none of them holds a
/// borrow of the waiters across a wait: they need no lock.
#[derive(Debug, Default)]
pub(crate) struct SequenceWaiters {
    waiters: Rc<RefCell<Waiters>>,
}

/// The waiters of each sequence, by its key, in the order they came. The
/// sequences are in the order of their keys, rather than of a hash, so that a
/// simulation wakes the waiters in the same order at every run.
type Waiters = BTreeMap<Vec<u8>, Vec<Rc<RefCell<Slot>>>>;

/// What a waiter is given, and who waits for it.
#[derive(Debug, Default)]
struct Slot {
    /// The last key of the sequence, while it is `pending`.
    key: Vec<u8>,
    /// Whether the waiter has a key that it didn't receive.
    pending: bool,
    /// Whether a write gave the waiter a key: the one that the read found when
    /// the waiter registered is older.
    updated: bool,
    /// Whether the database ended the waiter.
    ended: bool,
    /// The task that waits for a key.
    waker: Option<Waker>,
}

impl Slot {
    /// Gives the waiter `key`, in place of a key that it didn't receive: only
    /// the last one counts.
    fn give(&mut self, key: &[u8]) {
        self.key.clear();
        self.key.extend_from_slice(key);
        self.pending = true;
    }
}

impl SequenceWaiters {
    /// Registers a waiter of `sequence`, which gets the key of every write
    /// that commits one of the sequence from now on.
    pub(crate) fn register(&self, sequence: &[u8]) -> SequenceUpdates {
        let slot = Rc::<RefCell<Slot>>::default();
        let mut waiters = self.waiters.borrow_mut();
        let slots = waiters.entry(sequence.to_vec()).or_default();
        slots.push(Rc::clone(&slot));
        SequenceUpdates {
            sequence: sequence.to_vec(),
            slot,
            waiters: Rc::clone(&self.waiters),
            key: Vec::new(),
        }
    }

    /// Gives `key`, a key of `sequence` that a write committed, to the waiters
    /// of the sequence, as Go's `SequenceUpdated`.
    pub(crate) fn updated(&self, sequence: &[u8], key: &[u8]) {
        let waiters = self.waiters.borrow();
        for slot in waiters.get(sequence).into_iter().flatten() {
            let waker = {
                let mut slot = slot.borrow_mut();
                slot.updated = true;
                slot.give(key);
                slot.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

impl Drop for SequenceWaiters {
    /// Ends the waiters, as Go closes them with the database: a waiter still
    /// receives the key that it was given, then ends.
    fn drop(&mut self) {
        let waiters = std::mem::take(&mut *self.waiters.borrow_mut());
        for slot in waiters.into_values().flatten() {
            let waker = {
                let mut slot = slot.borrow_mut();
                slot.ended = true;
                slot.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

/// The last key of a sequence, as Go's `sequenceWaiter`: the one that the
/// database held at first, if any, then the key of every write that commits
/// one. Of the keys that it didn't give yet, it gives only the last.
///
/// Dropping it removes it from the waiters of the sequence, as Go's `Close`.
/// It doesn't keep the database open.
#[derive(Debug)]
pub struct SequenceUpdates {
    sequence: Vec<u8>,
    slot: Rc<RefCell<Slot>>,
    waiters: Rc<RefCell<Waiters>>,
    /// The key that it gave last, whose buffer the slot takes for the next one (D39).
    key: Vec<u8>,
}

impl SequenceUpdates {
    /// Waits for a key that it didn't give, and gives it, or none once the database closed and it
    /// gave the last one.
    pub async fn next(&mut self) -> Option<&[u8]> {
        let given = poll_fn(|cx| {
            let mut slot = self.slot.borrow_mut();
            if slot.pending {
                slot.pending = false;
                std::mem::swap(&mut slot.key, &mut self.key);
                Poll::Ready(true)
            } else if slot.ended {
                Poll::Ready(false)
            } else {
                slot.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        });
        given.await.then_some(&self.key)
    }

    /// Gives the waiter `key`, the last key of its sequence that a read found
    /// once it registered, unless a write gave it a newer one meanwhile.
    pub(crate) fn offer_read(&self, key: &[u8]) {
        let mut slot = self.slot.borrow_mut();
        if !slot.updated {
            slot.give(key);
        }
    }
}

impl Drop for SequenceUpdates {
    fn drop(&mut self) {
        let mut waiters = self.waiters.borrow_mut();
        // The database removed them all if it ended them
        if let Some(slots) = waiters.get_mut(&self.sequence) {
            slots.retain(|slot| !Rc::ptr_eq(slot, &self.slot));
            if slots.is_empty() {
                waiters.remove(&self.sequence);
            }
        }
    }
}

/// The keys that the sequential puts of a write generate, with their
/// sequences, which the waiters get once the write commits. The database keeps
/// it from one write to the next (D39).
#[derive(Debug, Default)]
pub(crate) struct GeneratedKeys {
    /// Each sequence, then its key, one after the other.
    bytes: Vec<u8>,
    /// Where each sequence ends, and where its key ends.
    ends: Vec<(usize, usize)>,
}

impl GeneratedKeys {
    /// Forgets the keys of the write before.
    pub(crate) fn clear(&mut self) {
        self.bytes.clear();
        self.ends.clear();
    }

    /// Adds `key`, which a put generated in `sequence`.
    pub(crate) fn push(&mut self, sequence: &[u8], key: &[u8]) {
        self.bytes.extend_from_slice(sequence);
        let sequence_end = self.bytes.len();
        self.bytes.extend_from_slice(key);
        self.ends.push((sequence_end, self.bytes.len()));
    }

    /// Each sequence, with its key, in the order the puts generated them.
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        let mut start = 0;
        self.ends.iter().map(move |&(sequence_end, key_end)| {
            let update = (
                &self.bytes[start..sequence_end],
                &self.bytes[sequence_end..key_end],
            );
            start = key_end;
            update
        })
    }
}

#[cfg(any(test, feature = "test-util"))]
#[allow(
    missing_docs,
    missing_debug_implementations,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::must_use_candidate,
    clippy::return_self_not_must_use,
    clippy::new_without_default
)]
#[cfg_attr(
    not(test),
    allow(dead_code, unused_imports, clippy::all, clippy::pedantic)
)]
#[path = "../test/sequences/waiters.rs"]
pub mod tests;
