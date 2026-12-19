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

//! The offsets of a leader's log, from `quorum_ack_tracker.go`: the head
//! offset, the last entry that the leader synced to its log, and the commit
//! offset, the last one that a majority of the replicas holds, as the cursors
//! of the followers learn from their acknowledgments.
//!
//! What waits for the offsets waits with a [`ProgressWaiter`], which every
//! advance wakes, as Go's goroutines wait on a condition. Go also queues the
//! callbacks of the leader's writes in its tracker, by offset, and runs them on
//! a goroutine of its own once their entries are committed: here, the one task
//! that applies the committed entries waits for the commit offset, and keeps
//! the writes in the order of their offsets (`docs/rust/2-architecture.md`
//! §3.2).
//!
//! The acker of an observer, such as a member of a split child, doesn't count
//! for the commit offset ([`new_no_op_cursor_acker`]).

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::iter;
use std::rc::Rc;
use std::task::{Poll, Waker};

use oxia_common::metric::SyncGauge;
use oxia_common::quorum::majority;

use super::bitset::BitSet;

/// The offsets of a leader's log, as Go's `QuorumAckTracker`: the head offset,
/// the commit offset, and the offset of the next entry, which runs ahead of the
/// head offset while entries are written.
///
/// The leader owns it: it takes the offsets of its entries, advances the head
/// offset once it synced them, and closes the tracker, or drops it, when its
/// term ends. The cursor of each follower borrows what the tracker shares
/// through a [`CursorAcker`], to acknowledge the entries, and each task that
/// waits for the offsets through a [`ProgressWaiter`]. The tasks of a shard
/// run one at a time, on its core, and none of them holds a borrow across a
/// wait: they need no lock.
#[derive(Debug)]
pub struct QuorumAckTracker {
    shared: Rc<Shared>,
}

/// What the tracker shares with its ackers and its waiters.
#[derive(Debug)]
struct Shared {
    /// The number of the replicas of the shard, the leader's included.
    replication_factor: u32,
    /// The acknowledgments that commit an entry: those of a majority of the
    /// replicas, but the leader's own.
    required_acks: u32,
    /// The offset of the last entry given out.
    next_offset: Cell<i64>,
    head_offset: Cell<i64>,
    commit_offset: Cell<i64>,
    /// The cursors that acknowledged each entry past the commit offset, up to
    /// the head offset, the first entry first: a cursor that acknowledges an
    /// entry twice counts once.
    pending_acks: RefCell<VecDeque<BitSet>>,
    /// The number of cursors made: the index of the next one.
    cursors: Cell<u32>,
    /// Whether the tracker is closed: the waits fail, and the acknowledgments
    /// and the advances of the head offset change nothing.
    closed: Cell<bool>,
    /// The task of each waiter, while it waits, in the order the waiters came:
    /// a simulation wakes them in the same order at every run.
    waiters: RefCell<Vec<Rc<RefCell<Option<Waker>>>>>,
    /// The gauges of the head and of the commit offsets, from
    /// [`QuorumAckTracker::report_offsets`] until the tracker closes.
    offset_gauges: RefCell<Option<OffsetGauges>>,
}

#[derive(Debug)]
struct OffsetGauges {
    head: SyncGauge,
    commit: SyncGauge,
}

impl Shared {
    fn set_head_offset(&self, head_offset: i64) {
        self.head_offset.set(head_offset);
        if let Some(gauges) = &*self.offset_gauges.borrow() {
            gauges.head.record(head_offset);
        }
    }

    fn set_commit_offset(&self, commit_offset: i64) {
        self.commit_offset.set(commit_offset);
        if let Some(gauges) = &*self.offset_gauges.borrow() {
            gauges.commit.record(commit_offset);
        }
    }

    /// Wakes the waiters that wait, to check again what they wait for.
    fn wake_waiters(&self) {
        for slot in self.waiters.borrow().iter() {
            let waker = slot.borrow_mut().take();
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }

    /// Records that the cursor `index` acknowledged the entries from `from` to
    /// `to`, included, then advances the commit offset to the last of them
    /// that a majority holds, once, so that the waiters wake once.
    ///
    /// `from` is past the commit offset, and `to` is not past the head offset.
    /// Every cursor acknowledges the entries in order from the commit offset
    /// on, so the ones that a majority holds come first.
    fn ack_range(&self, index: usize, from: i64, to: i64) {
        let commit_offset = self.commit_offset.get();
        let mut new_commit_offset = commit_offset;
        let mut pending_acks = self.pending_acks.borrow_mut();
        for offset in from..=to {
            let acks = &mut pending_acks[(offset - commit_offset - 1) as usize];
            acks.set(index);
            if acks.count() == self.required_acks {
                new_commit_offset = offset;
            }
        }
        if new_commit_offset > commit_offset {
            pending_acks.drain(..(new_commit_offset - commit_offset) as usize);
            drop(pending_acks);
            self.set_commit_offset(new_commit_offset);
            self.wake_waiters();
        }
    }
}

impl QuorumAckTracker {
    /// A tracker for a shard of `replication_factor` replicas, whose log ends
    /// at `head_offset` and is committed up to `commit_offset`, as Go's
    /// `NewQuorumAckTracker`.
    #[must_use]
    pub fn new(replication_factor: u32, head_offset: i64, commit_offset: i64) -> Self {
        let pending = (head_offset - commit_offset).max(0) as usize;
        QuorumAckTracker {
            shared: Rc::new(Shared {
                replication_factor,
                required_acks: majority(replication_factor) - 1,
                next_offset: Cell::new(head_offset),
                head_offset: Cell::new(head_offset),
                commit_offset: Cell::new(commit_offset),
                pending_acks: RefCell::new(VecDeque::from(vec![BitSet::default(); pending])),
                cursors: Cell::new(0),
                closed: Cell::new(false),
                waiters: RefCell::default(),
                offset_gauges: RefCell::new(None),
            }),
        }
    }

    /// The offset of the last entry that the leader synced.
    #[must_use]
    pub fn head_offset(&self) -> i64 {
        self.shared.head_offset.get()
    }

    /// The offset of the last entry that a majority of the replicas holds.
    #[must_use]
    pub fn commit_offset(&self) -> i64 {
        self.shared.commit_offset.get()
    }

    /// Takes the offset of the next entry, as Go's `NextOffset`.
    #[must_use]
    pub fn next_offset(&self) -> i64 {
        let offset = self.peek_next_offset();
        self.shared.next_offset.set(offset);
        offset
    }

    /// The offset that [`QuorumAckTracker::next_offset`] takes next, as Go's
    /// `PeekNextOffset`.
    #[must_use]
    pub fn peek_next_offset(&self) -> i64 {
        self.shared.next_offset.get() + 1
    }

    /// Advances the head offset to `head_offset`, once the leader synced the
    /// entries up to it, as Go's `AdvanceHeadOffset`: with no follower to wait
    /// for, the commit offset follows it. An offset that is not past the head
    /// offset changes nothing, nor does any once the tracker is closed.
    pub fn advance_head_offset(&self, head_offset: i64) {
        let shared = &*self.shared;
        let previous = shared.head_offset.get();
        if shared.closed.get() || head_offset <= previous {
            return;
        }
        shared.set_head_offset(head_offset);
        if shared.required_acks == 0 {
            shared.set_commit_offset(head_offset);
        } else {
            let added = (head_offset - previous) as usize;
            let acks = iter::repeat_n(BitSet::default(), added);
            shared.pending_acks.borrow_mut().extend(acks);
        }
        shared.wake_waiters();
    }

    /// The acker of a new cursor, for a follower that holds the entries up to
    /// `ack_offset`, as Go's `NewCursorAcker`: the ones past the commit offset
    /// count as acknowledged by it.
    ///
    /// Fails if the leader has a cursor for each of its followers already, or
    /// if `ack_offset` is past the head offset.
    pub fn new_cursor_acker(&self, ack_offset: i64) -> Result<CursorAcker, QuorumAckError> {
        let shared = &*self.shared;
        let index = shared.cursors.get();
        // As Go's unsigned subtraction, a replication factor of 0, that of a
        // request that leaves it unset, leaves room for any number
        if index >= shared.replication_factor.wrapping_sub(1) {
            return Err(QuorumAckError::TooManyCursors {
                replication_factor: shared.replication_factor,
            });
        }
        let head_offset = shared.head_offset.get();
        if ack_offset > head_offset {
            return Err(QuorumAckError::AckOffsetPastHead {
                ack_offset,
                head_offset,
            });
        }
        shared.ack_range(index as usize, shared.commit_offset.get() + 1, ack_offset);
        shared.cursors.set(index + 1);
        Ok(CursorAcker {
            shared: Some(Rc::clone(&self.shared)),
            index: index as usize,
            last_acked_offset: ack_offset,
        })
    }

    /// Reports the head offset to `head` and the commit offset to `commit`,
    /// from now on until the tracker closes, which unregisters them, as Go's
    /// leader registers the gauges of the tracker of the term that it leads.
    pub fn report_offsets(&self, head: SyncGauge, commit: SyncGauge) {
        let shared = &*self.shared;
        head.record(shared.head_offset.get());
        commit.record(shared.commit_offset.get());
        *shared.offset_gauges.borrow_mut() = Some(OffsetGauges { head, commit });
    }

    /// A waiter, for a task that waits for the offsets to advance.
    #[must_use]
    pub fn waiter(&self) -> ProgressWaiter {
        let slot = Rc::default();
        self.shared.waiters.borrow_mut().push(Rc::clone(&slot));
        ProgressWaiter {
            shared: Rc::clone(&self.shared),
            slot,
        }
    }

    /// Closes the tracker, as Go's `Close`: the waits fail, and the
    /// acknowledgments and the advances of the head offset change nothing from
    /// then on. The gauges of its offsets leave the export.
    pub fn close(&self) {
        self.shared.closed.set(true);
        drop(self.shared.offset_gauges.borrow_mut().take());
        self.shared.wake_waiters();
    }
}

impl Drop for QuorumAckTracker {
    /// Closes the tracker: the waits that it leaves fail.
    fn drop(&mut self) {
        self.close();
    }
}

/// The acknowledgments of the cursor of a follower, as Go's `CursorAcker`.
#[derive(Debug)]
pub struct CursorAcker {
    /// The tracker, or none for the acker of an observer.
    shared: Option<Rc<Shared>>,
    /// The index of the cursor: its bit in the acknowledgments of an entry.
    index: usize,
    /// The offset of the last entry that the cursor acknowledged.
    last_acked_offset: i64,
}

impl CursorAcker {
    /// Acknowledges the entries up to `offset`, included, as Go's `Ack`: one
    /// acknowledgment covers the entries before it, so that a follower
    /// acknowledges all those that a sync of its log wrote at once.
    ///
    /// An offset not past the last one acknowledged changes nothing, nor does
    /// one past the head offset, an entry that the leader didn't write, which
    /// only a broken or hostile follower sends, nor does any once the tracker
    /// is closed.
    pub fn ack(&mut self, offset: i64) {
        let Some(shared) = self.shared.as_deref() else {
            return;
        };
        if shared.closed.get() || offset > shared.head_offset.get() {
            return;
        }
        // The entries up to the commit offset have their majority already
        let from = self.last_acked_offset.max(shared.commit_offset.get()) + 1;
        shared.ack_range(self.index, from, offset);
        self.last_acked_offset = self.last_acked_offset.max(offset);
    }
}

/// The acker of an observer, such as a member of a split child, as Go's
/// `NewNoOpCursorAcker`: its acknowledgments don't count for the commit offset.
#[must_use]
pub fn new_no_op_cursor_acker() -> CursorAcker {
    CursorAcker {
        shared: None,
        index: 0,
        last_acked_offset: -1,
    }
}

/// A task that waits for the offsets of a [`QuorumAckTracker`] to advance, as
/// a goroutine waits on the condition of Go's tracker: the task that applies
/// the committed entries, or the cursor of a follower. Every advance wakes it,
/// to check again what it waits for. Its waits take it mutably: it holds the
/// task of one wait at a time.
///
/// Its waits fail once the tracker is closed, whether what they wait for
/// happened or not: the term ended. Go's waits for the head offset end then
/// without an error, and its cursor stops on its context, which the end of the
/// term cancels. A task has no context, and a wait that ends at once doesn't
/// yield: a cursor that waited again would hold its core.
///
/// Dropping it removes it from the waiters.
#[derive(Debug)]
pub struct ProgressWaiter {
    shared: Rc<Shared>,
    /// The task that waits, while it does.
    slot: Rc<RefCell<Option<Waker>>>,
}

impl ProgressWaiter {
    /// Waits until the entry at `offset` is committed, as Go's
    /// `WaitForCommitOffset`.
    ///
    /// With no follower to wait for, Go's wait ends at once, whatever `offset`
    /// is. This one waits for the commit offset, which then follows the
    /// advances of the head offset, so that it never ends before the entry is
    /// synced. They agree for the leader, which waits for an entry once it
    /// advanced the head offset to it, or for one committed already.
    pub async fn wait_for_commit_offset(&mut self, offset: i64) -> Result<(), QuorumAckError> {
        self.wait(|shared| shared.commit_offset.get() >= offset)
            .await
    }

    /// Waits until the head offset reaches `offset`, as Go's
    /// `WaitForHeadOffset`.
    pub async fn wait_for_head_offset(&mut self, offset: i64) -> Result<(), QuorumAckError> {
        self.wait(|shared| shared.head_offset.get() >= offset).await
    }

    /// Waits until the head offset reaches `head_offset`, or the commit offset
    /// passes `commit_offset`, as Go's `WaitForHeadOffsetOrCommitAdvance`: the
    /// cursor of a follower that has sent every entry waits for the next one,
    /// or for a commit offset to send on its own.
    pub async fn wait_for_head_offset_or_commit_advance(
        &mut self,
        head_offset: i64,
        commit_offset: i64,
    ) -> Result<(), QuorumAckError> {
        self.wait(|shared| {
            shared.head_offset.get() >= head_offset || shared.commit_offset.get() > commit_offset
        })
        .await
    }

    /// Waits until `ready` holds, or fails once the tracker is closed.
    async fn wait(&mut self, ready: impl Fn(&Shared) -> bool) -> Result<(), QuorumAckError> {
        poll_fn(|cx| {
            if self.shared.closed.get() {
                return Poll::Ready(Err(QuorumAckError::Closed));
            }
            if ready(&self.shared) {
                return Poll::Ready(Ok(()));
            }
            let mut slot = self.slot.borrow_mut();
            match &mut *slot {
                Some(waker) => waker.clone_from(cx.waker()),
                None => *slot = Some(cx.waker().clone()),
            }
            Poll::Pending
        })
        .await
    }
}

impl Drop for ProgressWaiter {
    fn drop(&mut self) {
        self.shared
            .waiters
            .borrow_mut()
            .retain(|slot| !Rc::ptr_eq(slot, &self.slot));
    }
}

/// Why the tracker refuses a cursor, or fails a wait.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum QuorumAckError {
    /// The leader has a cursor for each of its followers already, as Go's
    /// `ErrInvalidArgument`.
    #[error("too many cursors for a replication factor of {replication_factor}")]
    TooManyCursors {
        /// The number of the replicas, the leader's included.
        replication_factor: u32,
    },
    /// A cursor would start past the head offset, from an entry that the
    /// leader didn't write, as Go's `ErrInvalidArgument`.
    #[error("the ack offset {ack_offset} is past the head offset {head_offset}")]
    AckOffsetPastHead {
        /// The offset of the last entry that the follower holds.
        ack_offset: i64,
        /// The offset of the last entry that the leader synced.
        head_offset: i64,
    },
    /// The tracker is closed: its term ended, as Go's
    /// `ErrResourceUnavailable`.
    #[error("the tracker of the acknowledgments is closed")]
    Closed,
}

#[cfg(test)]
mod tests;
