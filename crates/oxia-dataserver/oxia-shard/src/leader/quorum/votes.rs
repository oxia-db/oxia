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

//! Which entries of its log a term commits, by the votes of its members.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use oxia_db::INVALID_OFFSET;
use oxia_metrics::{SyncGauge, Unit, labels_for_shard, new_sync_gauge};

use super::majority;
use crate::error::ShardError;
use crate::log::WatchedOffset;

/// The votes of the members of a term: the last entry that each one holds. A member that
/// holds an entry holds those before it, so one offset per member tells which entries a
/// majority holds. Each vote moves the quorum commit offset to the last of them.
///
/// The [`Quorum`](super::Quorum) of the term owns it. The task that settles its appends
/// votes for the leader, and each follower votes through its [`Voter`].
#[derive(Debug)]
pub(super) struct Votes {
    replication_factor: u32,
    /// The followers that must hold an entry, beside the leader, to commit it.
    required: usize,
    /// The first entry of the term. Counting the members that hold an entry of an
    /// earlier term commits nothing: a later leader can still drop it, until an entry
    /// of this term after it is committed.
    first_offset: i64,
    /// The last entry that the leader made durable.
    durable_offset: Cell<i64>,
    /// The last entry that each follower holds, by the slot of its [`Voter`].
    ack_offsets: RefCell<Vec<i64>>,
    /// The one of the log, which the quorum has.
    quorum_commit: WatchedOffset,
    head_offset_gauge: SyncGauge,
    commit_offset_gauge: SyncGauge,
}

impl Votes {
    /// The votes of the leader of an ensemble of `replication_factor` members, whose
    /// log is durable up to `durable_offset`, before any follower joins. They move
    /// `quorum_commit`.
    pub(super) fn new(
        namespace: &str,
        shard: i64,
        replication_factor: u32,
        durable_offset: i64,
        quorum_commit: WatchedOffset,
    ) -> Rc<Self> {
        let labels = labels_for_shard(namespace, shard);
        let gauge = |name, description| new_sync_gauge(name, description, Unit::NONE, &labels);
        let votes = Votes {
            replication_factor,
            required: majority(replication_factor) as usize - 1,
            first_offset: durable_offset + 1,
            durable_offset: Cell::new(durable_offset),
            ack_offsets: RefCell::default(),
            quorum_commit,
            head_offset_gauge: gauge("oxia_server_leader_head_offset", "The current head offset"),
            commit_offset_gauge: gauge(
                "oxia_server_leader_commit_offset",
                "The current commit offset",
            ),
        };
        votes.count();
        Rc::new(votes)
    }

    /// The last entry that the leader made durable, as Go's head offset.
    pub(super) fn durable_offset(&self) -> i64 {
        self.durable_offset.get()
    }

    /// Whether a majority holds the entry at `offset`. It is of the replication factor,
    /// whoever has joined.
    pub(super) fn majority_holds(&self, offset: i64) -> bool {
        self.holders(offset) > self.required
    }

    /// Whether the replication factor has no room for another follower.
    pub(super) fn is_full(&self) -> bool {
        // As Go's unsigned subtraction, a replication factor of 0, that of a request that
        // leaves it unset, has room for any number
        self.ack_offsets.borrow().len() >= self.replication_factor.wrapping_sub(1) as usize
    }

    /// The leader's log is durable up to `offset`.
    pub(super) fn durable(&self, offset: i64) {
        self.durable_offset.set(offset.max(self.durable_offset()));
        self.count();
    }

    /// Counts a follower that holds the entries up to `ack_offset`.
    ///
    /// # Errors
    ///
    /// - [`ShardError::AckOffsetPastHead`]: it holds entries that the leader doesn't.
    /// - [`ShardError::TooManyFollowers`]: the replication factor has no room for it.
    pub(super) fn join(self: &Rc<Self>, ack_offset: i64) -> Result<Voter, ShardError> {
        let head_offset = self.durable_offset();
        if ack_offset > head_offset {
            return Err(ShardError::AckOffsetPastHead {
                ack_offset,
                head_offset,
            });
        }
        if self.is_full() {
            return Err(ShardError::TooManyFollowers {
                replication_factor: self.replication_factor,
            });
        }
        let slot = self.ack_offsets.borrow().len();
        self.ack_offsets.borrow_mut().push(ack_offset);
        self.count();
        Ok(Voter {
            votes: Rc::clone(self),
            slot,
        })
    }

    /// Commits the entries of the term that a majority holds.
    fn count(&self) {
        let offset = self.majority_offset();
        if offset >= self.first_offset {
            self.quorum_commit.set(offset);
        }
        self.head_offset_gauge.record(self.durable_offset());
        self.commit_offset_gauge.record(self.quorum_commit.get());
    }

    /// The last entry that a majority holds, or [`INVALID_OFFSET`]. The leader is in it: a
    /// follower that acknowledges an entry that the leader doesn't have, which only a
    /// broken or hostile one does, commits nothing.
    fn majority_offset(&self) -> i64 {
        let durable_offset = self.durable_offset();
        if self.required == 0 {
            return durable_offset;
        }
        let ack_offsets = self.ack_offsets.borrow();
        let held = ack_offsets.iter().map(|offset| durable_offset.min(*offset));
        let held = held.filter(|offset| self.majority_holds(*offset));
        held.max().unwrap_or(INVALID_OFFSET)
    }

    /// How many members hold the entry at `offset`, the leader with them.
    fn holders(&self, offset: i64) -> usize {
        let ack_offsets = self.ack_offsets.borrow();
        let followers = ack_offsets.iter().filter(|acked| **acked >= offset);
        usize::from(self.durable_offset() >= offset) + followers.count()
    }
}

/// The vote of a follower.
#[derive(Debug)]
pub(super) struct Voter {
    votes: Rc<Votes>,
    /// Its slot in the votes.
    slot: usize,
}

impl Voter {
    /// The follower holds the entries up to `offset`.
    pub(super) fn ack(&self, offset: i64) {
        let acked = self.votes.ack_offsets.borrow()[self.slot];
        self.restart(offset.max(acked));
    }

    /// The follower holds the entries up to `offset`, and none after it, whatever it
    /// acknowledged: it lost its files, or took a snapshot.
    pub(super) fn restart(&self, offset: i64) {
        self.votes.ack_offsets.borrow_mut()[self.slot] = offset;
        self.votes.count();
    }
}

#[cfg(test)]
#[path = "../../test/leader/quorum/votes.rs"]
pub(super) mod tests;
