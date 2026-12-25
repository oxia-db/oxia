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

//! The commit offset of a term, from the votes of its members.

use std::cell::RefCell;
use std::rc::Rc;

use oxia_metrics::{SyncGauge, Unit, labels_for_shard, new_sync_gauge};

use super::Votes;
use crate::error::ShardError;
use crate::wal::Watches;

/// Counts the votes of a term, and moves the commit offset of the shard with them.
///
/// The [`Quorum`](super::Quorum) of the term owns it. The task that settles its
/// appends votes for the leader, and each follower votes through its [`Voter`].
#[derive(Debug)]
pub(crate) struct Tally {
    votes: RefCell<Votes>,
    watches: Watches,
    /// The first entry of the term. Counting the members that hold an entry of an
    /// earlier term commits nothing: a later leader can still drop it, until an entry
    /// of this term after it is committed.
    first_offset: i64,
    head_offset_gauge: SyncGauge,
    commit_offset_gauge: SyncGauge,
}

impl Tally {
    /// The votes of the leader of an ensemble of `replication_factor` members, whose
    /// log is durable up to `durable_offset`, before any follower joins.
    pub(super) fn new(
        namespace: &str,
        shard: i64,
        replication_factor: u32,
        durable_offset: i64,
        watches: Watches,
    ) -> Rc<Self> {
        let labels = labels_for_shard(namespace, shard);
        let gauge = |name, description| new_sync_gauge(name, description, Unit::NONE, &labels);
        let tally = Tally {
            votes: RefCell::new(Votes::new(replication_factor, durable_offset)),
            watches,
            first_offset: durable_offset + 1,
            head_offset_gauge: gauge("oxia_server_leader_head_offset", "The current head offset"),
            commit_offset_gauge: gauge(
                "oxia_server_leader_commit_offset",
                "The current commit offset",
            ),
        };
        tally.count();
        Rc::new(tally)
    }

    /// The last entry that the leader made durable.
    pub(super) fn durable_offset(&self) -> i64 {
        self.votes.borrow().durable_offset()
    }

    /// How many members hold the entry at `offset`, the leader with them.
    pub(super) fn holders(&self, offset: i64) -> usize {
        self.votes.borrow().holders(offset)
    }

    pub(super) fn replication_factor(&self) -> u32 {
        self.votes.borrow().replication_factor()
    }

    /// The leader's log is durable up to `offset`.
    pub(super) fn durable(&self, offset: i64) {
        self.votes.borrow_mut().durable(offset);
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
        let slot = self.votes.borrow_mut().join(ack_offset);
        let slot = slot.ok_or(ShardError::TooManyFollowers {
            replication_factor: self.replication_factor(),
        })?;
        self.count();
        Ok(Voter {
            tally: Rc::clone(self),
            slot,
        })
    }

    fn count(&self) {
        let votes = self.votes.borrow();
        let commit_offset = votes.commit_offset();
        if commit_offset >= self.first_offset {
            self.watches.set_commit(commit_offset);
        }
        self.head_offset_gauge.record(votes.durable_offset());
        self.commit_offset_gauge
            .record(self.watches.commit_offset());
    }
}

/// The vote of a follower.
#[derive(Debug)]
pub(crate) struct Voter {
    tally: Rc<Tally>,
    /// Its slot in the votes.
    slot: usize,
}

impl Voter {
    /// The follower holds the entries up to `offset`.
    pub(crate) fn ack(&self, offset: i64) {
        self.tally.votes.borrow_mut().ack(self.slot, offset);
        self.tally.count();
    }

    /// The follower holds the entries up to `offset`, and none after it, whatever it
    /// acknowledged: it lost its files, or took a snapshot.
    pub(crate) fn restart(&self, offset: i64) {
        self.tally.votes.borrow_mut().restart(self.slot, offset);
        self.tally.count();
    }
}

#[cfg(test)]
#[path = "../test/quorum/tally.rs"]
pub(crate) mod tests;
