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

use oxia_db::INVALID_OFFSET;
use tokio::sync::mpsc;

use super::majority;
use crate::error::ShardError;

/// The votes of the members of a term: the last entry that each one holds. A member that
/// holds an entry holds those before it, so one offset per member tells which entries a
/// majority holds.
///
/// The task of the quorum ([`Committing`](super::committing::Committing)) votes for the leader, as the
/// log makes its entries durable, and takes the [acks](Ack) of the followers.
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
    durable_offset: i64,
    /// The last entry that each follower holds, by the slot of its [`Voter`].
    ack_offsets: Vec<i64>,
}

impl Votes {
    /// The votes of the leader of an ensemble of `replication_factor` members, whose
    /// log is durable up to `durable_offset`, before any follower joins.
    pub(super) fn new(replication_factor: u32, durable_offset: i64) -> Self {
        Votes {
            replication_factor,
            required: majority(replication_factor) as usize - 1,
            first_offset: durable_offset + 1,
            durable_offset,
            ack_offsets: Vec::new(),
        }
    }

    /// The last entry that the leader made durable, as Go's head offset.
    pub(super) fn durable_offset(&self) -> i64 {
        self.durable_offset
    }

    /// Whether the replication factor has no room for another follower.
    pub(super) fn is_full(&self) -> bool {
        // As Go's unsigned subtraction, a replication factor of 0, that of a request that
        // leaves it unset, has room for any number
        self.ack_offsets.len() >= self.replication_factor.wrapping_sub(1) as usize
    }

    /// The leader's log is durable up to `offset`.
    pub(super) fn durable(&mut self, offset: i64) {
        self.durable_offset = offset.max(self.durable_offset);
    }

    /// Counts a follower that holds the entries up to `ack_offset`. Returns its slot.
    ///
    /// # Errors
    ///
    /// - [`ShardError::AckOffsetPastHead`]: it holds entries that the leader doesn't.
    /// - [`ShardError::TooManyFollowers`]: the replication factor has no room for it.
    pub(super) fn join(&mut self, ack_offset: i64) -> Result<usize, ShardError> {
        let head_offset = self.durable_offset;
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
        self.ack_offsets.push(ack_offset);
        Ok(self.ack_offsets.len() - 1)
    }

    /// Takes what a follower says that it holds.
    pub(super) fn take(&mut self, ack: &Ack) {
        let held = &mut self.ack_offsets[ack.slot];
        *held = if ack.is_restart {
            ack.offset
        } else {
            ack.offset.max(*held)
        };
    }

    /// The last entry that the votes commit, with those before it: one of the term, which a
    /// majority holds. None before the first.
    pub(super) fn committed(&self) -> Option<i64> {
        let offset = self.majority_offset();
        (offset >= self.first_offset).then_some(offset)
    }

    /// Whether a majority holds the entry at `offset`. It is of the replication factor,
    /// whoever has joined.
    pub(super) fn majority_holds(&self, offset: i64) -> bool {
        self.holders(offset) > self.required
    }

    /// The last entry that a majority holds, or [`INVALID_OFFSET`]. The leader is in it: a
    /// follower that acknowledges an entry that the leader doesn't have, which only a
    /// broken or hostile one does, commits nothing.
    fn majority_offset(&self) -> i64 {
        if self.required == 0 {
            return self.durable_offset;
        }
        let held = self.ack_offsets.iter();
        let held = held.map(|offset| self.durable_offset.min(*offset));
        let held = held.filter(|offset| self.majority_holds(*offset));
        held.max().unwrap_or(INVALID_OFFSET)
    }

    /// How many members hold the entry at `offset`, the leader with them.
    fn holders(&self, offset: i64) -> usize {
        let followers = self.ack_offsets.iter().filter(|acked| **acked >= offset);
        usize::from(self.durable_offset >= offset) + followers.count()
    }
}

/// What a follower votes with. What it says goes to the [`Votes`] through one channel, in the order
/// in which it says it.
#[derive(Debug)]
pub(super) struct Voter {
    /// Its slot in the votes.
    slot: usize,
    acks: mpsc::UnboundedSender<Ack>,
}

/// What a follower says that it holds.
#[derive(Debug)]
pub(super) struct Ack {
    slot: usize,
    /// It holds the entries up to this one.
    offset: i64,
    /// Whether it holds none after it, whatever it acknowledged before.
    is_restart: bool,
}

impl Voter {
    /// The voter of the follower that [joined](Votes::join) at `slot`, whose `acks` go to the votes.
    pub(super) fn new(slot: usize, acks: mpsc::UnboundedSender<Ack>) -> Self {
        Voter { slot, acks }
    }

    /// The follower holds the entries up to `offset`.
    pub(super) fn ack(&self, offset: i64) {
        self.say(offset, false);
    }

    /// The follower holds the entries up to `offset`, and none after it, whatever it
    /// acknowledged: it lost its files, or took a snapshot.
    pub(super) fn restart(&self, offset: i64) {
        self.say(offset, true);
    }

    fn say(&self, offset: i64, is_restart: bool) {
        let slot = self.slot;
        // A term that has ended counts no more
        let _ = self.acks.send(Ack {
            slot,
            offset,
            is_restart,
        });
    }
}

#[cfg(test)]
#[path = "../../../test/state/leader/quorum/votes.rs"]
pub(super) mod tests;
