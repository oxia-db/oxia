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

//! Which offsets a majority of the ensemble holds.

use super::majority;
use crate::wal::INVALID_OFFSET;

#[cfg(test)]
#[path = "../test/quorum/votes.rs"]
mod tests;

/// The votes of the members of a shard: the last entry that each one holds. A
/// member that holds an entry holds those before it, so one offset per member
/// tells which entries a majority holds.
///
/// Plain numbers: it waits for nothing, and does no I/O.
#[derive(Debug)]
pub struct Votes {
    replication_factor: u32,
    /// The followers that must hold an entry, beside the leader, to commit it.
    required: usize,
    /// The last entry that the leader made durable.
    durable_offset: i64,
    /// The last entry that each follower acknowledged, by its slot.
    ack_offsets: Vec<i64>,
}

impl Votes {
    /// The votes of the leader of an ensemble of `replication_factor` members,
    /// whose log is durable up to `durable_offset`, before any follower joins.
    #[must_use]
    pub fn new(replication_factor: u32, durable_offset: i64) -> Self {
        Votes {
            replication_factor,
            required: majority(replication_factor) as usize - 1,
            durable_offset,
            ack_offsets: Vec::new(),
        }
    }

    /// The replication factor.
    #[must_use]
    pub fn replication_factor(&self) -> u32 {
        self.replication_factor
    }

    /// Counts a follower that holds the entries up to `ack_offset`. Returns its
    /// slot, or none if the replication factor has no room for it.
    pub fn join(&mut self, ack_offset: i64) -> Option<usize> {
        // As Go's unsigned subtraction, a replication factor of 0, that of a
        // request that leaves it unset, leaves room for any number
        let room = self.replication_factor.wrapping_sub(1) as usize;
        if self.ack_offsets.len() >= room {
            return None;
        }
        self.ack_offsets.push(ack_offset);
        Some(self.ack_offsets.len() - 1)
    }

    /// The leader's log is durable up to `offset`.
    pub fn durable(&mut self, offset: i64) {
        self.durable_offset = self.durable_offset.max(offset);
    }

    /// The follower in `slot` holds the entries up to `offset`.
    pub fn ack(&mut self, slot: usize, offset: i64) {
        let ack_offset = &mut self.ack_offsets[slot];
        *ack_offset = offset.max(*ack_offset);
    }

    /// The follower in `slot` holds the entries up to `offset`, and none after it,
    /// whatever it acknowledged: it lost its files, or took a snapshot.
    pub fn restart(&mut self, slot: usize, offset: i64) {
        self.ack_offsets[slot] = offset;
    }

    /// The last entry that the leader made durable, as Go's head offset.
    #[must_use]
    pub fn durable_offset(&self) -> i64 {
        self.durable_offset
    }

    /// The last entry that a majority holds, or [`INVALID_OFFSET`]. The majority
    /// is of the replication factor, whoever has joined, and the leader is in
    /// it: a follower that acknowledges an entry that the leader doesn't have,
    /// which only a broken or hostile one does, commits nothing.
    #[must_use]
    pub fn commit_offset(&self) -> i64 {
        if self.required == 0 {
            return self.durable_offset;
        }
        let acked = self.ack_offsets.iter();
        let acked = acked.map(|offset| (*offset).min(self.durable_offset));
        acked
            .filter(|offset| self.holders(*offset) > self.required)
            .max()
            .unwrap_or(INVALID_OFFSET)
    }

    /// How many members hold the entry at `offset`, the leader with them.
    #[must_use]
    pub fn holders(&self, offset: i64) -> usize {
        let acked = self.ack_offsets.iter();
        let followers = acked.filter(|acked| **acked >= offset).count();
        usize::from(self.durable_offset >= offset) + followers
    }
}
