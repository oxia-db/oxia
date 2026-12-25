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

//! Which offsets a majority holds. Pure: no I/O, no clock, no tasks.
use crate::log::NO_OFFSET;

#[derive(Debug)]
pub struct Votes {
    /// The followers that must hold an entry, beside the leader.
    required: usize,
    /// How many followers the replication factor has room for.
    room: usize,
    /// The leader's own vote: its last durable entry.
    durable_offset: i64,
    /// The last entry that each follower acknowledged, in the order they came.
    ack_offsets: Vec<i64>,
}

impl Votes {
    pub fn new(replication_factor: u32, durable_offset: i64) -> Self {
        let majority = replication_factor as usize / 2 + 1;
        Votes {
            required: majority - 1,
            room: replication_factor as usize - 1,
            durable_offset,
            ack_offsets: Vec::new(),
        }
    }

    /// A slot for a follower that holds the entries up to `ack_offset`, or
    /// none once each follower of the replication factor has one.
    pub fn join(&mut self, ack_offset: i64) -> Option<usize> {
        if self.ack_offsets.len() == self.room {
            return None;
        }
        self.ack_offsets.push(ack_offset);
        Some(self.ack_offsets.len() - 1)
    }

    /// The leader's log is durable up to `offset`.
    pub fn durable(&mut self, offset: i64) {
        self.durable_offset = self.durable_offset.max(offset);
    }

    /// The follower of `slot` holds the entries up to `offset`: one ack covers
    /// every entry before it.
    pub fn ack(&mut self, slot: usize, offset: i64) {
        let ack_offset = &mut self.ack_offsets[slot];
        *ack_offset = offset.max(*ack_offset);
    }

    /// The last entry that a majority holds. The leader always counts, so it is
    /// never past what the leader has durable, whatever a follower claims.
    pub fn commit_offset(&self) -> i64 {
        if self.required == 0 {
            return self.durable_offset;
        }
        let held = |offset: &i64| self.holders(*offset) > self.required;
        let claimed = self
            .ack_offsets
            .iter()
            .map(|ack| *ack.min(&self.durable_offset));
        claimed.filter(held).max().unwrap_or(NO_OFFSET)
    }

    /// How many members hold the entry at `offset`, the leader among them.
    pub fn holders(&self, offset: i64) -> usize {
        let followers = self
            .ack_offsets
            .iter()
            .filter(|ack| **ack >= offset)
            .count();
        usize::from(self.durable_offset >= offset) + followers
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_majority_is_of_the_replication_factor_not_of_who_is_attached() {
        let mut votes = Votes::new(3, 9);
        assert_eq!(
            votes.commit_offset(),
            NO_OFFSET,
            "a leader alone commits nothing"
        );
        let f1 = votes.join(4).unwrap();
        assert_eq!(votes.commit_offset(), 4);
        votes.ack(f1, 9);
        assert_eq!(votes.commit_offset(), 9);
    }
    #[test]
    fn a_leader_alone_in_its_ensemble_commits_what_it_has_durable() {
        let mut votes = Votes::new(1, NO_OFFSET);
        votes.durable(3);
        assert_eq!(votes.commit_offset(), 3);
        assert_eq!(votes.join(0), None);
    }
    #[test]
    fn the_leader_must_hold_what_commits() {
        let mut votes = Votes::new(3, 10);
        let (f1, f2) = (votes.join(-1).unwrap(), votes.join(-1).unwrap());
        votes.ack(f1, 12);
        votes.ack(f2, 12);
        assert_eq!(
            votes.commit_offset(),
            10,
            "two followers can't commit past the leader"
        );
        votes.durable(11);
        assert_eq!(votes.commit_offset(), 11);
    }
    #[test]
    fn five_members_need_three() {
        let mut votes = Votes::new(5, 20);
        for ack in [7, 15, 11, 3] {
            votes.join(ack).unwrap();
        }
        assert_eq!(
            votes.commit_offset(),
            11,
            "20, 15 and 11 are a majority of five"
        );
        assert_eq!((votes.holders(11), votes.holders(12)), (3, 2));
        votes.ack(1, 2);
        assert_eq!(votes.commit_offset(), 11, "an ack never goes back");
    }
}
