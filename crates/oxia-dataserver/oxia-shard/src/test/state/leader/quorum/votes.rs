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

//! The tests of what the votes of a term commit.

use oxia_db::INVALID_OFFSET;

use super::*;

impl Votes {
    /// How many members hold the entry at `offset`, the leader with them.
    pub(in crate::state::leader::quorum) fn members_with(&self, offset: i64) -> usize {
        self.holders(offset)
    }

    /// The follower at `slot` holds the entries up to `offset`.
    fn ack(&mut self, slot: usize, offset: i64) {
        self.hear(slot, |voter| voter.ack(offset));
    }

    /// The follower at `slot` holds the entries up to `offset`, and none after it.
    fn restart(&mut self, slot: usize, offset: i64) {
        self.hear(slot, |voter| voter.restart(offset));
    }

    /// Takes what the follower at `slot` says, as the loop of the quorum does.
    fn hear(&mut self, slot: usize, say: impl FnOnce(&Voter)) {
        let (sender, mut acks) = mpsc::unbounded_channel();
        say(&Voter::new(slot, sender));
        self.take(&acks.try_recv().unwrap());
        assert!(acks.try_recv().is_err());
    }
}

/// The followers beside the leader are of the replication factor, not of those that
/// joined: a leader that counted the latter would commit alone, and lose the entry.
#[test]
fn a_majority_is_of_the_replication_factor() {
    let mut votes = Votes::new(3, INVALID_OFFSET);
    votes.durable(9);
    assert_eq!(votes.committed(), None);
    let follower = votes.join(4).unwrap();
    assert_eq!(votes.committed(), Some(4));
    votes.ack(follower, 9);
    assert_eq!(votes.committed(), Some(9));
}

#[test]
fn five_members_need_three_holders() {
    let mut votes = Votes::new(5, INVALID_OFFSET);
    votes.durable(20);
    for ack_offset in [7, 15, 11] {
        votes.join(ack_offset).unwrap();
        assert!(!votes.is_full());
    }
    votes.join(3).unwrap();
    assert!(votes.is_full());
    assert_eq!(votes.committed(), Some(11));
    assert_eq!((votes.holders(11), votes.holders(12)), (3, 2));
    assert!(votes.majority_holds(11));
    assert!(!votes.majority_holds(12));
}

/// The entries of an earlier term, which a later leader can still drop, aren't committed by
/// the members that hold them: an entry of this term after them commits them.
#[test]
fn an_entry_of_an_earlier_term_is_committed_with_one_of_this_term() {
    let mut votes = Votes::new(3, 7);
    let follower = votes.join(7).unwrap();
    assert!(votes.majority_holds(7));
    assert_eq!(votes.committed(), None);
    // The first entry of the term
    votes.durable(8);
    assert_eq!(votes.committed(), None);
    votes.ack(follower, 8);
    assert_eq!(votes.committed(), Some(8));
}

/// So does a leader alone, and a majority that gets the entry before the leader's disk has it.
#[test]
fn the_first_entry_of_the_term_commits_those_before_it() {
    for replication_factor in [1, 3] {
        let mut votes = Votes::new(replication_factor, 7);
        assert_eq!(votes.committed(), None, "{replication_factor}");
        for _ in 1..replication_factor {
            let follower = votes.join(7).unwrap();
            votes.ack(follower, 8);
        }
        assert_eq!(votes.committed(), None, "{replication_factor}");
        votes.durable(8);
        assert_eq!(votes.committed(), Some(8), "{replication_factor}");
    }
}

#[test]
fn a_leader_without_followers_commits_each_entry_of_its_term() {
    let mut votes = Votes::new(1, INVALID_OFFSET);
    assert!(votes.is_full());
    for offset in 0..3 {
        votes.durable(offset);
        assert_eq!(votes.committed(), Some(offset));
    }
    assert_eq!(votes.durable_offset(), 2);
}

#[test]
fn followers_commit_nothing_that_the_leader_does_not_hold() {
    let mut votes = Votes::new(3, INVALID_OFFSET);
    for _ in 0..2 {
        let follower = votes.join(INVALID_OFFSET).unwrap();
        votes.ack(follower, 12);
    }
    assert_eq!(votes.committed(), None);
    for (durable, committed) in [(10, 10), (11, 11), (20, 12)] {
        votes.durable(durable);
        assert_eq!(votes.committed(), Some(committed));
    }
}

#[test]
fn a_vote_never_goes_back() {
    let mut votes = Votes::new(2, 5);
    let follower = votes.join(5).unwrap();
    votes.ack(follower, 2);
    votes.durable(1);
    assert_eq!((votes.durable_offset(), votes.holders(5)), (5, 2));
}

/// Unless the follower starts over: its vote counts again from there. The log keeps what is
/// committed, whatever the follower holds.
#[test]
fn a_follower_that_starts_over_takes_its_vote_back() {
    let mut votes = Votes::new(3, 0);
    let follower = votes.join(0).unwrap();
    votes.durable(1);
    votes.ack(follower, 1);
    assert_eq!(votes.committed(), Some(1));
    votes.restart(follower, INVALID_OFFSET);
    votes.durable(2);
    assert_eq!(votes.committed(), None);
    assert_eq!(votes.holders(0), 1);
    votes.ack(follower, 0);
    assert_eq!((votes.holders(0), votes.holders(1)), (2, 1));
    votes.ack(follower, 2);
    assert_eq!(votes.committed(), Some(2));
}

#[test]
fn a_follower_joins_only_where_there_is_room_and_with_entries_of_the_leader() {
    let mut votes = Votes::new(2, 5);
    let error = votes.join(6).unwrap_err();
    assert_eq!(
        error.to_string(),
        "the ack offset 6 is past the head offset 5"
    );
    votes.join(5).unwrap();
    let error = votes.join(5).unwrap_err();
    assert_eq!(
        error.to_string(),
        "too many cursors for a replication factor of 2"
    );
}

/// What Go's tests of the quorum ack tracker check of an ensemble: how far each ack commits.
#[test]
fn test_quorum_ack_tracker_no_follower() {
    let mut votes = Votes::new(1, 1);
    assert_eq!((votes.durable_offset(), votes.committed()), (1, None));
    for offset in [5, 6] {
        votes.durable(offset);
        let both = (votes.durable_offset(), votes.committed());
        assert_eq!(both, (offset, Some(offset)));
    }
    // The head offset can't go back in time
    votes.durable(2);
    assert_eq!((votes.durable_offset(), votes.committed()), (6, Some(6)));
}

#[test]
fn test_quorum_ack_tracker_commits_with_a_majority() {
    for (replication_factor, required) in [(2, 1), (3, 1), (5, 2)] {
        let mut votes = Votes::new(replication_factor, 1);
        votes.durable(2);
        let followers: Vec<_> = (1..replication_factor)
            .map(|_| votes.join(INVALID_OFFSET).unwrap())
            .collect();
        for (acks, follower) in (1..).zip(followers) {
            assert_eq!(votes.durable_offset(), 2);
            votes.ack(follower, 2);
            let committed = (acks >= required).then_some(2);
            assert_eq!(
                votes.committed(),
                committed,
                "{acks} of {replication_factor}"
            );
        }
    }
}

/// A follower that joins with entries of an earlier term commits none of them, unlike Go's:
/// the leader's first entry does, with those before it.
#[test]
fn test_quorum_ack_tracker_adding_cursors() {
    for replication_factor in [3, 5] {
        let mut votes = Votes::new(replication_factor, 10);
        let error = votes.join(11).unwrap_err();
        assert!(
            matches!(error, ShardError::AckOffsetPastHead { .. }),
            "{error}"
        );
        let followers = [votes.join(7).unwrap(), votes.join(9).unwrap()];
        assert_eq!(votes.committed(), None);

        votes.durable(11);
        votes.ack(followers[0], 11);
        let committed = (replication_factor == 3).then_some(11);
        assert_eq!(votes.committed(), committed);
        votes.ack(followers[1], 11);
        assert_eq!(votes.committed(), Some(11));
    }
}

/// The acks are cumulative: one ack confirms every entry up to its offset, so that a
/// follower acknowledges what a sync of its log wrote with one message.
#[test]
fn test_quorum_ack_tracker_cumulative_ack() {
    let mut votes = Votes::new(3, 1);
    votes.durable(5);
    let follower = votes.join(INVALID_OFFSET).unwrap();
    // Stale and duplicate acks change nothing
    for (ack, committed) in [(3, 3), (2, 3), (3, 3), (5, 5)] {
        votes.ack(follower, ack);
        assert_eq!(votes.committed(), Some(committed), "{ack}");
    }
}

/// With five members, the cumulative acks of two followers combine by offset: the commit
/// offset advances only to what a majority confirmed.
#[test]
fn test_quorum_ack_tracker_cumulative_ack_quorum() {
    let mut votes = Votes::new(5, 1);
    votes.durable(5);
    let followers = [INVALID_OFFSET; 2].map(|offset| votes.join(offset).unwrap());
    votes.ack(followers[0], 5);
    assert_eq!(votes.committed(), None);
    votes.ack(followers[1], 3);
    assert_eq!(votes.committed(), Some(3));
    votes.ack(followers[1], 5);
    assert_eq!(votes.committed(), Some(5));
}

/// A replication factor of 0, that of a request that leaves it unset, commits as one of 1,
/// and leaves room for any number of followers, as Go's unsigned arithmetic does.
#[test]
fn test_quorum_ack_tracker_replication_factor_zero() {
    let mut votes = Votes::new(0, 1);
    votes.durable(2);
    assert_eq!(votes.committed(), Some(2));
    for _ in 0..20 {
        let follower = votes.join(2).unwrap();
        votes.ack(follower, 2);
    }
    assert_eq!(votes.committed(), Some(2));
}
