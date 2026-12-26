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

use super::*;

/// The votes of a term whose members the test moves by hand, beside a leader whose log is
/// durable up to `durable_offset`.
pub(in crate::leader::quorum) fn votes(
    replication_factor: u32,
    durable_offset: i64,
    offsets: &Offsets,
) -> Rc<Votes> {
    let offsets = offsets.clone();
    Votes::new("votes", 0, replication_factor, durable_offset, offsets)
}

impl Votes {
    /// The leader made the entries up to `offset` durable.
    pub(in crate::leader::quorum) fn lead(&self, offset: i64) {
        self.durable(offset);
    }

    /// How many members hold the entry at `offset`, the leader with them.
    pub(in crate::leader::quorum) fn members_with(&self, offset: i64) -> usize {
        self.holders(offset)
    }

    /// The vote of a follower that holds the entries up to `ack_offset`.
    pub(in crate::leader::quorum) fn voter(self: &Rc<Self>, ack_offset: i64) -> Voter {
        self.join(ack_offset).unwrap()
    }
}

/// The followers beside the leader are of the replication factor, not of those that
/// joined: a leader that counted the latter would commit alone, and lose the entry.
#[test]
fn a_majority_is_of_the_replication_factor() {
    let offsets = Offsets::at(INVALID_OFFSET);
    let votes = votes(3, INVALID_OFFSET, &offsets);
    votes.durable(9);
    assert_eq!(offsets.commit_offset(), INVALID_OFFSET);
    let voter = votes.voter(4);
    assert_eq!(offsets.commit_offset(), 4);
    voter.ack(9);
    assert_eq!(offsets.commit_offset(), 9);
}

#[test]
fn five_members_need_three_holders() {
    let offsets = Offsets::at(INVALID_OFFSET);
    let votes = votes(5, INVALID_OFFSET, &offsets);
    votes.durable(20);
    for ack_offset in [7, 15, 11] {
        votes.voter(ack_offset);
        assert!(!votes.is_full());
    }
    votes.voter(3);
    assert!(votes.is_full());
    assert_eq!(offsets.commit_offset(), 11);
    assert_eq!((votes.holders(11), votes.holders(12)), (3, 2));
    assert!(votes.majority_holds(11));
    assert!(!votes.majority_holds(12));
}

/// The entries of an earlier term, which a later leader can still drop, aren't committed by
/// the members that hold them: an entry of this term after them commits them.
#[test]
fn an_entry_of_an_earlier_term_is_committed_with_one_of_this_term() {
    let offsets = Offsets::at(3);
    let votes = votes(3, 7, &offsets);
    let voter = votes.voter(7);
    assert_eq!(offsets.commit_offset(), 3);
    // The first entry of the term
    votes.durable(8);
    assert_eq!(offsets.commit_offset(), 3);
    voter.ack(8);
    assert_eq!(offsets.commit_offset(), 8);
}

#[test]
fn a_leader_without_followers_commits_each_entry_of_its_term() {
    let offsets = Offsets::at(INVALID_OFFSET);
    let votes = votes(1, INVALID_OFFSET, &offsets);
    assert!(votes.is_full());
    for offset in 0..3 {
        votes.durable(offset);
        assert_eq!(offsets.commit_offset(), offset);
    }
    assert_eq!(votes.durable_offset(), 2);
}

#[test]
fn followers_commit_nothing_that_the_leader_does_not_hold() {
    let offsets = Offsets::at(INVALID_OFFSET);
    let votes = votes(3, INVALID_OFFSET, &offsets);
    for _ in 0..2 {
        votes.voter(INVALID_OFFSET).ack(12);
    }
    assert_eq!(offsets.commit_offset(), INVALID_OFFSET);
    for (durable, committed) in [(10, 10), (11, 11), (20, 12)] {
        votes.durable(durable);
        assert_eq!(offsets.commit_offset(), committed);
    }
}

#[test]
fn a_vote_never_goes_back() {
    let votes = votes(2, 5, &Offsets::at(5));
    votes.voter(5).ack(2);
    votes.durable(1);
    assert_eq!((votes.durable_offset(), votes.holders(5)), (5, 2));
}

/// Unless the follower starts over: its vote counts again from there. The commit offset
/// never goes back, whatever it holds.
#[test]
fn a_follower_that_starts_over_takes_its_vote_back() {
    let offsets = Offsets::at(0);
    let votes = votes(3, 0, &offsets);
    let voter = votes.voter(0);
    votes.durable(1);
    voter.ack(1);
    assert_eq!(offsets.commit_offset(), 1);
    voter.restart(INVALID_OFFSET);
    votes.durable(2);
    assert_eq!(offsets.commit_offset(), 1);
    assert_eq!(votes.holders(0), 1);
    voter.ack(0);
    assert_eq!((votes.holders(0), votes.holders(1)), (2, 1));
    voter.ack(2);
    assert_eq!(offsets.commit_offset(), 2);
}

#[test]
fn a_follower_joins_only_where_there_is_room_and_with_entries_of_the_leader() {
    let votes = votes(2, 5, &Offsets::at(5));
    let error = votes.join(6).unwrap_err();
    assert_eq!(
        error.to_string(),
        "the ack offset 6 is past the head offset 5"
    );
    let _voter = votes.join(5).unwrap();
    let error = votes.join(5).unwrap_err();
    assert_eq!(
        error.to_string(),
        "too many cursors for a replication factor of 2"
    );
}

/// What Go's tests of the quorum ack tracker check of an ensemble: how far each ack commits.
#[test]
fn test_quorum_ack_tracker_no_follower() {
    let offsets = Offsets::at(INVALID_OFFSET);
    let votes = votes(1, 1, &offsets);
    assert_eq!(
        (votes.durable_offset(), offsets.commit_offset()),
        (1, INVALID_OFFSET)
    );
    for offset in [5, 6] {
        votes.durable(offset);
        let both = (votes.durable_offset(), offsets.commit_offset());
        assert_eq!(both, (offset, offset));
    }
    // The head offset can't go back in time
    votes.durable(2);
    assert_eq!((votes.durable_offset(), offsets.commit_offset()), (6, 6));
}

#[test]
fn test_quorum_ack_tracker_commits_with_a_majority() {
    for (replication_factor, required) in [(2, 1), (3, 1), (5, 2)] {
        let offsets = Offsets::at(INVALID_OFFSET);
        let votes = votes(replication_factor, 1, &offsets);
        votes.durable(2);
        let voters: Vec<_> = (1..replication_factor)
            .map(|_| votes.voter(INVALID_OFFSET))
            .collect();
        for (acks, voter) in (1..).zip(&voters) {
            assert_eq!(votes.durable_offset(), 2);
            voter.ack(2);
            let committed = if acks < required { INVALID_OFFSET } else { 2 };
            assert_eq!(
                offsets.commit_offset(),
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
        let offsets = Offsets::at(5);
        let votes = votes(replication_factor, 10, &offsets);
        let error = votes.join(11).unwrap_err();
        assert!(
            matches!(error, ShardError::AckOffsetPastHead { .. }),
            "{error}"
        );
        let voters = [votes.voter(7), votes.voter(9)];
        assert_eq!(offsets.commit_offset(), 5);

        votes.durable(11);
        voters[0].ack(11);
        let committed = if replication_factor == 3 { 11 } else { 5 };
        assert_eq!(offsets.commit_offset(), committed);
        voters[1].ack(11);
        assert_eq!(offsets.commit_offset(), 11);
    }
}

/// The acks are cumulative: one ack confirms every entry up to its offset, so that a
/// follower acknowledges what a sync of its log wrote with one message.
#[test]
fn test_quorum_ack_tracker_cumulative_ack() {
    let offsets = Offsets::at(INVALID_OFFSET);
    let votes = votes(3, 1, &offsets);
    votes.durable(5);
    let voter = votes.voter(INVALID_OFFSET);
    // Stale and duplicate acks change nothing
    for (ack, committed) in [(3, 3), (2, 3), (3, 3), (5, 5)] {
        voter.ack(ack);
        assert_eq!(offsets.commit_offset(), committed, "{ack}");
    }
}

/// With five members, the cumulative acks of two followers combine by offset: the commit
/// offset advances only to what a majority confirmed.
#[test]
fn test_quorum_ack_tracker_cumulative_ack_quorum() {
    let offsets = Offsets::at(INVALID_OFFSET);
    let votes = votes(5, 1, &offsets);
    votes.durable(5);
    let voters = [votes.voter(INVALID_OFFSET), votes.voter(INVALID_OFFSET)];
    voters[0].ack(5);
    assert_eq!(offsets.commit_offset(), INVALID_OFFSET);
    voters[1].ack(3);
    assert_eq!(offsets.commit_offset(), 3);
    voters[1].ack(5);
    assert_eq!(offsets.commit_offset(), 5);
}

/// A replication factor of 0, that of a request that leaves it unset, commits as one of 1,
/// and leaves room for any number of followers, as Go's unsigned arithmetic does.
#[test]
fn test_quorum_ack_tracker_replication_factor_zero() {
    let offsets = Offsets::at(INVALID_OFFSET);
    let votes = votes(0, 1, &offsets);
    votes.durable(2);
    assert_eq!(offsets.commit_offset(), 2);
    for _ in 0..20 {
        votes.voter(2).ack(2);
    }
    assert_eq!(offsets.commit_offset(), 2);
}
