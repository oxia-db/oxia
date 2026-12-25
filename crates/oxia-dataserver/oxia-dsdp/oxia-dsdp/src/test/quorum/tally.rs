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
use crate::wal::INVALID_OFFSET;

/// The votes of a term whose members the test moves by hand, beside a leader whose log is
/// durable up to `durable_offset`.
pub(crate) fn tally(replication_factor: u32, durable_offset: i64, watches: &Watches) -> Rc<Tally> {
    let watches = watches.clone();
    Tally::new("tally", 0, replication_factor, durable_offset, watches)
}

impl Tally {
    /// The leader made the entries up to `offset` durable.
    pub(crate) fn lead(&self, offset: i64) {
        self.durable(offset);
    }

    /// How many members hold the entry at `offset`, the leader with them.
    pub(crate) fn votes_for(&self, offset: i64) -> usize {
        self.holders(offset)
    }

    /// The vote of a follower that holds the entries up to `ack_offset`.
    pub(crate) fn voter(self: &Rc<Self>, ack_offset: i64) -> Voter {
        self.join(ack_offset).unwrap()
    }
}

/// The entries of an earlier term, which a later leader can still drop, aren't committed by
/// the members that hold them: an entry of this term after them commits them.
#[test]
fn an_entry_of_an_earlier_term_is_committed_with_one_of_this_term() {
    let watches = Watches::at(3);
    let tally = tally(3, 7, &watches);
    let voter = tally.voter(7);
    assert_eq!(watches.commit_offset(), 3);
    // The first entry of the term
    tally.durable(8);
    assert_eq!(watches.commit_offset(), 3);
    voter.ack(8);
    assert_eq!(watches.commit_offset(), 8);
}

#[test]
fn a_leader_without_followers_commits_each_entry_of_its_term() {
    let watches = Watches::at(INVALID_OFFSET);
    let tally = tally(1, INVALID_OFFSET, &watches);
    for offset in 0..3 {
        tally.durable(offset);
        assert_eq!(watches.commit_offset(), offset);
    }
    assert_eq!(tally.durable_offset(), 2);
}

/// The commit offset never goes back, whatever a follower that starts over holds.
#[test]
fn a_follower_that_starts_over_takes_its_vote_back() {
    let watches = Watches::at(0);
    let tally = tally(3, 0, &watches);
    let voter = tally.voter(0);
    tally.durable(1);
    voter.ack(1);
    assert_eq!(watches.commit_offset(), 1);
    voter.restart(INVALID_OFFSET);
    tally.durable(2);
    assert_eq!(watches.commit_offset(), 1);
    assert_eq!(tally.holders(1), 1);
    voter.ack(2);
    assert_eq!(watches.commit_offset(), 2);
}

#[test]
fn a_follower_joins_only_where_there_is_room_and_with_entries_of_the_leader() {
    let tally = tally(2, 5, &Watches::at(5));
    let error = tally.join(6).unwrap_err();
    assert_eq!(
        error.to_string(),
        "the ack offset 6 is past the head offset 5"
    );
    let _voter = tally.join(5).unwrap();
    let error = tally.join(5).unwrap_err();
    assert_eq!(
        error.to_string(),
        "too many cursors for a replication factor of 2"
    );
}

/// What Go's tests of the quorum ack tracker check of an ensemble: how far each ack commits.
#[test]
fn test_quorum_ack_tracker_no_follower() {
    let watches = Watches::at(INVALID_OFFSET);
    let tally = tally(1, 1, &watches);
    assert_eq!(
        (tally.durable_offset(), watches.commit_offset()),
        (1, INVALID_OFFSET)
    );
    for offset in [5, 6] {
        tally.durable(offset);
        let offsets = (tally.durable_offset(), watches.commit_offset());
        assert_eq!(offsets, (offset, offset));
    }
    // The head offset can't go back in time
    tally.durable(2);
    assert_eq!((tally.durable_offset(), watches.commit_offset()), (6, 6));
}

#[test]
fn test_quorum_ack_tracker_commits_with_a_majority() {
    for (replication_factor, required) in [(2, 1), (3, 1), (5, 2)] {
        let watches = Watches::at(INVALID_OFFSET);
        let tally = tally(replication_factor, 1, &watches);
        tally.durable(2);
        let voters: Vec<_> = (1..replication_factor)
            .map(|_| tally.voter(INVALID_OFFSET))
            .collect();
        for (acks, voter) in (1..).zip(&voters) {
            assert_eq!(tally.durable_offset(), 2);
            voter.ack(2);
            let committed = if acks < required { INVALID_OFFSET } else { 2 };
            assert_eq!(
                watches.commit_offset(),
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
        let watches = Watches::at(5);
        let tally = tally(replication_factor, 10, &watches);
        let error = tally.join(11).unwrap_err();
        assert!(
            matches!(error, ShardError::AckOffsetPastHead { .. }),
            "{error}"
        );
        let voters = [tally.voter(7), tally.voter(9)];
        assert_eq!(watches.commit_offset(), 5);

        tally.durable(11);
        voters[0].ack(11);
        let committed = if replication_factor == 3 { 11 } else { 5 };
        assert_eq!(watches.commit_offset(), committed);
        voters[1].ack(11);
        assert_eq!(watches.commit_offset(), 11);
    }
}

/// The acks are cumulative: one ack confirms every entry up to its offset, so that a
/// follower acknowledges what a sync of its log wrote with one message.
#[test]
fn test_quorum_ack_tracker_cumulative_ack() {
    let watches = Watches::at(INVALID_OFFSET);
    let tally = tally(3, 1, &watches);
    tally.durable(5);
    let voter = tally.voter(INVALID_OFFSET);
    // Stale and duplicate acks change nothing
    for (ack, committed) in [(3, 3), (2, 3), (3, 3), (5, 5)] {
        voter.ack(ack);
        assert_eq!(watches.commit_offset(), committed, "{ack}");
    }
}

/// With five members, the cumulative acks of two followers combine by offset: the commit
/// offset advances only to what a majority confirmed.
#[test]
fn test_quorum_ack_tracker_cumulative_ack_quorum() {
    let watches = Watches::at(INVALID_OFFSET);
    let tally = tally(5, 1, &watches);
    tally.durable(5);
    let voters = [tally.voter(INVALID_OFFSET), tally.voter(INVALID_OFFSET)];
    voters[0].ack(5);
    assert_eq!(watches.commit_offset(), INVALID_OFFSET);
    voters[1].ack(3);
    assert_eq!(watches.commit_offset(), 3);
    voters[1].ack(5);
    assert_eq!(watches.commit_offset(), 5);
}

/// A replication factor of 0, that of a request that leaves it unset, commits as one of 1,
/// and leaves room for any number of followers, as Go's unsigned arithmetic does.
#[test]
fn test_quorum_ack_tracker_replication_factor_zero() {
    let watches = Watches::at(INVALID_OFFSET);
    let tally = tally(0, 1, &watches);
    tally.durable(2);
    assert_eq!(watches.commit_offset(), 2);
    for _ in 0..20 {
        tally.voter(2).ack(2);
    }
    assert_eq!(watches.commit_offset(), 2);
}
