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
