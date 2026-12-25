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

/// The followers beside the leader are of the replication factor, not of those that
/// joined: a leader that counted the latter would commit alone, and lose the entry.
#[test]
fn a_majority_is_of_the_replication_factor() {
    let mut votes = Votes::new(3, 9);
    assert_eq!(votes.commit_offset(), INVALID_OFFSET);
    let follower = votes.join(4).unwrap();
    assert_eq!(votes.commit_offset(), 4);
    votes.ack(follower, 9);
    assert_eq!(votes.commit_offset(), 9);
}

#[test]
fn a_leader_without_followers_commits_what_it_has_durable() {
    let mut votes = Votes::new(1, INVALID_OFFSET);
    assert_eq!(votes.commit_offset(), INVALID_OFFSET);
    votes.durable(3);
    assert_eq!((votes.durable_offset(), votes.commit_offset()), (3, 3));
    assert_eq!(votes.join(0), None);
}

#[test]
fn followers_commit_nothing_that_the_leader_does_not_hold() {
    let mut votes = Votes::new(3, 10);
    for _ in 0..2 {
        votes.join(12).unwrap();
    }
    assert_eq!(votes.commit_offset(), 10);
    votes.durable(11);
    assert_eq!(votes.commit_offset(), 11);
    votes.durable(20);
    assert_eq!(votes.commit_offset(), 12);
}

#[test]
fn an_offset_never_goes_back() {
    let mut votes = Votes::new(2, 5);
    let follower = votes.join(5).unwrap();
    votes.ack(follower, 2);
    votes.durable(1);
    assert_eq!((votes.durable_offset(), votes.commit_offset()), (5, 5));
}

#[test]
fn five_members_need_three_holders() {
    let mut votes = Votes::new(5, 20);
    for ack_offset in [7, 15, 11, 3] {
        votes.join(ack_offset).unwrap();
    }
    assert_eq!(votes.join(0), None);
    assert_eq!(votes.commit_offset(), 11);
    assert_eq!((votes.holders(11), votes.holders(12)), (3, 2));
}

/// A request that leaves the replication factor unset: Go's leader then needs no
/// follower, and has room for any number.
#[test]
fn a_replication_factor_of_zero_needs_no_follower() {
    let mut votes = Votes::new(0, 4);
    assert_eq!((votes.replication_factor(), votes.commit_offset()), (0, 4));
    assert!((0..5).all(|slot| votes.join(0) == Some(slot)));
}

#[test]
fn a_member_that_starts_over_takes_its_vote_back() {
    let mut votes = Votes::new(5, 10);
    let slots: Vec<_> = (0..2).map(|_| votes.join(10).unwrap()).collect();
    votes.restart(slots[0], INVALID_OFFSET);
    // Two of five hold the entry 10, whatever the first follower acknowledged before
    assert_eq!(votes.holders(10), 2);
    assert_eq!(votes.commit_offset(), INVALID_OFFSET);
    votes.ack(slots[0], 4);
    assert_eq!(votes.commit_offset(), 4);
}
