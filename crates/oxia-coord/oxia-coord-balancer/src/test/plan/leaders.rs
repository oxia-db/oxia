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
use crate::tests::fixtures::{add_shard, cluster, describe, shard_mut};

/// Shard 0 has a leader that is no data server of the snapshot: it transfers nothing, and the leaders of
/// n0 move to n1.
#[test]
fn test_shard_greedy_find_best_skips_a_leader_that_is_no_data_server() {
    let mut stats = cluster(&["n0", "n1"], &[]);
    add_shard(&mut stats, "a", 0, &["n0", "n1"]);
    add_shard(&mut stats, "a", 1, &["n0", "n1"]).leader = Some(0);
    add_shard(&mut stats, "a", 2, &["n0", "n1"]).leader = Some(0);

    let moves = transfer_leaders(&stats);

    assert_eq!(describe(&moves), ["transfer 1 n1"]);
    assert_eq!(moves[0].tier, Tier::NamespaceLeaders);
}

/// Each namespace has a gap of 1, and both together a gap of 2.
#[test]
fn test_transfer_leaders_evens_out_the_total() {
    let mut stats = cluster(&["n0", "n1"], &[]);
    add_shard(&mut stats, "a", 1, &["n0", "n1"]).leader = Some(0);
    add_shard(&mut stats, "b", 2, &["n0", "n1"]).leader = Some(0);

    let moves = transfer_leaders(&stats);

    assert_eq!(describe(&moves), ["transfer 1 n1"]);
    assert_eq!(moves[0].tier, Tier::TotalLeaders);
}

#[test]
fn test_membership_transfers_from_the_leader_to_another_member() {
    let mut stats = cluster(&["n0", "n1", "n2", "n3"], &["r"]);
    add_shard(&mut stats, "a", 1, &["n0", "n1", "n2"]).leader = Some(1);
    add_shard(&mut stats, "a", 2, &["n0", "n1"]);
    // Neither to a removed data server, nor from one
    add_shard(&mut stats, "a", 3, &["n0", "r", "n1"]).leader = Some(0);
    add_shard(&mut stats, "a", 4, &["n0", "r"]).leader = Some(4);
    add_shard(&mut stats, "a", 5, &["n0", "n1"]).is_changing = true;

    let transfers = possible_transfers(&stats);

    let transfers: Vec<_> = transfers
        .iter()
        .map(|of| (of.shard.id, of.from, of.to))
        .collect();
    assert_eq!(transfers, [(1, 1, 0), (1, 1, 2), (3, 0, 1)]);
}

/// The election needs the members that are down.
#[test]
fn test_running_rejects_a_transfer_that_needs_a_data_server_down() {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);
    add_shard(&mut stats, "a", 1, &["n0", "n1", "n2"]).leader = Some(0);
    assert_eq!(possible_transfers(&stats).len(), 2);

    stats.data_servers[1].is_down = true;

    assert_eq!(possible_transfers(&stats).len(), 0);
}

/// A data server that was down until recently takes no leader, and passes its own on.
#[test]
fn test_stable_rejects_a_leader_for_a_recovering_data_server() {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);
    add_shard(&mut stats, "a", 1, &["n0", "n1", "n2"]).leader = Some(0);
    add_shard(&mut stats, "a", 2, &["n0", "n1"]).leader = Some(1);

    stats.data_servers[1].is_recovering = true;

    let transfers = possible_transfers(&stats);
    let transfers: Vec<_> = transfers
        .iter()
        .map(|of| (of.shard.id, of.from, of.to))
        .collect();
    assert_eq!(transfers, [(1, 0, 2), (2, 1, 0)]);
}

/// An election would stop the copy to the member that catches up, and fail again so soon after one that failed.
#[test]
fn test_transferable_rejects_a_transfer_that_would_fail() {
    let mut stats = cluster(&["n0", "n1"], &[]);
    for id in 1..=3 {
        add_shard(&mut stats, "a", id, &["n0", "n1"]).leader = Some(0);
    }
    shard_mut(&mut stats, 1).is_catching_up = true;
    shard_mut(&mut stats, 2).is_quarantined = true;

    let transfers = possible_transfers(&stats);
    let transfers: Vec<_> = transfers.iter().map(|of| of.shard.id).collect();
    assert_eq!(transfers, [3]);
}

/// n0 leads 6 shards: it passes one on to each of the others, not more.
#[test]
fn test_plan_allows_one_op_per_shard_and_per_target() {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);
    for id in 0..6 {
        add_shard(&mut stats, "a", id, &["n0", "n1", "n2"]).leader = Some(0);
    }

    assert_eq!(
        describe(&transfer_leaders(&stats)),
        ["transfer 0 n1", "transfer 1 n2"]
    );
}
