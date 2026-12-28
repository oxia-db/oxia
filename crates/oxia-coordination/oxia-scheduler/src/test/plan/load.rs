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
use crate::tests::fixtures::{add_shard, cluster};

/// n0, n1, n2 and the removed r, with these shards of namespaces a and b, led by their first members.
fn stats(a: &[&[&str]], b: &[&[&str]]) -> ClusterStats {
    let mut stats = cluster(&["n0", "n1", "n2"], &["r"]);
    let a = a.iter().map(|ensemble| ("a", ensemble));
    let b = b.iter().map(|ensemble| ("b", ensemble));
    for ((namespace, ensemble), id) in a.chain(b).zip(0..) {
        let shard = add_shard(&mut stats, namespace, id, ensemble);
        shard.leader = Some(shard.ensemble[0]);
    }
    stats
}

#[test]
fn test_load_counts_the_replicas_and_the_leaders() {
    let stats = stats(&[&["n0", "r"]], &[&["r"]]);

    for load in [Load::of_replicas(&stats), Load::of_leaders(&stats)] {
        assert_eq!(load.namespaces, [[1, 0, 0, 0], [0, 0, 0, 0]]);
        assert_eq!(load.total, [1, 0, 0, 0]);
    }
}

#[test]
fn test_load_move_replaces() {
    let stats = stats(&[&["n0", "r"]], &[&["r"]]);
    let mut load = Load::of_replicas(&stats);
    let shards: Vec<_> = stats.shards().collect();

    load.apply(shards[0], 3, 1);
    load.apply(shards[0], 0, 1);
    load.apply(shards[1], 3, 0);

    assert_eq!(load.namespaces, [[0, 2, 0, 0], [1, 0, 0, 0]]);
    assert_eq!(load.total, [1, 2, 0, 0]);
}

#[test]
fn test_load_move_transfers_the_leader() {
    let stats = stats(&[&["n0", "r"]], &[]);
    let mut load = Load::of_leaders(&stats);

    load.apply(stats.shards().next().unwrap(), 0, 1);

    assert_eq!(load.namespaces, [[0, 1, 0, 0]]);
    assert_eq!(load.total, [0, 1, 0, 0]);
}

#[test]
fn test_balance_needs_a_gap_of_two() {
    // Of a, n0 has 2, n1 has 1 and n2 none
    let stats = stats(&[&["n0", "n1"], &["n0", "r"]], &[]);
    let load = Load::of_replicas(&stats);

    assert_eq!(load.deltas(0, 0, 2), [-2, -2]);
    assert_eq!(load.deltas(0, 1, 2), [0, 0]);
}

#[test]
fn test_balance_counts_the_total() {
    let stats = stats(&[&["n0", "n2"]], &[&["n0", "n2"]]);

    assert_eq!(Load::of_replicas(&stats).deltas(0, 0, 1), [0, -2]);
}

#[test]
fn test_balance_adds_the_replica_of_a_drain() {
    let stats = stats(&[&["r", "n0"]], &[]);

    assert_eq!(Load::of_replicas(&stats).deltas(0, 3, 0), [3, 3]);
}

#[test]
fn test_balance_moves_the_leaders() {
    // n0 leads 2 of 3 shards, n1 none
    let stats = stats(&[&["n0", "n1"], &["n0", "n1"], &["n2", "n1"]], &[]);

    assert_eq!(Load::of_leaders(&stats).deltas(0, 0, 1), [-2, -2]);
}
