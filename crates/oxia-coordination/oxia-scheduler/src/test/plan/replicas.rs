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
use crate::tests::fixtures::{
    Random, add_shard, cluster, describe, one_per_zone, random_cluster, set_zones,
};

/// n0 and n1 have two replicas each and n2 none: one moves to n2, from a follower rather than from the
/// leader.
#[test]
fn test_shard_greedy_find_best_picks_the_best_op() {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);
    add_shard(&mut stats, "a", 1, &["n0", "n1"]).leader = Some(0);
    add_shard(&mut stats, "a", 2, &["n0", "n1"]).leader = Some(0);

    let moves = replace_replicas(&stats);

    assert_eq!(describe(&moves), ["replace 1 n1 n2"]);
    assert_eq!(moves[0].tier, Tier::NamespaceReplicas);
}

/// Once a move targets n2, the next one targets n3, on another shard.
#[test]
fn test_shard_greedy_find_best_skips_the_ops_that_the_limits_block() {
    let mut stats = cluster(&["n0", "n1", "n2", "n3"], &[]);
    add_shard(&mut stats, "a", 1, &["n0", "n1"]).leader = Some(0);
    add_shard(&mut stats, "a", 2, &["n0", "n1"]).leader = Some(0);

    let moves = replace_replicas(&stats);

    // n1 has a single replica left once the first one moved: the leader's is the best of shard 2
    assert_eq!(describe(&moves), ["replace 1 n1 n2", "replace 2 n0 n3"]);
}

/// n2 shares the zone of n1: it can only take the replica of n1, although n1 leads, as in place of n0 it
/// would break the anti-affinity.
#[test]
fn test_shard_greedy_find_best_skips_the_ops_that_a_filter_rejects() {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);
    set_zones(&mut stats, &["z0", "z1", "z1"]);
    add_shard(&mut stats, "a", 1, &["n0", "n1"]).leader = Some(1);
    add_shard(&mut stats, "a", 2, &["n0", "n1"]).leader = Some(1);
    stats.namespaces.get_mut("a").unwrap().anti_affinities = one_per_zone();

    assert_eq!(describe(&replace_replicas(&stats)), ["replace 1 n1 n2"]);
}

#[test]
fn test_shard_greedy_find_best_finds_nothing_once_balanced() {
    let mut stats = cluster(&["n0", "n1"], &[]);
    add_shard(&mut stats, "a", 1, &["n0", "n1"]).leader = Some(0);

    assert_eq!(replace_replicas(&stats), []);
}

/// a has a gap of 1, all of them together a gap of 2.
#[test]
fn test_evaluate_improves_the_total_on_a_namespace_tie() {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);
    add_shard(&mut stats, "a", 1, &["n0", "n2"]);
    add_shard(&mut stats, "b", 2, &["n0", "n2"]);

    let moves = replace_replicas(&stats);

    // Then the total has a gap of 1, which no move improves
    assert_eq!(describe(&moves), ["replace 1 n0 n1"]);
    assert_eq!(moves[0].tier, Tier::TotalReplicas);
}

/// n0 has the most in total, but one of a, as n2: a move of a from n0 to n2 would leave a less even.
#[test]
fn test_evaluate_stops_at_an_earlier_tier_it_raises() {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);
    for (id, ensemble) in [(1, ["n0", "n1"]), (2, ["n2", "n1"])] {
        add_shard(&mut stats, "a", id, &ensemble);
    }
    for id in [3, 4] {
        add_shard(&mut stats, "b", id, &["n0", "n1"]);
    }
    let load = Load::of_replicas(&stats);

    assert_eq!(load.deltas(0, 0, 2), [2, -2]);
    assert_eq!(best_targets(&stats, &load, 0, 0, &[0, 1, 2]), []);
    assert_eq!(
        best_targets(&stats, &load, 1, 0, &[0, 1, 2]),
        [([0, -2, -2], 2)]
    );
}

/// Even onto a data server that has the most.
#[test]
fn test_evaluate_drains_first() {
    let mut stats = cluster(&["n0"], &["r"]);
    add_shard(&mut stats, "a", 1, &["r", "n0"]);
    let load = Load::of_replicas(&stats);

    assert_eq!(best_targets(&stats, &load, 0, 1, &[0]), [([-1, 3, 3], 0)]);
}

/// A drain ranks before a move between the data servers that stay, however uneven they are.
#[test]
fn test_score_compare_ranks_the_tiers_in_order() {
    let mut stats = cluster(&["n0", "n1", "n2"], &["r"]);
    for id in 1..=4 {
        add_shard(&mut stats, "a", id, &["n0", "n1"]);
    }
    add_shard(&mut stats, "b", 5, &["n0", "r"]);

    let moves = replace_replicas(&stats);

    assert_eq!(moves[0].tier, Tier::Drain);
    assert_eq!(describe(&moves[..1]), ["replace 5 r n2"]);
}

/// The search finds what checking every replacement first finds, on random clusters and limits.
#[test]
fn test_shard_greedy_find_best_matches_the_reference() {
    let mut random = Random::new(1);
    let mut found = 0;
    for _ in 0..500 {
        let stats = random_cluster(&mut random);
        let load = Load::of_replicas(&stats);
        let shards: Vec<_> = stats.free_shards().filter(|_| !random.one_in(10)).collect();
        let targets: Vec<_> = stats.configured().filter(|_| !random.one_in(4)).collect();

        let mut reference = Vec::new();
        for &shard in &shards {
            for &from in &shard.stats.ensemble {
                for &to in &targets {
                    let [namespace, total] = load.deltas(shard.namespace_index, from, to);
                    let drain = if stats.data_servers[from].is_removed {
                        -1
                    } else {
                        0
                    };
                    let score = [drain, namespace, total];
                    if score < [0; 3] && obstacle(&stats, shard, from, to).is_none() {
                        let is_leader = shard.stats.leader == Some(from);
                        reference.push(((score, is_leader), (shard.id, from, to)));
                    }
                }
            }
        }
        let reference = reference.into_iter().min_by_key(|(rank, _)| *rank);

        let best = best_replacement(&stats, &load, &shards, &targets);

        let best = best.map(|best| (best.rank, (best.shard.id, best.from, best.to)));
        assert_eq!(best, reference);
        found += usize::from(best.is_some());
    }
    assert!(
        found > 100,
        "few of the clusters have something to move: {found}"
    );
}
