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
use crate::plan::load::Load;
use crate::tests::fixtures::{
    add_shard, apply, cluster, describe, index, one_per_zone, set_zones, shard_mut,
};

/// The moves planned on `stats`, as their descriptions.
fn moves(stats: &ClusterStats) -> Vec<String> {
    describe(&plan(stats).moves)
}

/// n0 leads shards 1 and 2 of namespace a, and n1 shard 3: the replicas are even.
fn uneven_leaders(removed: &[&str]) -> ClusterStats {
    let mut stats = cluster(&["n0", "n1", "n2"], removed);
    add_shard(&mut stats, "a", 1, &["n0", "n1"]).leader = Some(0);
    add_shard(&mut stats, "a", 2, &["n0", "n2"]).leader = Some(0);
    add_shard(&mut stats, "a", 3, &["n1", "n2"]).leader = Some(1);
    stats
}

/// The replicas and the leaders of namespace a are even on n0 to n2, and of its shards, which could all be
/// split, 1 and 2 are over their threshold, 2 the most.
fn over_threshold() -> ClusterStats {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);
    let shards = [
        (1, ["n0", "n1"], 1.5),
        (2, ["n1", "n2"], 3.0),
        (3, ["n2", "n0"], 0.0),
    ];
    for (id, ensemble, overshoot) in shards {
        let shard = add_shard(&mut stats, "a", id, &ensemble);
        shard.leader = Some(shard.ensemble[0]);
        shard.is_splittable = true;
        shard.overshoot = overshoot;
    }
    stats
}

/// The gap between the most and the least loaded data servers of the configuration, the first `count`.
fn spread(counts: &[i64], count: usize) -> i64 {
    let counts = &counts[..count];
    counts.iter().max().unwrap() - counts.iter().min().unwrap()
}

#[test]
fn test_planner_plan_drains_removed_data_server() {
    let mut stats = cluster(&["n0", "n1", "n2"], &["r"]);
    add_shard(&mut stats, "a", 1, &["r", "n0"]);
    add_shard(&mut stats, "a", 2, &["n1", "n2"]);

    let plan = plan(&stats);

    assert_eq!(plan.blocked, []);
    assert_eq!(describe(&plan.moves), ["replace 1 r n1"]);
    assert_eq!(plan.moves[0].tier, Tier::Drain);
}

#[test]
fn test_planner_plan_settles_balanced() {
    for count in 3..=6 {
        let mut stats = cluster(&["n0", "n1", "n2", "n3", "n4", "n5"][..count], &["r"]);
        // Every replica starts on the first data servers, and a removed one
        for id in 0..12 {
            add_shard(&mut stats, "a", id, &["n0", "n1", "r"]).leader = Some(0);
            add_shard(&mut stats, "b", 100 + id, &["n0", "n1"]).leader = Some(0);
        }

        let mut made = 0;
        while let Some(first) = plan(&stats).moves.first() {
            apply(&mut stats, first);
            made += 1;
            assert!(made < 1000, "the plan doesn't settle");
        }

        let members = || stats.shards().flat_map(|shard| &shard.stats.ensemble);
        assert!(!members().any(|&member| member == index(&stats, "r")));
        for load in [Load::of_replicas(&stats), Load::of_leaders(&stats)] {
            assert!(spread(&load.namespaces[0], count) <= 1);
            assert!(spread(&load.namespaces[1], count) <= 1);
            assert!(spread(&load.total, count) <= 1);
        }
    }
}

#[test]
fn test_planner_plan_moves_on_a_gap_of_two() {
    let mut stats = cluster(&["n0", "n1", "n2", "n3"], &[]);
    let ensembles = [
        ["n0", "n1"],
        ["n0", "n2"],
        ["n0", "n3"],
        ["n0", "n1"],
        ["n2", "n3"],
    ];
    for (ensemble, id) in ensembles.iter().zip(1..) {
        add_shard(&mut stats, "a", id, ensemble);
    }

    // n0 has 4 replicas, the others 2
    let plan = plan(&stats);
    assert_eq!(plan.moves.len(), 1);
    assert!(describe(&plan.moves)[0].contains(" n0 "));

    // n0 has 3, a gap of 1
    apply(&mut stats, &plan.moves[0]);
    assert!(moves(&stats).is_empty());
}

#[test]
fn test_planner_plan_respects_the_limits() {
    // One replica onto each data server
    let mut stats = cluster(&["n0", "n1", "n2", "n3", "n4"], &["r"]);
    for id in 0..4 {
        add_shard(&mut stats, "a", id, &["r", "n0"]);
        add_shard(&mut stats, "b", 10 + id, &["r", "n0"]);
    }
    let moves_of = moves(&stats);
    let mut targets: Vec<_> = moves_of.iter().map(|of| of.rsplit(' ').next()).collect();
    targets.sort_unstable();
    assert_eq!(targets, [Some("n1"), Some("n2"), Some("n3"), Some("n4")]);

    // One leader onto each: n0 leads 4 shards, n1 none
    let mut stats = cluster(&["n0", "n1"], &[]);
    for id in 0..4 {
        add_shard(&mut stats, "a", id, &["n0", "n1"]).leader = Some(0);
    }
    assert_eq!(moves(&stats), ["transfer 0 n1"]);

    // One move of each shard
    let mut stats = cluster(&["n0", "n1", "n2", "n3"], &["r0", "r1"]);
    add_shard(&mut stats, "a", 1, &["r0", "r1", "n0"]);
    assert_eq!(moves(&stats).len(), 1);
}

#[test]
fn test_planner_plan_transfers_the_leaders_once_the_replicas_settle() {
    assert_eq!(moves(&uneven_leaders(&[])), ["transfer 2 n2"]);
}

/// n0 and n1 share zone a, so no shard has both: n0 can't pass a leader to n1, and no transfer improves
/// the leaders alone. n2 passes one to n1, and n0 one to n2.
#[test]
fn test_planner_plan_passes_a_leader_through_another_zone() {
    let mut stats = cluster(&["n0", "n1", "n2"], &[]);
    set_zones(&mut stats, &["a", "a", "b"]);
    add_shard(&mut stats, "a", 1, &["n0", "n2"]).leader = Some(0);
    add_shard(&mut stats, "a", 2, &["n0", "n2"]).leader = Some(0);
    add_shard(&mut stats, "a", 3, &["n1", "n2"]).leader = Some(2);
    stats.namespaces.get_mut("a").unwrap().anti_affinities = one_per_zone();

    let planned = plan(&stats).moves;
    assert_eq!(describe(&planned), ["transfer 3 n1", "transfer 1 n2"]);

    for of in &planned {
        apply(&mut stats, of);
    }
    assert!(moves(&stats).is_empty());
}

#[test]
fn test_planner_plan_holds_the_leaders_while_the_replicas_move() {
    // A replacement is left
    let mut stats = uneven_leaders(&["r"]);
    add_shard(&mut stats, "b", 4, &["r", "n0"]);
    assert_eq!(moves(&stats), ["replace 4 r n1"]);

    // A change is under way
    let mut stats = uneven_leaders(&[]);
    add_shard(&mut stats, "b", 4, &["n1", "n2"]).is_changing = true;
    assert!(moves(&stats).is_empty());
}

#[test]
fn test_planner_plan_splits_the_shard_the_most_over_once_the_leaders_settle() {
    assert_eq!(moves(&over_threshold()), ["split a 2"]);
}

#[test]
fn test_planner_plan_holds_the_splits() {
    // The leaders are uneven
    let mut stats = over_threshold();
    shard_mut(&mut stats, 3).leader = Some(0);
    assert_eq!(moves(&stats), ["transfer 3 n2"]);

    // A split is in progress
    let mut stats = over_threshold();
    add_shard(&mut stats, "b", 9, &["n0", "n1"]).is_splitting = true;
    assert!(moves(&stats).is_empty());

    // No shard can be split
    let mut stats = over_threshold();
    for id in 1..=3 {
        shard_mut(&mut stats, id).is_splittable = false;
    }
    assert!(moves(&stats).is_empty());
}

#[test]
fn test_planner_plan_prefers_moving_a_follower() {
    let mut stats = cluster(&["n0", "n1", "n2"], &["r0", "r1"]);
    let leader = index(&stats, "r0");
    add_shard(&mut stats, "a", 1, &["r0", "r1", "n0"]).leader = Some(leader);

    assert_eq!(moves(&stats), ["replace 1 r1 n1"]);
}

/// The moves name their data servers as the configuration does.
#[test]
fn test_plan_add_returns_the_action_of_each_kind() {
    let mut stats = uneven_leaders(&["r"]);
    let identities: Vec<_> = stats
        .data_servers
        .iter()
        .map(|of| of.identity.clone())
        .collect();
    let transfer = Change::TransferLeader {
        from: identities[0].clone(),
        to: identities[2].clone(),
    };
    assert_eq!(plan(&stats).moves[0].change, transfer);

    add_shard(&mut stats, "b", 4, &["r", "n0"]);
    let replace = Change::ReplaceReplica {
        from: identities[3].clone(),
        to: identities[1].clone(),
    };
    let expected = Move {
        namespace: "b".to_owned(),
        shard: 4,
        change: replace,
        tier: Tier::Drain,
    };
    assert_eq!(plan(&stats).moves, [expected]);

    let split = Move {
        namespace: "a".to_owned(),
        shard: 2,
        change: Change::Split,
        tier: Tier::Overshoot,
    };
    assert_eq!(plan(&over_threshold()).moves, [split]);
}
