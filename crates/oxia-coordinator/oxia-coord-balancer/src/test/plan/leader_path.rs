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
use crate::tests::fixtures::{add_shard, cluster, index, one_per_zone, set_zones};

/// The snapshot of n0, n1 and so on, `count` of them, and of shards led by their first member.
fn led(count: usize, shards: &[(&str, &[&str])]) -> ClusterStats {
    let mut stats = cluster(&["n0", "n1", "n2", "n3"][..count], &[]);
    for ((namespace, ensemble), id) in shards.iter().zip(0..) {
        let leader = index(&stats, ensemble[0]);
        add_shard(&mut stats, namespace, id, ensemble).leader = Some(leader);
    }
    stats
}

/// The path that is found, with moves onto `targets` planned already: the shard of each transfer, its
/// source, its target and its tier.
fn find_path(stats: &ClusterStats, targets: &[usize]) -> Vec<String> {
    let mut transfers = Vec::new();
    for shard in stats.shards() {
        for &to in &shard.stats.ensemble {
            let from = shard.stats.leader.unwrap();
            if to != from && !targets.contains(&to) {
                transfers.push(Transfer { shard, from, to });
            }
        }
    }
    let found = shortest_path(stats, &Load::of_leaders(stats), &transfers);
    let path = found.into_iter().flat_map(|(path, tier)| {
        let describe =
            move |of: Transfer<'_>| format!("{} n{}->n{} {tier:?}", of.shard.id, of.from, of.to);
        path.into_iter().map(describe)
    });
    path.collect()
}

/// n0 has two leaders and n3 none, and each other data server one: only a path of three transfers, each
/// of another namespace, reaches n3.
#[test]
fn test_leader_graph_find_path_passes_a_leader_along_three_data_servers() {
    let stats = led(
        4,
        &[
            ("w", &["n0"]),
            ("x", &["n0", "n1"]),
            ("y", &["n1", "n2"]),
            ("z", &["n2", "n3"]),
        ],
    );

    let path = find_path(&stats, &[]);

    assert_eq!(
        path,
        [
            "3 n2->n3 TotalLeaders",
            "2 n1->n2 TotalLeaders",
            "1 n0->n1 TotalLeaders"
        ]
    );
}

/// n0 has the most leaders but transfers none: a path starts from n1, which has the most after it.
#[test]
fn test_leader_graph_find_path_starts_from_the_next_data_servers() {
    let stats = led(
        4,
        &[
            ("w", &["n0"]),
            ("w", &["n0"]),
            ("w", &["n0"]),
            ("w", &["n1"]),
            ("y", &["n1", "n3"]),
            ("z", &["n3", "n2"]),
        ],
    );

    let path = find_path(&stats, &[]);

    assert_eq!(path, ["5 n3->n2 TotalLeaders", "4 n1->n3 TotalLeaders"]);
}

/// The only transfer from n0 would leave n1 with two leaders of x and n0 with none: x would be less even,
/// so no path evens out n0 and n2.
#[test]
fn test_leader_graph_find_path_keeps_the_namespaces_balanced() {
    let stats = led(
        3,
        &[
            ("w", &["n0"]),
            ("x", &["n0", "n1"]),
            ("x", &["n1"]),
            ("y", &["n2", "n1"]),
        ],
    );

    assert!(find_path(&stats, &[]).is_empty());
}

/// n0 and n1 share a zone, so no shard has both: within namespace a, n2 passes a leader to n1, and n0 one
/// to n2.
#[test]
fn test_leader_graph_find_path_evens_out_a_namespace_first() {
    let mut stats = led(
        3,
        &[
            ("a", &["n0", "n2"]),
            ("a", &["n0", "n2"]),
            ("a", &["n2", "n1"]),
        ],
    );
    set_zones(&mut stats, &["a", "a", "b"]);
    stats.namespaces.get_mut("a").unwrap().anti_affinities = one_per_zone();

    let path = find_path(&stats, &[]);

    assert_eq!(
        path,
        ["2 n2->n1 NamespaceLeaders", "0 n0->n2 NamespaceLeaders"]
    );
}

/// The plan already moves a leader onto n2: the only path, through n2, is blocked.
#[test]
fn test_leader_graph_find_path_skips_the_transfers_that_the_limits_block() {
    let stats = led(
        4,
        &[
            ("w", &["n0"]),
            ("x", &["n0", "n1"]),
            ("y", &["n1", "n2"]),
            ("z", &["n2", "n3"]),
        ],
    );

    assert!(find_path(&stats, &[2]).is_empty());
}

/// Without a data server that could lead, nothing is to even out.
#[test]
fn test_search_finds_nothing_without_data_servers() {
    let stats = cluster(&[], &["r"]);

    assert!(shortest_path(&stats, &Load::of_leaders(&stats), &[]).is_none());
}
