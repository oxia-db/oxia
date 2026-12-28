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

use oxia_proto::io::oxia::proto::v1::{
    EnsembleChangeMetadata, KeySorting, ShardMetadata, SplitMetadata,
};

use super::*;
use crate::cluster::tests::fixtures::{config, namespace, server, shard, status};

fn authorities(assignments: &ShardAssignments) -> Vec<&str> {
    let authorities = assignments.allowed_authorities.iter();
    authorities
        .map(|authority| str::from_utf8(authority).unwrap())
        .collect()
}

/// The shards of `namespace` with their leaders.
fn leaders(assignments: &ShardAssignments, namespace: &str) -> Vec<(i64, String)> {
    let assignments = assignments.namespaces[namespace].assignments.iter();
    let leaders = assignments.map(|assignment| {
        let leader = String::from_utf8(assignment.leader.clone()).unwrap();
        (assignment.shard, leader)
    });
    leaders.collect()
}

/// The clients merge the results of the shards of a namespace in the order of its keys. The data servers keep
/// the keys of a namespace without a key sorting in hierarchical order.
#[test]
fn test_runtime_compute_new_assignments_sets_key_sorting() {
    for (name, expected) in [
        ("natural", KeySorting::KEY_SORTING_NATURAL),
        ("hierarchical", KeySorting::KEY_SORTING_HIERARCHICAL),
        ("", KeySorting::KEY_SORTING_HIERARCHICAL),
    ] {
        let mut configured = namespace("ns", 1, 1);
        configured.key_sorting = name.to_owned();
        let status = status(&[("ns", &[(0, shard(&["s1"]))])]);
        let assignments = assignments_of(&config(&["s1"], &[configured]), &status);
        let namespace = &assignments.namespaces["ns"];
        assert_eq!(namespace.key_sorting, expected, "{name:?}");
        assert_eq!(namespace.shard_key_router, ShardKeyRouter::XXHASH3);
    }
}

#[test]
fn test_runtime_compute_new_assignments_includes_extra_authorities() {
    let mut leader = server("s1");
    leader.public = "tls://leader-public:6648".to_owned();
    leader.internal = "tls://leader-internal:6649".to_owned();
    let mut configuration = config(&[], &[namespace("default", 1, 1)]);
    configuration.servers = vec![leader.clone()];
    configuration.allow_extra_authorities =
        vec!["tls://bootstrap:6648".to_owned(), leader.public.clone()];
    let shard = ShardMetadata {
        leader: leader.clone().into(),
        ensemble: vec![leader],
        ..shard(&["s1"])
    };

    let assignments = assignments_of(&configuration, &status(&[("default", &[(0, shard)])]));
    assert_eq!(
        leaders(&assignments, "default"),
        [(0, "tls://leader-public:6648".to_owned())]
    );
    assert_eq!(
        authorities(&assignments),
        [
            "leader-public:6648",
            "leader-internal:6649",
            "bootstrap:6648"
        ]
    );
}

#[test]
fn test_runtime_compute_new_assignments_keeps_removed_shard_node_authorities() {
    let shard = ShardMetadata {
        ensemble_change: EnsembleChangeMetadata {
            from: server("changed").into(),
            to: server("removed").into(),
            ..Default::default()
        }
        .into(),
        ..shard(&["removed"])
    };
    let configuration = config(&["active"], &[namespace("default", 1, 1)]);
    let assignments = assignments_of(&configuration, &status(&[("default", &[(0, shard)])]));
    assert_eq!(
        authorities(&assignments),
        [
            "active:9091",
            "active:8191",
            "removed:9091",
            "removed:8191",
            "changed:9091",
            "changed:8191",
        ]
    );
}

/// Those that are being deleted, and the children of a split until it ends, aren't for the clients. One without
/// a leader is there: the clients wait for it.
#[test]
fn test_the_assignments_have_the_shards_that_the_clients_use() {
    let without_leader = ShardMetadata {
        leader: None.into(),
        ..shard(&["s1"])
    };
    let deleting = ShardMetadata {
        status: ShardStatus::Deleting.into(),
        ..shard(&["s1"])
    };
    let part_of_split = |children: &[i64]| ShardMetadata {
        split: SplitMetadata {
            parent_shard_id: 3,
            child_shard_ids: children.to_vec(),
            ..Default::default()
        }
        .into(),
        ..shard(&["s1"])
    };
    let shards = [
        (1, without_leader),
        (2, deleting),
        (3, part_of_split(&[4, 5])),
        (4, part_of_split(&[])),
        (5, part_of_split(&[])),
    ];
    let assignments = assignments_of(&config(&["s1"], &[]), &status(&[("ns", &shards)]));
    let expected = [(1, String::new()), (3, "s1:9091".to_owned())];
    assert_eq!(leaders(&assignments, "ns"), expected);
}
