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
    DataServerMetadata, DataServerState, DataServerStatus, EnsembleChangeMetadata, HashRange,
    Namespace, NamespaceStatus, SplitMetadata,
};

use super::*;
use crate::tests::fixtures::{add_shard, cluster, one_per_zone};

fn identity(name: Option<&str>, internal: &str) -> DataServerIdentity {
    DataServerIdentity {
        name: name.map(str::to_owned),
        internal: internal.to_owned(),
        ..Default::default()
    }
}

fn zone(zone: &str) -> DataServerMetadata {
    DataServerMetadata {
        labels: [("zone".to_owned(), zone.to_owned())].into(),
        ..Default::default()
    }
}

fn hash_range(min: u32, max: u32) -> HashRange {
    HashRange {
        min,
        max,
        ..Default::default()
    }
}

fn status_of(shards: impl IntoIterator<Item = (i64, ShardMetadata)>) -> NamespaceStatus {
    NamespaceStatus {
        shards: shards.into_iter().collect(),
        ..Default::default()
    }
}

#[test]
fn test_new() {
    let (n0, r) = (identity(None, "n0"), identity(None, "r"));
    let on_n0 = ShardMetadata {
        ensemble: vec![n0.clone()],
        ensemble_caught_up: true,
        ..Default::default()
    };
    let steady = ShardMetadata {
        status: ShardStatus::SteadyState.into(),
        int32_hash_range: hash_range(0, 9).into(),
        ..on_n0.clone()
    };
    let a = status_of([
        (
            1,
            ShardMetadata {
                ensemble: vec![n0.clone(), r.clone()],
                leader: n0.clone().into(),
                ..steady.clone()
            },
        ),
        (
            2,
            ShardMetadata {
                split: SplitMetadata::default().into(),
                ..on_n0.clone()
            },
        ),
        (
            3,
            ShardMetadata {
                ensemble_change: EnsembleChangeMetadata::default().into(),
                ..on_n0.clone()
            },
        ),
        (
            4,
            ShardMetadata {
                status: ShardStatus::Deleting.into(),
                ..on_n0.clone()
            },
        ),
        (
            5,
            ShardMetadata {
                int32_hash_range: hash_range(3, 3).into(),
                ..steady.clone()
            },
        ),
        (
            6,
            ShardMetadata {
                pending_delete_shard_nodes: vec![r.clone()],
                ensemble_caught_up: false,
                ..steady
            },
        ),
    ]);
    let status = ClusterStatus {
        namespaces: [("a".to_owned(), a), ("b".to_owned(), status_of([]))].into(),
        ..Default::default()
    };
    let configuration = ClusterConfiguration {
        servers: vec![n0],
        server_metadata: [("n0".to_owned(), zone("z0"))].into(),
        namespaces: vec![Namespace {
            name: "a".to_owned(),
            anti_affinities: one_per_zone(),
            ..Default::default()
        }],
        ..Default::default()
    };

    let stats = ClusterStats::new(&status, &configuration);

    let on_n0 = ShardStats {
        ensemble: vec![0],
        ..Default::default()
    };
    let expected = ClusterStats {
        data_servers: vec![
            DataServerStats {
                name: "n0".to_owned(),
                identity: identity(Some("n0"), "n0"),
                labels: [("zone".to_owned(), "z0".to_owned())].into(),
                ..Default::default()
            },
            DataServerStats {
                name: "r".to_owned(),
                identity: r,
                is_removed: true,
                ..Default::default()
            },
        ],
        namespaces: [
            (
                "a".to_owned(),
                NamespaceStats {
                    anti_affinities: one_per_zone(),
                    shards: [
                        (
                            1,
                            ShardStats {
                                ensemble: vec![0, 1],
                                leader: Some(0),
                                is_splittable: true,
                                ..Default::default()
                            },
                        ),
                        (
                            2,
                            ShardStats {
                                is_splitting: true,
                                ..on_n0.clone()
                            },
                        ),
                        (
                            3,
                            ShardStats {
                                is_changing: true,
                                ..on_n0.clone()
                            },
                        ),
                        (5, on_n0.clone()),
                        (
                            6,
                            ShardStats {
                                is_catching_up: true,
                                ..on_n0
                            },
                        ),
                    ]
                    .into(),
                    deleting_shards: 1,
                },
            ),
            ("b".to_owned(), NamespaceStats::default()),
        ]
        .into(),
    };
    assert_eq!(stats, expected);
}

/// The anti-affinities of its replicas still need them.
#[test]
fn test_new_takes_the_labels_of_a_removed_data_server_from_its_status() {
    let shard = ShardMetadata {
        ensemble: vec![identity(Some("r"), "r:8190")],
        ..Default::default()
    };
    let stored = DataServerStatus {
        metadata: zone("z0").into(),
        ..Default::default()
    };
    let status = ClusterStatus {
        namespaces: [("a".to_owned(), status_of([(1, shard)]))].into(),
        data_servers: [("r".to_owned(), stored)].into(),
        ..Default::default()
    };

    let stats = ClusterStats::new(&status, &ClusterConfiguration::default());

    assert_eq!(stats.data_servers.len(), 1);
    assert!(stats.data_servers[0].is_removed);
    assert_eq!(stats.data_servers[0].labels["zone"], "z0");
}

/// The configuration has its name again, such as at another address: it goes on draining, and gets nothing.
#[test]
fn test_new_keeps_a_data_server_that_left_removed() {
    let shard = ShardMetadata {
        ensemble: vec![identity(Some("r"), "old:8190")],
        ..Default::default()
    };
    for state in [
        DataServerState::DATA_SERVER_STATE_DRAINING,
        DataServerState::DATA_SERVER_STATE_DRAINED,
    ] {
        let stored = DataServerStatus {
            state: state.into(),
            metadata: zone("z0").into(),
            ..Default::default()
        };
        let status = ClusterStatus {
            namespaces: [("a".to_owned(), status_of([(1, shard.clone())]))].into(),
            data_servers: [("r".to_owned(), stored)].into(),
            ..Default::default()
        };
        let configuration = ClusterConfiguration {
            servers: vec![identity(Some("r"), "new:8190")],
            server_metadata: [("r".to_owned(), zone("z1"))].into(),
            ..Default::default()
        };

        let stats = ClusterStats::new(&status, &configuration);

        assert_eq!(stats.data_servers.len(), 1);
        assert!(stats.data_servers[0].is_removed);
        assert_eq!(stats.data_servers[0].labels["zone"], "z0");
        assert_eq!(stats.configured().count(), 0);
    }
}

/// Such as one that left the configuration, and whose replica was replaced.
#[test]
fn test_new_leaves_out_a_leader_that_is_no_data_server() {
    let shard = ShardMetadata {
        ensemble: vec![identity(None, "n0")],
        leader: identity(None, "gone").into(),
        ..Default::default()
    };
    let status = ClusterStatus {
        namespaces: [("a".to_owned(), status_of([(1, shard)]))].into(),
        ..Default::default()
    };

    let stats = ClusterStats::new(&status, &ClusterConfiguration::default());

    assert_eq!(stats.namespaces["a"].shards[&1].leader, None);
}

/// As Go's filter `Frozen`: no move is planned of a shard that isn't free.
#[test]
fn test_frozen_rejects_a_frozen_shard() {
    let mut stats = cluster(&["n0", "n1"], &[]);
    add_shard(&mut stats, "b", 1, &["n0", "n1"]);
    add_shard(&mut stats, "a", 4, &["n0", "n1"]);
    add_shard(&mut stats, "a", 3, &["n0", "n1"]).is_changing = true;
    add_shard(&mut stats, "a", 2, &["n0", "n1"]).is_splitting = true;

    let ids: Vec<_> = stats.shards().map(|shard| shard.id).collect();
    let free: Vec<_> = stats.free_shards().map(|shard| shard.id).collect();

    assert_eq!(ids, [2, 3, 4, 1]);
    assert_eq!(free, [4, 1]);
}

#[test]
fn test_target_needs_a_configured_data_server() {
    let stats = cluster(&["n0", "n1"], &["r"]);

    assert_eq!(stats.configured().collect::<Vec<_>>(), [0, 1]);
}
