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
    DataServerStatus, EnsembleChangeMetadata, NamespaceStatus, ShardMetadata,
};

use super::super::tests::identity;
use super::*;

/// The status of a cluster whose namespace `ns` has `shards`.
fn status_of(shards: Vec<ShardMetadata>) -> ClusterStatus {
    let namespace = NamespaceStatus {
        shards: (0..).zip(shards).collect(),
        ..Default::default()
    };
    ClusterStatus {
        namespaces: [("ns".to_owned(), namespace)].into(),
        ..Default::default()
    }
}

/// Every part of a shard counts, and one that has none of them. Go's `TestGetShardDataServers..` too.
#[test]
fn test_get_status_data_servers_includes_all_shard_members() {
    let (leader, member) = (identity("leader"), identity("member"));
    let (removed, pending) = (identity("removed"), identity("pending"));
    let added = identity("added");
    let status = status_of(vec![
        ShardMetadata {
            leader: leader.clone().into(),
            ensemble: vec![leader.clone(), member.clone()],
            ensemble_change: EnsembleChangeMetadata {
                from: removed.clone().into(),
                to: added.clone().into(),
                ..Default::default()
            }
            .into(),
            pending_delete_shard_nodes: vec![pending.clone()],
            ..Default::default()
        },
        // Without a leader
        ShardMetadata {
            ensemble: vec![member.clone()],
            ..Default::default()
        },
        ShardMetadata::default(),
    ]);
    let servers = [added, leader, member, pending, removed];
    let expected = servers.map(|server| (server.internal.clone(), server));
    assert_eq!(stored_data_servers(&status), expected.into());
}

#[test]
fn test_get_status_data_servers_includes_stored_data_servers() {
    let named = |name: &str| DataServerIdentity {
        name: Some(name.to_owned()),
        ..Default::default()
    };
    let member = DataServerIdentity {
        name: Some("member".to_owned()),
        ..identity("member")
    };
    let mut status = status_of(vec![ShardMetadata {
        ensemble: vec![member.clone()],
        pending_delete_shard_nodes: vec![named("left")],
        ..Default::default()
    }]);
    let states = [
        ("member", DataServerState::DATA_SERVER_STATE_DRAINING),
        ("draining", DataServerState::DATA_SERVER_STATE_DRAINING),
        ("drained", DataServerState::DATA_SERVER_STATE_DRAINED),
        ("left", DataServerState::DATA_SERVER_STATE_DRAINED),
        ("running", DataServerState::DATA_SERVER_STATE_RUNNING),
    ];
    let stored = states.map(|(name, state)| {
        let stored = DataServerStatus {
            state: state.into(),
            ..Default::default()
        };
        (name.to_owned(), stored)
    });
    status.data_servers = stored.into();

    let servers = [member, named("draining"), named("running")];
    let expected = servers.map(|server| (server.name_or_default().to_owned(), server));
    assert_eq!(stored_data_servers(&status), expected.into());
}
