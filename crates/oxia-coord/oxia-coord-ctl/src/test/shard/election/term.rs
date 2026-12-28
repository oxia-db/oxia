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

use oxia_coord_metadata::error::MetadataError;
use oxia_proto::io::oxia::proto::v1::{DataServerState, DataServerStatus, SplitMetadata};

use super::*;
use crate::shard::tests::fixtures::*;

/// `name` at the addresses that it had before.
fn old_server(name: &str) -> DataServerIdentity {
    DataServerIdentity {
        public: "old-public:9091".to_owned(),
        internal: "old-internal:8191".to_owned(),
        ..server(name)
    }
}

/// A configuration that has these data servers.
fn config(servers: &[&str]) -> ClusterConfiguration {
    ClusterConfiguration {
        servers: self::servers(servers),
        ..Default::default()
    }
}

fn is_refused(
    shard: &ShardMetadata,
    change: Option<&EnsembleChangeMetadata>,
    reason: &str,
) -> bool {
    let (mut next, status) = (shard.clone(), ClusterStatus::default());
    let started = start_term(&mut next, change, &config(&[]), &status);
    assert_eq!(&next, shard, "it isn't changed");
    matches!(started, Err(CtlError::ShardNotElectable(why)) if why.contains(reason))
}

/// The election fences the members at the addresses that they are registered with.
#[test]
fn test_election_refresh_ensemble_info_uses_registered_addresses() {
    let mut shard = ShardMetadata {
        ensemble: vec![old_server("s1")],
        ensemble_change: EnsembleChangeMetadata {
            from: server("unregistered").into(),
            to: old_server("s1").into(),
            ..Default::default()
        }
        .into(),
        ..steady_shard(2, &["s1"])
    };
    start_term(
        &mut shard,
        None,
        &config(&["s1"]),
        &ClusterStatus::default(),
    )
    .unwrap();
    let expected = ShardMetadata {
        status: ShardStatus::Election.into(),
        term: 3,
        ensemble: servers(&["s1"]),
        ensemble_change: change("unregistered", "s1").into(),
        ..Default::default()
    };
    assert_eq!(shard, expected);

    shard.ensemble = vec![old_server("s1")];
    shard.ensemble_change = None.into();
    start_term(
        &mut shard,
        None,
        &config(&["s1"]),
        &ClusterStatus::default(),
    )
    .unwrap();
    assert_eq!(shard.ensemble, servers(&["s1"]));
    assert!(!shard.ensemble_change.is_set());
}

/// A data server that left keeps the addresses that it drains from, even if the configuration has it again
/// with other ones: the election fences it there.
#[test]
fn test_election_refresh_ensemble_info_keeps_addresses_of_left_data_server() {
    let states = [
        (DataServerState::DATA_SERVER_STATE_RUNNING, server("s1")),
        (
            DataServerState::DATA_SERVER_STATE_DRAINING,
            old_server("s1"),
        ),
        (DataServerState::DATA_SERVER_STATE_DRAINED, old_server("s1")),
    ];
    for (state, expected) in states {
        let status = DataServerStatus {
            state: state.into(),
            ..Default::default()
        };
        let status = ClusterStatus {
            data_servers: [("s1".to_owned(), status)].into(),
            ..Default::default()
        };
        let registered = registered(&old_server("s1"), &config(&["s1"]), &status);
        assert_eq!(registered, expected, "{state:?}");
    }
}

/// A pending change whose `to` isn't a member of the ensemble, such as in a status that was edited by hand,
/// stops the election.
#[test]
fn test_election_refresh_ensemble_info_rejects_change_outside_ensemble() {
    let shard = ShardMetadata {
        ensemble_change: change("s2", "s3").into(),
        ..steady_shard(2, &["s1"])
    };
    assert!(is_refused(&shard, None, "isn't a member"));
}

/// The shards that no election may bring back, or change.
#[test]
fn test_election_new_term_refuses_deletion_and_split() {
    let shard = steady_shard(2, &["s1"]);
    let deleting = ShardMetadata {
        status: ShardStatus::Deleting.into(),
        ..shard.clone()
    };
    assert!(is_refused(&deleting, None, "being deleted"));

    let parent = |phase: SplitPhase| ShardMetadata {
        split: SplitMetadata {
            phase: phase.into(),
            child_shard_ids: vec![6, 7],
            ..Default::default()
        }
        .into(),
        ..shard.clone()
    };
    assert!(is_refused(
        &parent(SplitPhase::Finalize),
        None,
        "point of no return"
    ));
    assert!(is_refused(
        &parent(SplitPhase::Bootstrap),
        Some(&change("s1", "s4")),
        "its ensemble can't change"
    ));
    let (config, status) = (config(&[]), ClusterStatus::default());
    let mut parent = parent(SplitPhase::Bootstrap);
    start_term(&mut parent, None, &config, &status).unwrap();
    assert_eq!(parent.term, 3);
}

/// The new term is stored with the addresses that the members have now, those of the member that the pending
/// change removes too.
#[compio::test]
async fn test_election_new_term_refreshes_removed_data_server_address() {
    let cluster = Cluster::new(ShardMetadata {
        ensemble_change: EnsembleChangeMetadata {
            from: old_server("s2").into(),
            to: server("s1").into(),
            ..Default::default()
        }
        .into(),
        ..steady_shard(2, &["s1"])
    })
    .await;
    let controller = cluster.controller();
    // The start waits for its turn
    let turn = controller.turn().await.unwrap();
    let (shard, options) = controller.new_term(None).await.unwrap();
    assert_eq!(*shard.ensemble_change, change("s2", "s1"));
    assert_eq!(cluster.shard().await, shard);
    assert!(options.enable_notifications);
    drop(turn);
    controller.close().await;
}

/// The election of a shard that was removed meanwhile fails, and doesn't bring it back.
#[compio::test]
async fn test_election_new_term_fails_when_shard_is_removed() {
    let cluster = Cluster::with_shards([(SHARD + 1, steady_shard(1, &["s1"]))]).await;
    let controller = cluster.controller();
    let error = controller.new_term(None).await.unwrap_err();
    assert!(matches!(
        error,
        CtlError::MetadataFailed(MetadataError::ShardMissing { id: SHARD, .. })
    ));
    assert_eq!(cluster.find(SHARD).await, None);
    controller.close().await;
}

/// The change of the ensemble was checked on what was stored then: another coordinator may have made it, or
/// another one, since.
#[test]
fn test_election_new_term_refuses_a_change_of_another_ensemble() {
    let shard = steady_shard(2, &["s1", "s2", "s3"]);
    let changed = "changed meanwhile";
    assert!(is_refused(&shard, Some(&change("s4", "s5")), changed));
    assert!(is_refused(&shard, Some(&change("s1", "s2")), changed));
    let pending = ShardMetadata {
        ensemble_change: change("s6", "s3").into(),
        ..shard
    };
    assert!(is_refused(&pending, Some(&change("s1", "s4")), changed));
}

/// A change that can be made isn't stored with the term, but with the leader: an election that fails before
/// leaves the ensemble as it was.
#[test]
fn test_election_new_term_does_not_store_the_change() {
    let mut shard = steady_shard(2, &["s1", "s2", "s3"]);
    let (config, status) = (config(&[]), ClusterStatus::default());
    start_term(&mut shard, Some(&change("s1", "s4")), &config, &status).unwrap();
    assert_eq!(shard.term, 3);
    assert_eq!(shard.ensemble, servers(&["s1", "s2", "s3"]));
    assert!(!shard.ensemble_change.is_set());
}
