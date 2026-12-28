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

use std::time::Duration;

use oxia_coord_ctl::cluster::tests::fixtures::{
    Faults, Fixture, config, eventually, load_balancer, names as names_of, namespace, next, server,
    servers, settle, shard, status, with_data_servers,
};
use oxia_coord_ctl::rpc::tests::get_status_response;
use oxia_proto::io::oxia::proto::v1::{
    ClusterStatus, DataServerState, ShardAssignments, ShardMetadata, ShardStatus, SplitMetadata,
};
use oxia_proto::replication::ServingStatus;

use super::*;
use crate::tests::fixtures::{lead, lead_without_config, start, take_over};

const RUNNING: DataServerState = DataServerState::DATA_SERVER_STATE_RUNNING;
const DRAINED: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINED;

/// The members of the shard `id` of the namespace `ns`, in the order of their names.
fn ensemble(status: &ClusterStatus, id: i64) -> Vec<&str> {
    let mut members = names_of(&status.namespaces["ns"].shards[&id].ensemble);
    members.sort_unstable();
    members
}

/// Whether every shard of the namespace `ns` has a leader, with which all its members have caught up.
fn is_settled(status: &ClusterStatus) -> bool {
    let mut shards = status.namespaces["ns"].shards.values();
    shards.all(|shard| {
        shard.status == ShardStatus::SteadyState
            && shard.ensemble_caught_up
            && !shard.ensemble_change.is_set()
    })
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

/// An unknown annotation doesn't fail the pass.
#[compio::test]
async fn test_cluster_reconciler_reconcile_ignores_unknown_annotations() {
    let mut config = config(&["s1"], &[]);
    config
        .annotations
        .insert("unknown".to_owned(), "value".to_owned());
    let fixture = Fixture::new(config, status(&[])).await;
    let leader = lead(&fixture).await;
    fixture.server("s1").assignments.update().await;
    assert!(leader.reconciler.reconcile().await.unwrap());
    leader.close().await;
}

/// Go's TestClusterReconcilerNewReturnsReconcileError and
/// TestClusterReconcilerNewReturnsConfigurationLoadError, whose process ends: here, the first pass is tried again
/// as the others. The assignments are computed after each, whether or not it fails.
#[compio::test]
async fn test_cluster_reconciler_reconcile_with_retries_retries_reconcile_error() {
    let fixture = Fixture::serving(&["s1"], config(&["s1"], &[]), status(&[])).await;
    let leader = lead(&fixture).await;
    next(&mut leader.assignments()).await;
    settle().await;
    let mut published = leader.assignments();
    next(&mut published).await;

    // The ids, then the namespace, then its first controller works
    fixture.faults.status_stores.set(3);
    fixture
        .edit(|config| {
            config.namespaces = vec![namespace("a", 1, 1), namespace("b", 1, 1)];
        })
        .await;
    next(&mut published).await;
    let status = fixture
        .wait_for(|status| status.namespaces.len() == 2)
        .await;
    assert_eq!(fixture.faults.status_stores.get(), 0);
    eventually(|| leader.shard_ids().len() == 2).await;
    for namespace in status.namespaces.values() {
        assert_eq!(namespace.shards.len(), 1);
    }
    leader.close().await;
}

/// An operator breaks the configuration, and the coordinator goes on with what it has. Once it is corrected, all
/// that changed is applied at once.
#[compio::test]
async fn test_cluster_reconciler_reconcile_with_retries_retries_configuration_load_error() {
    let namespaces = [namespace("default", 1, 1)];
    let fixture = Fixture::serving(&["s1"], config(&["s1"], &namespaces), status(&[])).await;
    let leader = lead(&fixture).await;
    fixture
        .wait_for(|status| !status.namespaces.is_empty())
        .await;

    fixture.faults.is_config_broken.set(true);
    fixture
        .edit(|config| config.namespaces[0].name = "other".to_owned())
        .await;
    settle().await;
    assert!(fixture.status().await.namespaces.contains_key("default"));

    fixture.faults.is_config_broken.set(false);
    let status = fixture
        .wait_for(|status| !status.namespaces.contains_key("default"))
        .await;
    assert!(status.namespaces.contains_key("other"));
    leader.close().await;
}

/// A coordinator that takes over with an older configuration than the one of the last leader doesn't take what is new
/// for what was removed. Go's TestNamespaceReconcilerReconcileKeepsNamespaceOnConfigurationLoadError.
#[compio::test]
async fn test_an_older_configuration_removes_nothing() {
    let names = ["s1", "s2", "s3", "s4"];
    let configuration = config(&names[..3], &[]);
    let fixture = Fixture::serving(&names, configuration, status(&[])).await;
    let first = lead(&fixture).await;
    fixture
        .wait_for(|status| status.data_servers.len() == 3)
        .await;
    // It knows the configuration as it is now, and can read none of the next ones: as if the edits that
    // follow came at once
    let faults = Rc::new(Faults::default());
    let second = fixture.standby_with("coordinator-1", &faults).await;
    faults.is_config_broken.set(true);

    // A namespace and a data server are added, which has replicas, then a typo
    fixture
        .edit(|config| {
            config.namespaces = vec![namespace("new", 4, 3)];
            config.servers = servers(&names);
        })
        .await;
    fixture
        .wait_for(|status| {
            let shards = status
                .namespaces
                .get("new")
                .map(|namespace| &namespace.shards);
            shards.is_some_and(|shards| shards.values().all(|shard| shard.ensemble_caught_up))
        })
        .await;
    let before = fixture
        .wait_for(|status| status.data_servers.len() == 4)
        .await;
    first.close().await;

    let second = take_over(&fixture, second).await;
    assert_eq!(second.metadata.config().await.unwrap().servers.len(), 3);
    assert!(!second.metadata.is_config_current());
    eventually(|| second.are_available(&names)).await;
    settle().await;
    // It elects, and gives the clients their leaders
    let status = fixture.status().await;
    let shards = &status.namespaces["new"].shards;
    assert!(shards.keys().eq(before.namespaces["new"].shards.keys()));
    let members = |status: &ClusterStatus| {
        let shards = status.namespaces["new"].shards.values();
        let members = shards.map(|shard| names_of(&shard.ensemble).join(","));
        members.collect::<Vec<_>>()
    };
    assert_eq!(members(&status), members(&before));
    assert!(members(&before).concat().contains("s4"));
    assert_eq!(second.shard_ids().len(), 4);
    let mut published = second.assignments();
    let assignments = next(&mut published).await;
    assert_eq!(assignments.namespaces["new"].assignments.len(), 4);
    // Nothing is deleted, drained or moved
    for (name, stored) in &status.data_servers {
        assert_eq!(stored.state, before.data_servers[name].state, "{name}");
    }
    for name in names {
        let calls = fixture.server(name).calls();
        assert!(!calls.iter().any(|call| call.starts_with("DeleteShard")));
    }

    // Once it is repaired, all goes on
    faults.is_config_broken.set(false);
    fixture
        .edit(|config| config.namespaces.push(namespace("later", 1, 1)))
        .await;
    fixture
        .wait_for(|status| status.namespaces.contains_key("later"))
        .await;
    second.close().await;
}

/// The change that corrects the configuration doesn't wait for the next try, which may be a minute away.
#[compio::test]
async fn test_a_change_is_applied_at_once_after_a_failure() {
    let mut fixture = Fixture::new(config(&["s1"], &[]), status(&[])).await;
    fixture.periods.retry = Duration::from_secs(3600);
    let leader = lead_without_config(&fixture).await;
    next(&mut leader.assignments()).await;
    settle().await;
    fixture.faults.is_config_broken.set(false);
    fixture
        .edit(|config| config.servers.push(server("s2")))
        .await;
    fixture
        .wait_for(|status| status.data_servers.len() == 2)
        .await;
    leader.close().await;
}

/// Go's TestSchedulerRunsARoundEveryInterval too: the first round finds no data server that answers, and the next
/// ones follow without a change.
#[compio::test]
async fn test_scheduler_drains_a_removed_data_server() {
    let names = ["s1", "s2", "s3"];
    let mut configuration = config(&["s2", "s3"], &[namespace("ns", 1, 2)]);
    configuration.load_balancer = load_balancer("10ms").into();
    let shards = [(1, shard(&["s1", "s2"]))];
    let fixture = Fixture::serving(&names, configuration, status(&[("ns", &shards)])).await;
    let leader = lead(&fixture).await;
    let is_drained = |status: &ClusterStatus| {
        let removed = status.data_servers.get("s1");
        removed.is_some_and(|removed| removed.state == DRAINED)
    };
    let status = fixture.wait_for(is_drained).await;
    assert_eq!(ensemble(&status, 1), ["s2", "s3"]);
    leader.close().await;
}

/// Go's TestSchedulerRunsTheNextRoundRightAwayAfterItsActionsSucceed too: a round takes one shard to a data server,
/// so that the four that leave take two rounds, and the interval is an hour.
#[compio::test]
async fn test_scheduler_runs_a_round_on_a_change_of_the_configuration() {
    let names = ["s1", "s2", "s3"];
    // Even, so that the rounds before the change move no replica
    let ensembles = [["s1", "s2"], ["s2", "s3"], ["s3", "s1"]];
    let shards = (1..=6).map(|id| (id, shard(&ensembles[id as usize % 3])));
    let fixture = Fixture::serving(
        &names,
        config(&names, &[namespace("ns", 6, 2)]),
        status(&[("ns", &shards.collect::<Vec<_>>())]),
    )
    .await;
    let leader = lead(&fixture).await;
    eventually(|| leader.are_available(&names)).await;
    fixture.wait_for(is_settled).await;
    settle().await;
    fixture.edit(|config| drop(config.servers.remove(0))).await;
    let status = fixture
        .wait_for(|status| status.data_servers["s1"].state == DRAINED)
        .await;
    for id in 1..=6 {
        assert_eq!(ensemble(&status, id), ["s2", "s3"]);
    }
    leader.close().await;
}

/// Go's TestDispatcherDispatchGivesUpTheWaitOnClose: the close doesn't wait for a data server that takes no
/// shard.
#[compio::test]
async fn test_close_ends_a_round_that_waits() {
    let names = ["s1", "s2", "s3"];
    let mut configuration = config(&["s2", "s3"], &[namespace("ns", 1, 2)]);
    configuration.load_balancer = load_balancer("10ms").into();
    let shards = [(1, shard(&["s1", "s2"]))];
    // s3 doesn't answer the calls for a shard
    let fixture = Fixture::serving(&names[..2], configuration, status(&[("ns", &shards)])).await;
    let leader = lead(&fixture).await;
    fixture.server("s3").new_term.request().await;
    leader.close().await;
    assert_eq!(ensemble(&fixture.status().await, 1), ["s1", "s2"]);
}

/// A coordinator that takes over with a configuration that it can't read, while the shards are as they are
/// stored: no election tells of the leaders, and the clients still get them.
#[compio::test]
async fn test_the_assignments_come_without_an_election() {
    let status = status(&[("ns", &[(0, shard(&["s1"]))])]);
    let fixture = Fixture::new(config(&["s1"], &[]), status).await;
    let server = fixture.server("s1");
    let leads = get_status_response(1, ServingStatus::LEADER, 0, 0);
    server.get_status.answer(Ok(leads));
    let leader = lead_without_config(&fixture).await;
    let first = server.assignments.update().await;
    assert_eq!(leaders(&first, "ns"), [(0, "s1:9091".to_owned())]);
    assert!(server.new_term.take_requests().is_empty());
    leader.close().await;
}

/// Go's TestRuntimeNewFailsWithoutInstanceID and TestRuntimeNewFailsWithoutMetadata, whose process ends:
/// here, the controllers start once the status can be read.
#[compio::test]
async fn test_new_starts_once_the_status_can_be_read() {
    let status = with_data_servers(status(&[]), &[("gone", RUNNING)]);
    let fixture = Fixture::new(config(&["s1"], &[]), status).await;
    let metadata = fixture.standby("coordinator-0").await;
    metadata.become_leader().await.unwrap();
    // A store that fails leaves no snapshot of the status
    fixture.faults.status_stores.set(1);
    metadata.allocate_shard_ids(1).await.unwrap_err();
    fixture.faults.status_loads.set(3);
    let leader = start(&fixture, metadata);
    assert!(leader.states().is_empty());
    eventually(|| leader.are_available(&["s1"])).await;
    assert_eq!(fixture.server("s1").instance_ids()[0], b"instance");
    // That of a data server that left meanwhile too, or it would never drain
    fixture
        .wait_for(|status| status.data_servers["gone"].state == DRAINED)
        .await;
    leader.close().await;
}

/// The namespace of a split that hasn't ended is deleted whole: the controller of the parent deletes the
/// children too.
#[compio::test]
async fn test_a_namespace_is_deleted_in_the_middle_of_a_split() {
    let part_of_split = |children: &[i64]| ShardMetadata {
        split: SplitMetadata {
            parent_shard_id: 1,
            child_shard_ids: children.to_vec(),
            ..Default::default()
        }
        .into(),
        ..shard(&["s1"])
    };
    let shards = [
        (1, part_of_split(&[2, 3])),
        (2, part_of_split(&[])),
        (3, part_of_split(&[])),
    ];
    let status = status(&[("ns", &shards)]);
    let fixture = Fixture::serving(&["s1"], config(&["s1"], &[]), status).await;
    let leader = lead(&fixture).await;
    fixture
        .wait_for(|status| status.namespaces.is_empty())
        .await;
    eventually(|| leader.shard_ids().is_empty()).await;
    leader.close().await;
}

/// The worker of a cluster that closes before its controllers have started ends by itself: there is nothing to
/// apply the configuration to.
#[compio::test]
async fn test_reconcile_changes_ends_with_a_cluster_that_never_starts() {
    let fixture = Fixture::new(config(&["s1"], &[]), status(&[])).await;
    let metadata = fixture.standby("coordinator-0").await;
    metadata.become_leader().await.unwrap();
    // A store that fails leaves no snapshot of the status, which can't be read again
    fixture.faults.status_stores.set(1);
    metadata.allocate_shard_ids(1).await.unwrap_err();
    fixture.faults.status_loads.set(usize::MAX);
    let leader = start(&fixture, metadata);
    settle().await;
    assert_eq!(Rc::strong_count(&leader.reconciler), 2);
    leader.cluster.close().await;
    eventually(|| Rc::strong_count(&leader.reconciler) == 1).await;
    assert!(leader.states().is_empty());
    leader.close().await;
}

#[compio::test]
async fn test_reconciler_debug() {
    let fixture = Fixture::new(config(&["s1"], &[]), status(&[])).await;
    let leader = lead(&fixture).await;
    let debug = format!("{:?}", leader.reconciler);
    assert!(
        debug.starts_with("Reconciler { cluster: Cluster {"),
        "{debug}"
    );
    leader.close().await;
}
