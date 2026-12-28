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
    Fixture, config, eventually, next, server, settle, shard, status, with_data_servers,
};
use oxia_coord_ctl::rpc::tests::get_status_response;
use oxia_proto::io::oxia::proto::v1::{DataServerState, ShardAssignments};
use oxia_proto::replication::ServingStatus;

use super::*;
use crate::tests::fixtures::{lead, lead_without_config, start};

const RUNNING: DataServerState = DataServerState::DATA_SERVER_STATE_RUNNING;
const DRAINED: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINED;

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
