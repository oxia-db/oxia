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

use oxia_proto::grpc::health::v1::health_check_response::ServingStatus as Health;
use oxia_proto::io::oxia::proto::v1::{ClusterStatus, ShardMetadata, ShardStatus, SplitMetadata};
use oxia_proto::replication::{Feature, ServingStatus};

use super::*;
use crate::cluster::tests::fixtures::{
    Fixture, Leader, config, eventually, namespace, server, settle, shard, status,
    with_data_servers, zone,
};
use crate::rpc::tests::{get_status_response, new_term_response};

const RUNNING: DataServerState = DataServerState::DATA_SERVER_STATE_RUNNING;
const DRAINING: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINING;
const DRAINED: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINED;

/// The internal address of the data server `name`, as its controller has it.
fn address(leader: &Leader, name: &str) -> String {
    leader.data_servers.borrow()[name]
        .identity()
        .internal
        .clone()
}

/// The shards of a namespace that is no longer in the configuration still get a controller, and so do their
/// data servers.
#[compio::test]
async fn test_runtime_new_starts_controllers_of_namespace_missing_from_config() {
    let status = status(&[("removed", &[(0, shard(&["s1"]))])]);
    let fixture = Fixture::new(config(&["s1"], &[]), status).await;
    let leader = fixture.lead_without_config().await;
    eventually(|| !leader.states().is_empty()).await;
    assert_eq!(leader.shard_ids(), [0]);
    assert_eq!(leader.states(), [("s1".to_owned(), RUNNING)]);
    leader.close().await;
}

/// It is never seen running, also while the configuration has it again.
#[compio::test]
async fn test_runtime_new_resumes_drain_of_stored_draining_data_server() {
    let status = status(&[("ns", &[(0, shard(&["s1"]))])]);
    let status = with_data_servers(status, &[("s1", DRAINING)]);
    let fixture = Fixture::new(config(&["s1"], &[]), status).await;
    let leader = fixture.lead_without_config().await;
    eventually(|| !leader.states().is_empty()).await;
    assert_eq!(leader.states(), [("s1".to_owned(), DRAINING)]);
    leader.close().await;
}

/// One that is drained, and that only a pending deletion of its copy still has, gets no controller.
#[compio::test]
async fn test_runtime_new_skips_stored_drained_data_server() {
    let shard = ShardMetadata {
        pending_delete_shard_nodes: vec![server("s2")],
        ..shard(&["s1"])
    };
    let status = with_data_servers(status(&[("ns", &[(0, shard)])]), &[("s2", DRAINED)]);
    let fixture = Fixture::new(config(&["s1"], &[]), status).await;
    let leader = fixture.lead_without_config().await;
    eventually(|| !leader.states().is_empty()).await;
    assert_eq!(leader.states(), [("s1".to_owned(), RUNNING)]);
    leader.close().await;
}

/// One that no shard has gets the address of the configuration, and one that the configuration doesn't have,
/// such as one removed before its drain was stored, a controller all the same, to be drained.
#[compio::test]
async fn test_runtime_new_starts_controllers_of_stored_data_servers() {
    let status = with_data_servers(status(&[]), &[("s1", RUNNING), ("gone", RUNNING)]);
    let fixture = Fixture::new(config(&["s1"], &[]), status).await;
    let leader = fixture.lead_without_config().await;
    eventually(|| leader.states().len() == 2).await;
    assert_eq!(address(&leader, "s1"), "s1:8191");
    assert_eq!(address(&leader, "gone"), "");
    leader.close().await;
}

/// While a shard has it, it has nothing to do with another data server that joins under its name. Nothing is left on it
/// otherwise, and nobody knows where it was: it is taken for that one.
#[compio::test]
async fn test_runtime_new_keeps_addresses_and_metadata_of_draining_data_server_added_again() {
    for (shards, expected) in [(vec![(0, shard(&["s1"]))], "s1:8191"), (vec![], "new:8191")] {
        let status = with_data_servers(status(&[("ns", &shards)]), &[("s1", DRAINING)]);
        let mut config = config(&["s1"], &[namespace("ns", 1, 1)]);
        config.servers[0].internal = "new:8191".to_owned();
        config.server_metadata.insert("s1".to_owned(), zone("new"));
        let fixture = Fixture::new(config, status).await;
        let metadata = fixture.standby("coordinator-0").await;
        metadata.become_leader().await.unwrap();
        // Without a shard, its drain ends once it can be stored
        fixture.faults.status_stores.set(usize::MAX);
        let leader = fixture.start(metadata);
        eventually(|| !leader.states().is_empty()).await;
        assert_eq!(address(&leader, "s1"), expected);
        fixture.faults.status_stores.set(0);
        settle().await;
        let stored = &fixture.status().await.data_servers["s1"];
        assert!(stored.metadata.labels.is_empty());
        leader.close().await;
    }
}

/// The controller of the parent drives the children of a split until it ends.
#[compio::test]
async fn test_the_children_of_a_split_have_no_controller() {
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
    let fixture = Fixture::new(config(&["s1"], &[]), status(&[("ns", &shards)])).await;
    let leader = fixture.lead_without_config().await;
    eventually(|| !leader.states().is_empty()).await;
    assert_eq!(leader.shard_ids(), [1]);
    leader.close().await;
}

/// Go's coordinator leaves the children behind as it deletes a namespace in the middle of a split, in steady state
/// or being deleted. The one that takes over may be this one, where no controller of their parent drives them.
#[compio::test]
async fn test_children_of_a_split_without_parent_are_deleted() {
    for left in [ShardStatus::SteadyState, ShardStatus::Deleting] {
        let child = ShardMetadata {
            status: left.into(),
            split: SplitMetadata {
                parent_shard_id: 1,
                ..Default::default()
            }
            .into(),
            ..shard(&["s1"])
        };
        let status = status(&[("ns", &[(2, child.clone()), (3, child)])]);
        let fixture = Fixture::serving(&["s1"], config(&["s1"], &[]), status.clone()).await;
        let leader = fixture.lead_without_config().await;
        if left == ShardStatus::SteadyState {
            // As the reconciler, once it reads that the configuration doesn't have the namespace
            eventually(|| leader.shard_ids() == [2, 3]).await;
            let deleted = leader.metadata.delete_namespace_status("ns").await;
            deleted.unwrap();
            leader.delete_namespace(&status.namespaces["ns"]);
        }
        fixture
            .wait_for(|status| status.namespaces.is_empty())
            .await;
        let deletions = fixture.server("s1").delete_shard.take_requests();
        let mut deleted: Vec<_> = deletions.iter().map(|request| request.shard).collect();
        deleted.sort_unstable();
        assert_eq!(deleted, [2, 3], "{left:?}");
        eventually(|| leader.shard_ids().is_empty()).await;
        leader.close().await;
    }
}

/// A data server that the coordinator doesn't have isn't one whose features aren't known yet.
#[compio::test]
async fn test_runtime_find_data_server_features_omits_unknown_nodes() {
    let fixture = Fixture::new(
        config(&["s1"], &[]),
        status(&[("ns", &[(0, shard(&["s1"]))])]),
    );
    let fixture = fixture.await;
    let server = fixture.server("s1");
    server.set_features(&[Feature::FEATURE_DB_CHECKSUM]);
    server.block_handshakes();
    let leader = fixture.lead_without_config().await;
    eventually(|| server.handshakes() > 0).await;
    assert_eq!(leader.supported_features("s1"), Some(vec![]));
    assert_eq!(leader.supported_features("unknown"), None);
    server.release_handshakes();
    eventually(|| leader.are_available(&["s1"])).await;
    let supported = vec![Feature::FEATURE_DB_CHECKSUM.into()];
    assert_eq!(leader.supported_features("s1"), Some(supported));
    leader.close().await;
}

/// The shards that a data server leads get another leader, also when it drains, and it keeps its controller.
#[compio::test]
async fn test_runtime_became_unavailable_keeps_draining_node() {
    let names = ["s1", "s2", "s3"];
    let status = with_data_servers(
        status(&[("ns", &[(0, shard(&names))])]),
        &[("s1", DRAINING)],
    );
    let fixture = Fixture::serving(&names, config(&names, &[]), status).await;
    let leader = fixture.lead_without_config().await;
    eventually(|| leader.are_available(&names)).await;
    let elected = fixture
        .wait_for(|status| status.namespaces["ns"].shards[&0].ensemble_caught_up)
        .await;
    let first = elected.namespaces["ns"].shards[&0].clone();
    let failed = first.leader.name_or_default();

    let server = fixture.server(failed);
    server.fail(oxia_error::Status::unavailable("gone"));
    server
        .health
        .set(Err(oxia_error::Status::unavailable("gone")));
    let elected = fixture
        .wait_for(|status| {
            let shard = &status.namespaces["ns"].shards[&0];
            shard.term > first.term && shard.status == ShardStatus::SteadyState
        })
        .await;
    let second = &elected.namespaces["ns"].shards[&0];
    assert_ne!(second.leader.name_or_default(), failed);
    assert_eq!(leader.states()[0], ("s1".to_owned(), DRAINING));
    leader.close().await;
}

/// A data server that is back can be elected before its next health check, and fail before that: the shard gets
/// another leader. Go's cluster leaves it without one.
#[compio::test]
async fn test_a_leader_that_fails_before_it_is_available_again_is_replaced() {
    let names = ["s1", "s2", "s3"];
    let status = status(&[("ns", &[(0, shard(&names))])]);
    let fixture = Fixture::serving(&names, config(&names, &[]), status).await;
    let leader = fixture.lead_without_config().await;
    eventually(|| leader.are_available(&names)).await;
    let leads = async |name: &str| {
        let elected = |status: &ClusterStatus| {
            let shard = &status.namespaces["ns"].shards[&0];
            shard.status == ShardStatus::SteadyState && shard.leader.name_or_default() == name
        };
        fixture.wait_for(elected).await
    };
    let gone = oxia_error::Status::unavailable("gone");
    let (first, second) = (fixture.server("s1"), fixture.server("s2"));

    // No check finds that s2 is back, while it answers the calls for the shard
    second.health.set(Err(gone.clone()));
    eventually(|| !leader.are_available(&["s2"])).await;
    first.fail(gone.clone());
    first.health.set(Err(gone.clone()));
    leads("s2").await;

    first.recover();
    first.health.set(Ok(Health::SERVING));
    second.fail(gone);
    leads("s1").await;
    leader.close().await;
}

/// A leader whose health checks fail while it answers the other calls, as one that is overloaded: there is an election
/// as it becomes unavailable, which chooses it again for its last entry, and none after that.
#[compio::test]
async fn test_a_leader_whose_checks_fail_while_it_answers_is_elected_once() {
    let names = ["s1", "s2", "s3"];
    let stored = status(&[("ns", &[(0, shard(&names))])]);
    let fixture = Fixture::serving(&names[1..], config(&names, &[]), stored).await;
    let server = fixture.server("s1");
    // Asked as the coordinator starts, it says that it doesn't lead: the election is of the term 2
    let answer = get_status_response(0, ServingStatus::FENCED, 0, 5);
    server.get_status.answer(Ok(answer));
    for _ in 0..500 {
        server.new_term.answer(Ok(new_term_response(0, 5)));
        server.become_leader.answer(Ok(Default::default()));
        let answer = get_status_response(3, ServingStatus::LEADER, 5, 5);
        server.get_status.answer(Ok(answer));
    }
    let leader = fixture.lead_without_config().await;
    eventually(|| leader.are_available(&names)).await;
    let leads = async |term: i64| {
        let elected = |status: &ClusterStatus| {
            let shard = &status.namespaces["ns"].shards[&0];
            shard.status == ShardStatus::SteadyState && shard.term == term
        };
        let status = fixture.wait_for(elected).await;
        let shard = &status.namespaces["ns"].shards[&0];
        assert_eq!(shard.leader.name_or_default(), "s1");
    };
    leads(2).await;

    server
        .health
        .set(Err(oxia_error::Status::unavailable("busy")));
    leads(3).await;
    server.get_status.take_requests();
    let checks = server.health.checks();
    eventually(|| server.health.checks() >= checks + 8).await;
    settle().await;
    assert!(server.get_status.take_requests().len() >= 4);
    leads(3).await;
    leader.close().await;
}

/// A data server whose watch broke answers again, and may have restarted: each shard that it leads asks it, and elects,
/// as it says that it leads none.
#[compio::test]
async fn test_runtime_maybe_restarted_notifies_the_shards() {
    let status = status(&[("ns", &[(0, shard(&["s1"])), (1, shard(&["s1"]))])]);
    let fixture = Fixture::serving(&["s1"], config(&["s1"], &[]), status).await;
    let leader = fixture.lead_without_config().await;
    let health = &fixture.server("s1").health;
    eventually(|| leader.are_available(&["s1"]) && health.watches() > 0).await;
    let elected = fixture
        .wait_for(|status| {
            let mut shards = status.namespaces["ns"].shards.values();
            shards.all(|shard| shard.ensemble_caught_up)
        })
        .await;
    let first = &elected.namespaces["ns"].shards;

    health.send_to_watches(&Err(oxia_error::Status::internal("stream reset")));
    fixture
        .wait_for(|status| {
            let mut shards = status.namespaces["ns"].shards.iter();
            shards.all(|(id, shard)| {
                shard.term > first[id].term && shard.status == ShardStatus::SteadyState
            })
        })
        .await;
    leader.close().await;
}

/// The controller of a data server goes once it is drained, and that of a shard once it is deleted. Go's
/// TestRuntimeCloseWaitsForDrainedDataServerClose too: the cluster closes with nothing left of them.
#[compio::test]
async fn test_runtime_became_drained_closes_draining_node() {
    let status = with_data_servers(status(&[]), &[("s1", DRAINING)]);
    let fixture = Fixture::new(config(&["s2"], &[]), status).await;
    let metadata = fixture.standby("coordinator-0").await;
    fixture.faults.is_config_broken.set(true);
    metadata.become_leader().await.unwrap();
    // The drain waits until it can be stored
    fixture.faults.status_stores.set(usize::MAX);
    let leader = fixture.start(metadata);
    eventually(|| !leader.states().is_empty()).await;
    let controller = Rc::clone(&leader.data_servers.borrow()["s1"]);
    fixture.faults.status_stores.set(0);
    fixture
        .wait_for(|status| status.data_servers["s1"].state == DRAINED)
        .await;
    eventually(|| leader.states().is_empty() && Rc::strong_count(&controller) == 1).await;
    drop(controller);
    leader.close().await;
}

/// A cluster that takes over in the middle of a deletion goes on with it.
#[compio::test]
async fn test_a_deleted_shard_loses_its_controller() {
    let deleting = ShardMetadata {
        status: ShardStatus::Deleting.into(),
        ..shard(&["s1"])
    };
    let shards = [(0, deleting), (1, shard(&["s1"]))];
    let status = status(&[("ns", &shards)]);
    let fixture = Fixture::new(config(&["s1"], &[]), status).await;
    let leader = fixture.lead_without_config().await;
    let deletions = &fixture.server("s1").delete_shard;
    assert_eq!(deletions.request().await.shard, 0);
    let controller = Rc::clone(&leader.shards.borrow()[&0]);
    deletions.answer(Ok(Default::default()));
    fixture
        .wait_for(|status| status.namespaces["ns"].shards.keys().eq(&[1]))
        .await;
    eventually(|| leader.shard_ids() == [1] && Rc::strong_count(&controller) == 1).await;
    drop(controller);
    leader.close().await;
}

/// The shards hear of the features of a data server: they compare them with those of their term, which their
/// leader tells.
#[compio::test]
async fn test_the_shards_hear_of_the_features_of_a_data_server() {
    let status = status(&[("ns", &[(0, shard(&["s1"]))])]);
    let fixture = Fixture::serving(&["s1"], config(&["s1"], &[]), status).await;
    let leader = fixture.lead_without_config().await;
    eventually(|| leader.are_available(&["s1"])).await;
    fixture
        .wait_for(|status| status.namespaces["ns"].shards[&0].ensemble_caught_up)
        .await;
    settle().await;
    let asked = &fixture.server("s1").get_status;
    asked.take_requests();
    leader.features_discovered("s1");
    assert_eq!(asked.request().await.shard, 0);
    leader.close().await;
}

/// Go's TestRuntimeShardDeletedIgnoredAfterClose: the close ends the controllers itself, whatever they tell the
/// cluster meanwhile.
#[compio::test]
async fn test_runtime_shard_deleted_ignored_after_close() {
    let status = status(&[("ns", &[(0, shard(&["s1"]))])]);
    let fixture = Fixture::new(config(&["s1"], &[]), status).await;
    let leader = fixture.lead_without_config().await;
    eventually(|| !leader.states().is_empty()).await;
    leader.cluster.close().await;
    leader.shard_deleted(0);
    leader.became_drained("s1");
    leader.close().await;
}

/// A data server that joins gets a controller, and keeps it while its addresses stay the same: one that has others
/// gets another controller.
#[compio::test]
async fn test_start_data_server_replaces_the_controller_of_another_address() {
    let fixture = Fixture::new(config(&[], &[]), status(&[])).await;
    let leader = fixture.lead().await;
    // It waits for the start, and doesn't once that is over
    assert!(leader.started().await);
    assert!(leader.started().await);
    leader.start_data_server(&server("s1"), "instance");
    let first = Rc::clone(&leader.data_servers.borrow()["s1"]);
    leader.start_data_server(&server("s1"), "instance");
    assert!(Rc::ptr_eq(&first, &leader.data_servers.borrow()["s1"]));

    let moved = DataServerIdentity {
        internal: "moved:8191".to_owned(),
        ..server("s1")
    };
    leader.start_data_server(&moved, "instance");
    assert_eq!(address(&leader, "s1"), "moved:8191");
    // The first one closes
    eventually(|| Rc::strong_count(&first) == 1).await;
    drop(first);
    leader.close().await;
}

/// A data server that leaves drains, and one that has no controller, such as one that is drained, stays so.
#[compio::test]
async fn test_drain_data_server() {
    let fixture = Fixture::new(
        config(&["s1"], &[]),
        status(&[("ns", &[(0, shard(&["s1"]))])]),
    )
    .await;
    let leader = fixture.lead().await;
    assert!(leader.started().await);
    leader.drain_data_server("s1");
    leader.drain_data_server("gone");
    assert_eq!(leader.states(), [("s1".to_owned(), DRAINING)]);
    leader.close().await;
}

/// Each shard that has a data server whose address changed elects, with the new one.
#[compio::test]
async fn test_config_changed_refreshes_the_shards() {
    let shards = [(0, shard(&["s1"])), (1, shard(&["s1"]))];
    let fixture = Fixture::serving(
        &["s1"],
        config(&["s1"], &[namespace("ns", 2, 1)]),
        status(&[("ns", &shards)]),
    )
    .await;
    let leader = fixture.lead().await;
    let are_at = |status: &ClusterStatus, public: &str| {
        let mut shards = status.namespaces["ns"].shards.values();
        shards.all(|shard| shard.term > 1 && shard.leader.public == public)
    };
    fixture.wait_for(|status| are_at(status, "s1:9091")).await;
    fixture
        .edit(|config| config.servers[0].public = "moved:9091".to_owned())
        .await;
    // As the reconciler does once it has read the configuration
    leader.metadata.current_config().await.unwrap();
    leader.config_changed();
    fixture
        .wait_for(|status| are_at(status, "moved:9091"))
        .await;
    leader.close().await;
}

/// The shards of a namespace that is being deleted are deleted by their controllers. The children of a split have none:
/// that of their parent has them.
#[compio::test]
async fn test_delete_namespace_deletes_its_shards() {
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
        (0, shard(&["s1"])),
        (1, part_of_split(&[2])),
        (2, part_of_split(&[])),
    ];
    let fixture = Fixture::serving(&["s1"], config(&["s1"], &[]), status(&[("ns", &shards)])).await;
    let leader = fixture.lead().await;
    assert!(leader.started().await);
    // As the reconciler does
    leader.metadata.delete_namespace_status("ns").await.unwrap();
    leader.delete_namespace(&fixture.status().await.namespaces["ns"]);
    fixture
        .wait_for(|status| status.namespaces.is_empty())
        .await;
    eventually(|| leader.shard_ids().is_empty()).await;
    leader.close().await;
}
