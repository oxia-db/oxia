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

use oxia_proto::io::oxia::proto::v1::{ClusterStatus, DataServerIdentity, ShardMetadata};

use super::*;
use crate::cluster::tests::fixtures::{
    Fixture, Leader, config, eventually, namespace, next, server, settle, shard, status,
    stored_states, with_data_servers, zone,
};

const RUNNING: DataServerState = DataServerState::DATA_SERVER_STATE_RUNNING;
const DRAINING: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINING;
const DRAINED: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINED;

/// Waits until the data servers of `leader` are these, in these states.
async fn wait_for_states(leader: &Leader, expected: &[(&str, DataServerState)]) {
    let expected: Vec<_> = expected
        .iter()
        .map(|(name, state)| ((*name).to_owned(), *state))
        .collect();
    eventually(|| leader.states() == expected).await;
}

/// The data servers of the configuration get a controller, and are stored as running.
#[compio::test]
async fn test_data_server_reconciler_reconcile_stores_running_data_servers() {
    let status = with_data_servers(status(&[]), &[("running", RUNNING)]);
    let fixture = Fixture::new(config(&["new", "running"], &[]), status).await;
    let leader = fixture.lead().await;
    let expected = [("new", RUNNING), ("running", RUNNING)];
    let status = fixture
        .wait_for(|status| status.data_servers.contains_key("new"))
        .await;
    assert_eq!(stored_states(&status), expected);
    wait_for_states(&leader, &expected).await;

    // A data server that joins an empty cluster of many costs no store of its own
    let stores = fixture.faults.stores.get();
    let joining: Vec<_> = (0..20).map(|i| format!("s{i}")).collect();
    fixture
        .edit(|config| {
            config
                .servers
                .extend(joining.iter().map(|name| server(name)))
        })
        .await;
    fixture
        .wait_for(|status| status.data_servers.len() == 22)
        .await;
    assert!(fixture.faults.stores.get() <= stores + 2);
    leader.close().await;
}

/// The status has the labels of a data server, also when they change, and keeps them once it leaves the
/// configuration: its replicas keep them until they are drained.
#[compio::test]
async fn test_data_server_reconciler_reconcile_stores_the_metadata_of_data_servers() {
    let mut configuration = config(&["s1", "s2"], &[]);
    configuration
        .server_metadata
        .insert("s1".to_owned(), zone("z1"));
    // s1 has a shard, so that its drain doesn't end
    let status = status(&[("ns", &[(0, shard(&["s1"]))])]);
    let status = with_data_servers(status, &[("s1", RUNNING)]);
    let fixture = Fixture::new(configuration, status).await;
    let leader = fixture.lead().await;
    let labels = |name: &'static str| {
        move |status: &_| {
            let status: &ClusterStatus = status;
            *status.data_servers["s1"].metadata == zone(name)
        }
    };
    fixture.wait_for(labels("z1")).await;
    fixture
        .edit(|config| {
            config.server_metadata.insert("s1".to_owned(), zone("z2"));
        })
        .await;
    fixture.wait_for(labels("z2")).await;
    fixture
        .edit(|config| {
            config.servers.remove(0);
            config.server_metadata.clear();
        })
        .await;
    let status = fixture
        .wait_for(|status| status.data_servers["s1"].state == DRAINING)
        .await;
    assert!(labels("z2")(&status));
    leader.close().await;
}

/// One that left doesn't join again under its name until its drain is confirmed, whether that is stored, or
/// only known to its controller yet.
#[compio::test]
async fn test_data_server_reconciler_reconcile_rejects_removed_data_servers() {
    let shards = [(0, shard(&["draining"])), (1, shard(&["leaving"]))];
    let status = with_data_servers(
        status(&[("ns", &shards)]),
        &[
            ("draining", DRAINING),
            ("drained", DRAINED),
            ("leaving", RUNNING),
        ],
    );
    let names = ["drained", "draining", "leaving", "new"];
    let fixture = Fixture::new(config(&names, &[namespace("ns", 1, 1)]), status).await;
    let leader = fixture.lead().await;
    let expected = [
        ("draining", DRAINING),
        ("leaving", RUNNING),
        ("new", RUNNING),
    ];
    wait_for_states(&leader, &expected).await;

    // Its drain can't be stored, and the configuration has it again
    fixture.faults.status_stores.set(usize::MAX);
    fixture
        .edit(|config| {
            config
                .servers
                .retain(|of| of.name_or_default() != "leaving")
        })
        .await;
    let expected = [
        ("draining", DRAINING),
        ("leaving", DRAINING),
        ("new", RUNNING),
    ];
    wait_for_states(&leader, &expected).await;
    fixture
        .edit(|config| {
            config.servers.push(server("leaving"));
            let metadata = &mut config.server_metadata;
            metadata.insert("leaving".to_owned(), zone("new"));
        })
        .await;
    settle().await;
    wait_for_states(&leader, &expected).await;
    fixture.faults.status_stores.set(0);
    // Before its controller stores that it drains
    let configured = leader.metadata.config().await.unwrap();
    assert!(leader.reconcile_data_servers(&configured).await.unwrap());
    let status = fixture
        .wait_for(|status| status.data_servers["leaving"].state == DRAINING)
        .await;
    assert_eq!(status.data_servers["drained"].state, DRAINED);
    settle().await;
    let stored = &fixture.status().await.data_servers["leaving"];
    assert!(stored.metadata.labels.is_empty());
    leader.close().await;
}

/// A pass that changes nothing keeps the controllers, and stores nothing. Go's
/// TestRuntimeCreateDataServerKeepsExistingController.
#[compio::test]
async fn test_a_data_server_that_stays_keeps_its_controller() {
    let fixture = Fixture::new(config(&["s1"], &[]), status(&[])).await;
    let leader = fixture.lead().await;
    fixture
        .wait_for(|status| !status.data_servers.is_empty())
        .await;
    let controller = Rc::clone(&leader.data_servers.borrow()["s1"]);
    let stores = fixture.faults.stores.get();
    fixture
        .edit(|config| config.allow_extra_authorities.push("lb:1".to_owned()))
        .await;
    settle().await;
    assert!(Rc::ptr_eq(&controller, &leader.data_servers.borrow()["s1"]));
    // It has the cluster
    drop(controller);
    assert_eq!(fixture.faults.stores.get(), stores);
    leader.close().await;
}

/// A data server that moves is called at its new address.
#[compio::test]
async fn test_a_data_server_that_moves_gets_another_controller() {
    let mut old = config(&["s1"], &[]);
    // Two of one name: the first one counts
    old.servers.push(DataServerIdentity {
        internal: "other:8191".to_owned(),
        ..server("s1")
    });
    let fixture = Fixture::new(old, status(&[])).await;
    let leader = fixture.lead().await;
    eventually(|| leader.are_available(&["s1"])).await;
    let controller = Rc::clone(&leader.data_servers.borrow()["s1"]);
    assert_eq!(controller.identity().internal, "s1:8191");

    fixture
        .edit(|config| config.servers[0].internal = "new:8191".to_owned())
        .await;
    let moved = fixture.server("new");
    eventually(|| moved.handshakes() > 0 && leader.are_available(&["s1"])).await;
    moved.assignments.update().await;
    // The old one ends
    eventually(|| Rc::strong_count(&controller) == 1).await;
    drop(controller);
    leader.close().await;
}

/// The status can't be read, or not stored: the pass is made again, and a data server that could have drained
/// waits for it.
#[compio::test]
async fn test_data_server_reconciler_reconcile_returns_status_errors() {
    let fixture = Fixture::new(config(&["s1"], &[]), status(&[])).await;
    let leader = fixture.lead().await;
    fixture
        .wait_for(|status| !status.data_servers.is_empty())
        .await;
    settle().await;

    fixture.faults.status_loads.set(3);
    fixture.faults.status_stores.set(1);
    let stored = leader.metadata.allocate_shard_ids(1).await;
    stored.unwrap_err();
    fixture.faults.stores_before.set(0);
    fixture
        .edit(|config| config.servers.push(server("s2")))
        .await;
    fixture
        .wait_for(|status| status.data_servers.len() == 2)
        .await;
    assert_eq!(fixture.faults.status_loads.get(), 0);

    fixture.faults.status_stores.set(3);
    fixture
        .edit(|config| config.servers.push(server("s3")))
        .await;
    eventually(|| leader.states().len() == 3).await;
    fixture
        .wait_for(|status| status.data_servers.len() == 3)
        .await;
    assert_eq!(fixture.faults.status_stores.get(), 0);
    leader.close().await;
}

/// Go's TestRuntimeDeleteDataServerDrainsDataServer and TestRuntimeGetDataServerStatusReportsDrainingDataServer:
/// a data server that leaves keeps its controller until its last shard has left.
#[compio::test]
async fn test_a_data_server_that_leaves_drains() {
    let fixture = Fixture::serving(
        &["s1", "s2"],
        config(&["s1", "s2"], &[namespace("ns", 1, 1)]),
        status(&[("ns", &[(0, shard(&["s1"]))])]),
    )
    .await;
    let leader = fixture.lead().await;
    eventually(|| leader.are_available(&["s1", "s2"])).await;
    // The drain waits for the last election too
    let is_settled = |status: &ClusterStatus| {
        let shard = &status.namespaces["ns"].shards[&0];
        shard.term > 1 && shard.ensemble_caught_up
    };
    fixture.wait_for(is_settled).await;
    let controller = Rc::clone(&leader.data_servers.borrow()["s1"]);
    fixture.edit(|config| drop(config.servers.remove(0))).await;
    fixture
        .wait_for(|status| status.data_servers["s1"].state == DRAINING)
        .await;
    let status = &leader.data_server_statuses()["s1"];
    assert_eq!(status.state, DRAINING);
    assert!(!status.supported_features.is_empty());
    assert!(Rc::ptr_eq(&controller, &leader.data_servers.borrow()["s1"]));
    // It has the cluster
    drop(controller);
    // It still gets the assignments
    assert!(fixture.server("s1").assignments.opened() > 0);

    let mut moved = shard(&["s2"]);
    moved.term = 10;
    let changed = leader.metadata.patch_shard_status("ns", 0, |shard| {
        *shard = moved;
        Outcome::Changed(())
    });
    changed.await.unwrap();
    fixture
        .wait_for(|status| status.data_servers["s1"].state == DRAINED)
        .await;
    wait_for_states(&leader, &[("s2", RUNNING)]).await;
    leader.close().await;
}

/// A confirmed drain removes the data server from the status, and from the pending deletions of its copies. One
/// that is in the configuration, or still drains, stays, and one that isn't known is an error.
#[compio::test]
async fn test_runtime_drained_data_server() {
    let shard = ShardMetadata {
        pending_delete_shard_nodes: vec![server("drained")],
        ..shard(&["draining"])
    };
    let status = with_data_servers(
        status(&[("ns", &[(0, shard)])]),
        &[
            ("s1", RUNNING),
            ("draining", DRAINING),
            ("drained", DRAINED),
        ],
    );
    let fixture = Fixture::new(config(&["s1"], &[namespace("ns", 1, 1)]), status).await;
    let leader = fixture.lead().await;

    let error = leader.confirm_drained("s1").await.unwrap_err();
    assert!(
        matches!(error, CoordinatorError::DataServerConfigured(_)),
        "{error}"
    );
    assert_eq!(
        error.to_string(),
        "data server \"s1\" is in the configuration"
    );
    let error = leader.confirm_drained("draining").await.unwrap_err();
    let is_draining = matches!(
        error,
        CoordinatorError::MetadataFailed(MetadataError::DataServerNotDrained { .. })
    );
    assert!(is_draining, "{error}");
    for name in ["unknown", "drained"] {
        if name == "drained" {
            leader.confirm_drained(name).await.unwrap();
            let status = fixture.status().await;
            assert!(!status.data_servers.contains_key(name));
            let shard = &status.namespaces["ns"].shards[&0];
            assert!(shard.pending_delete_shard_nodes.is_empty());
        }
        let error = leader.confirm_drained(name).await.unwrap_err();
        let is_missing = matches!(
            error,
            CoordinatorError::MetadataFailed(MetadataError::DataServerMissing(_))
        );
        assert!(is_missing, "{error}");
    }
    leader.close().await;
}

/// The configuration may have it again, for all that is known, while it can't be read.
#[compio::test]
async fn test_runtime_drained_data_server_returns_metadata_errors() {
    let status = with_data_servers(status(&[]), &[("drained", DRAINED)]);
    let fixture = Fixture::new(config(&["s1"], &[]), status).await;
    let leader = fixture.lead_without_config().await;
    let error = leader.confirm_drained("drained").await.unwrap_err();
    let is_unread = matches!(
        error,
        CoordinatorError::MetadataFailed(MetadataError::DocumentInvalid { .. })
    );
    assert!(is_unread, "{error}");

    fixture.faults.is_config_broken.set(false);
    fixture
        .wait_for(|status| status.data_servers.contains_key("s1"))
        .await;
    settle().await;
    fixture.faults.status_stores.set(1);
    let error = leader.confirm_drained("drained").await.unwrap_err();
    assert_eq!(error.to_string(), "store failure");
    assert!(fixture.status().await.data_servers.contains_key("drained"));
    leader.close().await;
}

/// The configuration confirms drains too. Go's TestDataServerReconcilerReconcileReturnsConfirmedDrainedErrors:
/// what fails is tried again.
#[compio::test]
async fn test_data_server_reconciler_reconcile_forgets_confirmed_drained_data_servers() {
    let status = with_data_servers(
        status(&[("ns", &[(0, shard(&["draining"]))])]),
        &[
            ("s1", RUNNING),
            ("gone", DRAINED),
            ("draining", DRAINING),
            ("back", DRAINED),
        ],
    );
    let fixture = Fixture::new(config(&["s1", "back"], &[namespace("ns", 1, 1)]), status).await;
    let leader = fixture.lead().await;
    next(&mut leader.assignments.watch()).await;
    settle().await;

    fixture.faults.status_stores.set(2);
    fixture
        .edit(|config| {
            let names = "gone, draining, s1, back, unknown".to_owned();
            let key = "confirmed-drained-data-servers".to_owned();
            config.annotations.insert(key, names);
        })
        .await;
    fixture
        .wait_for(|status| !status.data_servers.contains_key("gone"))
        .await;
    assert_eq!(fixture.faults.status_stores.get(), 0);
    settle().await;
    assert_eq!(
        stored_states(&fixture.status().await),
        [("back", DRAINED), ("draining", DRAINING), ("s1", RUNNING)]
    );
    leader.close().await;
}

/// The shards of a data server that moves are elected again, so that their members and the clients get its new
/// address.
#[compio::test]
async fn test_the_shards_of_a_data_server_that_moves_get_its_address() {
    let configuration = config(&["s1"], &[namespace("ns", 1, 1)]);
    let status = status(&[("ns", &[(0, shard(&["s1"]))])]);
    let fixture = Fixture::serving(&["s1", "new"], configuration, status).await;
    let leader = fixture.lead().await;
    fixture
        .wait_for(|status| {
            let is_stored = status.data_servers.contains_key("s1");
            is_stored && status.namespaces["ns"].shards[&0].ensemble_caught_up
        })
        .await;
    fixture
        .edit(|config| config.servers[0].internal = "new:8191".to_owned())
        .await;
    fixture
        .wait_for(|status| {
            let shard = &status.namespaces["ns"].shards[&0];
            shard.ensemble[0].internal == "new:8191" && shard.leader.internal == "new:8191"
        })
        .await;
    leader.close().await;
}

/// One that is stored since the status was read isn't stored again.
#[compio::test]
async fn test_data_server_reconciler_reconcile_keeps_running_stored_since_read() {
    let fixture = Fixture::new(config(&["s1"], &[]), status(&[])).await;
    let leader = fixture.lead_without_config().await;
    let data_server = DataServer {
        identity: server("s1").into(),
        ..Default::default()
    };
    assert!(leader.store_data_server(&data_server).await);
    let stores = fixture.faults.stores.get();
    assert!(leader.store_data_server(&data_server).await);
    assert_eq!(fixture.faults.stores.get(), stores);
    let status = fixture.status().await;
    assert_eq!(stored_states(&status), [("s1", RUNNING)]);
    leader.close().await;
}
