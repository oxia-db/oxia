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

use oxia_coord_ctl::cluster::tests::fixtures::{
    Fixture, Leader, config, eventually, namespace, next, server, settle, shard, status,
    stored_states, with_configured_data_servers, with_data_servers, zone,
};
use std::rc::Rc;

use oxia_proto::io::oxia::proto::v1::{ClusterStatus, DataServerIdentity};

use super::*;
use crate::tests::fixtures::{lead, lead_without_config};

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
    let leader = lead(&fixture).await;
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
    let leader = lead(&fixture).await;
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

/// One that left doesn't join again under its name until its drain is confirmed, if it is drained, or if it is at
/// another address, where its replicas aren't.
#[compio::test]
async fn test_data_server_reconciler_reconcile_rejects_removed_data_servers() {
    let status = with_data_servers(
        status(&[("ns", &[(0, shard(&["draining"]))])]),
        &[("draining", DRAINING), ("drained", DRAINED)],
    );
    let names = ["drained", "draining", "new"];
    let mut configuration = config(&names, &[namespace("ns", 1, 1)]);
    configuration.servers[1].internal = "other:8191".to_owned();
    for name in ["drained", "draining"] {
        let metadata = &mut configuration.server_metadata;
        metadata.insert(name.to_owned(), zone("new"));
    }
    let fixture = Fixture::new(configuration, status).await;
    let leader = lead(&fixture).await;
    let expected = [("draining", DRAINING), ("new", RUNNING)];
    wait_for_states(&leader, &expected).await;
    settle().await;
    wait_for_states(&leader, &expected).await;
    let status = fixture.status().await;
    let expected = [
        ("drained", DRAINED),
        ("draining", DRAINING),
        ("new", RUNNING),
    ];
    assert_eq!(stored_states(&status), expected);
    for name in ["drained", "draining"] {
        assert!(status.data_servers[name].metadata.labels.is_empty());
    }
    leader.close().await;
}

/// Go's TestDataServerReconcilerReconcileRestoresDrainingDataServer: one that is back before its drain ended runs
/// again, with the labels that the configuration gives it, and takes shards: whether its drain is stored, only known
/// to its controller yet, or was stored by the last coordinator.
#[compio::test]
async fn test_data_server_reconciler_reconcile_restores_draining_data_servers() {
    let names = ["s1", "s2", "s3"];
    let shards = [(0, shard(&names))];
    let status = with_data_servers(
        status(&[("ns", &shards)]),
        &[("s1", RUNNING), ("s2", RUNNING), ("s3", DRAINING)],
    );
    let configuration = config(&names, &[namespace("ns", 1, 3)]);
    let fixture = Fixture::serving(&names, configuration, status).await;
    let leader = lead(&fixture).await;
    let running = names.map(|name| (name, RUNNING));
    wait_for_states(&leader, &running).await;
    fixture
        .wait_for(|status| stored_states(status) == running)
        .await;

    for is_stored in [true, false] {
        if !is_stored {
            fixture.faults.status_stores.set(usize::MAX);
        }
        fixture.edit(|config| drop(config.servers.pop())).await;
        let draining = [("s1", RUNNING), ("s2", RUNNING), ("s3", DRAINING)];
        wait_for_states(&leader, &draining).await;
        if is_stored {
            fixture
                .wait_for(|status| stored_states(status) == draining)
                .await;
        }
        let label = format!("{is_stored}");
        fixture
            .edit(|config| {
                config.servers.push(server("s3"));
                let metadata = &mut config.server_metadata;
                metadata.insert("s3".to_owned(), zone(&label));
            })
            .await;
        wait_for_states(&leader, &running).await;
        fixture.faults.status_stores.set(0);
        fixture
            .wait_for(|status| {
                *status.data_servers["s3"].metadata == zone(&label)
                    && stored_states(status) == running
            })
            .await;
    }

    fixture
        .edit(|config| config.namespaces.push(namespace("other", 1, 3)))
        .await;
    fixture
        .wait_for(|status| status.namespaces.contains_key("other"))
        .await;
    settle().await;
    assert_eq!(stored_states(&fixture.status().await), running);
    leader.close().await;
}

/// It can't be stored that it runs again: it isn't drained until the next pass, which is due.
#[compio::test]
async fn test_data_server_reconciler_reconcile_returns_the_errors_of_a_restore() {
    let status = with_data_servers(
        status(&[("ns", &[(0, shard(&["s1"]))])]),
        &[("s1", DRAINING)],
    );
    let configuration = config(&["s1"], &[namespace("ns", 1, 1)]);
    let fixture = Fixture::new(configuration.clone(), status).await;
    let leader = lead_without_config(&fixture).await;
    wait_for_states(&leader, &[("s1", DRAINING)]).await;
    fixture.faults.status_stores.set(usize::MAX);
    let reconciled = leader.reconciler.reconcile_data_servers(&configuration);
    assert!(!reconciled.await.unwrap());
    wait_for_states(&leader, &[("s1", RUNNING)]).await;

    fixture.faults.status_stores.set(0);
    let reconciled = leader.reconciler.reconcile_data_servers(&configuration);
    assert!(reconciled.await.unwrap());
    assert_eq!(stored_states(&fixture.status().await), [("s1", RUNNING)]);
    leader.close().await;
}

/// A pass that changes nothing keeps the controllers, and stores nothing. Go's
/// TestRuntimeCreateDataServerKeepsExistingController.
#[compio::test]
async fn test_a_data_server_that_stays_keeps_its_controller() {
    let fixture = Fixture::new(config(&["s1"], &[]), status(&[])).await;
    let leader = lead(&fixture).await;
    fixture
        .wait_for(|status| !status.data_servers.is_empty())
        .await;
    let controller = leader.data_server("s1");
    let stores = fixture.faults.stores.get();
    fixture
        .edit(|config| config.allow_extra_authorities.push("lb:1".to_owned()))
        .await;
    settle().await;
    assert!(Rc::ptr_eq(&controller, &leader.data_server("s1")));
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
    let leader = lead(&fixture).await;
    eventually(|| leader.are_available(&["s1"])).await;
    let controller = leader.data_server("s1");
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
    let leader = lead(&fixture).await;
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
    let leader = lead(&fixture).await;
    eventually(|| leader.are_available(&["s1", "s2"])).await;
    // The drain waits for the last election too
    let is_settled = |status: &ClusterStatus| {
        let shard = &status.namespaces["ns"].shards[&0];
        shard.term > 1 && shard.ensemble_caught_up
    };
    fixture.wait_for(is_settled).await;
    let controller = leader.data_server("s1");
    fixture.edit(|config| drop(config.servers.remove(0))).await;
    fixture
        .wait_for(|status| status.data_servers["s1"].state == DRAINING)
        .await;
    let status = &leader.data_server_statuses()["s1"];
    assert_eq!(status.state, DRAINING);
    assert!(!status.supported_features.is_empty());
    assert!(Rc::ptr_eq(&controller, &leader.data_server("s1")));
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
    let leader = lead(&fixture).await;
    next(&mut leader.assignments()).await;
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
    let leader = lead(&fixture).await;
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
    let leader = lead_without_config(&fixture).await;
    let data_server = DataServer {
        identity: server("s1").into(),
        ..Default::default()
    };
    assert!(leader.reconciler.store_data_server(&data_server).await);
    let stores = fixture.faults.stores.get();
    assert!(leader.reconciler.store_data_server(&data_server).await);
    assert_eq!(fixture.faults.stores.get(), stores);
    let status = fixture.status().await;
    assert_eq!(stored_states(&status), [("s1", RUNNING)]);
    leader.close().await;
}

/// The status that the tests of the cluster start from, in place of a reconcile (`with_configured_data_servers`),
/// has the data servers that the reconciler stores, with the same states and metadata.
#[compio::test]
async fn test_the_seeded_data_servers_are_those_that_the_reconciler_stores() {
    let names = ["s1", "s2", "s3"];
    let mut configuration = config(&names, &[namespace("ns", 1, 2)]);
    configuration
        .server_metadata
        .insert("s3".to_owned(), zone("b"));
    let before = status(&[("ns", &[(1, shard(&["s1", "s2"]))])]);
    let seeded = with_configured_data_servers(before.clone(), &configuration);
    let fixture = Fixture::serving(&names, configuration, before).await;
    let leader = lead(&fixture).await;
    fixture
        .wait_for(|status| status.data_servers.len() == names.len())
        .await;
    settle().await;
    assert_eq!(fixture.status().await.data_servers, seeded.data_servers);
    leader.close().await;
}
