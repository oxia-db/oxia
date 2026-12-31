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

use std::collections::BTreeMap;
use std::rc::Rc;

use oxia_coord_ctl::cluster::tests::fixtures::{
    Fixture, config, eventually, names, namespace, next, server, settle, shard, status,
    with_data_servers, zone,
};
use oxia_coord_metadata::Outcome;
use oxia_proto::io::oxia::proto::v1::{AntiAffinity, ClusterStatus};

use super::*;
use crate::tests::fixtures::lead;

const DRAINING: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINING;
const DRAINED: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINED;

/// The shards of a namespace are placed one beside the other.
#[compio::test]
async fn test_namespace_reconciler_reconcile_initial_placement_sees_prior_shards() {
    let servers = ["s1", "s2", "s3", "s4"];
    let fixture = Fixture::new(config(&servers, &[namespace("ns-1", 16, 3)]), status(&[])).await;
    let leader = lead(&fixture).await;
    let status = fixture
        .wait_for(|status| !status.namespaces.is_empty())
        .await;
    let mut replicas = BTreeMap::new();
    for shard in status.namespaces["ns-1"].shards.values() {
        assert_eq!(shard.ensemble.len(), 3);
        for member in names(&shard.ensemble) {
            *replicas.entry(member.to_owned()).or_insert(0) += 1;
        }
    }
    assert_eq!(replicas, servers.map(|name| (name.to_owned(), 12)).into());
    leader.close().await;
}

/// A new namespace gets the next ids, its shards share the hashes, and they are elected. The other ones stay as
/// they are.
#[compio::test]
async fn test_namespace_reconciler_reconcile_namespace_added_persists_aggregate_status() {
    let servers = ["s1", "s2", "s3", "s4"];
    let before = status(&[("ns-1", &[(0, shard(&["s1", "s2", "s3"]))])]);
    let namespaces = [namespace("ns-1", 1, 3), namespace("ns-2", 2, 3)];
    let fixture = Fixture::serving(&servers, config(&servers, &namespaces), before).await;
    // Its members serve it as it is stored
    let leader = lead(&fixture).await;
    let status = fixture
        .wait_for(|status| {
            let added = status
                .namespaces
                .get("ns-2")
                .map(|namespace| &namespace.shards);
            added.is_some_and(|shards| shards.values().all(|shard| shard.leader.is_set()))
        })
        .await;
    assert_eq!(status.shard_id_generator, 12);
    let added = &status.namespaces["ns-2"];
    assert_eq!(added.replication_factor, 3);
    let ranges = added.shards.iter().map(|(id, shard)| {
        let range = &shard.int32_hash_range;
        (*id, range.min, range.max)
    });
    let half = u32::MAX / 2;
    let expected = [(10, 0, half), (11, half + 1, u32::MAX)];
    assert_eq!(ranges.collect::<Vec<_>>(), expected);
    // In the term after the one that a new shard has
    assert!(added.shards.values().all(|shard| shard.term >= 0));
    assert_eq!(
        names(&status.namespaces["ns-1"].shards[&0].ensemble),
        ["s1", "s2", "s3"]
    );
    assert_eq!(leader.shard_ids(), [0, 10, 11]);
    leader.close().await;
}

/// The shards of a namespace that left the configuration are deleted from their data servers, then from the
/// status. The other namespaces stay.
#[compio::test]
async fn test_namespace_reconciler_reconcile_namespace_removed_marks_deleting_and_deletes_runtime_shards()
 {
    let removed = [(1, shard(&["s1"])), (2, shard(&["s2"]))];
    let status = status(&[("ns-1", &[(0, shard(&["s1"]))]), ("ns-2", &removed)]);
    let servers = ["s1", "s2"];
    let fixture = Fixture::new(config(&servers, &[namespace("ns-1", 1, 1)]), status).await;
    let leader = lead(&fixture).await;
    let status = fixture
        .wait_for(|status| {
            let shards = status.namespaces["ns-2"].shards.values();
            shards
                .into_iter()
                .all(|shard| shard.status == ShardStatus::Deleting)
        })
        .await;
    assert_eq!(status.namespaces["ns-2"].shards.len(), 2);
    for (name, id) in [("s1", 1), ("s2", 2)] {
        let calls = &fixture.server(name).delete_shard;
        assert_eq!(calls.request().await.shard, id);
        calls.answer(Ok(Default::default()));
    }
    let status = fixture
        .wait_for(|status| status.namespaces.len() == 1)
        .await;
    let mut published = leader.assignments();
    while next(&mut published).await.namespaces.len() > 1 {}
    assert_ne!(
        status.namespaces["ns-1"].shards[&0].status,
        ShardStatus::Deleting
    );
    eventually(|| leader.shard_ids() == [0]).await;
    leader.close().await;
}

/// A store that fails doesn't leave the namespace.
#[compio::test]
async fn test_metadata_delete_namespace_status_retries() {
    let shards = [(0, shard(&["s1"]))];
    let fixture = Fixture::serving(
        &["s1"],
        config(&["s1"], &[namespace("default", 1, 1)]),
        status(&[("default", &shards)]),
    )
    .await;
    let leader = lead(&fixture).await;
    fixture
        .wait_for(|status| {
            let shard = &status.namespaces["default"].shards[&0];
            !status.data_servers.is_empty() && shard.ensemble_caught_up
        })
        .await;
    settle().await;

    fixture.faults.status_stores.set(3);
    fixture.edit(|config| config.namespaces.clear()).await;
    fixture
        .wait_for(|status| status.namespaces.is_empty())
        .await;
    assert_eq!(fixture.faults.status_stores.get(), 0);
    leader.close().await;
}

/// An operator's file isn't checked: a namespace that can't be used is left out, for the others to go on.
#[compio::test]
async fn test_namespace_reconciler_reconcile_does_not_create_reserved_namespace() {
    let namespaces = [
        namespace("MANIFEST", 1, 1),
        namespace("without-shards", 0, 1),
        namespace("without-replicas", 1, 0),
        namespace("too-large", 1, 2),
        namespace("ns-1", 1, 1),
    ];
    let fixture = Fixture::new(config(&["s1"], &namespaces), status(&[])).await;
    let leader = lead(&fixture).await;
    fixture
        .wait_for(|status| !status.namespaces.is_empty())
        .await;
    settle().await;
    let status = fixture.status().await;
    assert_eq!(status.namespaces.keys().collect::<Vec<_>>(), ["ns-1"]);
    assert_eq!(status.shard_id_generator, 11);
    leader.close().await;
}

/// Go's TestRuntimeCreateNamespaceRepairsCommittedWrite,
/// TestRuntimeCreateNamespaceReturnsControllerInitializationError and
/// TestNamespaceReconcilerReconcileRepairsExistingNamespace: a store that seemed to fail was applied, and the
/// namespace gets its controllers, not other shards.
#[compio::test]
async fn test_runtime_create_namespace_repairs_committed_write() {
    let fixture = Fixture::serving(&["s1"], config(&["s1"], &[]), status(&[])).await;
    let leader = lead(&fixture).await;
    fixture
        .wait_for(|status| !status.data_servers.is_empty())
        .await;
    settle().await;

    // That of the ids works
    fixture.faults.stores_before.set(1);
    fixture.faults.status_stores.set(1);
    fixture.faults.is_applied.set(true);
    let added = namespace("default", 2, 1);
    fixture.edit(|config| config.namespaces.push(added)).await;
    eventually(|| leader.shard_ids() == [10, 11]).await;
    assert_eq!(fixture.faults.status_stores.get(), 0);
    let status = fixture.status().await;
    assert_eq!(status.shard_id_generator, 12);
    assert!(status.namespaces["default"].shards.keys().eq(&[10, 11]));

    let controllers = leader.shard_controllers();
    assert!(
        leader
            .reconciler
            .reconcile_namespaces(&leader.metadata.config().await.unwrap())
            .await
            .unwrap()
    );
    for (id, controller) in &leader.shard_controllers() {
        assert!(Rc::ptr_eq(controller, &controllers[id]));
    }
    drop(controllers);
    leader.close().await;
}

/// Go's TestRuntimeCreateNamespaceHandlesStatusErrors, TestRuntimeCreateNamespaceReturnsAllocationErrors,
/// TestRuntimeCreateNamespaceReturnsStatusReadError and TestNamespaceReconcilerReconcileReturnsCreationError:
/// nothing is left of a namespace that can't be stored, whose creation is tried again.
#[compio::test]
async fn test_namespace_reconciler_reconcile_returns_creation_error() {
    let fixture = Fixture::new(config(&["s1"], &[]), status(&[])).await;
    let leader = lead(&fixture).await;
    fixture
        .wait_for(|status| !status.data_servers.is_empty())
        .await;
    settle().await;
    let configured = config(
        &["s1"],
        &[namespace("first", 1, 1), namespace("second", 1, 1)],
    );

    // The ids of the first one
    fixture.faults.status_stores.set(1);
    assert!(
        !leader
            .reconciler
            .reconcile_namespaces(&configured)
            .await
            .unwrap()
    );
    let status = fixture.status().await;
    assert_eq!(status.namespaces.keys().collect::<Vec<_>>(), ["second"]);
    assert_eq!(leader.shard_ids(), [10]);

    // Its election has stored its term, and waits. Then the ids of the third one, and not its status
    fixture.server("s1").new_term.request().await;
    let more = config(
        &["s1"],
        &[namespace("second", 1, 1), namespace("third", 1, 1)],
    );
    fixture.faults.stores_before.set(1);
    fixture.faults.status_stores.set(1);
    assert!(!leader.reconciler.reconcile_namespaces(&more).await.unwrap());
    assert!(!fixture.status().await.namespaces.contains_key("third"));

    // The status can't be read either: a store that fails leaves no snapshot of it
    fixture.faults.status_loads.set(usize::MAX);
    fixture.faults.status_stores.set(1);
    let stored = leader.metadata.allocate_shard_ids(1).await;
    stored.unwrap_err();
    leader
        .reconciler
        .reconcile_namespaces(&more)
        .await
        .unwrap_err();
    fixture.faults.status_loads.set(0);
    assert!(leader.reconciler.reconcile_namespaces(&more).await.unwrap());
    assert!(fixture.status().await.namespaces.contains_key("third"));
    leader.close().await;
}

/// One that can't be placed isn't created without one of its shards, and takes no ids each time.
#[compio::test]
async fn test_runtime_create_namespace_fails_when_ensemble_selection_fails() {
    let mut spread = namespace("default", 2, 2);
    spread.anti_affinities = vec![AntiAffinity {
        labels: vec!["zone".to_owned()],
        mode: "strict".to_owned(),
        ..Default::default()
    }];
    let mut configuration = config(&["s1", "s2"], &[spread, namespace("other", 1, 1)]);
    for name in ["s1", "s2"] {
        let metadata = &mut configuration.server_metadata;
        metadata.insert(name.to_owned(), zone("z1"));
    }
    let fixture = Fixture::new(configuration, status(&[])).await;
    let leader = lead(&fixture).await;
    fixture
        .wait_for(|status| !status.namespaces.is_empty())
        .await;
    settle().await;
    let status = fixture.status().await;
    assert_eq!(status.namespaces.keys().collect::<Vec<_>>(), ["other"]);
    assert_eq!(status.shard_id_generator, 11);

    fixture
        .edit(|config| {
            let metadata = &mut config.server_metadata;
            metadata.insert("s2".to_owned(), zone("z2"));
        })
        .await;
    let status = fixture
        .wait_for(|status| status.namespaces.len() == 2)
        .await;
    assert_eq!(status.shard_id_generator, 13);
    leader.close().await;
}

/// Only a data server that runs takes shards: not one that left, also when the configuration has another one under
/// its name.
#[compio::test]
async fn test_runtime_place_shard_skips_data_servers_not_live() {
    let servers = ["drained", "draining", "running"];
    // The shard keeps the drain from ending
    let status = with_data_servers(
        status(&[("ns", &[(0, shard(&["draining"]))])]),
        &[("draining", DRAINING), ("drained", DRAINED)],
    );
    let namespaces = [
        namespace("ns", 1, 1),
        namespace("one", 1, 1),
        namespace("two", 1, 2),
    ];
    let mut configuration = config(&servers, &namespaces);
    configuration.servers[1].internal = "other:8191".to_owned();
    let fixture = Fixture::new(configuration, status).await;
    let leader = lead(&fixture).await;
    let status = fixture
        .wait_for(|status| status.namespaces.contains_key("one"))
        .await;
    assert_eq!(
        names(&status.namespaces["one"].shards[&10].ensemble),
        ["running"]
    );
    settle().await;
    assert!(!fixture.status().await.namespaces.contains_key("two"));
    leader.close().await;
}

/// Go's TestRuntimeCreateNamespaceSkipsDeletingShards. A namespace that comes back before its shards are gone is
/// made anew once they are, where Go's waits for the next change of the configuration.
#[compio::test]
async fn test_a_namespace_that_comes_back_is_created_again() {
    let status = status(&[("default", &[(0, shard(&["s1"]))])]);
    let fixture = Fixture::new(config(&["s1"], &[namespace("default", 1, 1)]), status).await;
    let leader = lead(&fixture).await;
    let removed = fixture.edit(|config| config.namespaces.clear());
    removed.await;
    let is_deleting = |status: &ClusterStatus| {
        let shard = status.namespaces["default"].shards.get(&0);
        shard.is_some_and(|shard| shard.status == ShardStatus::Deleting)
    };
    fixture.wait_for(is_deleting).await;
    let again = namespace("default", 1, 1);
    fixture.edit(|config| config.namespaces.push(again)).await;
    settle().await;
    assert!(is_deleting(&fixture.status().await));

    fixture
        .server("s1")
        .delete_shard
        .answer(Ok(Default::default()));
    fixture
        .wait_for(|status| {
            let namespace = status.namespaces.get("default");
            namespace.is_some_and(|namespace| namespace.shards.keys().eq(&[10]))
        })
        .await;
    eventually(|| leader.shard_ids() == [10]).await;
    leader.close().await;
}

/// The parent of a split that has ended is being deleted for as long as one of its members doesn't answer, and the
/// namespace isn't: nothing is left to apply.
#[compio::test]
async fn test_a_namespace_whose_shard_was_split_is_not_being_deleted() {
    let parent = ShardMetadata {
        status: ShardStatus::Deleting.into(),
        leader: None.into(),
        ..shard(&["s1"])
    };
    let shards = [(0, parent), (1, shard(&["s1"])), (2, shard(&["s1"]))];
    let status = status(&[("default", &shards)]);
    let fixture = Fixture::new(config(&["s1"], &[namespace("default", 1, 1)]), status).await;
    let leader = lead(&fixture).await;
    eventually(|| leader.shard_ids() == [0, 1, 2]).await;
    assert!(leader.reconciler.reconcile().await.unwrap());
    leader.close().await;
}

/// The members of a new shard have the addresses of the configuration.
#[compio::test]
async fn test_a_new_shard_has_no_leader() {
    let fixture = Fixture::new(config(&["s1"], &[namespace("ns", 1, 1)]), status(&[])).await;
    let leader = lead(&fixture).await;
    let request = fixture.server("s1").new_term.request().await;
    assert_eq!((request.shard, request.term), (10, 0));
    let stored = fixture.status().await;
    let shard = &stored.namespaces["ns"].shards[&10];
    assert_eq!(shard.ensemble, [server("s1")]);
    assert!(!shard.leader.is_set());
    leader.close().await;
}

/// Its only shard is deleted before the creation goes on: nothing is left to start.
#[compio::test]
async fn test_a_namespace_that_is_gone_as_soon_as_it_is_created() {
    let fixture = Fixture::new(config(&["s1"], &[]), status(&[])).await;
    let leader = lead(&fixture).await;
    fixture
        .wait_for(|status| !status.data_servers.is_empty())
        .await;
    settle().await;
    let configured = config(&["s1"], &[namespace("ns", 1, 1)]);
    let deletion = async {
        let delete = || {
            leader.metadata.patch_namespace_status("ns", |namespace| {
                namespace.shards.clear();
                Outcome::Changed(())
            })
        };
        // It waits for the store of the ids, after which the creation goes on first
        delete().await.unwrap_err();
        // The namespace is being stored: this follows at once, before the creation goes on
        delete().await.unwrap();
    };
    let (created, ()) = tokio::join!(
        biased;
        leader.reconciler.reconcile_namespaces(&configured),
        deletion
    );
    assert!(created.unwrap());
    assert!(leader.shard_ids().is_empty());
    let status = fixture.status().await;
    assert!(status.namespaces.is_empty());
    assert_eq!(status.shard_id_generator, 11);
    leader.close().await;
}
