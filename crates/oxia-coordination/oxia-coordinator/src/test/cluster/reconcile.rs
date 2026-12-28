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

use super::*;
use crate::cluster::tests::fixtures::{
    Faults, Fixture, config, eventually, namespace, servers, settle, status,
};

/// An unknown annotation doesn't fail the pass.
#[compio::test]
async fn test_cluster_reconciler_reconcile_ignores_unknown_annotations() {
    let mut config = config(&["s1"], &[]);
    config
        .annotations
        .insert("unknown".to_owned(), "value".to_owned());
    let fixture = Fixture::new(config, status(&[])).await;
    let leader = fixture.lead().await;
    fixture.server("s1").assignments.update().await;
    assert!(leader.reconcile().await.unwrap());
    leader.close().await;
}

/// Go's TestClusterReconcilerNewReturnsReconcileError and
/// TestClusterReconcilerNewReturnsConfigurationLoadError, whose process ends: here, the first pass is tried again
/// as the others. The assignments are computed after each, whether or not it fails.
#[compio::test]
async fn test_cluster_reconciler_reconcile_with_retries_retries_reconcile_error() {
    let fixture = Fixture::serving(&["s1"], config(&["s1"], &[]), status(&[])).await;
    let leader = fixture.lead().await;
    leader.assignments.watch().next().await;
    settle().await;
    let mut published = leader.assignments.watch();
    published.next().await;

    // The ids, then the namespace, then its first controller works
    fixture.faults.status_stores.set(3);
    fixture
        .edit(|config| {
            config.namespaces = vec![namespace("a", 1, 1), namespace("b", 1, 1)];
        })
        .await;
    published.next().await;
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
    let leader = fixture.lead().await;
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

/// The hole that Go has: a coordinator that takes over with an older configuration than the last leader's
/// doesn't take what is new for what was removed. Go's
/// TestNamespaceReconcilerReconcileKeepsNamespaceOnConfigurationLoadError.
#[compio::test]
async fn test_an_older_configuration_removes_nothing() {
    let names = ["s1", "s2", "s3"];
    let fixture = Fixture::serving(&names, config(&["s1"], &[]), status(&[])).await;
    let first = fixture.lead().await;
    fixture
        .wait_for(|status| status.data_servers.len() == 1)
        .await;
    // It knows the configuration as it is now, and can read none of the next ones: as if the edits that
    // follow came at once
    let faults = Rc::new(Faults::default());
    let second = fixture.standby_with("coordinator-1", &faults).await;
    faults.is_config_broken.set(true);

    // A namespace and two data servers are added, then a typo
    fixture
        .edit(|config| {
            config.namespaces = vec![namespace("new", 2, 3)];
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
        .wait_for(|status| status.data_servers.len() == 3)
        .await;
    first.close().await;

    let second = fixture.take_over(second).await;
    assert_eq!(second.metadata.config().await.unwrap().servers.len(), 1);
    assert!(!second.metadata.is_config_current());
    eventually(|| second.are_available(&names)).await;
    settle().await;
    // It elects, and gives the clients their leaders
    let status = fixture.status().await;
    let shards = &status.namespaces["new"].shards;
    assert!(shards.keys().eq(before.namespaces["new"].shards.keys()));
    assert_eq!(second.shard_ids().len(), 2);
    let mut published = second.assignments.watch();
    let assignments = published.next().await;
    assert_eq!(assignments.namespaces["new"].assignments.len(), 2);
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
