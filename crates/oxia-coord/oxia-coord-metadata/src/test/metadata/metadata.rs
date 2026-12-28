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

use std::cell::Cell;

use oxia_proto::io::oxia::proto::v1::{ClusterConfiguration, ClusterStatus};
use oxia_rt::spawn;

use super::*;
use crate::metadata::tests::fixtures::{
    config, leader, put, settle, standby, status, store_with, stored,
};
use crate::{DocumentKind, MemoryStore};

/// A coordinator that takes over loads the documents that it loaded before again, before its first
/// store.
#[compio::test]
async fn test_metadata_wait_to_become_leader_reloads_metadata() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = standby(&store);
    assert_eq!(*metadata.status().await.unwrap(), status());
    assert_eq!(*metadata.config().await.unwrap(), config());

    let mut newer_status = status();
    newer_status.instance_id.clear();
    newer_status.shard_id_generator = 7;
    put(&store, &newer_status).await;
    let mut newer_config = config();
    newer_config.namespaces.clear();
    put(&store, &newer_config).await;

    metadata.become_leader().await.unwrap();
    assert_eq!(faults.stores.get(), 1);
    let loaded = metadata.status().await.unwrap();
    assert_eq!(loaded.shard_id_generator, 7);
    assert!(!loaded.instance_id.is_empty());
    assert_eq!(*metadata.config().await.unwrap(), newer_config);
    assert_eq!(stored::<ClusterStatus>(&store).await.document, *loaded);
    assert_eq!(metadata.leader().as_deref(), Some("coordinator-0"));
    metadata.close().await;
}

/// A store of the last leader is on its way as the next one takes over, which has nothing to change: the next one
/// stores the status all the same, and what the last one stores is outdated.
#[compio::test]
async fn test_metadata_become_leader_outdates_the_stores_of_the_last_leader() {
    let store = store_with(Some(config()), Some(status())).await;
    let (last, held) = leader(&store).await;
    held.hold_stores();
    let late = {
        let last = Rc::clone(&last);
        spawn(async move { last.allocate_shard_ids(1).await })
    };
    settle().await;
    assert_eq!(held.stores.get(), 1);
    store.revoke_leadership();

    let (next, faults) = standby(&store);
    next.become_leader().await.unwrap();
    assert_eq!(faults.stores.get(), 1);
    held.release_stores();
    let error = late.await.unwrap().unwrap_err();
    assert!(
        matches!(error, MetadataError::VersionOutdated(DocumentKind::Status)),
        "{error}"
    );
    assert_eq!(stored::<ClusterStatus>(&store).await.document, status());
    // It knows the version that it stored
    assert_eq!(next.allocate_shard_ids(1).await.unwrap(), 0);
    last.close().await;
    next.close().await;
}

/// The last store of the last leader lands between the load and the store of the next one, which loads the status
/// again.
#[compio::test]
async fn test_metadata_become_leader_loads_a_status_stored_meanwhile() {
    let store = store_with(Some(config()), Some(status())).await;
    let (next, faults) = standby(&store);
    faults.hold_stores();
    let leads = {
        let next = Rc::clone(&next);
        spawn(async move { next.become_leader().await })
    };
    settle().await;
    assert_eq!(faults.stores.get(), 1);
    let mut newer = status();
    newer.shard_id_generator = 7;
    put(&store, &newer).await;
    faults.release_stores();
    leads.await.unwrap().unwrap();
    assert_eq!(faults.stores.get(), 2);
    assert_eq!(*next.status().await.unwrap(), newer);
    assert_eq!(stored::<ClusterStatus>(&store).await.document, newer);
    next.close().await;
}

/// A coordinator that loses the leadership while it loads the documents doesn't store the instance id.
#[compio::test]
async fn test_metadata_wait_to_become_leader_stops_when_leadership_lost() {
    let store = MemoryStore::new();
    let (metadata, faults) = standby(&store);
    let revoked = store.clone();
    let before_load = Box::new(move || revoked.revoke_leadership());
    faults.before_load.replace(Some(before_load));

    let error = metadata.become_leader().await.unwrap_err();
    assert!(matches!(error, MetadataError::LeadershipLost), "{error}");
    assert_eq!(faults.stores.get(), 0);

    // It can lead again
    faults.before_load.take();
    metadata.become_leader().await.unwrap();
    assert_eq!(faults.stores.get(), 1);
    metadata.close().await;
}

/// A coordinator that closes while it loads the status stores nothing either.
#[compio::test]
async fn test_metadata_become_leader_stops_when_it_closes() {
    let store = MemoryStore::new();
    let (metadata, faults) = standby(&store);
    let (ctx, loads) = (metadata.tasks.ctx().clone(), Cell::new(0));
    let before_load = Box::new(move || {
        loads.set(loads.get() + 1);
        // The configuration comes first
        if loads.get() == 2 {
            ctx.cancel();
        }
    });
    faults.before_load.replace(Some(before_load));

    let error = metadata.become_leader().await.unwrap_err();
    assert!(matches!(error, MetadataError::Closed), "{error}");
    assert_eq!(faults.stores.get(), 0);
    metadata.close().await;
}

/// A takeover that can't store the instance id fails, rather than going on without one.
#[compio::test]
async fn test_metadata_wait_to_become_leader_fails_when_recovery_fails() {
    let store = MemoryStore::new();
    let (metadata, faults) = standby(&store);
    faults.fail_stores();
    let error = metadata.become_leader().await.unwrap_err();
    assert_eq!(error.to_string(), "store failure");

    // It still has the leadership, and tries again
    faults.store.take();
    metadata.become_leader().await.unwrap();
    let instance_id = metadata.status().await.unwrap().instance_id.clone();
    assert!(!instance_id.is_empty());
    // The id of a cluster stays
    metadata.become_leader().await.unwrap();
    assert_eq!(metadata.status().await.unwrap().instance_id, instance_id);
    metadata.close().await;
}

/// The configuration was deleted, and an empty one would delete every namespace.
#[compio::test]
async fn test_metadata_wait_to_become_leader_rejects_deleted_configuration() {
    let mut without_id = status();
    without_id.instance_id.clear();
    let store = store_with(None, Some(without_id)).await;
    let (metadata, faults) = standby(&store);
    let error = metadata.become_leader().await.unwrap_err();
    assert!(
        matches!(error, MetadataError::ConfigurationMissing),
        "{error}"
    );
    assert_eq!(faults.stores.get(), 0);
    metadata.close().await;
}

/// A cluster that was never configured has an instance id and no configuration, and nothing to delete.
#[compio::test]
async fn test_metadata_wait_to_become_leader_accepts_unconfigured_cluster() {
    let mut unconfigured = status();
    unconfigured.namespaces.clear();
    let store = store_with(None, Some(unconfigured)).await;
    let (metadata, faults) = leader(&store).await;
    assert_eq!(faults.stores.get(), 0);
    metadata.close().await;
}

/// Go's test of the same name, and its TestMetadataWaitToBecomeLeaderFailsWhenLoadFails.
#[compio::test]
async fn test_metadata_wait_to_become_leader_fails_when_reload_fails() {
    for kind in [DocumentKind::Configuration, DocumentKind::Status] {
        let store = store_with(Some(config()), Some(status())).await;
        let (metadata, faults) = standby(&store);
        // Whatever it loaded before is outdated
        metadata.config().await.unwrap();
        metadata.status().await.unwrap();
        faults.fail_loads(kind);
        let error = metadata.become_leader().await.unwrap_err();
        assert_eq!(error.to_string(), "load failure");

        faults.load.take();
        metadata.become_leader().await.unwrap();
        metadata.close().await;
    }
}

/// An operator broke the configuration, and the leader died: the next one goes on with the last one that it
/// could read, and doesn't lead without one.
#[compio::test]
async fn test_metadata_become_leader_with_an_invalid_configuration() {
    let store = store_with(Some(config()), Some(status())).await;
    let invalid = MetadataError::DocumentInvalid {
        kind: DocumentKind::Configuration,
        reason: "typo".to_owned(),
    };
    let (metadata, faults) = standby(&store);
    metadata.config().await.unwrap();
    faults
        .load
        .replace(Some((DocumentKind::Configuration, invalid.clone())));
    metadata.become_leader().await.unwrap();
    assert_eq!(*metadata.config().await.unwrap(), config());
    // It may lack what was added since, for which it says that it isn't the stored one
    assert!(!metadata.is_config_current());
    let error = metadata.current_config().await.unwrap_err();
    assert!(
        matches!(error, MetadataError::DocumentInvalid { .. }),
        "{error}"
    );
    metadata.close().await;

    let (metadata, faults) = standby(&store);
    faults
        .load
        .replace(Some((DocumentKind::Configuration, invalid)));
    let error = metadata.become_leader().await.unwrap_err();
    assert!(
        matches!(error, MetadataError::DocumentInvalid { .. }),
        "{error}"
    );
    metadata.close().await;
}

/// Go's TestMetadataStatusWriteAfterLeadershipLossFails, and what Go's process ends for: the coordinator
/// goes back to waiting.
#[compio::test]
async fn test_metadata_changes_after_leadership_loss_fail() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    store.revoke_leadership();
    metadata.leadership_lost().await;

    for error in [
        metadata.allocate_shard_ids(1).await.unwrap_err(),
        metadata.delete_namespace("default").await.unwrap_err(),
    ] {
        assert!(matches!(error, MetadataError::LeadershipLost), "{error}");
    }
    assert_eq!(faults.stores.get(), 0);
    // What it reads is what a standby answers with
    metadata.status().await.unwrap();

    metadata.become_leader().await.unwrap();
    assert_eq!(metadata.allocate_shard_ids(1).await.unwrap(), 0);
    metadata.close().await;
}

/// Go's TestMetadataStatusVersionConflictWithoutLeadershipFails: a coordinator that never led changes
/// nothing.
#[compio::test]
async fn test_metadata_changes_without_leadership_fail() {
    let (metadata, faults) = standby(&MemoryStore::new());
    let error = metadata.allocate_shard_ids(1).await.unwrap_err();
    assert!(matches!(error, MetadataError::LeadershipLost), "{error}");
    assert_eq!(faults.stores.get(), 0);
    metadata.leadership_lost().await;
    metadata.close().await;
}

/// Go's TestMetadataStatusWritersGiveUpOnceCanceled: once the metadata closes, nothing is loaded or
/// stored, and another coordinator can lead.
#[compio::test]
async fn test_metadata_gives_up_once_closed() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    let version = stored::<ClusterStatus>(&store).await.version;
    metadata.close().await;
    metadata.leadership_lost().await;

    for error in [
        metadata.allocate_shard_ids(1).await.unwrap_err(),
        metadata
            .delete_namespace_status("default")
            .await
            .unwrap_err(),
        metadata
            .delete_shard_status("default", 0)
            .await
            .unwrap_err(),
        metadata.delete_namespace("default").await.unwrap_err(),
    ] {
        assert!(matches!(error, MetadataError::Closed), "{error}");
    }
    assert_eq!(faults.stores.get(), 0);
    assert_eq!(stored::<ClusterStatus>(&store).await.version, version);

    let (closed, _) = standby(&store);
    closed.close().await;
    assert!(matches!(
        closed.status().await.unwrap_err(),
        MetadataError::Closed
    ));

    let (next, _) = leader(&store).await;
    assert_eq!(next.leader().as_deref(), Some("coordinator-0"));
    next.close().await;
}

/// A context that ends does as a close.
#[compio::test]
async fn test_metadata_ends_with_its_context() {
    let store = store_with(Some(config()), None).await;
    let ctx = CancellationToken::new();
    let provider = crate::MemoryProvider::new(&store, "coordinator-0");
    let metadata = Metadata::new(ctx.child_token(), provider, "coordinator-0");
    metadata.become_leader().await.unwrap();
    ctx.cancel();
    metadata.leadership_lost().await;
    let error = metadata.allocate_shard_ids(1).await.unwrap_err();
    assert!(matches!(error, MetadataError::Closed), "{error}");
    metadata.close().await;
    let configured = stored::<ClusterConfiguration>(&store).await;
    assert_eq!(configured.document, config());
}
