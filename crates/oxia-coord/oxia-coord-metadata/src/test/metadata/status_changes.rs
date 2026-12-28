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
use crate::metadata::tests::fixtures::{
    FakeProvider, config, identity, leader, namespace_status, status, store_with,
};

const DRAINED: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINED;
const DRAINING: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINING;
const RUNNING: DataServerState = DataServerState::DATA_SERVER_STATE_RUNNING;

async fn metadata_with(status: ClusterStatus) -> Rc<Metadata<FakeProvider>> {
    let store = store_with(Some(config()), Some(status)).await;
    leader(&store).await.0
}

/// The data servers `drained` and `draining`. The shard 0 of `default` has the copies of `drained` and s1 to
/// delete, and the shard 1 that of `draining`.
fn drained_status() -> ClusterStatus {
    let mut status = status();
    let mut namespace = namespace_status(&[0, 1]);
    for (id, pending) in [(0, vec!["drained", "s1"]), (1, vec!["draining"])] {
        let shard = namespace.shards.get_mut(&id).unwrap();
        shard.pending_delete_shard_nodes = pending.into_iter().map(identity).collect();
    }
    status.namespaces.insert("default".to_owned(), namespace);
    for (name, state) in [("drained", DRAINED), ("draining", DRAINING)] {
        let data_server = DataServerStatus {
            state: state.into(),
            ..Default::default()
        };
        status.data_servers.insert(name.to_owned(), data_server);
    }
    status
}

/// Go's tests of the errors of CreateNamespaceStatus: it exists, the store fails, the store fails after it
/// was applied, and the caller tries again.
#[compio::test]
async fn test_metadata_create_namespace_status_returns_errors() {
    for is_applied in [false, true] {
        let store = store_with(Some(config()), Some(status())).await;
        let (metadata, faults) = leader(&store).await;
        let create = || metadata.create_namespace_status("other", namespace_status(&[1]));
        faults.fail_stores();
        faults.is_applied.set(is_applied);
        assert_eq!(create().await.unwrap_err().to_string(), "store failure");
        let current = metadata.status().await.unwrap();
        assert_eq!(current.namespaces.contains_key("other"), is_applied);

        faults.store.take();
        if !is_applied {
            create().await.unwrap();
        }
        let stores = faults.stores.get();
        assert_eq!(
            create().await.unwrap_err().to_string(),
            r#"namespace "other" already exists"#
        );
        assert_eq!(faults.stores.get(), stores);
        let current = metadata.status().await.unwrap();
        assert_eq!(current.namespaces["other"], namespace_status(&[1]));
        metadata.close().await;
    }
}

/// A namespace that is left without shards is removed, so that it can be created again.
#[compio::test]
async fn test_metadata_patch_namespace_status_deletes_emptied_namespace() {
    let metadata = metadata_with(ClusterStatus::default()).await;
    let create = || metadata.create_namespace_status("default", namespace_status(&[0, 1]));
    let delete = |id| {
        metadata.patch_namespace_status("default", move |namespace| {
            Outcome::Changed(namespace.shards.remove(&id).is_some())
        })
    };
    create().await.unwrap();
    assert!(delete(0).await.unwrap());
    let current = metadata.status().await.unwrap();
    assert_eq!(current.namespaces["default"], namespace_status(&[1]));
    assert!(delete(1).await.unwrap());
    assert!(metadata.status().await.unwrap().namespaces.is_empty());
    create().await.unwrap();

    // So does the deletion of the shards one by one
    metadata.delete_shard_status("default", 0).await.unwrap();
    metadata.delete_shard_status("default", 1).await.unwrap();
    assert!(metadata.status().await.unwrap().namespaces.is_empty());
    metadata.close().await;
}

#[compio::test]
async fn test_metadata_status_updates_fail_when_target_is_gone() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    for (namespace, id) in [("other", 0), ("default", 1)] {
        let patch = metadata.patch_shard_status(namespace, id, |_| Outcome::Changed(()));
        assert_eq!(
            patch.await.unwrap_err().to_string(),
            format!("shard {id} of namespace {namespace:?} not found")
        );
    }
    let patch = metadata.patch_namespace_status("other", |_| Outcome::Changed(()));
    assert_eq!(
        patch.await.unwrap_err().to_string(),
        r#"namespace "other" not found"#
    );
    // Nothing of a change that says that it did nothing is stored
    let patch = metadata.patch_namespace_status("default", |namespace| {
        namespace.shards.clear();
        Outcome::Unchanged("nothing")
    });
    assert_eq!(patch.await.unwrap(), "nothing");
    assert_eq!(faults.stores.get(), 0);
    assert_eq!(*metadata.status().await.unwrap(), status());

    let patch = metadata.patch_shard_status("default", 0, |shard| {
        shard.term = 2;
        Outcome::Changed(())
    });
    patch.await.unwrap();
    let current = metadata.status().await.unwrap();
    assert_eq!(current.namespaces["default"].shards[&0].term, 2);
    metadata.close().await;
}

/// The writes of the status report a failed store to their caller, after a single try.
#[compio::test]
async fn test_metadata_status_writes_return_write_error() {
    let store = store_with(Some(config()), Some(drained_status())).await;
    let (metadata, faults) = leader(&store).await;
    faults.fail_stores();
    let results = [
        metadata.allocate_shard_ids(2).await.map(drop),
        metadata.delete_shard_status("default", 0).await,
        metadata.delete_namespace_status("default").await,
        metadata.delete_drained_data_server_status("drained").await,
        metadata
            .patch_shard_status("default", 0, |_| Outcome::Changed(()))
            .await,
        metadata
            .patch_namespace_status("default", |_| Outcome::Changed(()))
            .await,
        metadata
            .patch_data_server_status("s1", |_| Outcome::Changed(()))
            .await,
    ];
    let writes = results.len();
    for result in results {
        assert_eq!(result.unwrap_err().to_string(), "store failure");
    }
    assert_eq!(faults.stores.get(), writes);
    assert_eq!(*metadata.status().await.unwrap(), drained_status());
    metadata.close().await;
}

/// Go's TestMetadataDeleteNamespaceStatusMissing and TestMetadataDeleteShardStatusMissing.
#[compio::test]
async fn test_metadata_deletes_of_what_is_missing_store_nothing() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    metadata.delete_namespace_status("missing").await.unwrap();
    metadata.delete_shard_status("missing", 0).await.unwrap();
    metadata.delete_shard_status("default", 1).await.unwrap();
    assert_eq!(faults.stores.get(), 0);

    // The shards are marked once, and go one by one
    metadata.delete_namespace_status("default").await.unwrap();
    metadata.delete_namespace_status("default").await.unwrap();
    assert_eq!(faults.stores.get(), 1);
    let current = metadata.status().await.unwrap();
    let shard = &current.namespaces["default"].shards[&0];
    assert_eq!(shard.status_or_default(), ShardStatus::Deleting);
    assert_eq!(shard.term, 1);
    metadata.close().await;
}

/// A data server without a status gets one, unless the change does nothing.
#[compio::test]
async fn test_metadata_patch_data_server_status_creates_missing_status() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    let run = |status: &mut DataServerStatus| {
        status.state = RUNNING.into();
        Outcome::Changed(())
    };
    metadata.patch_data_server_status("s1", run).await.unwrap();
    let patch = metadata.patch_data_server_status("s2", |status| {
        status.state = RUNNING.into();
        Outcome::Unchanged(Err::<(), _>("conflict"))
    });
    assert_eq!(patch.await.unwrap(), Err("conflict"));
    assert_eq!(faults.stores.get(), 1);

    let current = metadata.status().await.unwrap();
    assert_eq!(current.data_servers.len(), 1);
    assert_eq!(current.data_servers["s1"].state, RUNNING);
    metadata.close().await;
}

/// Only a data server that is drained is deleted, from the data servers and from the pending deletes of
/// every shard.
#[compio::test]
async fn test_metadata_delete_drained_data_server_status() {
    let metadata = metadata_with(drained_status()).await;
    let delete = |name| metadata.delete_drained_data_server_status(name);
    let error = delete("draining").await.unwrap_err();
    assert!(
        matches!(
            &error,
            MetadataError::DataServerNotDrained { state, .. } if *state == DRAINING
        ),
        "{error}"
    );
    let error = delete("unknown").await.unwrap_err();
    assert!(
        matches!(error, MetadataError::DataServerMissing(_)),
        "{error}"
    );
    assert_eq!(*metadata.status().await.unwrap(), drained_status());

    delete("drained").await.unwrap();
    let current = metadata.status().await.unwrap();
    let names: Vec<_> = current.data_servers.keys().collect();
    assert_eq!(names, ["draining"]);
    let pending = |id: i64| {
        let shard = &current.namespaces["default"].shards[&id];
        shard.pending_delete_shard_nodes.clone()
    };
    assert_eq!(pending(0), [identity("s1")]);
    assert_eq!(pending(1), [identity("draining")]);
    metadata.close().await;
}
