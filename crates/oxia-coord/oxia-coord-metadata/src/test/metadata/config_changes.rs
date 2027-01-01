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

use oxia_proto::io::oxia::proto::v1::{DataServerMetadata, DataServerState};

use super::*;
use crate::metadata::Outcome;
use crate::metadata::tests::fixtures::{
    FakeProvider, config, data_server, identity, leader, namespace, status, store_with,
};

async fn metadata_with(config: ClusterConfiguration) -> Rc<Metadata<FakeProvider>> {
    let store = store_with(Some(config), Some(status())).await;
    leader(&store).await.0
}

fn zone(zone: &str) -> DataServerMetadata {
    DataServerMetadata {
        labels: BTreeMap::from([("zone".to_owned(), zone.to_owned())]),
        ..Default::default()
    }
}

/// The configuration of [`config`], where the drains of these data servers are confirmed.
fn config_with_confirmed_drains(names: &str) -> ClusterConfiguration {
    let annotation = "confirmed-drained-data-servers".to_owned();
    ClusterConfiguration {
        annotations: BTreeMap::from([(annotation, names.to_owned())]),
        ..config()
    }
}

async fn set_state(metadata: &Rc<Metadata<FakeProvider>>, name: &str, state: DataServerState) {
    let set = metadata.patch_data_server_status(name, |status| {
        status.state = state.into();
        status.metadata = zone("a").into();
        Outcome::Changed(())
    });
    set.await.unwrap();
}

#[compio::test]
async fn test_metadata_create_namespace() {
    let metadata = metadata_with(config()).await;
    let error = metadata.create_namespace(namespace("default")).await;
    assert_eq!(
        error.unwrap_err().to_string(),
        r#"namespace "default" already exists"#
    );
    let wide = Namespace {
        replication_factor: 3,
        ..namespace("wide")
    };
    let error = metadata.create_namespace(wide).await.unwrap_err();
    assert_eq!(
        error.to_string(),
        r#"namespace "wide" has replicationFactor=3 but only 2 of the 2 configured servers take shards"#
    );
    metadata.create_namespace(namespace("other")).await.unwrap();
    let config = metadata.config().await.unwrap();
    assert_eq!(config.namespace("other"), Some(&namespace("other")));
    metadata.close().await;
}

/// One that left the cluster takes no shard, also while the configuration has its name again.
#[compio::test]
async fn test_metadata_replication_factor_counts_the_data_servers_that_take_shards() {
    let metadata = metadata_with(config()).await;
    let name = config().servers[0].name_or_default().to_owned();
    let wide = Namespace {
        replication_factor: 2,
        ..namespace("wide")
    };
    for state in [
        DataServerState::DATA_SERVER_STATE_DRAINING,
        DataServerState::DATA_SERVER_STATE_DRAINED,
    ] {
        set_state(&metadata, &name, state).await;
        let created = metadata.create_namespace(wide.clone()).await;
        assert_eq!(
            created.unwrap_err().to_string(),
            r#"namespace "wide" has replicationFactor=2 but only 1 of the 2 configured servers take shards"#
        );
        let patched = Namespace {
            replication_factor: 2,
            ..namespace("default")
        };
        let error = metadata.patch_namespace(patched).await.unwrap_err();
        assert!(
            matches!(error, MetadataError::DataServersTooFew { .. }),
            "{error}"
        );
    }
    set_state(&metadata, &name, DataServerState::DATA_SERVER_STATE_RUNNING).await;
    metadata.create_namespace(wide).await.unwrap();
    metadata.close().await;
}

#[compio::test]
async fn test_metadata_patch_namespace_skips_other_namespaces() {
    let metadata = metadata_with(ClusterConfiguration {
        namespaces: vec![namespace("first"), namespace("second")],
        ..config()
    })
    .await;
    let patch = |name: &str, replication_factor, notifications_enabled| {
        metadata.patch_namespace(Namespace {
            name: name.to_owned(),
            replication_factor,
            notifications_enabled,
            ..Default::default()
        })
    };
    let updated = patch("second", 0, Some(false)).await.unwrap();
    let mut expected = namespace("second");
    expected.notifications_enabled = Some(false);
    assert_eq!(updated, expected);
    let updated = patch("second", 2, None).await.unwrap();
    expected.replication_factor = 2;
    assert_eq!(updated, expected);

    let error = patch("second", 3, None).await.unwrap_err();
    assert!(
        matches!(error, MetadataError::DataServersTooFew { .. }),
        "{error}"
    );
    let error = patch("missing", 1, None).await.unwrap_err();
    assert_eq!(error.to_string(), r#"namespace "missing" not found"#);

    let deleted = metadata.delete_namespace("second").await.unwrap();
    assert_eq!(deleted, expected);
    let error = metadata.delete_namespace("second").await.unwrap_err();
    assert!(
        matches!(error, MetadataError::NamespaceMissing(_)),
        "{error}"
    );
    let config = metadata.config().await.unwrap();
    assert_eq!(config.namespaces, [namespace("first")]);
    metadata.close().await;
}

#[compio::test]
async fn test_metadata_patch_data_server_updates_addresses() {
    let metadata = metadata_with(config()).await;
    let patch = |identity, metadata_of: Option<DataServerMetadata>| {
        metadata.patch_data_server(DataServer {
            identity: DataServerIdentity::into(identity),
            metadata: metadata_of.into(),
            ..Default::default()
        })
    };
    let moved = DataServerIdentity {
        name: Some("s2".to_owned()),
        internal: "s2:7000".to_owned(),
        ..Default::default()
    };
    let updated = patch(moved.clone(), Some(zone("a"))).await.unwrap();
    assert_eq!(updated.identity.internal, "s2:7000");
    assert_eq!(updated.identity.public, "s2:6648");
    assert_eq!(*updated.metadata, zone("a"));

    // Metadata without labels changes none
    let unlabeled = Some(DataServerMetadata::default());
    assert_eq!(patch(moved, unlabeled).await.unwrap(), updated);
    let config = metadata.config().await.unwrap();
    assert_eq!(config.servers[1].internal, "s2:7000");
    assert_eq!(config.server_metadata["s2"], zone("a"));

    let error = patch(identity("s3"), None).await.unwrap_err();
    assert_eq!(error.to_string(), r#"data server "s3" not found"#);

    let deleted = metadata.delete_data_server("s2").await.unwrap();
    assert_eq!(deleted, updated);
    let config = metadata.config().await.unwrap();
    assert_eq!(config.servers, [identity("s1")]);
    assert!(config.server_metadata.is_empty());
    metadata.close().await;
}

#[compio::test]
async fn test_metadata_patch_data_server_rejects_new_internal_address_of_unnamed_data_server() {
    let unnamed = DataServerIdentity {
        name: None,
        ..identity("s1")
    };
    let metadata = metadata_with(ClusterConfiguration {
        servers: vec![unnamed, identity("s2")],
        server_metadata: BTreeMap::from([("s1:6649".to_owned(), zone("a"))]),
        ..config()
    })
    .await;
    let patch = |name: &str, public: &str, internal: &str| {
        metadata.patch_data_server(DataServer {
            identity: DataServerIdentity {
                name: Some(name.to_owned()),
                public: public.to_owned(),
                internal: internal.to_owned(),
                ..Default::default()
            }
            .into(),
            ..Default::default()
        })
    };
    let error = patch("s1:6649", "s1-new:6648", "s2").await.unwrap_err();
    assert!(
        matches!(&error, MetadataError::DataServerUnnamed(name) if name == "s1:6649"),
        "{error}"
    );
    let updated = patch("s1:6649", "s1-new:6648", "s1:6649").await.unwrap();
    assert_eq!(updated.identity.public, "s1-new:6648");
    let updated = patch("s2", "", "s2-new:6649").await.unwrap();
    assert_eq!(updated.identity.internal, "s2-new:6649");

    let config = metadata.config().await.unwrap();
    assert_eq!(config.servers[0].name, None);
    let server = config.data_server("s1:6649").unwrap();
    assert_eq!(server.identity.public, "s1-new:6648");
    assert_eq!(*server.metadata, zone("a"));
    let server = config.data_server("s2").unwrap();
    assert_eq!(server.identity.internal, "s2-new:6649");
    metadata.close().await;
}

/// The name of a data server that is draining or drained can't be used by another one, until the drained one
/// is deleted.
#[compio::test]
async fn test_metadata_create_data_server_rejects_name_of_left_data_server() {
    let metadata = metadata_with(config()).await;
    for (name, state) in [
        ("draining", DataServerState::DATA_SERVER_STATE_DRAINING),
        ("drained", DataServerState::DATA_SERVER_STATE_DRAINED),
        ("running", DataServerState::DATA_SERVER_STATE_RUNNING),
    ] {
        set_state(&metadata, name, state).await;
    }
    // A data server without a name is known by its internal address
    let mut unnamed = data_server("unnamed");
    unnamed.identity.modify(|identity| {
        identity.name = None;
        identity.internal = "drained".to_owned();
    });
    for left in [data_server("draining"), data_server("drained"), unnamed] {
        let error = metadata.create_data_server(left).await.unwrap_err();
        assert!(
            matches!(error, MetadataError::DataServerLeft { .. }),
            "{error}"
        );
    }
    let mut running = data_server("running");
    running.metadata = zone("b").into();
    metadata.create_data_server(running.clone()).await.unwrap();
    let error = metadata.create_data_server(running.clone()).await;
    assert_eq!(
        error.unwrap_err().to_string(),
        r#"data server "running" already exists"#
    );
    let config = metadata.config().await.unwrap();
    assert_eq!(config.servers.len(), 3);
    assert_eq!(config.data_server("running"), Some(running));

    metadata
        .delete_drained_data_server_status("drained")
        .await
        .unwrap();
    metadata
        .create_data_server(data_server("drained"))
        .await
        .unwrap();
    metadata.close().await;
}

#[compio::test]
async fn test_metadata_create_data_server_removes_its_confirmed_drain() {
    let metadata = metadata_with(config_with_confirmed_drains("s3")).await;
    metadata
        .create_data_server(data_server("s3"))
        .await
        .unwrap();
    assert!(metadata.config().await.unwrap().annotations.is_empty());
    metadata.close().await;
}

/// Its drain is confirmed only once it is drained again.
#[compio::test]
async fn test_metadata_delete_data_server_removes_its_confirmed_drain() {
    let metadata = metadata_with(config_with_confirmed_drains("s2,s3")).await;
    metadata.delete_data_server("s2").await.unwrap();
    let config = metadata.config().await.unwrap();
    let confirmed: Vec<_> = config.confirmed_drained_data_servers().collect();
    assert_eq!(confirmed, ["s3"]);
    metadata.close().await;
}

#[compio::test]
async fn test_metadata_delete_data_server_keeps_those_that_the_replicas_need() {
    let mut wide = config();
    wide.namespaces[0].replication_factor = 2;
    let metadata = metadata_with(wide).await;
    let error = metadata.delete_data_server("s2").await.unwrap_err();
    assert_eq!(
        error.to_string(),
        "cannot delete data server \"s2\" because namespace \"default\" replicationFactor=2 \
         exceeds remaining data servers=1"
    );
    assert_eq!(metadata.config().await.unwrap().servers.len(), 2);
    metadata.close().await;
}

/// Deleting a data server that left already returns it, with the metadata of its status, without a store:
/// only one without a status isn't found.
#[compio::test]
async fn test_metadata_delete_data_server_returns_a_left_data_server() {
    let store = store_with(Some(config()), Some(status())).await;
    let (metadata, faults) = leader(&store).await;
    set_state(&metadata, "s3", DataServerState::DATA_SERVER_STATE_DRAINING).await;
    faults.stores.set(0);

    let deleted = metadata.delete_data_server("s3").await.unwrap();
    assert_eq!(deleted.identity.name_or_default(), "s3");
    assert_eq!(*deleted.metadata, zone("a"));
    let error = metadata.delete_data_server("unknown").await.unwrap_err();
    assert!(
        matches!(&error, MetadataError::DataServerMissing(name) if name == "unknown"),
        "{error}"
    );
    assert_eq!(faults.stores.get(), 0);
    metadata.close().await;
}
