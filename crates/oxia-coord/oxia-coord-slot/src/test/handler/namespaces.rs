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

use oxia_error::Code;
use oxia_proto::io::oxia::proto::v1::{
    AntiAffinity, ClusterConfiguration, NamespaceStatus, ShardMetadata, ShardStatus,
};

use super::*;
use crate::tests::fixtures::{Fixture, data_servers, namespace};
use crate::tests::gated_provider::lead_without_status;

#[test]
fn test_management_server_view_of_a_namespace() {
    let shard = ShardMetadata {
        status: ShardStatus::Election.into(),
        ..Default::default()
    };
    let shards = NamespaceStatus {
        replication_factor: 3,
        shards: [(0, shard.clone()), (1, shard)].into(),
        ..Default::default()
    };
    let status = ClusterStatus {
        namespaces: [("ns-1".to_owned(), shards.clone())].into(),
        ..Default::default()
    };

    let with_shards = view(&namespace("ns-1", 4, 3), &status);
    assert_eq!(*with_shards.namespace, namespace("ns-1", 4, 3));
    assert_eq!(*with_shards.namespace_status, shards);
    let new = view(&namespace("ns-2", 2, 1), &status);
    assert_eq!(*new.namespace, namespace("ns-2", 2, 1));
    assert_eq!(*new.namespace_status, NamespaceStatus::default());
}

/// Go's `TestManagementServerGetNamespaceNotFound` and `TestManagementServerGetNamespaceRejectsEmptyLookup`
/// too.
#[compio::test]
async fn test_management_server_list_and_get_namespaces() {
    let mut config = data_servers(1);
    config.namespaces = vec![namespace("ns-2", 1, 1), namespace("ns-1", 2, 1)];
    let fixture = Fixture::with(config.clone(), ClusterStatus::default()).await;
    let coordinator = fixture.lead().await;

    let request = ClusterStatus::default();
    let listed: ListNamespacesResponse =
        coordinator.call("ListNamespaces", &request).await.unwrap();
    let listed = listed.namespaces.iter().map(|view| &*view.namespace);
    assert!(listed.eq(&config.namespaces));

    let get = async |name: &str| {
        let request = GetNamespaceRequest {
            namespace: name.to_owned(),
            ..Default::default()
        };
        let found: GetNamespaceResponse = coordinator.call("GetNamespace", &request).await?;
        Ok::<_, Status>((*found.namespace.namespace).clone())
    };
    assert_eq!(get("ns-1").await.unwrap(), namespace("ns-1", 2, 1));
    for (name, code) in [("", Code::InvalidArgument), ("missing", Code::NotFound)] {
        assert_eq!(get(name).await.unwrap_err().code(), code, "{name:?}");
    }
    coordinator.close().await.unwrap();
}

/// Go's `TestManagementServerListNamespacesStatusLoadError` too.
#[compio::test]
async fn test_management_server_get_namespace_status_load_error() {
    let mut config = data_servers(1);
    config.namespaces = vec![namespace("ns-1", 1, 1)];
    let metadata = lead_without_status(&config).await;
    let request = GetNamespaceRequest {
        namespace: "ns-1".to_owned(),
        ..Default::default()
    };
    for (failed, action) in [
        (list(&metadata).await.map(drop), "list namespaces"),
        (
            get(&metadata, &request).await.map(drop),
            "get namespace \"ns-1\"",
        ),
    ] {
        let failed = failed.unwrap_err();
        assert_eq!(failed.code(), Code::Internal);
        let expected = format!("failed to {action}: the Status isn't valid: a broken edit");
        assert_eq!(failed.message(), expected);
    }
}

#[compio::test]
async fn test_management_server_create_namespace() {
    let fixture = Fixture::with(data_servers(3), ClusterStatus::default()).await;
    let coordinator = fixture.lead().await;
    let create = async |namespace: Option<Namespace>| {
        let request = CreateNamespaceRequest {
            namespace: namespace.into(),
            ..Default::default()
        };
        let created: CreateNamespaceResponse =
            coordinator.call("CreateNamespace", &request).await?;
        assert_eq!(created.namespace, request.namespace);
        Ok::<_, Status>(())
    };
    // As it is written, whatever the case of the letters
    let sorted = |name: &str, shards, replicas| Namespace {
        key_sorting: "NATURAL".to_owned(),
        ..namespace(name, shards, replicas)
    };

    let new = Namespace {
        notifications_enabled: Some(false),
        ..sorted("ns-1", 4, 3)
    };
    create(Some(new.clone())).await.unwrap();
    let config: ClusterConfiguration = fixture.stored().await;
    assert_eq!(config.namespaces, [new]);

    let with = |change: fn(&mut Namespace)| {
        let mut namespace = sorted("ns-2", 1, 1);
        change(&mut namespace);
        Some(namespace)
    };
    for (refused, code, message) in [
        (None, Code::InvalidArgument, "namespace must not be nil"),
        (
            with(|namespace| namespace.name.clear()),
            Code::InvalidArgument,
            "namespace must not be empty",
        ),
        (
            with(|namespace| namespace.name = "../ns".to_owned()),
            Code::InvalidArgument,
            "path traversal",
        ),
        (
            with(|namespace| namespace.name = "MANIFEST".to_owned()),
            Code::InvalidArgument,
            "is reserved",
        ),
        (
            with(|namespace| namespace.name = "manifest".to_owned()),
            Code::InvalidArgument,
            "is reserved",
        ),
        (
            with(|namespace| namespace.initial_shard_count = 0),
            Code::InvalidArgument,
            "initial shard count must be greater than 0",
        ),
        (
            with(|namespace| namespace.replication_factor = 0),
            Code::InvalidArgument,
            "replication factor must be greater than 0",
        ),
        (
            with(|namespace| namespace.key_sorting = "invalid".to_owned()),
            Code::InvalidArgument,
            "key sorting must be one of",
        ),
        (
            with(|namespace| namespace.key_sorting.clear()),
            Code::InvalidArgument,
            "key sorting must be one of",
        ),
        (
            with(|namespace| namespace.key_sorting = "UNKNOWN".to_owned()),
            Code::InvalidArgument,
            "key sorting must be one of",
        ),
        (
            with(|namespace| namespace.anti_affinities = anti_affinities("zone")),
            Code::InvalidArgument,
            "anti-affinities cannot be set on create",
        ),
        (
            with(|namespace| namespace.name = "ns-1".to_owned()),
            Code::AlreadyExists,
            "namespace \"ns-1\" already exists",
        ),
        (
            with(|namespace| namespace.replication_factor = 4),
            Code::FailedPrecondition,
            "replicationFactor=4 but only 3 of the 3 configured servers",
        ),
    ] {
        let status = create(refused.clone()).await.unwrap_err();
        assert_eq!(status.code(), code, "{refused:?}");
        assert!(status.message().contains(message), "{status}");
    }
    assert_eq!(fixture.stored::<ClusterConfiguration>().await, config);
    coordinator.close().await.unwrap();
}

#[compio::test]
async fn test_management_server_patch_namespace() {
    let mut config = data_servers(2);
    let old = Namespace {
        key_sorting: "hierarchical".to_owned(),
        anti_affinities: anti_affinities("rack"),
        ..namespace("ns-1", 4, 1)
    };
    config.namespaces = vec![old.clone()];
    let fixture = Fixture::with(config, ClusterStatus::default()).await;
    let coordinator = fixture.lead().await;
    let patch = async |namespace: Option<Namespace>| {
        let request = PatchNamespaceRequest {
            namespace: namespace.into(),
            ..Default::default()
        };
        let patched: PatchNamespaceResponse = coordinator.call("PatchNamespace", &request).await?;
        Ok::<_, Status>((*patched.namespace).clone())
    };

    // What the patch doesn't say stays
    let desired = Namespace {
        notifications_enabled: Some(true),
        ..namespace("ns-1", 0, 0)
    };
    let patched = Namespace {
        notifications_enabled: Some(true),
        ..old
    };
    assert_eq!(patch(Some(desired)).await.unwrap(), patched);
    let desired = Namespace {
        notifications_enabled: Some(false),
        ..namespace("ns-1", 0, 2)
    };
    let patched = Namespace {
        notifications_enabled: Some(false),
        replication_factor: 2,
        ..patched
    };
    assert_eq!(patch(Some(desired)).await.unwrap(), patched);

    let with = |change: fn(&mut Namespace)| {
        let mut namespace = namespace("ns-1", 0, 1);
        change(&mut namespace);
        Some(namespace)
    };
    for (refused, code) in [
        (None, Code::InvalidArgument),
        (with(|n| n.name.clear()), Code::InvalidArgument),
        (with(|n| n.name = "../ns".to_owned()), Code::InvalidArgument),
        (with(|n| n.initial_shard_count = 1), Code::InvalidArgument),
        (
            with(|n| n.key_sorting = "natural".to_owned()),
            Code::InvalidArgument,
        ),
        (
            with(|n| n.anti_affinities = anti_affinities("zone")),
            Code::InvalidArgument,
        ),
        (with(|n| n.name = "missing".to_owned()), Code::NotFound),
        (with(|n| n.replication_factor = 3), Code::FailedPrecondition),
    ] {
        let status = patch(refused.clone()).await.unwrap_err();
        assert_eq!(status.code(), code, "{refused:?}: {status}");
    }
    let config: ClusterConfiguration = fixture.stored().await;
    assert_eq!(config.namespaces, [patched]);
    coordinator.close().await.unwrap();
}

#[compio::test]
async fn test_management_server_delete_namespace() {
    let mut config = data_servers(1);
    config.namespaces = vec![namespace("ns-1", 1, 1), namespace("ns-2", 2, 1)];
    let fixture = Fixture::with(config, ClusterStatus::default()).await;
    let coordinator = fixture.lead().await;
    let delete = async |name: &str| {
        let request = DeleteNamespaceRequest {
            namespace: name.to_owned(),
            ..Default::default()
        };
        let deleted: DeleteNamespaceResponse =
            coordinator.call("DeleteNamespace", &request).await?;
        Ok::<_, Status>((*deleted.namespace).clone())
    };

    assert_eq!(delete("ns-1").await.unwrap(), namespace("ns-1", 1, 1));
    for (name, code) in [
        ("", Code::InvalidArgument),
        ("../ns", Code::InvalidArgument),
        ("ns-1", Code::NotFound),
    ] {
        assert_eq!(delete(name).await.unwrap_err().code(), code, "{name:?}");
    }
    let config: ClusterConfiguration = fixture.stored().await;
    assert_eq!(config.namespaces, [namespace("ns-2", 2, 1)]);
    coordinator.close().await.unwrap();
}

fn anti_affinities(label: &str) -> Vec<AntiAffinity> {
    vec![AntiAffinity {
        labels: vec![label.to_owned()],
        mode: "strict".to_owned(),
        ..Default::default()
    }]
}
