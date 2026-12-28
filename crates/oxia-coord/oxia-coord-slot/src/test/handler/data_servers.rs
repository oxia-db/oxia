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

use std::slice;

use oxia_async::CancellationToken;
use oxia_coord_ctl::cluster::ClusterPeriods;
use oxia_coord_ctl::rpc::tests::FakeDataServers;
use oxia_coord_reconciler::Reconciler;
use oxia_proto::replication::Feature;

use super::*;
use crate::tests::fixtures::{Fixture, data_server, data_servers, eventually, namespace};
use crate::tests::gated_provider::{GatedProvider, lead, lead_without_status};

const DRAINING: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINING;
const DRAINED: DataServerState = DataServerState::DATA_SERVER_STATE_DRAINED;
const RUNNING: DataServerState = DataServerState::DATA_SERVER_STATE_RUNNING;

/// The names and the metadata of the data servers, in the order of the configuration.
#[test]
fn test_management_server_list_data_servers() {
    let mut config = data_servers(2);
    config.servers.push(data_server(None, 3));
    for (name, rack) in [("server-1", "rack-1"), ("internal-3", "rack-3")] {
        config.server_metadata.insert(name.to_owned(), labels(rack));
    }

    let listed = list_views(&config, &ClusterStatus::default(), &BTreeMap::new());

    let expected = [
        ("server-1", 1, labels("rack-1")),
        ("server-2", 2, DataServerMetadata::default()),
        ("internal-3", 3, labels("rack-3")),
    ];
    let listed = listed.iter().map(|view| &view.data_server);
    for (listed, (name, number, metadata)) in listed.zip(&expected) {
        assert_eq!(*listed.identity, data_server(Some(name), *number));
        assert_eq!(*listed.metadata, *metadata);
    }
    assert_eq!(config.servers.len(), expected.len());
}

/// A data server that left the configuration is listed while it drains, and once drained, after the
/// configured ones.
#[test]
fn test_management_server_list_data_servers_includes_left_data_servers() {
    let status = stored(&[
        ("server-1", RUNNING),
        ("draining", DRAINING),
        ("drained", DRAINED),
        ("removed", RUNNING),
    ]);
    let live = live(&[("server-1", RUNNING)]);

    let listed = list_views(&data_servers(1), &status, &live);

    let expected = [
        ("server-1", RUNNING),
        ("drained", DRAINED),
        ("draining", DRAINING),
    ];
    assert_eq!(states(&listed), expected);
}

/// A drained data server that the configuration has again is listed once, with its stored state, as Get
/// reports it.
#[test]
fn test_management_server_list_data_servers_reports_left_data_server_added_again() {
    let (config, status) = (data_servers(2), stored(&[("server-1", DRAINED)]));

    let listed = list_views(&config, &status, &live(&[("server-2", RUNNING)]));

    let expected = [("server-2", RUNNING), ("server-1", DRAINED)];
    assert_eq!(states(&listed), expected);
    let found = view("server-1", &config, &status, &BTreeMap::new());
    assert_eq!(found.as_ref(), listed.last());
}

/// One that left is reported from its stored status, with the features that its controller knows while it
/// drains, and isn't found once its status is gone, or if it isn't draining.
#[test]
fn test_management_server_get_data_server_reports_left_data_server() {
    let status = stored(&[
        ("draining", DRAINING),
        ("drained", DRAINED),
        ("removed", RUNNING),
    ]);
    let live = live(&[("draining", DRAINING)]);
    let find = |name| view(name, &ClusterConfiguration::default(), &status, &live);

    let draining = find("draining").unwrap();
    assert_eq!(states(slice::from_ref(&draining)), [("draining", DRAINING)]);
    assert_eq!(draining.data_server_status, live["draining"].clone().into());
    let drained = find("drained").unwrap();
    assert_eq!(states(slice::from_ref(&drained)), [("drained", DRAINED)]);
    assert!(drained.data_server_status.supported_features.is_empty());
    for missing in ["removed", "other"] {
        assert_eq!(find(missing), None, "{missing}");
    }
}

/// A deleted data server is reported as draining before its controller stores it.
#[test]
fn test_management_server_get_data_server_reports_draining_before_stored() {
    let status = stored(&[("removed", RUNNING)]);
    let live = live(&[("removed", DRAINING), ("unstored", DRAINING)]);

    let listed = list_views(&ClusterConfiguration::default(), &status, &live);

    let expected = [("removed", DRAINING), ("unstored", DRAINING)];
    assert_eq!(states(&listed), expected);
}

/// By its name, or by its internal address if it has none.
#[compio::test]
async fn test_management_server_get_data_server() {
    let mut config = data_servers(1);
    config.servers.push(data_server(None, 2));
    config
        .server_metadata
        .insert("internal-2".to_owned(), labels("rack-2"));
    let fixture = Fixture::with(config, ClusterStatus::default()).await;
    let coordinator = fixture.lead().await;
    let get = async |name: &str| {
        let request = GetDataServerRequest {
            data_server: name.to_owned(),
            ..Default::default()
        };
        let found: GetDataServerResponse = coordinator.call("GetDataServer", &request).await?;
        Ok::<_, Status>((*found.data_server.data_server).clone())
    };

    let named = get("server-1").await.unwrap();
    assert_eq!(*named.identity, data_server(Some("server-1"), 1));
    assert_eq!(*named.metadata, DataServerMetadata::default());
    let unnamed = get("internal-2").await.unwrap();
    assert_eq!(*unnamed.identity, data_server(Some("internal-2"), 2));
    assert_eq!(*unnamed.metadata, labels("rack-2"));
    for (name, code) in [
        ("internal-1", Code::NotFound),
        ("missing", Code::NotFound),
        ("", Code::InvalidArgument),
    ] {
        assert_eq!(get(name).await.unwrap_err().code(), code, "{name:?}");
    }

    let request = ClusterStatus::default();
    let listed: ListDataServersResponse =
        coordinator.call("ListDataServers", &request).await.unwrap();
    assert_eq!(listed.data_servers.len(), 2);
    coordinator.close().await.unwrap();
}

#[compio::test]
async fn test_management_server_create_data_server() {
    let status = stored(&[("draining", DRAINING), ("drained", DRAINED)]);
    let fixture = Fixture::with(data_servers(1), status).await;
    let coordinator = fixture.lead().await;
    let create = async |identity: Option<DataServerIdentity>| {
        let request = CreateDataServerRequest {
            data_server: DataServer {
                identity: identity.into(),
                metadata: labels("rack-2").into(),
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let created: CreateDataServerResponse =
            coordinator.call("CreateDataServer", &request).await?;
        assert_eq!(created.data_server, request.data_server);
        Ok::<_, Status>(())
    };
    let without = |change: fn(&mut DataServerIdentity)| {
        let mut identity = data_server(Some("server-2"), 2);
        change(&mut identity);
        Some(identity)
    };

    for (invalid, message) in [
        (None, "data server identity must not be nil"),
        (
            without(|identity| identity.name = None),
            "data server identity name must not be empty",
        ),
        (
            without(|identity| identity.name = Some(String::new())),
            "data server identity name must not be empty",
        ),
        (
            without(|identity| identity.public.clear()),
            "data server public address must not be empty",
        ),
        (
            without(|identity| identity.internal.clear()),
            "data server internal address must not be empty",
        ),
    ] {
        let refused = create(invalid).await.unwrap_err();
        assert_eq!(refused.code(), Code::InvalidArgument);
        assert_eq!(refused.message(), message);
    }
    let request = CreateDataServerRequest::default();
    let refused = coordinator.call::<CreateDataServerResponse>("CreateDataServer", &request);
    let refused = refused.await.unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    // The name of one that left is taken too, as long as its status is there
    for taken in ["server-1", "draining", "drained"] {
        let refused = create(Some(data_server(Some(taken), 3))).await;
        assert_eq!(refused.unwrap_err().code(), Code::AlreadyExists, "{taken}");
    }
    let config: ClusterConfiguration = fixture.stored().await;
    assert_eq!(config, data_servers(1));

    create(without(|_| {})).await.unwrap();
    let config: ClusterConfiguration = fixture.stored().await;
    assert_eq!(config.servers, data_servers(2).servers);
    assert_eq!(config.server_metadata["server-2"], labels("rack-2"));
    coordinator.close().await.unwrap();
}

#[compio::test]
async fn test_management_server_patch_data_server() {
    let mut config = data_servers(1);
    config.servers.push(data_server(None, 2));
    let fixture = Fixture::with(config, ClusterStatus::default()).await;
    let coordinator = fixture.lead().await;
    let patch = async |name: Option<&str>, public: &str, internal: &str| {
        let identity = DataServerIdentity {
            name: name.map(str::to_owned),
            public: public.to_owned(),
            internal: internal.to_owned(),
            ..Default::default()
        };
        let request = PatchDataServerRequest {
            data_server: DataServer {
                identity: identity.into(),
                metadata: labels("rack-9").into(),
                ..Default::default()
            }
            .into(),
            ..Default::default()
        };
        let patched: PatchDataServerResponse =
            coordinator.call("PatchDataServer", &request).await?;
        Ok::<_, Status>((*patched.data_server).clone())
    };

    let patched = patch(Some("server-1"), "public-9", "").await.unwrap();
    let expected = DataServerIdentity {
        public: "public-9".to_owned(),
        ..data_server(Some("server-1"), 1)
    };
    assert_eq!(*patched.identity, expected);
    assert_eq!(*patched.metadata, labels("rack-9"));
    let stored: ClusterConfiguration = fixture.stored().await;
    assert_eq!(stored.servers[0], expected);

    for (name, internal, code) in [
        (None, "", Code::InvalidArgument),
        (Some("missing"), "", Code::NotFound),
        // Its internal address is its name
        (Some("internal-2"), "internal-9", Code::FailedPrecondition),
    ] {
        let refused = patch(name, "", internal).await.unwrap_err();
        assert_eq!(refused.code(), code, "{name:?}: {refused}");
    }
    assert_eq!(fixture.stored::<ClusterConfiguration>().await, stored);
    coordinator.close().await.unwrap();
}

/// A retried delete returns the data server that already left, and a data server that the replicas of a
/// namespace need stays.
#[compio::test]
async fn test_management_server_delete_data_server() {
    let mut config = data_servers(3);
    config.namespaces = vec![namespace("default", 1, 2)];
    config
        .server_metadata
        .insert("server-1".to_owned(), labels("rack-1"));
    let status = stored(&[("server-1", RUNNING)]);
    let fixture = Fixture::with(config, status).await;
    let coordinator = fixture.lead().await;
    let delete = async |name: &str| {
        let request = DeleteDataServerRequest {
            data_server: name.to_owned(),
            ..Default::default()
        };
        let deleted: DeleteDataServerResponse =
            coordinator.call("DeleteDataServer", &request).await?;
        Ok::<_, Status>((*deleted.data_server).clone())
    };

    let deleted = delete("server-1").await.unwrap();
    assert_eq!(*deleted.identity, data_server(Some("server-1"), 1));
    assert_eq!(*deleted.metadata, labels("rack-1"));
    let again = delete("server-1").await.unwrap();
    assert_eq!(again.identity.name.as_deref(), Some("server-1"));
    for (name, code) in [
        ("", Code::InvalidArgument),
        ("missing", Code::NotFound),
        ("server-2", Code::FailedPrecondition),
    ] {
        assert_eq!(delete(name).await.unwrap_err().code(), code, "{name:?}");
    }
    let config: ClusterConfiguration = fixture.stored().await;
    assert_eq!(config.servers, data_servers(3).servers[1..]);
    coordinator.close().await.unwrap();
}

/// The name of a data server that is drained is free once an admin says so.
#[compio::test]
async fn test_management_server_drained_data_server() {
    let status = stored(&[("drained", DRAINED), ("server-1", RUNNING)]);
    let fixture = Fixture::with(data_servers(1), status).await;
    let coordinator = fixture.lead().await;
    let confirm = async |name: &str| {
        let request = DrainedDataServerRequest {
            data_server: name.to_owned(),
            ..Default::default()
        };
        coordinator
            .call::<DrainedDataServerResponse>("DrainedDataServer", &request)
            .await
    };

    for (name, code) in [
        ("", Code::InvalidArgument),
        ("missing", Code::NotFound),
        ("server-1", Code::FailedPrecondition),
    ] {
        assert_eq!(confirm(name).await.unwrap_err().code(), code, "{name:?}");
    }
    confirm("drained").await.unwrap();
    let status: ClusterStatus = fixture.stored().await;
    assert!(!status.data_servers.contains_key("drained"));
    let refused = confirm("drained").await.unwrap_err();
    assert_eq!(refused.code(), Code::NotFound);
    coordinator.close().await.unwrap();
}

/// A data server that the cluster drains can't be created again, also before its controller stores that it
/// does.
#[compio::test]
async fn test_management_server_create_data_server_rejects_draining_data_server() {
    let (metadata, gate) = lead(&data_servers(2)).await;
    let (cluster, reconciler) = cluster(&metadata);
    let state = || {
        let statuses = cluster.data_server_statuses();
        let status = statuses.get("server-1");
        status.and_then(|status| status.state.as_known())
    };
    eventually(|| state() == Some(RUNNING)).await;
    gate.is_held.set(true);
    metadata.delete_data_server("server-1").await.unwrap();
    eventually(|| state() == Some(DRAINING)).await;

    let request = CreateDataServerRequest {
        data_server: DataServer {
            identity: data_server(Some("server-1"), 1).into(),
            ..Default::default()
        }
        .into(),
        ..Default::default()
    };
    let refused = create(&metadata, &cluster, request).await.unwrap_err();
    assert_eq!(refused.code(), Code::AlreadyExists);
    let expected = "data server \"server-1\" is DATA_SERVER_STATE_DRAINING";
    assert_eq!(refused.message(), expected);
    gate.release();
    reconciler.close().await;
    cluster.close().await;
}

/// Go's `TestManagementServerGetDataServerStatusLoadError` too.
#[compio::test]
async fn test_management_server_list_data_servers_status_load_error() {
    let metadata = lead_without_status(&data_servers(1)).await;
    let (cluster, reconciler) = cluster(&metadata);
    let request = GetDataServerRequest {
        data_server: "server-1".to_owned(),
        ..Default::default()
    };
    for (failed, action) in [
        (
            list(&metadata, &cluster).await.map(drop),
            "list data servers",
        ),
        (
            get(&metadata, &cluster, &request).await.map(drop),
            "get data server \"server-1\"",
        ),
    ] {
        let failed = failed.unwrap_err();
        assert_eq!(failed.code(), Code::Internal);
        let expected = format!("failed to {action}: the Status isn't valid: a broken edit");
        assert_eq!(failed.message(), expected);
    }
    reconciler.close().await;
    cluster.close().await;
}

type GatedCluster = Rc<Cluster<GatedProvider, FakeDataServers>>;
type GatedReconciler = Rc<Reconciler<GatedProvider, FakeDataServers>>;

/// The cluster of `metadata`, with its reconciler, as the leadership has them.
fn cluster(metadata: &Rc<Metadata<GatedProvider>>) -> (GatedCluster, GatedReconciler) {
    let periods = ClusterPeriods::default();
    let cluster = Cluster::new(
        CancellationToken::new(),
        periods,
        Rc::clone(metadata),
        Rc::default(),
    );
    let reconciler = Reconciler::new(
        CancellationToken::new(),
        Rc::clone(&cluster),
        Rc::clone(metadata),
        periods.retry,
    );
    (cluster, reconciler)
}

fn labels(rack: &str) -> DataServerMetadata {
    DataServerMetadata {
        labels: [("rack".to_owned(), rack.to_owned())].into(),
        ..Default::default()
    }
}

/// The data servers of these names and states, as the status has them.
fn stored(states: &[(&str, DataServerState)]) -> ClusterStatus {
    let of = |&(name, state): &(&str, DataServerState)| {
        let status = DataServerStatus {
            state: state.into(),
            ..Default::default()
        };
        (name.to_owned(), status)
    };
    ClusterStatus {
        data_servers: states.iter().map(of).collect(),
        ..Default::default()
    }
}

/// The data servers of these names and states, as the cluster knows them, with a feature.
fn live(states: &[(&str, DataServerState)]) -> BTreeMap<String, DataServerStatus> {
    let mut live: BTreeMap<_, _> = stored(states).data_servers.into_iter().collect();
    for status in live.values_mut() {
        status.supported_features = vec![Feature::FEATURE_DB_CHECKSUM.into()];
    }
    live
}

fn states(views: &[DataServerView]) -> Vec<(&str, DataServerState)> {
    let views = views.iter().map(|view| {
        let name = view.data_server.identity.name.as_deref().unwrap();
        let state = view.data_server_status.state.as_known().unwrap();
        (name, state)
    });
    views.collect()
}
