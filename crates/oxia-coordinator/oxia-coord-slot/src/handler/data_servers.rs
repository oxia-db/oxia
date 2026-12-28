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

//! The calls on the data servers of the cluster.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use oxia_coord::cluster::Cluster;
use oxia_coord::error::CoordinatorError;
use oxia_coord::rpc::CoordinationProvider;
use oxia_coord_metadata::{Metadata, MetadataProvider};
use oxia_error::{Code, Status};
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, CreateDataServerRequest, CreateDataServerResponse,
    DataServer, DataServerIdentity, DataServerMetadata, DataServerState, DataServerStatus,
    DataServerView, DeleteDataServerRequest, DeleteDataServerResponse, DrainedDataServerRequest,
    DrainedDataServerResponse, GetDataServerRequest, GetDataServerResponse,
    ListDataServersResponse, PatchDataServerRequest, PatchDataServerResponse,
};

use super::error::{complain, not_found, refuse};

#[cfg(test)]
#[path = "../test/handler/data_servers.rs"]
mod tests;

pub(super) async fn list<P: MetadataProvider, C: CoordinationProvider>(
    metadata: &Metadata<P>,
    cluster: &Cluster<P, C>,
) -> Result<ListDataServersResponse, Status> {
    let failed = |error| complain("list", "data servers", &error);
    let config = metadata.config().await.map_err(failed)?;
    let status = metadata.status().await.map_err(failed)?;
    Ok(ListDataServersResponse {
        data_servers: list_views(&config, &status, &cluster.data_server_statuses()),
        ..Default::default()
    })
}

pub(super) async fn get<P: MetadataProvider, C: CoordinationProvider>(
    metadata: &Metadata<P>,
    cluster: &Cluster<P, C>,
    request: &GetDataServerRequest,
) -> Result<GetDataServerResponse, Status> {
    let name = check_name(&request.data_server)?;
    let subject = subject(name);
    let failed = |error| complain("get", &subject, &error);
    let config = metadata.config().await.map_err(failed)?;
    let status = metadata.status().await.map_err(failed)?;
    let view = view(name, &config, &status, &cluster.data_server_statuses());
    Ok(GetDataServerResponse {
        data_server: view.ok_or_else(|| not_found(&subject))?.into(),
        ..Default::default()
    })
}

pub(super) async fn create<P: MetadataProvider, C: CoordinationProvider>(
    metadata: &Rc<Metadata<P>>,
    cluster: &Cluster<P, C>,
    request: CreateDataServerRequest,
) -> Result<CreateDataServerResponse, Status> {
    let data_server = check_data_server(request.data_server.into_option())?;
    let identity = &data_server.identity;
    if identity.public.is_empty() {
        return Err(Status::invalid_argument(
            "data server public address must not be empty",
        ));
    }
    if identity.internal.is_empty() {
        return Err(Status::invalid_argument(
            "data server internal address must not be empty",
        ));
    }
    let subject = subject(identity.name_or_default());
    // Its controller stores that it drains once it starts to: until then, only the cluster knows it
    let statuses = cluster.data_server_statuses();
    if let Some(live) = statuses.get(identity.name_or_default())
        && let Some(state) = left_state(live)
    {
        let message = format!("{subject} is {state:?}");
        return Err(Status::new(Code::AlreadyExists, message));
    }
    let created = metadata.create_data_server(data_server.clone()).await;
    created.map_err(|error| complain("create", &subject, &error))?;
    Ok(CreateDataServerResponse {
        data_server: data_server.into(),
        ..Default::default()
    })
}

pub(super) async fn patch<P: MetadataProvider>(
    metadata: &Rc<Metadata<P>>,
    request: PatchDataServerRequest,
) -> Result<PatchDataServerResponse, Status> {
    let desired = check_data_server(request.data_server.into_option())?;
    let subject = subject(desired.identity.name_or_default());
    let patched = metadata.patch_data_server(desired).await;
    let patched = patched.map_err(|error| complain("patch", &subject, &error))?;
    Ok(PatchDataServerResponse {
        data_server: patched.into(),
        ..Default::default()
    })
}

pub(super) async fn delete<P: MetadataProvider>(
    metadata: &Rc<Metadata<P>>,
    request: &DeleteDataServerRequest,
) -> Result<DeleteDataServerResponse, Status> {
    let name = check_name(&request.data_server)?;
    let deleted = metadata.delete_data_server(name).await;
    let deleted = deleted.map_err(|error| complain("delete", &subject(name), &error))?;
    Ok(DeleteDataServerResponse {
        data_server: deleted.into(),
        ..Default::default()
    })
}

pub(super) async fn confirm_drained<P: MetadataProvider, C: CoordinationProvider>(
    cluster: &Rc<Cluster<P, C>>,
    request: &DrainedDataServerRequest,
) -> Result<DrainedDataServerResponse, Status> {
    const ACTION: &str = "confirm the drain of";
    let name = check_name(&request.data_server)?;
    match cluster.confirm_drained(name).await {
        Ok(()) => Ok(DrainedDataServerResponse::default()),
        Err(CoordinatorError::MetadataFailed(error)) => {
            Err(complain(ACTION, &subject(name), &error))
        }
        Err(error) => Err(refuse(ACTION, &subject(name), error)),
    }
}

fn subject(name: &str) -> String {
    format!("data server {name:?}")
}

fn check_name(name: &str) -> Result<&str, Status> {
    if name.is_empty() {
        return Err(Status::invalid_argument("data server must not be empty"));
    }
    Ok(name)
}

/// The data server of a request that changes one, which has to have a name.
fn check_data_server(data_server: Option<DataServer>) -> Result<DataServer, Status> {
    let data_server =
        data_server.ok_or_else(|| Status::invalid_argument("data server must not be nil"))?;
    let identity = data_server.identity.as_option();
    let identity =
        identity.ok_or_else(|| Status::invalid_argument("data server identity must not be nil"))?;
    if identity.name.as_deref().unwrap_or_default().is_empty() {
        return Err(Status::invalid_argument(
            "data server identity name must not be empty",
        ));
    }
    Ok(data_server)
}

/// The data servers of `config`, in its order, then those that left, by name. `live` is what the cluster
/// knows of those that it has a controller for.
fn list_views(
    config: &ClusterConfiguration,
    status: &ClusterStatus,
    live: &BTreeMap<String, DataServerStatus>,
) -> Vec<DataServerView> {
    let configured = config.servers.iter();
    let configured: Vec<_> = configured
        .map(DataServerIdentity::name_or_default)
        .collect();
    // One that left is with those that did, also once the configuration has it again
    let has_left = |name: &str| status.data_servers.get(name).and_then(left_state).is_some();
    let others = status.data_servers.keys().chain(live.keys());
    let others: BTreeSet<_> = others
        .map(String::as_str)
        .filter(|name| has_left(name) || !configured.contains(name))
        .collect();
    let configured = configured.into_iter().filter(|name| !has_left(name));
    let names = configured.chain(others);
    names
        .filter_map(|name| view(name, config, status, live))
        .collect()
}

/// The data server `name`, if there is one: of the configuration, with what the cluster knows of it, or one
/// that left, of which only the name is known.
fn view(
    name: &str,
    config: &ClusterConfiguration,
    status: &ClusterStatus,
    live: &BTreeMap<String, DataServerStatus>,
) -> Option<DataServerView> {
    let live = live.get(name);
    // Its controller stores that it drains once it starts to: until then, only the cluster knows it
    let stored = status.data_servers.get(name).and_then(left_state);
    if stored.is_none()
        && let Some(data_server) = config.data_server(name)
    {
        return Some(DataServerView {
            data_server: data_server.into(),
            data_server_status: live.cloned().unwrap_or_default().into(),
            ..Default::default()
        });
    }
    let state = stored.or_else(|| live.and_then(left_state))?;
    let features = live.map(|live| live.supported_features.clone());
    Some(DataServerView {
        data_server: DataServer {
            identity: DataServerIdentity {
                name: Some(name.to_owned()),
                ..Default::default()
            }
            .into(),
            metadata: DataServerMetadata::default().into(),
            ..Default::default()
        }
        .into(),
        data_server_status: DataServerStatus {
            state: state.into(),
            supported_features: features.unwrap_or_default(),
            ..Default::default()
        }
        .into(),
        ..Default::default()
    })
}

/// The state of a data server that was removed from the cluster: it drains, or is drained.
fn left_state(status: &DataServerStatus) -> Option<DataServerState> {
    let state = status.state.as_known()?;
    let has_left = matches!(
        state,
        DataServerState::DATA_SERVER_STATE_DRAINING | DataServerState::DATA_SERVER_STATE_DRAINED
    );
    has_left.then_some(state)
}
