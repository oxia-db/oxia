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

//! The data servers of the cluster, as the admins see them.

use std::collections::{BTreeMap, BTreeSet};

use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServer, DataServerIdentity, DataServerMetadata,
    DataServerState, DataServerStatus, DataServerView,
};

#[cfg(test)]
#[path = "../test/handler/data_servers.rs"]
mod tests;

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
