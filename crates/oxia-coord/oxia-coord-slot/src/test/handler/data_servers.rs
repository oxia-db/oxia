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

use oxia_proto::replication::Feature;

use super::*;
use crate::tests::fixtures::{data_server, data_servers};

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
