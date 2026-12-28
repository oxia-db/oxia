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

use crate::io::oxia::proto::v1::DataServerMetadata;

use super::*;

fn identity(name: Option<&str>, address: &str) -> DataServerIdentity {
    DataServerIdentity {
        name: name.map(str::to_owned),
        public: format!("{address}:6648"),
        internal: format!("{address}:6649"),
        ..Default::default()
    }
}

#[test]
fn test_cluster_configuration_list_data_servers() {
    let labels = BTreeMap::from([("zone".to_owned(), "a".to_owned())]);
    let metadata = DataServerMetadata {
        labels: labels.clone(),
        ..Default::default()
    };
    let config = ClusterConfiguration {
        servers: vec![
            identity(None, "server-0"),
            identity(Some("server-1"), "server-1"),
        ],
        server_metadata: BTreeMap::from([("server-1".to_owned(), metadata)]),
        ..Default::default()
    };

    let data_servers: Vec<_> = config.data_servers().collect();
    assert_eq!(data_servers.len(), 2);
    // A data server without a name gets it
    assert_eq!(
        *data_servers[0].identity,
        identity(Some("server-0:6649"), "server-0")
    );
    assert!(data_servers[0].metadata.labels.is_empty());
    assert_eq!(data_servers[1].identity.name_or_default(), "server-1");
    assert_eq!(data_servers[1].metadata.labels, labels);

    for data_server in &data_servers {
        let name = data_server.identity.name_or_default();
        assert_eq!(config.data_server(name).as_ref(), Some(data_server));
    }
    assert_eq!(config.data_server("server-0"), None);
}

#[test]
fn test_cluster_configuration_get_coordinator() {
    let coordinator = |name: &str| Coordinator {
        name: name.to_owned(),
        public_address: format!("{name}.example.com:6651"),
        ..Default::default()
    };
    let config = ClusterConfiguration {
        coordinators: vec![
            coordinator("coordinator-0"),
            coordinator("coordinator-1"),
            coordinator(""),
        ],
        ..Default::default()
    };
    let found = config.coordinator("coordinator-1").unwrap();
    assert_eq!(found.public_address, "coordinator-1.example.com:6651");
    assert_eq!(config.coordinator(""), None);
    assert_eq!(config.coordinator("coordinator-2"), None);
}

#[test]
fn test_cluster_configuration_term_options() {
    let config = ClusterConfiguration {
        namespaces: vec![
            Namespace {
                name: "natural".to_owned(),
                notifications_enabled: Some(false),
                key_sorting: "Natural".to_owned(),
                ..Default::default()
            },
            Namespace {
                name: "invalid".to_owned(),
                key_sorting: "x".to_owned(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    for (namespace, enable_notifications, key_sorting) in [
        ("natural", false, KeySortingType::NATURAL),
        ("invalid", true, KeySortingType::UNKNOWN),
        ("missing", true, KeySortingType::UNKNOWN),
    ] {
        let options = config.term_options(namespace);
        assert_eq!(options.enable_notifications, enable_notifications);
        assert_eq!(options.key_sorting, key_sorting);
    }
}
