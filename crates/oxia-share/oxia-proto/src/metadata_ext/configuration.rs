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

//! What a configuration has, by name.

use crate::io::oxia::proto::v1::{
    ClusterConfiguration, Coordinator, DataServer, DataServerIdentity, Namespace,
};
use crate::replication::{KeySortingType, NewTermOptions};

#[cfg(test)]
#[path = "../test/metadata_ext/configuration.rs"]
mod tests;

impl DataServerIdentity {
    /// The name of the data server, which is its internal address if it has none, as Go's
    /// `GetNameOrDefault`.
    #[must_use]
    pub fn name_or_default(&self) -> &str {
        self.name.as_deref().unwrap_or(&self.internal)
    }
}

impl ClusterConfiguration {
    /// The data servers, each with its name and its metadata, as Go's `ListDataServers`.
    pub fn data_servers(&self) -> impl Iterator<Item = DataServer> {
        self.servers.iter().map(|server| {
            let name = server.name_or_default();
            let metadata = self.server_metadata.get(name).cloned();
            DataServer {
                identity: DataServerIdentity {
                    name: Some(name.to_owned()),
                    ..server.clone()
                }
                .into(),
                metadata: metadata.unwrap_or_default().into(),
                ..Default::default()
            }
        })
    }

    /// The data server `name`, with its metadata, as Go's `GetDataServer`.
    #[must_use]
    pub fn data_server(&self, name: &str) -> Option<DataServer> {
        self.data_servers()
            .find(|data_server| data_server.identity.name_or_default() == name)
    }

    /// The coordinator `name`, as Go's `GetCoordinator`.
    #[must_use]
    pub fn coordinator(&self, name: &str) -> Option<&Coordinator> {
        let mut coordinators = self.coordinators.iter();
        coordinators.find(|coordinator| !name.is_empty() && coordinator.name == name)
    }

    /// The namespace `name`.
    #[must_use]
    pub fn namespace(&self, name: &str) -> Option<&Namespace> {
        self.namespaces
            .iter()
            .find(|namespace| namespace.name == name)
    }

    /// The options of the terms of the shards of a namespace, or the default ones if the configuration
    /// doesn't have it, as Go's `GetNamespaceTermOptions`.
    #[must_use]
    pub fn term_options(&self, namespace: &str) -> NewTermOptions {
        let namespace = self.namespace(namespace);
        let key_sorting = namespace.and_then(Namespace::key_sorting_type);
        NewTermOptions {
            enable_notifications: namespace.is_none_or(Namespace::notifications_enabled_or_default),
            key_sorting: key_sorting.unwrap_or(KeySortingType::UNKNOWN).into(),
            ..Default::default()
        }
    }
}
