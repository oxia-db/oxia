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

//! The changes of the configuration that the operators make through the admin API.

use std::rc::Rc;

use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServer, DataServerIdentity, Namespace,
};

use super::Metadata;
use crate::MetadataProvider;
use crate::error::MetadataError;

#[cfg(test)]
#[path = "../test/metadata/config_changes.rs"]
mod tests;

impl<P: MetadataProvider> Metadata<P> {
    /// Adds a namespace.
    ///
    /// # Errors
    ///
    /// It exists, or has more replicas than there are data servers, or the change can't be made.
    pub async fn create_namespace(
        self: &Rc<Self>,
        namespace: Namespace,
    ) -> Result<(), MetadataError> {
        let status = self.status().await?;
        self.change_config(move |config| {
            if config.namespace(&namespace.name).is_some() {
                return Err(MetadataError::NamespaceExists(namespace.name));
            }
            check_replication_factor(
                config,
                &status,
                &namespace.name,
                namespace.replication_factor,
            )?;
            config.namespaces.push(namespace);
            Ok(())
        })
        .await
    }

    /// Gives a namespace the replication factor and the notifications of `desired`, where it has them, and
    /// returns it.
    ///
    /// # Errors
    ///
    /// It doesn't exist, or would have more replicas than there are data servers, or the change can't be
    /// made.
    pub async fn patch_namespace(
        self: &Rc<Self>,
        desired: Namespace,
    ) -> Result<Namespace, MetadataError> {
        let status = self.status().await?;
        self.change_config(move |config| {
            let replication_factor = desired.replication_factor;
            let mut namespaces = config.namespaces.iter();
            let index = namespaces.position(|namespace| namespace.name == desired.name);
            let Some(index) = index else {
                return Err(MetadataError::NamespaceMissing(desired.name));
            };
            check_replication_factor(config, &status, &desired.name, replication_factor)?;
            let namespace = &mut config.namespaces[index];
            if replication_factor != 0 {
                namespace.replication_factor = replication_factor;
            }
            if desired.notifications_enabled.is_some() {
                namespace.notifications_enabled = desired.notifications_enabled;
            }
            Ok(namespace.clone())
        })
        .await
    }

    /// Removes a namespace, and returns it.
    ///
    /// # Errors
    ///
    /// It doesn't exist, or the change can't be made.
    pub async fn delete_namespace(self: &Rc<Self>, name: &str) -> Result<Namespace, MetadataError> {
        let name = name.to_owned();
        self.change_config(move |config| {
            let mut namespaces = config.namespaces.iter();
            match namespaces.position(|namespace| namespace.name == name) {
                Some(index) => Ok(config.namespaces.remove(index)),
                None => Err(MetadataError::NamespaceMissing(name)),
            }
        })
        .await
    }

    /// Adds a data server, whose drain is no longer confirmed if it was.
    ///
    /// # Errors
    ///
    /// It exists, or one of its name left and its status is still there, or the change can't be made.
    pub async fn create_data_server(
        self: &Rc<Self>,
        data_server: DataServer,
    ) -> Result<(), MetadataError> {
        let name = data_server.identity.name_or_default().to_owned();
        // The name of a data server that left stays taken: shards could otherwise take it into their
        // ensembles while it drains, or once it is reported drained
        let status = self.status().await?;
        if status.has_left(&name) {
            let state = status.data_servers[&name].state.as_known();
            let state = state.unwrap_or_default();
            return Err(MetadataError::DataServerLeft { name, state });
        }
        self.change_config(move |config| {
            if config.data_server(&name).is_some() {
                return Err(MetadataError::DataServerExists(name));
            }
            config.remove_confirmed_drained_data_server(&name);
            config
                .servers
                .push(data_server.identity.into_option().unwrap_or_default());
            if let Some(metadata) = data_server.metadata.into_option() {
                config.server_metadata.insert(name, metadata);
            }
            Ok(())
        })
        .await
    }

    /// Gives a data server the addresses and the labels of `desired`, where it has them, and returns it.
    ///
    /// # Errors
    ///
    /// It doesn't exist, or its internal address is its name, or the change can't be made.
    pub async fn patch_data_server(
        self: &Rc<Self>,
        desired: DataServer,
    ) -> Result<DataServer, MetadataError> {
        self.change_config(move |config| {
            let name = desired.identity.name_or_default();
            let mut servers = config.servers.iter_mut();
            let server = servers.find(|server| server.name_or_default() == name);
            let Some(server) = server else {
                return Err(MetadataError::DataServerMissing(name.to_owned()));
            };
            let DataServerIdentity {
                public, internal, ..
            } = &*desired.identity;
            if !public.is_empty() {
                server.public.clone_from(public);
            }
            if !internal.is_empty() && *internal != server.internal {
                if server.name.is_none() {
                    return Err(MetadataError::DataServerUnnamed(server.internal.clone()));
                }
                server.internal.clone_from(internal);
            }
            let identity = server.clone();
            let metadata = desired.metadata.as_option();
            // No label is as no change
            if let Some(metadata) = metadata.filter(|metadata| !metadata.labels.is_empty()) {
                let stored = config.server_metadata.entry(name.to_owned()).or_default();
                stored.labels.clone_from(&metadata.labels);
            }
            let metadata = config.server_metadata.get(name).cloned();
            Ok(DataServer {
                identity: identity.into(),
                metadata: metadata.unwrap_or_default().into(),
                ..Default::default()
            })
        })
        .await
    }

    /// Removes a data server, which starts its drain, and returns it. Its drain is no longer confirmed if it
    /// was, so that it is only once it is drained again.
    ///
    /// One that left before is returned with its name and the metadata of its status, as long as its status
    /// is there.
    ///
    /// # Errors
    ///
    /// It doesn't exist, or a namespace has more replicas than the other data servers can hold, or the change
    /// can't be made.
    pub async fn delete_data_server(
        self: &Rc<Self>,
        name: &str,
    ) -> Result<DataServer, MetadataError> {
        let removed = name.to_owned();
        let deleted = self.change_config(move |config| {
            let Some(data_server) = config.data_server(&removed) else {
                return Err(MetadataError::DataServerMissing(removed));
            };
            let servers = &mut config.servers;
            servers.retain(|server| server.name_or_default() != removed);
            let remaining = servers.len();
            for namespace in &config.namespaces {
                if namespace.replication_factor as usize > remaining {
                    return Err(MetadataError::DataServerNeeded {
                        name: removed,
                        namespace: namespace.name.clone(),
                        replication_factor: namespace.replication_factor,
                        remaining,
                    });
                }
            }
            config.server_metadata.remove(&removed);
            config.remove_confirmed_drained_data_server(&removed);
            Ok(data_server)
        });
        match deleted.await {
            Err(MetadataError::DataServerMissing(missing)) => {
                let status = self.status().await?;
                let Some(status) = status.data_servers.get(name) else {
                    return Err(MetadataError::DataServerMissing(missing));
                };
                Ok(DataServer {
                    identity: DataServerIdentity {
                        name: Some(missing),
                        ..Default::default()
                    }
                    .into(),
                    metadata: status.metadata.clone(),
                    ..Default::default()
                })
            }
            deleted => deleted,
        }
    }
}

/// Whether there are enough data servers for `replication_factor`. One that left the cluster takes no shard, also
/// when the configuration has its name again.
fn check_replication_factor(
    config: &ClusterConfiguration,
    status: &ClusterStatus,
    namespace: &str,
    replication_factor: u32,
) -> Result<(), MetadataError> {
    let servers = config.servers.iter();
    let data_servers = servers
        .filter(|server| !status.has_left(server.name_or_default()))
        .count();
    if replication_factor as usize > data_servers {
        return Err(MetadataError::DataServersTooFew {
            namespace: namespace.to_owned(),
            replication_factor,
            data_servers,
            configured: config.servers.len(),
        });
    }
    Ok(())
}
