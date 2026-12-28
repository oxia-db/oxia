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

//! The namespaces, as the configuration has them.

use std::rc::Rc;

use oxia_coord_metadata::MetadataProvider;
use oxia_coord_metadata::error::MetadataError;
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, DataServerState, HashRange, Namespace, NamespaceStatus, ShardMetadata,
    ShardStatus,
};
use oxia_coord_balancer::{ClusterStats, place};
use oxia_sharding::generate_shards;
use tracing::{error, info};

use super::Cluster;
use crate::error::CoordinatorError;
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/cluster/namespaces.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> Cluster<P, C> {
    /// Creates the namespaces that `config` has and the status hasn't, and deletes the others, as Go's
    /// `namespaceReconciler`. It says whether all of it is done, but for the deletion of the shards, which their
    /// controllers go on with.
    ///
    /// # Errors
    ///
    /// The status can't be read.
    pub(super) async fn reconcile_namespaces(
        self: &Rc<Self>,
        config: &ClusterConfiguration,
    ) -> Result<bool, MetadataError> {
        let mut is_done = true;
        for namespace in &config.namespaces {
            // One that an operator wrote wasn't checked. Without another change, it stays as it is, and it
            // doesn't hold up the others
            let alone = ClusterConfiguration {
                namespaces: vec![namespace.clone()],
                servers: config.servers.clone(),
                ..Default::default()
            };
            if let Err(error) = alone.validate() {
                error!(namespace = namespace.name, %error, "Ignoring a namespace that can't be used");
                continue;
            }
            if let Err(error) = self.create_namespace(config, namespace).await {
                error!(namespace = namespace.name, %error, "Failed to create the namespace");
                is_done = false;
            }
        }
        let status = self.metadata.status().await?;
        for (name, namespace) in &status.namespaces {
            if config.namespace(name).is_some() {
                continue;
            }
            if let Err(error) = self.delete_namespace(name, namespace).await {
                error!(namespace = name, %error, "Failed to delete the namespace");
                is_done = false;
            }
        }
        Ok(is_done)
    }

    /// Creates the status of `namespace`, unless it has one, with its shards placed on the data servers that
    /// run, and starts their controllers, as Go's `CreateNamespace`.
    async fn create_namespace(
        self: &Rc<Self>,
        config: &ClusterConfiguration,
        namespace: &Namespace,
    ) -> Result<(), CoordinatorError> {
        let name = &namespace.name;
        let mut status = self.metadata.status().await?;
        if !status.namespaces.contains_key(name) {
            let mut stats = ClusterStats::new(&status, config);
            let count = namespace.initial_shard_count;
            // Before they have their ids, so that a namespace that can't be placed takes none each time
            let ensembles = (0..i64::from(count)).map(|shard| {
                place(&mut stats, namespace, shard, |data_server| {
                    let data_servers = self.data_servers.borrow();
                    let controller = data_servers.get(&data_server.name);
                    controller.is_some_and(|controller| {
                        controller.state() == DataServerState::DATA_SERVER_STATE_RUNNING
                    })
                })
            });
            let ensembles = ensembles.collect::<Result<Vec<_>, _>>()?;
            let first = self.metadata.allocate_shard_ids(count).await?;
            let shards = generate_shards(first, count).into_iter().zip(ensembles);
            let shards = shards.map(|(shard, ensemble)| {
                let metadata = ShardMetadata {
                    term: -1,
                    ensemble,
                    int32_hash_range: HashRange {
                        min: shard.min,
                        max: shard.max,
                        ..Default::default()
                    }
                    .into(),
                    ..Default::default()
                };
                (shard.id, metadata)
            });
            let created = NamespaceStatus {
                replication_factor: namespace.replication_factor,
                shards: shards.collect(),
                ..Default::default()
            };
            self.metadata.create_namespace_status(name, created).await?;
            info!(
                namespace = name,
                shards = count,
                first_shard = first,
                "Created the namespace"
            );
            status = self.metadata.status().await?;
        }
        let Some(stored) = status.namespaces.get(name) else {
            // coverage-ignore: only the deletion of its shards removes it, which starts below
            return Ok(());
        };
        // Also those of a store that seemed to fail
        self.start_shards(name, stored);
        let mut shards = stored.shards.values();
        if shards.any(|shard| shard.status == ShardStatus::Deleting) {
            // It left the configuration, and came back before its shards were gone
            return Err(CoordinatorError::NamespaceDeleting(name.clone()));
        }
        Ok(())
    }

    /// Stores that the shards of the namespace `name` are being deleted, and has their controllers delete
    /// them, as Go's `DeleteNamespace`. It can be repeated.
    async fn delete_namespace(
        &self,
        name: &str,
        namespace: &NamespaceStatus,
    ) -> Result<(), MetadataError> {
        info!(
            namespace = name,
            shards = namespace.shards.len(),
            "Deleting the namespace"
        );
        self.metadata.delete_namespace_status(name).await?;
        for id in namespace.shards.keys() {
            // The children of a split have none: that of their parent deletes them
            if let Some(controller) = self.shards.borrow().get(id) {
                controller.delete();
            }
        }
        Ok(())
    }
}
