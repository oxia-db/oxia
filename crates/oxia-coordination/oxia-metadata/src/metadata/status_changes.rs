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

//! The changes of the status that the coordinator makes.
//!
//! A change of a part of it, such as a shard, is made on a copy of that part, which takes the place of the
//! old one if it changed: the parts that others changed in the same group stay as they are.

use std::rc::Rc;

use oxia_proto::io::oxia::proto::v1::{
    ClusterStatus, DataServerState, DataServerStatus, NamespaceStatus, ShardMetadata, ShardStatus,
};

use super::{Metadata, Outcome};
use crate::MetadataProvider;
use crate::error::MetadataError;

#[cfg(test)]
#[path = "../test/metadata/status_changes.rs"]
mod tests;

impl<P: MetadataProvider> Metadata<P> {
    /// Reserves `count` ids for new shards, and returns the first one, as Go's `AllocateShardIDs`.
    ///
    /// # Errors
    ///
    /// The change can't be made.
    pub async fn allocate_shard_ids(self: &Rc<Self>, count: u32) -> Result<i64, MetadataError> {
        self.change_status(|status| {
            let first = status.shard_id_generator;
            status.shard_id_generator += i64::from(count);
            Outcome::Changed(first)
        })
        .await
    }

    /// Adds the status of a namespace, as Go's `CreateNamespaceStatus`.
    ///
    /// # Errors
    ///
    /// The namespace has one, or the change can't be made.
    pub async fn create_namespace_status(
        self: &Rc<Self>,
        name: &str,
        namespace: NamespaceStatus,
    ) -> Result<(), MetadataError> {
        self.change_status(|status| {
            if status.namespaces.contains_key(name) {
                return Outcome::Unchanged(Err(MetadataError::NamespaceExists(name.to_owned())));
            }
            status.namespaces.insert(name.to_owned(), namespace);
            Outcome::Changed(Ok(()))
        })
        .await?
    }

    /// Makes `change` on the status of a namespace, as Go's `PatchNamespaceStatus`, and returns what it
    /// returns. A namespace that is left without shards is removed.
    ///
    /// # Errors
    ///
    /// The namespace has no status, or the change can't be made. What `change` finds wrong is for it to
    /// return.
    pub async fn patch_namespace_status<T>(
        self: &Rc<Self>,
        name: &str,
        change: impl FnOnce(&mut NamespaceStatus) -> Outcome<T>,
    ) -> Result<T, MetadataError> {
        self.change_status(|status| {
            let Some(namespace) = status.namespaces.get_mut(name) else {
                return Outcome::Unchanged(Err(MetadataError::NamespaceMissing(name.to_owned())));
            };
            let mut changed = namespace.clone();
            match change(&mut changed) {
                Outcome::Changed(value) => {
                    *namespace = changed;
                    remove_if_empty(status, name);
                    Outcome::Changed(Ok(value))
                }
                Outcome::Unchanged(value) => Outcome::Unchanged(Ok(value)),
            }
        })
        .await?
    }

    /// Marks the shards of a namespace as deleting, as Go's `DeleteNamespaceStatus`, but for its retries.
    /// The namespace is removed with the last of them.
    ///
    /// # Errors
    ///
    /// The change can't be made. That there is no such namespace isn't an error.
    pub async fn delete_namespace_status(self: &Rc<Self>, name: &str) -> Result<(), MetadataError> {
        self.change_status(|status| {
            let mut is_changed = false;
            let namespace = status.namespaces.get_mut(name);
            for shard in namespace.into_iter().flat_map(|n| n.shards.values_mut()) {
                if shard.status != ShardStatus::Deleting {
                    shard.status = ShardStatus::Deleting.into();
                    is_changed = true;
                }
            }
            if is_changed {
                Outcome::Changed(())
            } else {
                Outcome::Unchanged(())
            }
        })
        .await
    }

    /// Makes `change` on the metadata of a shard, as Go's `PatchShardStatus`, and returns what it returns.
    ///
    /// # Errors
    ///
    /// There is no such shard, or the change can't be made. What `change` finds wrong is for it to return.
    pub async fn patch_shard_status<T>(
        self: &Rc<Self>,
        namespace: &str,
        id: i64,
        change: impl FnOnce(&mut ShardMetadata) -> Outcome<T>,
    ) -> Result<T, MetadataError> {
        self.change_status(|status| {
            let shards = status.namespaces.get_mut(namespace).map(|n| &mut n.shards);
            let Some(shard) = shards.and_then(|shards| shards.get_mut(&id)) else {
                return Outcome::Unchanged(Err(MetadataError::ShardMissing {
                    namespace: namespace.to_owned(),
                    id,
                }));
            };
            let mut changed = shard.clone();
            match change(&mut changed) {
                Outcome::Changed(value) => {
                    *shard = changed;
                    Outcome::Changed(Ok(value))
                }
                Outcome::Unchanged(value) => Outcome::Unchanged(Ok(value)),
            }
        })
        .await?
    }

    /// Removes a shard, and its namespace with the last one, as Go's `DeleteShardStatus`.
    ///
    /// # Errors
    ///
    /// The change can't be made. That there is no such shard isn't an error.
    pub async fn delete_shard_status(
        self: &Rc<Self>,
        namespace: &str,
        id: i64,
    ) -> Result<(), MetadataError> {
        self.change_status(|status| {
            let shards = status.namespaces.get_mut(namespace).map(|n| &mut n.shards);
            if shards.and_then(|shards| shards.remove(&id)).is_none() {
                return Outcome::Unchanged(());
            }
            remove_if_empty(status, namespace);
            Outcome::Changed(())
        })
        .await
    }

    /// Makes `change` on the status of a data server, or on an empty one if it has none, as Go's
    /// `PatchDataServerStatus`, and returns what it returns.
    ///
    /// # Errors
    ///
    /// The change can't be made. What `change` finds wrong is for it to return.
    pub async fn patch_data_server_status<T>(
        self: &Rc<Self>,
        name: &str,
        change: impl FnOnce(&mut DataServerStatus) -> Outcome<T>,
    ) -> Result<T, MetadataError> {
        self.change_status(|status| {
            let mut changed = status.data_servers.get(name).cloned().unwrap_or_default();
            let outcome = change(&mut changed);
            if matches!(outcome, Outcome::Changed(_)) {
                status.data_servers.insert(name.to_owned(), changed);
            }
            outcome
        })
        .await
    }

    /// Removes the status of a data server that is drained, and the data server from the pending deletes of
    /// the shards, which frees its name, as Go's `DeleteDrainedDataServerStatus`.
    ///
    /// # Errors
    ///
    /// It has no status, or isn't drained, or the change can't be made.
    pub async fn delete_drained_data_server_status(
        self: &Rc<Self>,
        name: &str,
    ) -> Result<(), MetadataError> {
        self.change_status(|status| {
            let Some(data_server) = status.data_servers.get(name) else {
                return Outcome::Unchanged(Err(MetadataError::DataServerMissing(name.to_owned())));
            };
            if data_server.state != DataServerState::DATA_SERVER_STATE_DRAINED {
                return Outcome::Unchanged(Err(MetadataError::DataServerNotDrained {
                    name: name.to_owned(),
                    state: data_server.state.as_known().unwrap_or_default(),
                }));
            }
            status.data_servers.remove(name);
            let namespaces = status.namespaces.values_mut();
            for shard in namespaces.flat_map(|namespace| namespace.shards.values_mut()) {
                shard
                    .pending_delete_shard_nodes
                    .retain(|server| server.name_or_default() != name);
            }
            Outcome::Changed(Ok(()))
        })
        .await?
    }
}

fn remove_if_empty(status: &mut ClusterStatus, namespace: &str) {
    let shards = status.namespaces.get(namespace).map(|n| &n.shards);
    if shards.is_some_and(|shards| shards.is_empty()) {
        status.namespaces.remove(namespace);
    }
}
