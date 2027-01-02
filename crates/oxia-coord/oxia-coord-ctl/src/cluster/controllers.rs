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

//! The controllers: how they start, and what they tell the cluster.

use std::rc::Rc;

use oxia_coord_metadata::MetadataProvider;
use oxia_coord_metadata::error::MetadataError;
use oxia_proto::io::oxia::proto::v1::{
    DataServerIdentity, DataServerState, NamespaceStatus, ShardMetadata,
};
use tracing::info;

use super::Cluster;
use crate::dataserver::{DataServerController, DataServerListener, stored_data_servers};
use crate::feature::Features;
use crate::rpc::CoordinationProvider;
use crate::shard::{ShardController, ShardOwner};

#[cfg(test)]
#[path = "../test/cluster/controllers.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> Cluster<P, C> {
    /// Starts the controllers of the data servers and of the shards that are stored, whether or not the
    /// configuration has them: what left it is drained or deleted once it is read.
    ///
    /// # Errors
    ///
    /// The status can't be read. Nothing has started then.
    pub(super) async fn start_controllers(self: &Rc<Self>) -> Result<(), MetadataError> {
        let config = self.metadata.config().await?;
        let status = self.metadata.status().await?;
        // Nothing is awaited from here on, so that no controller sees the others half started
        for (name, mut identity) in stored_data_servers(&status) {
            let stored = status.data_servers.get(&name);
            let is_draining = stored
                .is_some_and(|stored| stored.state == DataServerState::DATA_SERVER_STATE_DRAINING);
            // That of a data server that no shard has isn't stored. One that drains keeps the addresses that it
            // drains from: another one may join under its name
            if identity.internal.is_empty()
                && let Some(registered) = config.data_server(&name)
            {
                identity = registered.identity.into_option().unwrap_or_default();
            }
            let controller = self.replace_data_server(identity, &status.instance_id);
            if is_draining {
                controller.drain();
            }
        }
        for (name, namespace) in &status.namespaces {
            self.start_shards(name, namespace);
        }
        Ok(())
    }

    /// Starts the controller of the data server `identity` of the instance `instance_id`, unless it has one at
    /// these addresses: one at others is replaced.
    pub fn start_data_server(self: &Rc<Self>, identity: &DataServerIdentity, instance_id: &str) {
        let name = identity.name_or_default();
        let controller = self.data_servers.borrow().get(name).cloned();
        let is_here = controller.is_some_and(|controller| {
            let current = controller.identity();
            current.public == identity.public && current.internal == identity.internal
        });
        if !is_here {
            info!(
                data_server = name,
                address = identity.internal,
                "Detected a data server"
            );
            self.replace_data_server(identity.clone(), instance_id);
        }
    }

    /// Drains the data server `name`, as Go's `DeleteDataServer`. It does nothing if it drains already, or has no
    /// controller.
    pub fn drain_data_server(&self, name: &str) {
        if let Some(controller) = self.data_servers.borrow().get(name) {
            controller.drain();
        }
    }

    /// Cancels the drain of the data server `identity`, which the configuration has again, as Go's
    /// `RestoreDataServer`. It says whether the data server runs: false if it left for good, as it is drained, or
    /// as the configuration has it at another internal address, where its replicas aren't.
    ///
    /// # Errors
    ///
    /// It can't be stored. It is for the caller to call it again.
    pub async fn restore_data_server(
        &self,
        identity: &DataServerIdentity,
    ) -> Result<bool, MetadataError> {
        let name = identity.name_or_default();
        let controller = self.data_servers.borrow().get(name).cloned();
        match controller {
            Some(controller) if controller.identity().internal == identity.internal => {
                controller.cancel_drain().await
            }
            _ => Ok(false),
        }
    }

    /// The configuration changed: each shard elects a leader if a member has other addresses since.
    pub fn config_changed(&self) {
        for shard in self.shards.borrow().values() {
            shard.refresh();
        }
    }

    /// The assignments may have changed: the data servers get them again, once for all the changes that come
    /// before they are computed.
    pub fn assignments_changed(&self) {
        self.assignments_changed.notify_one();
    }

    /// Has the controllers of the shards of `namespace`, which is being deleted, delete them, as Go's
    /// `DeleteNamespace` does once it is stored. It can be repeated.
    pub fn delete_namespace(&self, namespace: &NamespaceStatus) {
        for id in namespace.shards.keys() {
            // The children of a split have none: that of their parent deletes them
            if let Some(controller) = self.shards.borrow().get(id) {
                controller.delete();
            }
        }
    }

    /// Starts the controller of the data server `identity`, in place of the one that it has, if any.
    fn replace_data_server(
        self: &Rc<Self>,
        identity: DataServerIdentity,
        instance_id: &str,
    ) -> Rc<DataServerController<P, C>> {
        let name = identity.name_or_default().to_owned();
        let controller = DataServerController::new(
            self.tasks.ctx().child_token(),
            identity,
            instance_id.to_owned(),
            Rc::clone(&self.metadata),
            Rc::clone(&self.provider),
            self.assignments.watch(),
            Rc::clone(self) as Rc<dyn DataServerListener>,
            self.periods.health_check,
        );
        let mut data_servers = self.data_servers.borrow_mut();
        if let Some(replaced) = data_servers.insert(name, Rc::clone(&controller)) {
            self.tasks.spawn(async move { replaced.close().await });
        }
        controller
    }

    /// Starts the controllers of the shards of the namespace `name` that have none, as Go's
    /// `initShardControllers`. The children of a split get theirs once it ends: the controller of their parent
    /// drives them until then. They have no parent any more where Go's coordinator deleted their namespace in the
    /// middle of the split, and left them behind.
    pub fn start_shards(self: &Rc<Self>, name: &str, namespace: &NamespaceStatus) {
        let has_parent = |id, child: &ShardMetadata| {
            let parent = namespace.shards.get(&child.split.parent_shard_id);
            parent.is_some_and(|parent| parent.split.child_shard_ids.contains(&id))
        };
        let mut shards = self.shards.borrow_mut();
        for (&id, shard) in &namespace.shards {
            if (shard.is_split_child() && has_parent(id, shard)) || shards.contains_key(&id) {
                continue;
            }
            let controller = ShardController::new(
                self.tasks.ctx().child_token(),
                self.periods.shard,
                Rc::clone(&self.metadata),
                Rc::clone(&self.provider),
                Rc::clone(self) as Rc<dyn ShardOwner>,
                name,
                id,
            );
            shards.insert(id, controller);
        }
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> ShardOwner for Cluster<P, C> {
    fn supported_features(&self, data_server: &str) -> Option<Features> {
        let data_servers = self.data_servers.borrow();
        let controller = data_servers.get(data_server);
        controller.map(|controller| controller.features())
    }

    fn is_available(&self, data_server: &str) -> bool {
        let data_servers = self.data_servers.borrow();
        let controller = data_servers.get(data_server);
        controller.is_some_and(|controller| controller.is_available())
    }

    fn leader_elected(&self, _shard: i64) {
        self.assignments_changed.notify_one();
    }

    fn shard_deleted(&self, shard: i64) {
        self.assignments_changed.notify_one();
        // None once the cluster closes, which closes it
        if let Some(controller) = self.shards.borrow_mut().remove(&shard) {
            self.tasks.spawn(async move { controller.close().await });
        }
    }

    fn split_ended(self: Rc<Self>, namespace: &str, status: &NamespaceStatus) {
        self.start_shards(namespace, status);
        self.assignments_changed.notify_one();
    }
}

impl<P: MetadataProvider, C: CoordinationProvider> DataServerListener for Cluster<P, C> {
    fn became_unavailable(&self, name: &str) {
        for shard in self.shards.borrow().values() {
            shard.data_server_failed(name);
        }
    }

    fn keeps_failing(&self, name: &str) {
        for shard in self.shards.borrow().values() {
            shard.data_server_keeps_failing(name);
        }
    }

    fn maybe_restarted(&self, name: &str) {
        for shard in self.shards.borrow().values() {
            shard.data_server_maybe_restarted(name);
        }
    }

    fn features_discovered(&self, name: &str) {
        for shard in self.shards.borrow().values() {
            shard.features_discovered(name);
        }
    }

    fn became_drained(&self, name: &str) {
        if let Some(controller) = self.data_servers.borrow_mut().remove(name) {
            self.tasks.spawn(async move { controller.close().await });
        }
    }
}
