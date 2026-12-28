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

//! The data servers, as the configuration has them.

use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;

use futures_util::future::join_all;
use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{MetadataProvider, Outcome};
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, DataServer, DataServerState, DataServerStatus,
};
use tracing::{info, warn};

use super::Cluster;
use crate::error::CoordinatorError;
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/cluster/data_servers.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> Cluster<P, C> {
    /// The data servers that the coordinator has a controller for, by name: whether each one runs or drains,
    /// and the features that it supports, as Go's `ListLiveDataServerStatus`. One that is drained isn't here
    /// any more.
    #[must_use]
    pub fn data_server_statuses(&self) -> BTreeMap<String, DataServerStatus> {
        let data_servers = self.data_servers.borrow();
        let statuses = data_servers.iter().map(|(name, controller)| {
            let status = DataServerStatus {
                state: controller.state().into(),
                supported_features: controller.features(),
                ..Default::default()
            };
            (name.clone(), status)
        });
        statuses.collect()
    }

    /// Forgets the data server `name`, which left and is drained, as Go's `DrainedDataServer`: its name is
    /// free again.
    ///
    /// # Errors
    ///
    /// The configuration has the data server or can't be read, or the data server isn't drained or isn't
    /// known, or the change can't be made.
    pub async fn confirm_drained(self: &Rc<Self>, name: &str) -> Result<(), CoordinatorError> {
        let config = self.metadata.current_config().await?;
        if config.data_server(name).is_some() {
            return Err(CoordinatorError::DataServerConfigured(name.to_owned()));
        }
        let forgotten = self.metadata.delete_drained_data_server_status(name);
        Ok(forgotten.await?)
    }

    /// Starts the controllers of the data servers that joined, drains those that left, and forgets those
    /// whose drain `config` confirms, as Go's `dataServerReconciler`. It says whether all of it is done.
    ///
    /// # Errors
    ///
    /// The status can't be read: a data server that joins could have drained. Nothing is changed then.
    pub(super) async fn reconcile_data_servers(
        self: &Rc<Self>,
        config: &ClusterConfiguration,
    ) -> Result<bool, MetadataError> {
        let status = self.metadata.status().await?;
        let mut members = BTreeSet::new();
        // Those whose status lacks their state, or their labels as they are now
        let mut outdated = Vec::new();
        for data_server in config.data_servers() {
            let identity = &data_server.identity;
            let name = identity.name_or_default();
            let controller = self.data_servers.borrow().get(name).cloned();
            let is_draining = controller.as_ref().is_some_and(|controller| {
                controller.state() != DataServerState::DATA_SERVER_STATE_RUNNING
            });
            if is_draining || status.has_left(name) {
                warn!(
                    data_server = name,
                    "Rejecting a data server of the configuration that was removed"
                );
                continue;
            }
            if !members.insert(name.to_owned()) {
                // The first one of a name counts
                continue;
            }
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
                self.start_data_server((**identity).clone(), &status.instance_id);
            }
            let stored = status.data_servers.get(name);
            if stored.is_none_or(|stored| *stored.metadata != *data_server.metadata) {
                outdated.push(data_server);
            }
        }
        for (name, controller) in &*self.data_servers.borrow() {
            if !members.contains(name) {
                // It does nothing if it drains already
                controller.drain();
            }
        }
        for shard in self.shards.borrow().values() {
            shard.refresh();
        }

        let are_forgotten = self.forget_confirmed(config).await;
        let stores = outdated
            .iter()
            .map(|data_server| self.store_data_server(data_server));
        // Together, for a single store of the status
        let are_stored = join_all(stores)
            .await
            .into_iter()
            .all(|is_stored| is_stored);
        Ok(are_forgotten && are_stored)
    }

    /// Forgets the data servers whose drain `config` confirms, as Go's `deleteConfirmedDrained`: one that
    /// still drains is left to a later change. It says whether no change failed.
    async fn forget_confirmed(&self, config: &ClusterConfiguration) -> bool {
        let mut is_done = true;
        for name in config.confirmed_drained_data_servers() {
            if config.data_server(name).is_some() {
                warn!(
                    data_server = name,
                    "Ignoring the confirmed drain of a data server of the configuration"
                );
                continue;
            }
            match self.metadata.delete_drained_data_server_status(name).await {
                Ok(()) => info!(
                    data_server = name,
                    "Forgot a data server whose drain is confirmed"
                ),
                Err(
                    MetadataError::DataServerMissing(_)
                    | MetadataError::DataServerNotDrained { .. },
                ) => {}
                Err(error) => {
                    warn!(data_server = name, %error, "Failed to forget a data server whose drain is confirmed");
                    is_done = false;
                }
            }
        }
        is_done
    }

    /// Stores that `data_server` runs, unless its state is stored, and its metadata, which its replicas need
    /// once it leaves the configuration. It says whether that is stored.
    async fn store_data_server(&self, data_server: &DataServer) -> bool {
        let name = data_server.identity.name_or_default();
        let stored = self.metadata.patch_data_server_status(name, |status| {
            let is_new = status.state == DataServerState::DATA_SERVER_STATE_UNSPECIFIED;
            if !is_new && *status.metadata == *data_server.metadata {
                return Outcome::Unchanged(());
            }
            if is_new {
                status.state = DataServerState::DATA_SERVER_STATE_RUNNING.into();
            }
            status.metadata.clone_from(&data_server.metadata);
            Outcome::Changed(())
        });
        let stored = stored.await;
        if let Err(error) = &stored {
            warn!(data_server = name, %error, "Failed to store the status of the data server");
        }
        stored.is_ok()
    }
}
