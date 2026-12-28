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

//! The data servers that the cluster has a controller for, and the drains that an admin confirms.

use std::collections::BTreeMap;
use std::rc::Rc;

use oxia_coord_metadata::MetadataProvider;
use oxia_proto::io::oxia::proto::v1::DataServerStatus;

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
}
