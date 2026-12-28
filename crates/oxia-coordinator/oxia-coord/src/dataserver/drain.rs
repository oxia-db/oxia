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

//! The drain of a data server that left the configuration.

use std::rc::Rc;

use oxia_coord_metadata::error::MetadataError;
use oxia_coord_metadata::{MetadataProvider, Outcome};
use oxia_proto::io::oxia::proto::v1::{ClusterStatus, DataServerState, ShardStatus};
use tracing::{info, warn};

use super::DataServerController;
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/dataserver/drain.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> DataServerController<P, C> {
    /// Drains the data server, which left the configuration, as Go's `Drain`: it keeps its assignments until
    /// no shard needs it, and the owner hears of it then. It does nothing if it drains already.
    pub fn drain(self: &Rc<Self>) {
        if self.state.get() != DataServerState::DATA_SERVER_STATE_RUNNING {
            return;
        }
        self.state.set(DataServerState::DATA_SERVER_STATE_DRAINING);
        self.running_gauge.record(0);
        info!(data_server = self.name, "Data server is draining");
        self.start(Rc::clone(self).finish_drain());
    }

    /// Checks the drain periodically, until it is stored that the data server is drained. A check that fails
    /// is left to the next one.
    pub(super) async fn finish_drain(self: Rc<Self>) {
        loop {
            match self.advance_drain().await {
                Ok(true) => break,
                Ok(false) => {}
                Err(error) => {
                    warn!(
                        data_server = self.name,
                        %error,
                        "Failed to check whether the data server is drained"
                    );
                }
            }
            oxia_rt::sleep(self.policy.interval).await;
        }
        self.state.set(DataServerState::DATA_SERVER_STATE_DRAINED);
        info!(data_server = self.name, "Data server is drained");
        self.listener.became_drained(&self.name);
    }

    /// Stores the next step of the drain, if the data server is there, and says whether it is drained.
    ///
    /// It is stored as draining first: no shard gets it from then on, so that one that no shard has stays
    /// so. Drained is final: the data server can't come back until its drain is confirmed.
    async fn advance_drain(&self) -> Result<bool, MetadataError> {
        let status = self.metadata.status().await?;
        let stored = status.data_servers.get(&self.name);
        let state = stored.map(|stored| stored.state).unwrap_or_default();
        let next = match state.as_known() {
            Some(DataServerState::DATA_SERVER_STATE_DRAINED) => return Ok(true),
            Some(DataServerState::DATA_SERVER_STATE_DRAINING) => {
                if !is_drained(&self.name, &status) {
                    return Ok(false);
                }
                DataServerState::DATA_SERVER_STATE_DRAINED
            }
            _ => DataServerState::DATA_SERVER_STATE_DRAINING,
        };
        self.metadata
            .patch_data_server_status(&self.name, |stored| {
                // Changed since the snapshot: the next check looks at it again
                if stored.state != state {
                    return Outcome::Unchanged(false);
                }
                stored.state = next.into();
                Outcome::Changed(next == DataServerState::DATA_SERVER_STATE_DRAINED)
            })
            .await
    }
}

/// Whether no ensemble, nor change of one, has the data server `name`, and every shard has caught up, as
/// Go's `IsDrained`: the shards that left it may still need its data until then. The shards that are being
/// deleted don't count.
fn is_drained(name: &str, status: &ClusterStatus) -> bool {
    let shards = status.namespaces.values().flat_map(|n| n.shards.values());
    let mut shards = shards.filter(|shard| shard.status != ShardStatus::Deleting);
    shards.all(|shard| {
        let change = &shard.ensemble_change;
        let mut servers = shard.ensemble.iter().chain([&*change.from, &*change.to]);
        shard.ensemble_caught_up && servers.all(|server| server.name_or_default() != name)
    })
}
