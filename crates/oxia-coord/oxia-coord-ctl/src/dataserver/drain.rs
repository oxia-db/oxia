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

//! The drain of a data server that left the configuration, until it ends or the data server is back.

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
        // That of a drain that was canceled may not have ended yet, and goes on then
        if !self.is_finishing_drain.replace(true) {
            self.start(Rc::clone(self).finish_drain());
        }
    }

    /// Cancels the drain of the data server, which the configuration has again, as Go's `CancelDrain`: it runs
    /// again, also as it is stored, and keeps the replicas that it still has. It says whether it runs: false if
    /// it is drained, which is final. It does nothing if it runs already.
    ///
    /// # Errors
    ///
    /// It can't be stored. It is for the caller to call it again.
    pub async fn cancel_drain(self: &Rc<Self>) -> Result<bool, MetadataError> {
        // Before what is stored: a check of the drain looks at it as it stores its step, so that none stores one
        // over what is stored below
        if self.state.get() == DataServerState::DATA_SERVER_STATE_DRAINING {
            self.state.set(DataServerState::DATA_SERVER_STATE_RUNNING);
            self.running_gauge
                .record(i64::from(self.is_available.get()));
            info!(data_server = self.name, "The drain is canceled");
        }
        let canceled = self
            .metadata
            .patch_data_server_status(&self.name, |stored| match stored.state.as_known() {
                Some(DataServerState::DATA_SERVER_STATE_DRAINED) => Outcome::Unchanged(false),
                Some(DataServerState::DATA_SERVER_STATE_DRAINING) => {
                    stored.state = DataServerState::DATA_SERVER_STATE_RUNNING.into();
                    Outcome::Changed(true)
                }
                _ => Outcome::Unchanged(true),
            });
        let is_canceled = canceled.await?;
        if !is_canceled {
            // It ended meanwhile, and the owner may not have heard of it
            self.drain();
        }
        Ok(is_canceled)
    }

    /// Checks the drain periodically, until it is stored that the data server is drained, or the drain is
    /// canceled. A check that fails is left to the next one.
    async fn finish_drain(self: Rc<Self>) {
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
            if self.state.get() != DataServerState::DATA_SERVER_STATE_DRAINING {
                self.is_finishing_drain.set(false);
                return;
            }
        }
        self.state.set(DataServerState::DATA_SERVER_STATE_DRAINED);
        info!(data_server = self.name, "Data server is drained");
        self.listener.became_drained(&self.name);
    }

    /// Stores the next step of the drain, if the data server is there, and says whether it is drained.
    ///
    /// It is stored as draining first: no shard gets it from then on, so that one that no shard has stays
    /// so. Drained is final: the data server can't come back then until its drain is confirmed.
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
                // Changed since the snapshot, or canceled: the next check looks at it again
                let is_draining = self.state.get() == DataServerState::DATA_SERVER_STATE_DRAINING;
                if stored.state != state || !is_draining {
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
