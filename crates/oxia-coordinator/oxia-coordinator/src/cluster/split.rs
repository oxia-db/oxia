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

//! The start of a split, with the data servers of its children, as `runtime_split.go` in Go.

use oxia_coord_metadata::MetadataProvider;
use oxia_coord_metadata::error::MetadataError;
use oxia_proto::io::oxia::proto::v1::DataServerState;
use oxia_coord_balancer::{ClusterStats, place};

use super::Cluster;
use crate::error::CoordinatorError;
use crate::feature::{missing, negotiate};
use crate::rpc::CoordinationProvider;
use crate::shard::{ShardOwner, SplitChildren};

#[cfg(test)]
#[path = "../test/cluster/split.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> Cluster<P, C> {
    /// Starts a split of the shard `id` of `namespace` after the hash `split_point`, or in its middle, as Go's
    /// `InitiateSplit`. It returns once the split is stored: the controller of the shard goes on with it.
    ///
    /// # Errors
    ///
    /// - There is no such shard, or it can't be split now, or not there, or too few data servers can take its
    ///   children, or the configuration that is stored can't be read.
    /// - The change of the status failed. It may have been applied all the same, and the split goes on then.
    pub async fn split_shard(
        &self,
        namespace: &str,
        id: i64,
        split_point: Option<u32>,
    ) -> Result<SplitChildren, CoordinatorError> {
        let config = self.metadata.current_config().await?;
        let status = self.metadata.status().await?;
        let stored = status.namespaces.get(namespace);
        let (Some(configured), Some(stored)) = (config.namespace(namespace), stored) else {
            return Err(MetadataError::NamespaceMissing(namespace.to_owned()).into());
        };
        let parent = stored
            .shards
            .get(&id)
            .ok_or_else(|| MetadataError::ShardMissing {
                namespace: namespace.to_owned(),
                id,
            })?;
        if parent.is_split_child() {
            // It has no controller
            return Err(CoordinatorError::ShardNotSplittable {
                shard: id,
                reason: "already has an active split",
            });
        }
        let controller = self.shards.borrow().get(&id).cloned();
        let controller = controller.ok_or(CoordinatorError::ShardClosed)?;

        // The children get the features that are enabled on the parent, which its members have in common
        let supported = parent.ensemble.iter().map(|member| {
            let supported = self.supported_features(member.name_or_default());
            supported.unwrap_or_default()
        });
        let required = negotiate(&supported.collect::<Vec<_>>());
        let mut stats = ClusterStats::new(&status, &config);
        let mut place_child = |child| {
            place(&mut stats, configured, child, |data_server| {
                let data_servers = self.data_servers.borrow();
                let controller = data_servers.get(&data_server.name);
                controller.is_some_and(|controller| {
                    controller.state() == DataServerState::DATA_SERVER_STATE_RUNNING
                        && missing(&required, &controller.features()).is_empty()
                })
            })
        };
        // They have no ids yet: these are of no other shard
        let next = status.shard_id_generator;
        let ensembles = [place_child(next)?, place_child(next + 1)?];
        controller.split(split_point, ensembles).await
    }
}
