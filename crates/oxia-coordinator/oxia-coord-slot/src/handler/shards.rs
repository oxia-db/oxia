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

//! The call on a shard.

use oxia_coord::cluster::Cluster;
use oxia_coord::error::CoordinatorError;
use oxia_coord::rpc::CoordinationProvider;
use oxia_coord_metadata::MetadataProvider;
use oxia_coord_metadata::error::MetadataError;
use oxia_error::{Code, ProtocolError, Status};
use oxia_proto::io::oxia::proto::v1::{SplitShardRequest, SplitShardResponse};
use tracing::info;

#[cfg(test)]
#[path = "../test/handler/shards.rs"]
mod tests;

pub(super) async fn split<P: MetadataProvider, C: CoordinationProvider>(
    cluster: &Cluster<P, C>,
    request: &SplitShardRequest,
) -> Result<SplitShardResponse, Status> {
    let SplitShardRequest {
        namespace,
        shard,
        split_point,
        ..
    } = request;
    info!(namespace, shard, split_point, "Received SplitShard request");
    let children = cluster.split_shard(namespace, *shard, *split_point).await;
    let children =
        children.map_err(|error| match error {
            // The coordinator that leads next takes the call
            CoordinatorError::ShardClosed
            | CoordinatorError::MetadataFailed(
                MetadataError::LeadershipLost | MetadataError::Closed,
            ) => ProtocolError::NotInitialized.into(),
            // As Go's, whose errors have no code
            error => Status::new(Code::Unknown, error.to_string()),
        })?;
    Ok(SplitShardResponse {
        left_child_shard: children.left,
        right_child_shard: children.right,
        ..Default::default()
    })
}
