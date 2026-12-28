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

//! The assignments: which data server leads each shard.

use std::collections::BTreeSet;
use std::rc::Rc;

use oxia_backoff::backoff::new_back_off;
use oxia_coord_metadata::MetadataProvider;
use oxia_coord_metadata::error::MetadataError;
use oxia_proto::io::oxia::proto::v1::{
    ClusterConfiguration, ClusterStatus, DataServerIdentity, Int32HashRange, Namespace,
    NamespaceShardsAssignment, NamespaceStatus, ShardAssignment, ShardAssignments, ShardKeyRouter,
    ShardStatus,
};
use oxia_proto::replication::KeySortingType;
use tracing::warn;

use super::Cluster;
use crate::rpc::CoordinationProvider;

#[cfg(test)]
#[path = "../test/cluster/assignments.rs"]
mod tests;

impl<P: MetadataProvider, C: CoordinationProvider> Cluster<P, C> {
    /// Gives the data servers the assignments each time that they may have changed, once for all the
    /// elections that end together.
    pub(super) async fn publish_assignments(self: Rc<Self>) {
        loop {
            self.assignments_changed.notified().await;
            for wait in new_back_off() {
                match self.compute_assignments().await {
                    Ok(assignments) => {
                        self.assignments.publish(Rc::new(assignments));
                        break;
                    }
                    Err(error) => {
                        warn!(%error, retry_after = ?wait, "Failed to compute the shard assignments, retrying later");
                    }
                }
                oxia_rt::sleep(wait).await;
            }
        }
    }

    async fn compute_assignments(&self) -> Result<ShardAssignments, MetadataError> {
        // The clients need their leaders, whatever the configuration
        let config = self.metadata.config().await?;
        let status = self.metadata.status().await?;
        Ok(assignments_of(&config, &status))
    }
}

/// The assignments of a cluster with this configuration and this status, as Go's `computeNewAssignments`: a
/// shard without a leader is there with an empty one.
fn assignments_of(config: &ClusterConfiguration, status: &ClusterStatus) -> ShardAssignments {
    let namespaces = status.namespaces.iter().map(|(name, namespace)| {
        let configured = config.namespace(name).and_then(Namespace::key_sorting_type);
        let key_sorting = configured.unwrap_or(KeySortingType::UNKNOWN);
        let namespace = NamespaceShardsAssignment {
            assignments: shard_assignments(namespace),
            shard_key_router: ShardKeyRouter::XXHASH3.into(),
            key_sorting: key_sorting.to_key_sorting().into(),
            ..Default::default()
        };
        (name.clone(), namespace)
    });
    ShardAssignments {
        namespaces: namespaces.collect(),
        allowed_authorities: allowed_authorities(config, status),
        ..Default::default()
    }
}

fn shard_assignments(namespace: &NamespaceStatus) -> Vec<ShardAssignment> {
    let shards = namespace.shards.iter().filter(|(_, shard)| {
        // Until a split ends, the parent has the keys of its children
        shard.status != ShardStatus::Deleting && !shard.is_split_child()
    });
    let assignments = shards.map(|(&id, shard)| ShardAssignment {
        shard: id,
        leader: shard.leader.public.clone().into_bytes(),
        shard_boundaries: Some(
            Int32HashRange {
                min_hash_inclusive: shard.int32_hash_range.min,
                max_hash_inclusive: shard.int32_hash_range.max,
                ..Default::default()
            }
            .into(),
        ),
        ..Default::default()
    });
    assignments.collect()
}

/// The addresses that a client may call a data server by, once each and without their schemes, as Go's
/// `mergedAuthorities`: those of the data servers of the configuration, of those that left it and still have a
/// shard, and the extra ones of the configuration.
fn allowed_authorities(config: &ClusterConfiguration, status: &ClusterStatus) -> Vec<Vec<u8>> {
    let shards = status.namespaces.values().flat_map(|n| n.shards.values());
    let members = shards.flat_map(|shard| {
        let change = shard.ensemble_change.as_option();
        let left = change.and_then(|change| change.from.as_option());
        shard.ensemble.iter().chain(left)
    });
    let servers = config.servers.iter().chain(members);
    let addresses = servers.flat_map(
        |DataServerIdentity {
             public, internal, ..
         }| [public, internal],
    );
    let addresses = addresses.chain(&config.allow_extra_authorities);

    let mut seen = BTreeSet::new();
    let authorities = addresses
        .map(|address| {
            address
                .split_once("://")
                .map_or(&**address, |(_, address)| address)
        })
        .filter(|authority| seen.insert(*authority));
    authorities
        .map(|authority| authority.as_bytes().to_vec())
        .collect()
}
