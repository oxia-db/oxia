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

//! The assignments of a namespace, from its shards.

use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    Int32HashRange, NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardKeyRouter,
};
use oxia_proto::replication::KeySortingType;

use crate::generate_shards;

/// The assignments of the namespace `default`, with `num_shards` shards, whose keys follow
/// `key_sorting`, as Go's standalone server makes its own (`NewStandaloneShardAssignmentDispatcher`).
/// They name no leader.
///
/// # Panics
///
/// If `num_shards` is 0, as Go's.
#[must_use]
pub fn generate_assignments(num_shards: u32, key_sorting: KeySortingType) -> ShardAssignments {
    let assignments = generate_shards(0, num_shards)
        .into_iter()
        .map(|shard| ShardAssignment {
            shard: shard.id,
            shard_boundaries: Some(
                Int32HashRange {
                    min_hash_inclusive: shard.min,
                    max_hash_inclusive: shard.max,
                    ..Default::default()
                }
                .into(),
            ),
            ..Default::default()
        })
        .collect();
    let namespace = NamespaceShardsAssignment {
        assignments,
        shard_key_router: ShardKeyRouter::XXHASH3.into(),
        key_sorting: key_sorting.to_key_sorting().into(),
        ..Default::default()
    };
    ShardAssignments {
        namespaces: [(DEFAULT_NAMESPACE.to_owned(), namespace)]
            .into_iter()
            .collect(),
        ..Default::default()
    }
}

#[cfg(test)]
#[path = "test/assignments.rs"]
mod tests;
