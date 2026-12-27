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

//! What stands in for the coordinator, on the ctl slot, of a server that has initial shards, as
//! `initial_shards.rs` of the data slots does on each of them. It is temporary: once the coordinator
//! is written in Rust, such a server embeds it, and both go, with [`ToCtl::Lead`](super::ToCtl::Lead) and
//! [`ToData::Lead`].

use grpc_compio::routing::SlotId;
use oxia_config::InitialShards;
use oxia_proto::DEFAULT_NAMESPACE;
use oxia_proto::io::oxia::proto::v1::{
    Int32HashRange, NamespaceShardsAssignment, ShardAssignment, ShardAssignments, ShardKeyRouter,
};
use oxia_proto::replication::KeySortingType;
use oxia_shard::ShardDirector;
use tokio::sync::oneshot;

use super::CtlSlot;
use crate::ToData;
use crate::error::SlotError;

#[cfg(test)]
#[path = "../test/ctl/initial_shards.rs"]
mod tests;

/// Places the `shards` on the data slots of the server of `slot`, evenly, has each lead its part of
/// them, and then gives them the assignments, which their public port waits for. `mail` goes on once
/// a data slot has the message, or has stopped.
///
/// # Errors
///
/// - [`SlotError::LeadershipFailed`]: a slot failed to lead one of its shards, the first that says so.
/// - [`SlotError::SlotStopped`]: a slot has stopped.
/// - [`SlotError::ServerClosing`]: the server closes.
pub(super) async fn lead_initial_shards<D: ShardDirector>(
    slot: &CtlSlot<D>,
    shards: InitialShards,
    mail: impl AsyncFn(SlotId, ToData),
) -> Result<(), SlotError> {
    if slot.tasks().is_closing() {
        return Err(SlotError::ServerClosing);
    }
    let count = shards.count.max(1);
    let mut placed = vec![Vec::new(); slot.data_slots().count()];
    for shard in 0..i64::from(count) {
        let data_slot = slot.routes.borrow_mut().assign(shard);
        placed[data_slot.index()].push(shard);
    }
    let mut answers = Vec::with_capacity(placed.len());
    for (data_slot, led) in slot.data_slots().zip(placed) {
        let (reply, answer) = oneshot::channel();
        let lead = ToData::Lead {
            shards: led,
            initial_shards: shards,
            reply,
        };
        mail(data_slot, lead).await;
        answers.push(answer);
    }
    for answer in answers {
        answer.await.unwrap_or(Err(SlotError::SlotStopped))?;
    }
    slot.assign(generate_assignments(count, shards.key_sorting))
}

/// The assignments that a standalone server gives itself, as Go's
/// `NewStandaloneShardAssignmentDispatcher`: the namespace `default`, with
/// `num_shards` shards, whose keys follow `key_sorting`. They name no
/// leader ([`Assignments::standalone`](crate::assignments::Assignments::standalone)).
///
/// # Panics
///
/// If `num_shards` is 0, as Go's.
#[must_use]
pub(crate) fn generate_assignments(
    num_shards: u32,
    key_sorting: KeySortingType,
) -> ShardAssignments {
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

/// A shard, and the range of the hashes of the keys that it holds, as Go's
/// `Shard`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Shard {
    /// The id of the shard.
    id: i64,
    /// The first hash of the range.
    min: u32,
    /// The last hash of the range, included.
    max: u32,
}

/// The `num_shards` shards of a namespace, numbered from `base_id`, as Go's
/// `GenerateShards` of `oxiad/common/sharding`: each holds a range of the same size, but the last one,
/// which ends at the last hash.
///
/// The ranges are computed as Go's, with its `uint32` arithmetic, which
/// wraps: with one shard, the size of a range wraps to 0, and the shard holds
/// every hash all the same.
///
/// # Panics
///
/// If `num_shards` is 0, as Go's division by zero.
fn generate_shards(base_id: i64, num_shards: u32) -> Vec<Shard> {
    let size = (u32::MAX / num_shards).wrapping_add(1);
    (0..num_shards)
        .map(|i| {
            let min = i.wrapping_mul(size);
            let max = if i == num_shards - 1 {
                u32::MAX
            } else {
                min.wrapping_add(size).wrapping_sub(1)
            };
            Shard {
                id: base_id + i64::from(i),
                min,
                max,
            }
        })
        .collect()
}
